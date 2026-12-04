// Package hnsw implements an in-memory Hierarchical Navigable Small World
// graph for approximate nearest neighbor search.
//
// Specification:
//   - Each vector is identified by a uint64 ID; at most one live vector exists
//     per ID. Upserting an existing ID replaces its vector.
//   - Deletes are soft: the node stays in the graph to keep it navigable but
//     never appears in results. Space is reclaimed by building a new index.
//   - Search is approximate; recall grows with EfSearch.
//
// Concurrency: an Index is safe for concurrent use. Writes are exclusive;
// searches run in parallel.
package hnsw

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"

	"github.com/fredcamps/charmego/internal/vector/distance"
)

// Default parameters, from the HNSW paper's recommendations.
const (
	DefaultM              = 16
	DefaultEfConstruction = 200
	DefaultEfSearch       = 64
)

// ErrDimension is returned when a vector's length differs from the index
// dimension.
var ErrDimension = errors.New("hnsw: vector dimension mismatch")

// Config holds the parameters of an [Index].
type Config struct {
	// Dim is the vector dimension. Required.
	Dim int
	// Metric is the distance metric. Required.
	Metric distance.Metric
	// M is the number of links per node above layer 0 (2*M on layer 0).
	M int
	// EfConstruction is the candidate list size while inserting.
	EfConstruction int
	// EfSearch is the minimum candidate list size while searching.
	EfSearch int
	// Seed makes level assignment deterministic.
	Seed uint64
}

// Result is one search hit.
type Result struct {
	ID       uint64
	Distance float32
}

// Index is an HNSW graph.
type Index struct {
	mu       sync.RWMutex
	cfg      Config
	dist     distance.Func
	levelMul float64
	rng      *rand.Rand
	nodes    []*node
	ids      map[uint64]uint32
	entry    int64
	maxLevel int
}

type node struct {
	id      uint64
	vector  []float32
	links   [][]uint32
	deleted bool
}

// New returns an empty index.
//
// Postconditions:
//   - Zero M, EfConstruction and EfSearch take their defaults.
//
// Errors:
//   - A descriptive error if Dim is not positive or Metric is invalid.
func New(cfg Config) (*Index, error) {
	if cfg.Dim <= 0 {
		return nil, fmt.Errorf("hnsw: dimension must be positive, got %d", cfg.Dim)
	}
	if !cfg.Metric.Valid() {
		return nil, fmt.Errorf("hnsw: invalid metric %d", cfg.Metric)
	}
	cfg.M = cmpOr(cfg.M, DefaultM)
	cfg.EfConstruction = max(cmpOr(cfg.EfConstruction, DefaultEfConstruction), cfg.M)
	cfg.EfSearch = cmpOr(cfg.EfSearch, DefaultEfSearch)

	return &Index{
		cfg:      cfg,
		dist:     cfg.Metric.Func(),
		levelMul: 1 / math.Log(float64(max(cfg.M, 2))),
		rng:      rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15)),
		ids:      make(map[uint64]uint32),
		entry:    -1,
	}, nil
}

func cmpOr(v, fallback int) int {
	if v <= 0 {
		return fallback
	}
	return v
}

// Len returns the number of live vectors.
func (x *Index) Len() int {
	x.mu.RLock()
	defer x.mu.RUnlock()
	return len(x.ids)
}

// Get returns a copy of the live vector with id.
func (x *Index) Get(id uint64) ([]float32, bool) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	idx, ok := x.ids[id]
	if !ok {
		return nil, false
	}
	return slices.Clone(x.nodes[idx].vector), true
}

// Upsert inserts vector under id, replacing any live vector with that id.
//
// Postconditions:
//   - The index keeps its own copy of vector.
//
// Errors:
//   - [ErrDimension] if len(vector) differs from the index dimension.
func (x *Index) Upsert(id uint64, vector []float32) error {
	if len(vector) != x.cfg.Dim {
		return fmt.Errorf("%w: got %d, want %d", ErrDimension, len(vector), x.cfg.Dim)
	}

	x.mu.Lock()
	defer x.mu.Unlock()

	x.deleteLocked(id)
	x.insertLocked(&node{id: id, vector: slices.Clone(vector)})
	return nil
}

// Delete removes the live vector with id and reports whether it existed.
func (x *Index) Delete(id uint64) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.deleteLocked(id)
}

func (x *Index) deleteLocked(id uint64) bool {
	idx, ok := x.ids[id]
	if !ok {
		return false
	}
	x.nodes[idx].deleted = true
	delete(x.ids, id)
	return true
}

// Search returns up to k live vectors nearest to query, closest first.
//
// Preconditions:
//   - skip, when non-nil, reports IDs to exclude from the results.
//
// Postconditions:
//   - The candidate list grows until k results are found or the whole graph
//     has been considered, so deletes and skips do not shrink the result
//     below what exists.
//
// Errors:
//   - [ErrDimension] if len(query) differs from the index dimension.
func (x *Index) Search(query []float32, k int, skip func(id uint64) bool) ([]Result, error) {
	if len(query) != x.cfg.Dim {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrDimension, len(query), x.cfg.Dim)
	}
	if k <= 0 {
		return nil, nil
	}

	x.mu.RLock()
	defer x.mu.RUnlock()

	if x.entry < 0 {
		return nil, nil
	}

	ep := candidate{idx: uint32(x.entry), dist: x.distanceTo(query, uint32(x.entry))}
	for level := x.maxLevel; level > 0; level-- {
		ep = x.greedyClosest(query, ep, level)
	}

	for ef := max(x.cfg.EfSearch, k); ; ef *= 2 {
		var results []Result
		for _, c := range x.searchLayer(query, ep, ef, 0) {
			n := x.nodes[c.idx]
			if n.deleted || (skip != nil && skip(n.id)) {
				continue
			}
			results = append(results, Result{ID: n.id, Distance: c.dist})
			if len(results) == k {
				break
			}
		}
		if len(results) == k || ef >= len(x.nodes) {
			return results, nil
		}
	}
}

// --- Graph construction ---

func (x *Index) randomLevel() int {
	return int(math.Floor(-math.Log(1-x.rng.Float64()) * x.levelMul))
}

func (x *Index) maxLinks(level int) int {
	if level == 0 {
		return 2 * x.cfg.M
	}
	return x.cfg.M
}

func (x *Index) distanceTo(query []float32, idx uint32) float32 {
	return x.dist(query, x.nodes[idx].vector)
}

// insertLocked adds n to the graph (Algorithm 1 of the HNSW paper).
func (x *Index) insertLocked(n *node) {
	level := x.randomLevel()
	n.links = make([][]uint32, level+1)
	idx := uint32(len(x.nodes))
	x.nodes = append(x.nodes, n)
	x.ids[n.id] = idx

	if x.entry < 0 {
		x.entry, x.maxLevel = int64(idx), level
		return
	}

	ep := candidate{idx: uint32(x.entry), dist: x.distanceTo(n.vector, uint32(x.entry))}
	for l := x.maxLevel; l > level; l-- {
		ep = x.greedyClosest(n.vector, ep, l)
	}

	for l := min(level, x.maxLevel); l >= 0; l-- {
		candidates := x.searchLayer(n.vector, ep, x.cfg.EfConstruction, l)
		neighbors := x.selectNeighbors(candidates, x.cfg.M)
		n.links[l] = indexes(neighbors)
		for _, nb := range neighbors {
			x.link(nb.idx, idx, l)
		}
		ep = candidates[0]
	}

	if level > x.maxLevel {
		x.entry, x.maxLevel = int64(idx), level
	}
}

// link adds a link from -> to on level, pruning from's links when they exceed
// the level's limit.
func (x *Index) link(from, to uint32, level int) {
	src := x.nodes[from]
	src.links[level] = append(src.links[level], to)
	if len(src.links[level]) <= x.maxLinks(level) {
		return
	}

	candidates := make([]candidate, len(src.links[level]))
	for i, nb := range src.links[level] {
		candidates[i] = candidate{idx: nb, dist: x.dist(src.vector, x.nodes[nb].vector)}
	}
	sortCandidates(candidates)
	src.links[level] = indexes(x.selectNeighbors(candidates, x.maxLinks(level)))
}

// selectNeighbors applies the HNSW neighbor heuristic (Algorithm 4) to
// candidates sorted by distance: a candidate is kept when it is closer to the
// base than to every neighbor already kept; pruned candidates fill any
// remaining slots.
func (x *Index) selectNeighbors(candidates []candidate, m int) []candidate {
	if len(candidates) <= m {
		return candidates
	}
	selected := make([]candidate, 0, m)
	var pruned []candidate
	for _, c := range candidates {
		if len(selected) == m {
			break
		}
		keep := true
		for _, s := range selected {
			if x.dist(x.nodes[c.idx].vector, x.nodes[s.idx].vector) < c.dist {
				keep = false
				break
			}
		}
		if keep {
			selected = append(selected, c)
		} else {
			pruned = append(pruned, c)
		}
	}
	for _, c := range pruned {
		if len(selected) == m {
			break
		}
		selected = append(selected, c)
	}
	return selected
}

// --- Graph search ---

// greedyClosest walks level from ep to the node closest to query.
func (x *Index) greedyClosest(query []float32, ep candidate, level int) candidate {
	for changed := true; changed; {
		changed = false
		for _, nb := range x.nodes[ep.idx].links[level] {
			if d := x.distanceTo(query, nb); d < ep.dist {
				ep, changed = candidate{idx: nb, dist: d}, true
			}
		}
	}
	return ep
}

// searchLayer returns up to ef nodes of level nearest to query, closest first
// (Algorithm 2 of the HNSW paper). Deleted nodes are still traversed.
func (x *Index) searchLayer(query []float32, ep candidate, ef int, level int) []candidate {
	visited := map[uint32]bool{ep.idx: true}
	frontier := newHeap(func(a, b candidate) bool { return a.dist < b.dist })
	best := newHeap(func(a, b candidate) bool { return a.dist > b.dist })
	frontier.push(ep)
	best.push(ep)

	for frontier.len() > 0 {
		c := frontier.pop()
		if c.dist > best.top().dist && best.len() >= ef {
			break
		}
		for _, nb := range x.nodes[c.idx].links[level] {
			if visited[nb] {
				continue
			}
			visited[nb] = true
			d := x.distanceTo(query, nb)
			if best.len() < ef || d < best.top().dist {
				frontier.push(candidate{idx: nb, dist: d})
				best.push(candidate{idx: nb, dist: d})
				if best.len() > ef {
					best.pop()
				}
			}
		}
	}

	out := best.items
	sortCandidates(out)
	return out
}

// --- Candidates ---

type candidate struct {
	idx  uint32
	dist float32
}

func sortCandidates(c []candidate) {
	slices.SortFunc(c, func(a, b candidate) int {
		switch {
		case a.dist < b.dist:
			return -1
		case a.dist > b.dist:
			return 1
		default:
			return int(a.idx) - int(b.idx)
		}
	})
}

func indexes(c []candidate) []uint32 {
	out := make([]uint32, len(c))
	for i, v := range c {
		out[i] = v.idx
	}
	return out
}

// heap is a binary heap ordered by less (the top is the least element).
type heap struct {
	items []candidate
	less  func(a, b candidate) bool
}

func newHeap(less func(a, b candidate) bool) *heap { return &heap{less: less} }

func (h *heap) len() int       { return len(h.items) }
func (h *heap) top() candidate { return h.items[0] }

func (h *heap) push(c candidate) {
	h.items = append(h.items, c)
	for i := len(h.items) - 1; i > 0; {
		parent := (i - 1) / 2
		if !h.less(h.items[i], h.items[parent]) {
			break
		}
		h.items[i], h.items[parent] = h.items[parent], h.items[i]
		i = parent
	}
}

func (h *heap) pop() candidate {
	top := h.items[0]
	last := len(h.items) - 1
	h.items[0] = h.items[last]
	h.items = h.items[:last]
	for i := 0; ; {
		smallest := i
		for _, child := range []int{2*i + 1, 2*i + 2} {
			if child < len(h.items) && h.less(h.items[child], h.items[smallest]) {
				smallest = child
			}
		}
		if smallest == i {
			break
		}
		h.items[i], h.items[smallest] = h.items[smallest], h.items[i]
		i = smallest
	}
	return top
}

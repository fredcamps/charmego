// Package olap implements graph analytics (OLAP) over an immutable,
// read-optimized snapshot of a graph.
//
// Specification:
//   - [Build] turns nodes and their outgoing edges into a [Snapshot] stored in
//     compressed sparse row (CSR) form: one array of edge targets and weights
//     per direction, indexed by dense node numbers. Lookups by node ID cost
//     O(1); scanning the edges of a node costs O(degree).
//   - A Snapshot never changes after Build, so any number of analytic queries
//     may run on it concurrently, without locks, while the source graph keeps
//     changing. Results always describe the state the snapshot was built from.
//   - Edges are directed as given: an undirected relation must appear in both
//     directions in the input (the graph engine stores it that way).
//
// Analytics: degree ranking, breadth-first search, weighted shortest paths
// (parallel Delta-Stepping), PageRank (parallel), weakly connected components and counts
// grouped by a metadata field.
package olap

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"runtime"
	"slices"
	"sync"

	"github.com/fredcamps/charmego/internal/sssp"
)

var (
	// ErrNotFound is returned for a node ID the snapshot does not contain.
	ErrNotFound = errors.New("olap: node not found")
	// ErrInvalid is returned for invalid input or options.
	ErrInvalid = errors.New("olap: invalid argument")
	// ErrNoPath is returned when no path connects two nodes.
	ErrNoPath = errors.New("olap: no path")
	// ErrNegativeWeight is returned by shortest-path search when it meets a
	// negative edge weight, which Delta-Stepping cannot handle.
	ErrNegativeWeight = errors.New("olap: negative edge weight")
)

// Node is one input node of [Build].
type Node struct {
	ID       string
	Metadata map[string]string
	Edges    []Edge
}

// Edge is a weighted edge to the node with ID To.
type Edge struct {
	To     string
	Weight float64
}

// Direction selects the edges an analytic follows.
type Direction int

// Edge directions.
const (
	Out Direction = iota // edges leaving a node
	In                   // edges entering a node
)

// Score is a value computed for a node.
type Score struct {
	ID    string
	Value float64
}

// csr is one direction of the adjacency in compressed sparse row form: the
// edges of node v are targets[offsets[v]:offsets[v+1]], with matching
// weights.
type csr struct {
	offsets []int
	targets []int
	weights []float64
}

func (c *csr) degree(v int) int { return c.offsets[v+1] - c.offsets[v] }

func (c *csr) span(v int) (targets []int, weights []float64) {
	lo, hi := c.offsets[v], c.offsets[v+1]
	return c.targets[lo:hi], c.weights[lo:hi]
}

// Snapshot is an immutable analytic view of a graph.
//
// Concurrency: safe for concurrent use; no method mutates it.
type Snapshot struct {
	ids      []string
	index    map[string]int
	metadata []map[string]string
	out, in  csr
	delta    float64 // default Delta-Stepping bucket width
}

// Build creates a snapshot of nodes, numbered in the given order.
//
// Postconditions:
//   - The snapshot holds its own copy of every metadata map.
//
// Errors:
//   - [ErrInvalid] for an empty or repeated node ID, an edge to a node not in
//     nodes, or a NaN or infinite edge weight.
func Build(nodes []Node) (*Snapshot, error) {
	s := &Snapshot{
		ids:      make([]string, len(nodes)),
		index:    make(map[string]int, len(nodes)),
		metadata: make([]map[string]string, len(nodes)),
	}
	edgeCount := 0
	for v, n := range nodes {
		if n.ID == "" {
			return nil, fmt.Errorf("%w: empty node ID", ErrInvalid)
		}
		if _, dup := s.index[n.ID]; dup {
			return nil, fmt.Errorf("%w: repeated node ID %q", ErrInvalid, n.ID)
		}
		s.ids[v], s.index[n.ID] = n.ID, v
		s.metadata[v] = maps.Clone(n.Metadata)
		edgeCount += len(n.Edges)
	}

	s.out = csr{offsets: make([]int, len(nodes)+1), targets: make([]int, 0, edgeCount), weights: make([]float64, 0, edgeCount)}
	inDegree := make([]int, len(nodes))
	for v, n := range nodes {
		for _, e := range n.Edges {
			w, ok := s.index[e.To]
			if !ok {
				return nil, fmt.Errorf("%w: edge %q -> %q targets a missing node", ErrInvalid, n.ID, e.To)
			}
			if math.IsNaN(e.Weight) || math.IsInf(e.Weight, 0) {
				return nil, fmt.Errorf("%w: edge %q -> %q has non-finite weight", ErrInvalid, n.ID, e.To)
			}
			s.out.targets = append(s.out.targets, w)
			s.out.weights = append(s.out.weights, e.Weight)
			inDegree[w]++
		}
		s.out.offsets[v+1] = len(s.out.targets)
	}
	s.in = reverse(&s.out, inDegree)
	s.delta = sssp.MeanPositive(s.out.weights)
	return s, nil
}

// reverse returns the transpose of out, given each node's in-degree.
func reverse(out *csr, inDegree []int) csr {
	n := len(inDegree)
	in := csr{offsets: make([]int, n+1), targets: make([]int, len(out.targets)), weights: make([]float64, len(out.weights))}
	for v, d := range inDegree {
		in.offsets[v+1] = in.offsets[v] + d
	}
	next := slices.Clone(in.offsets[:n])
	for v := range n {
		targets, weights := out.span(v)
		for i, w := range targets {
			in.targets[next[w]] = v
			in.weights[next[w]] = weights[i]
			next[w]++
		}
	}
	return in
}

// Len returns the number of nodes.
func (s *Snapshot) Len() int { return len(s.ids) }

// EdgeCount returns the number of directed edges.
func (s *Snapshot) EdgeCount() int { return len(s.out.targets) }

// Metadata returns a copy of the metadata of the node with id.
//
// Errors:
//   - [ErrNotFound] if the snapshot has no such node.
func (s *Snapshot) Metadata(id string) (map[string]string, error) {
	v, err := s.node(id)
	if err != nil {
		return nil, err
	}
	return maps.Clone(s.metadata[v]), nil
}

func (s *Snapshot) node(id string) (int, error) {
	v, ok := s.index[id]
	if !ok {
		return 0, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	return v, nil
}

func (s *Snapshot) adjacency(dir Direction) (*csr, error) {
	switch dir {
	case Out:
		return &s.out, nil
	case In:
		return &s.in, nil
	default:
		return nil, fmt.Errorf("%w: direction %d", ErrInvalid, dir)
	}
}

// Degree returns the number of edges of the node with id in direction dir.
//
// Errors:
//   - [ErrNotFound] for an unknown node; [ErrInvalid] for an unknown
//     direction.
func (s *Snapshot) Degree(id string, dir Direction) (int, error) {
	adj, err := s.adjacency(dir)
	if err != nil {
		return 0, err
	}
	v, err := s.node(id)
	if err != nil {
		return 0, err
	}
	return adj.degree(v), nil
}

// TopByDegree returns the k nodes with the most edges in direction dir,
// highest first; ties keep node order. k <= 0 or k > Len returns every node.
//
// Errors:
//   - [ErrInvalid] for an unknown direction.
func (s *Snapshot) TopByDegree(k int, dir Direction) ([]Score, error) {
	adj, err := s.adjacency(dir)
	if err != nil {
		return nil, err
	}
	scores := make([]Score, s.Len())
	for v, id := range s.ids {
		scores[v] = Score{ID: id, Value: float64(adj.degree(v))}
	}
	slices.SortStableFunc(scores, func(a, b Score) int { return cmp.Compare(b.Value, a.Value) })
	if k > 0 && k < len(scores) {
		scores = scores[:k]
	}
	return scores, nil
}

// BFS returns the hop distance from source to every node reachable along
// outgoing edges within maxDepth hops (maxDepth < 0 means no limit). The
// source is at distance 0.
//
// Errors:
//   - [ErrNotFound] if source is unknown.
func (s *Snapshot) BFS(source string, maxDepth int) (map[string]int, error) {
	start, err := s.node(source)
	if err != nil {
		return nil, err
	}
	depth := make([]int, s.Len())
	for i := range depth {
		depth[i] = -1
	}
	depth[start] = 0
	reached := map[string]int{source: 0}
	for frontier := []int{start}; len(frontier) > 0; {
		var next []int
		for _, v := range frontier {
			if maxDepth >= 0 && depth[v] >= maxDepth {
				continue
			}
			targets, _ := s.out.span(v)
			for _, w := range targets {
				if depth[w] < 0 {
					depth[w] = depth[v] + 1
					reached[s.ids[w]] = depth[w]
					next = append(next, w)
				}
			}
		}
		frontier = next
	}
	return reached, nil
}

// Path is a route between two nodes.
type Path struct {
	// Nodes lists the node IDs from source to target, both included.
	Nodes []string
	// Cost is the sum of the edge weights along the path.
	Cost float64
}

// ShortestPath returns the path of least total weight from source to target
// along outgoing edges, using Delta-Stepping with the default options (see
// [Snapshot.ShortestPathWith]).
func (s *Snapshot) ShortestPath(source, target string) (Path, error) {
	return s.ShortestPathWith(source, target, ShortestPathOptions{})
}

// ShortestPathOptions configures [Snapshot.ShortestPathWith]; see
// [sssp.Options]. The default Delta is the mean positive edge weight of the
// snapshot.
type ShortestPathOptions = sssp.Options

// ShortestPathWith returns the path of least total weight from source to
// target along outgoing edges, computed with parallel Delta-Stepping (see
// package [sssp]). The snapshot is read-only, so searches run concurrently.
//
// Errors:
//   - [ErrInvalid] for invalid options.
//   - [ErrNotFound] if source or target is unknown.
//   - [ErrNoPath] if target is unreachable.
//   - [ErrNegativeWeight] if the search meets a negative edge weight.
func (s *Snapshot) ShortestPathWith(source, target string, opts ShortestPathOptions) (Path, error) {
	opts, err := opts.Normalize(s.delta)
	if err != nil {
		return Path{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	from, err := s.node(source)
	if err != nil {
		return Path{}, err
	}
	to, err := s.node(target)
	if err != nil {
		return Path{}, err
	}

	result, err := sssp.Search(s.Len(), s.out.span, from, to, opts)
	if err != nil {
		if negative, ok := errors.AsType[*sssp.NegativeWeightError](err); ok {
			return Path{}, fmt.Errorf("%w: edge %q -> %q", ErrNegativeWeight, s.ids[negative.From], s.ids[negative.To])
		}
		return Path{}, err
	}
	nodes := result.Path(to)
	if nodes == nil {
		return Path{}, fmt.Errorf("%w: %q -> %q", ErrNoPath, source, target)
	}
	ids := make([]string, len(nodes))
	for i, v := range nodes {
		ids[i] = s.ids[v]
	}
	return Path{Nodes: ids, Cost: result.Dist[to]}, nil
}

// PageRankOptions configures [Snapshot.PageRank]. Zero values take the
// defaults.
type PageRankOptions struct {
	// Damping is the probability of following an edge, in (0, 1).
	// Default 0.85.
	Damping float64
	// MaxIterations bounds the power iterations. Default 100.
	MaxIterations int
	// Tolerance stops iterating once the L1 change of the scores falls
	// below it. Default 1e-6.
	Tolerance float64
	// Workers is the number of goroutines computing each iteration.
	// Default: one per CPU.
	Workers int
}

// PageRankResult is the outcome of [Snapshot.PageRank].
type PageRankResult struct {
	// Scores holds every node's rank, highest first; ties keep node order.
	// Ranks sum to 1.
	Scores []Score
	// Iterations is the number of power iterations run.
	Iterations int
	// Converged reports whether the change fell below Tolerance.
	Converged bool
}

func (o PageRankOptions) normalize() (PageRankOptions, error) {
	if o.Damping == 0 {
		o.Damping = 0.85
	}
	if o.MaxIterations == 0 {
		o.MaxIterations = 100
	}
	if o.Tolerance == 0 {
		o.Tolerance = 1e-6
	}
	if o.Workers == 0 {
		o.Workers = runtime.NumCPU()
	}
	switch {
	case !(o.Damping > 0 && o.Damping < 1):
		return o, fmt.Errorf("%w: damping %v is not in (0, 1)", ErrInvalid, o.Damping)
	case o.MaxIterations < 0:
		return o, fmt.Errorf("%w: max iterations %d is negative", ErrInvalid, o.MaxIterations)
	case !(o.Tolerance > 0):
		return o, fmt.Errorf("%w: tolerance %v must be positive", ErrInvalid, o.Tolerance)
	case o.Workers < 0:
		return o, fmt.Errorf("%w: workers %d is negative", ErrInvalid, o.Workers)
	}
	return o, nil
}

// PageRank ranks nodes by the stationary distribution of a random walk that
// follows an outgoing edge with probability Damping and otherwise jumps to a
// uniformly random node. Nodes without outgoing edges spread their rank
// uniformly. Edge weights are ignored.
//
// Errors:
//   - [ErrInvalid] for invalid options.
func (s *Snapshot) PageRank(opts PageRankOptions) (PageRankResult, error) {
	opts, err := opts.normalize()
	if err != nil {
		return PageRankResult{}, err
	}
	n := s.Len()
	if n == 0 {
		return PageRankResult{Scores: []Score{}, Converged: true}, nil
	}

	rank := make([]float64, n)
	next := make([]float64, n)
	for v := range rank {
		rank[v] = 1 / float64(n)
	}
	workers := min(opts.Workers, n)
	chunk := (n + workers - 1) / workers
	deltas := make([]float64, workers)

	result := PageRankResult{}
	for result.Iterations < opts.MaxIterations {
		dangling := 0.0
		for v := range n {
			if s.out.degree(v) == 0 {
				dangling += rank[v]
			}
		}
		base := (1-opts.Damping)/float64(n) + opts.Damping*dangling/float64(n)

		var wg sync.WaitGroup
		for w := range workers {
			lo, hi := w*chunk, min((w+1)*chunk, n)
			wg.Go(func() {
				delta := 0.0
				for v := lo; v < hi; v++ {
					sum := 0.0
					sources, _ := s.in.span(v)
					for _, u := range sources {
						sum += rank[u] / float64(s.out.degree(u))
					}
					next[v] = base + opts.Damping*sum
					delta += math.Abs(next[v] - rank[v])
				}
				deltas[w] = delta
			})
		}
		wg.Wait()
		rank, next = next, rank
		result.Iterations++

		total := 0.0
		for _, d := range deltas {
			total += d
		}
		if total < opts.Tolerance {
			result.Converged = true
			break
		}
	}

	result.Scores = make([]Score, n)
	for v, id := range s.ids {
		result.Scores[v] = Score{ID: id, Value: rank[v]}
	}
	slices.SortStableFunc(result.Scores, func(a, b Score) int { return cmp.Compare(b.Value, a.Value) })
	return result, nil
}

// ConnectedComponents returns the weakly connected components: groups of
// nodes linked by edges in either direction. Components are ordered by size,
// largest first, then by their first node; nodes within a component keep
// node order.
func (s *Snapshot) ConnectedComponents() [][]string {
	parent := make([]int, s.Len())
	for v := range parent {
		parent[v] = v
	}
	var find func(int) int
	find = func(v int) int {
		for parent[v] != v {
			parent[v] = parent[parent[v]] // path halving
			v = parent[v]
		}
		return v
	}
	for v := range s.Len() {
		targets, _ := s.out.span(v)
		for _, w := range targets {
			if a, b := find(v), find(w); a != b {
				parent[max(a, b)] = min(a, b) // the smaller index roots the set
			}
		}
	}

	groups := make(map[int][]string)
	var roots []int
	for v, id := range s.ids {
		root := find(v)
		if _, seen := groups[root]; !seen {
			roots = append(roots, root)
		}
		groups[root] = append(groups[root], id)
	}
	components := make([][]string, len(roots))
	for i, root := range roots {
		components[i] = groups[root]
	}
	slices.SortStableFunc(components, func(a, b []string) int { return cmp.Compare(len(b), len(a)) })
	return components
}

// CountBy groups nodes by the value of metadata field key and counts each
// group. Nodes without the field are not counted.
func (s *Snapshot) CountBy(key string) map[string]int {
	counts := make(map[string]int)
	for _, md := range s.metadata {
		if value, ok := md[key]; ok {
			counts[value]++
		}
	}
	return counts
}

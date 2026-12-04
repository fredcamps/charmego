// Package sssp implements single-source shortest paths with the parallel
// Delta-Stepping algorithm (Meyer and Sanders), over any graph given as
// dense node numbers and an adjacency function.
//
// Specification:
//   - Nodes wait in buckets of width Delta by tentative distance. Buckets are
//     settled in increasing order: the light edges (weight <= Delta) of a
//     bucket's nodes are relaxed until the bucket stops changing, then their
//     heavy edges once.
//   - Each phase generates candidate relaxations in parallel from a read-only
//     view of the distances, then applies them in a fixed order, so results
//     are deterministic and free of data races.
//   - A search toward a target stops once every bucket that could still
//     improve the target's distance is settled.
//   - Edge weights must be non-negative; a negative weight met during the
//     search fails it with a [*NegativeWeightError].
//
// Callers (the olap snapshot and the transactional graph) translate node
// numbers and errors into their own vocabulary.
package sssp

import (
	"container/heap"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
)

var (
	// ErrInvalidOptions is returned by [Options.Normalize] for invalid
	// options.
	ErrInvalidOptions = errors.New("sssp: invalid options")
	// ErrNegativeWeight is matched by every [*NegativeWeightError].
	ErrNegativeWeight = errors.New("sssp: negative edge weight")
)

// NegativeWeightError reports a negative edge weight met during a search.
type NegativeWeightError struct {
	From, To int
}

func (e *NegativeWeightError) Error() string {
	return fmt.Sprintf("sssp: negative edge weight %d -> %d", e.From, e.To)
}

// Is makes every NegativeWeightError match [ErrNegativeWeight].
func (e *NegativeWeightError) Is(target error) bool { return target == ErrNegativeWeight }

// Options configures a search. Zero values take the defaults.
type Options struct {
	// Delta is the bucket width: edges with weight <= Delta are light and
	// relaxed repeatedly within a bucket, heavier ones once per bucket.
	// Small values approach Dijkstra (little wasted work, little
	// parallelism); large values approach Bellman-Ford (more parallelism,
	// more re-relaxations). Default: the mean positive edge weight of the
	// searched graph (see [MeanPositive]), or 1 if it has none.
	Delta float64
	// Workers is the number of goroutines generating relaxations for large
	// frontiers. Default: one per CPU.
	Workers int
}

// Normalize fills zero fields with the defaults, using defaultDelta for
// Delta, and validates the result.
//
// Errors:
//   - [ErrInvalidOptions] for a Delta that is not positive and finite, or a
//     negative Workers.
func (o Options) Normalize(defaultDelta float64) (Options, error) {
	if o.Delta == 0 {
		o.Delta = defaultDelta
	}
	if o.Workers == 0 {
		o.Workers = runtime.NumCPU()
	}
	switch {
	case !(o.Delta > 0) || math.IsInf(o.Delta, 1):
		return o, fmt.Errorf("%w: delta %v must be positive and finite", ErrInvalidOptions, o.Delta)
	case o.Workers < 0:
		return o, fmt.Errorf("%w: workers %d is negative", ErrInvalidOptions, o.Workers)
	}
	return o, nil
}

// MeanPositive returns the mean of the positive weights, or 1 if there are
// none (or their sum overflows): the default Delta.
func MeanPositive(weights []float64) float64 {
	sum, n := 0.0, 0
	for _, w := range weights {
		if w > 0 {
			sum += w
			n++
		}
	}
	if n == 0 || math.IsInf(sum, 1) {
		return 1
	}
	return sum / float64(n)
}

// Adjacency returns the outgoing edges of node v as parallel slices of
// target node numbers and weights. It is called concurrently and must not
// modify the graph; callers must not modify the returned slices.
type Adjacency func(v int) (targets []int, weights []float64)

// ParallelFrontier is the frontier size below which relaxations are
// generated on the calling goroutine; smaller frontiers do not repay the
// cost of starting workers.
const ParallelFrontier = 256

// Result holds the distances and shortest-path tree of a search.
type Result struct {
	// Dist is the distance from the source to each node; +Inf if the node
	// was not reached. Only the target's distance is guaranteed final.
	Dist []float64
	// Prev is the predecessor of each node on its path, or -1.
	Prev []int
}

// Path returns the nodes from the source to target, both included, or nil
// if target was not reached.
func (r Result) Path(target int) []int {
	if math.IsInf(r.Dist[target], 1) {
		return nil
	}
	var nodes []int
	for v := target; v != -1; v = r.Prev[v] {
		nodes = append(nodes, v)
	}
	slices.Reverse(nodes)
	return nodes
}

// Search computes shortest distances from source in a graph of n nodes
// numbered 0..n-1, stopping once target's distance is final.
//
// Preconditions:
//   - opts is normalized (see [Options.Normalize]); 0 <= source, target < n.
//
// Errors:
//   - [*NegativeWeightError] if the search meets a negative edge weight.
func Search(n int, edges Adjacency, source, target int, opts Options) (Result, error) {
	d := &search{
		edges:   edges,
		opts:    opts,
		dist:    make([]float64, n),
		prev:    make([]int, n),
		buckets: make(map[int][]int),
	}
	for v := range d.dist {
		d.dist[v], d.prev[v] = math.Inf(1), -1
	}
	if err := d.run(source, target); err != nil {
		return Result{}, err
	}
	return Result{Dist: d.dist, Prev: d.prev}, nil
}

// relaxation proposes dist[node] = dist via the edge from pred.
type relaxation struct {
	node, pred int
	dist       float64
}

// search is the state of one Delta-Stepping search.
type search struct {
	edges   Adjacency
	opts    Options
	dist    []float64
	prev    []int
	buckets map[int][]int // bucket index -> nodes, with stale entries
	pending intHeap       // indices of non-empty buckets, possibly repeated
}

// maxBucket caps bucket indices so extreme distance-to-Delta ratios cannot
// overflow. Nodes beyond it share the last bucket, which is then settled by
// repeated relaxation (correct, only less efficient).
const maxBucket = math.MaxInt32

// bucketOf returns the bucket index of distance dist.
func (d *search) bucketOf(dist float64) int {
	b := dist / d.opts.Delta
	if b >= maxBucket {
		return maxBucket
	}
	return int(b)
}

func (d *search) enqueue(v int) {
	b := d.bucketOf(d.dist[v])
	if len(d.buckets[b]) == 0 {
		heap.Push(&d.pending, b)
	}
	d.buckets[b] = append(d.buckets[b], v)
}

// run computes distances from source until target's is final.
func (d *search) run(source, target int) error {
	d.dist[source] = 0
	d.enqueue(source)
	inFrontier := make([]bool, len(d.dist))

	for d.pending.Len() > 0 {
		b := heap.Pop(&d.pending).(int)
		if len(d.buckets[b]) == 0 {
			continue // duplicate index of an emptied bucket
		}
		// Every node with a distance below this bucket is final.
		if b > d.bucketOf(d.dist[target]) {
			break
		}

		var settled []int
		for len(d.buckets[b]) > 0 {
			// Light phases: relax light edges until the bucket stops changing.
			for len(d.buckets[b]) > 0 {
				frontier := d.takeBucket(b, inFrontier)
				settled = append(settled, frontier...)
				if err := d.relaxAll(frontier, true); err != nil {
					return err
				}
			}
			// Heavy phase: once per settled node. A heavy edge leaves the
			// bucket unless the bucket is the capped last one, in which case
			// the loop runs again for the nodes it brought back.
			heavy := uniqueNodes(settled)
			settled = settled[:0]
			if err := d.relaxAll(heavy, false); err != nil {
				return err
			}
		}
		delete(d.buckets, b)
	}
	return nil
}

// takeBucket empties bucket b and returns its distinct nodes whose current
// distance still belongs to it.
func (d *search) takeBucket(b int, inFrontier []bool) []int {
	entries := d.buckets[b]
	d.buckets[b] = nil
	frontier := entries[:0]
	for _, v := range entries {
		if !inFrontier[v] && d.bucketOf(d.dist[v]) == b {
			inFrontier[v] = true
			frontier = append(frontier, v)
		}
	}
	for _, v := range frontier {
		inFrontier[v] = false
	}
	return frontier
}

// uniqueNodes returns the distinct values of nodes, in first-seen order.
func uniqueNodes(nodes []int) []int {
	seen := make(map[int]bool, len(nodes))
	unique := make([]int, 0, len(nodes))
	for _, v := range nodes {
		if !seen[v] {
			seen[v] = true
			unique = append(unique, v)
		}
	}
	return unique
}

// relaxAll relaxes the light (or heavy) edges of frontier: candidates are
// generated in parallel, then applied in frontier order.
func (d *search) relaxAll(frontier []int, light bool) error {
	workers := 1
	if len(frontier) >= ParallelFrontier {
		workers = max(1, min(d.opts.Workers, len(frontier)))
	}
	chunk := (len(frontier) + workers - 1) / workers
	requests := make([][]relaxation, workers)
	errs := make([]error, workers)

	generate := func(w int) {
		lo, hi := w*chunk, min((w+1)*chunk, len(frontier))
		for _, v := range frontier[lo:hi] {
			targets, weights := d.edges(v)
			for i, u := range targets {
				weight := weights[i]
				if weight < 0 {
					errs[w] = &NegativeWeightError{From: v, To: u}
					return
				}
				if (weight <= d.opts.Delta) != light {
					continue
				}
				if candidate := d.dist[v] + weight; candidate < d.dist[u] {
					requests[w] = append(requests[w], relaxation{node: u, pred: v, dist: candidate})
				}
			}
		}
	}
	if workers == 1 {
		generate(0)
	} else {
		var wg sync.WaitGroup
		for w := range workers {
			wg.Go(func() { generate(w) })
		}
		wg.Wait()
	}

	// The first error in frontier order, so failures are deterministic.
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	for _, batch := range requests {
		for _, r := range batch {
			if r.dist < d.dist[r.node] {
				d.dist[r.node], d.prev[r.node] = r.dist, r.pred
				d.enqueue(r.node)
			}
		}
	}
	return nil
}

// intHeap is a min-heap of ints.
type intHeap []int

func (h intHeap) Len() int           { return len(h) }
func (h intHeap) Less(i, j int) bool { return h[i] < h[j] }
func (h intHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *intHeap) Push(x any)        { *h = append(*h, x.(int)) }
func (h *intHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

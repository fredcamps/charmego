// Package graph implements a generic, thread-safe, in-memory mixed graph whose
// vertices hold weighted relations that may be directed or undirected.
//
// Specification:
//   - Node keys are unique within a graph. Graphs are independent: the same
//     key may exist in any number of graphs, and a relation never crosses
//     from one graph to another.
//   - A relation between two undirected nodes is symmetric: creating, updating
//     or removing it affects both endpoints. When either endpoint is directed,
//     the relation exists only on the source node.
//   - Relation weights are finite float64 values (costs, distances,
//     similarities or probabilities); [DEFAULT_WEIGHT] is the zero weight.
//   - Nodes are read-only to callers: their state is read through accessor
//     methods, and changed only through [Graph] and [Tx] operations.
//   - Looking up, adding, updating or removing a node costs time proportional
//     to its number of relations, not to the size of the graph.
//   - Locks are always acquired in the order Graph -> GraphNode -> relation,
//     and GraphNode locks are taken in address order, so concurrent
//     operations cannot deadlock.
//
// Transactions (see [Tx]) give graph mutations ACID guarantees:
//   - Atomicity: a transaction's operations are all kept on commit or all
//     undone on rollback, including relation mirrors.
//   - Consistency: every operation validates its input before mutating, so a
//     failed operation leaves the graph untouched.
//   - Isolation: a transaction holds the graph's write lock until it ends, so
//     transactions are serializable and readers never see uncommitted state.
//   - Durability: with [WithJournal], a commit returns only after its
//     operations are durably appended to the journal; [Replay] rebuilds a
//     graph from it. Without a journal, commits are durable in memory only.
//
// [Graph.Add], [Graph.Update] and [Graph.Remove] each run as a single-operation
// transaction.
//
// [Graph.ShortestPath] finds weighted paths with parallel Delta-Stepping
// directly on the live graph; for many queries on a large graph, an analytic
// snapshot (package olap) avoids re-reading the relations every time.
package graph

import (
	"cmp"
	"errors"
	"fmt"
	"iter"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/fredcamps/charmego/internal/sssp"
)

// DEFAULT_WEIGHT is the weight of a relation that carries no explicit cost.
const DEFAULT_WEIGHT = 0

var (
	// ErrIntegrity is the sentinel that every [IntegrityError] matches
	// through [errors.Is].
	ErrIntegrity = errors.New("graph integrity violation")
	// ErrNoPath is returned by shortest-path search when no path connects
	// two nodes.
	ErrNoPath = errors.New("graph: no path")
	// ErrNegativeWeight is returned by shortest-path search when it meets a
	// negative relation weight, which Delta-Stepping cannot handle.
	ErrNegativeWeight = errors.New("graph: negative relation weight")
	// ErrInvalidOptions is returned by shortest-path search for invalid
	// [ShortestPathOptions].
	ErrInvalidOptions = errors.New("graph: invalid shortest-path options")
)

// --- Errors ---

// NotFoundError reports that a requested node does not exist.
type NotFoundError struct {
	Message string
}

// Error returns the error message.
//
// Postconditions:
//   - A nil receiver or empty Message yields "Graph node not found".
func (n *NotFoundError) Error() string {
	if n == nil {
		return "Graph node not found"
	}
	return cmp.Or(n.Message, "Graph node not found")
}

// IntegrityError reports that an operation would violate a structural
// invariant of the graph, such as a duplicate key, a relation to a node outside
// the graph, or an invalid relation weight.
type IntegrityError struct {
	Message string
}

// Error returns the error message.
//
// Postconditions:
//   - A nil receiver or empty Message yields the [ErrIntegrity] message.
func (e *IntegrityError) Error() string {
	if e == nil {
		return ErrIntegrity.Error()
	}
	return cmp.Or(e.Message, ErrIntegrity.Error())
}

// Is reports whether target is [ErrIntegrity], so that
// errors.Is(err, ErrIntegrity) holds for every IntegrityError.
func (e *IntegrityError) Is(target error) bool { return target == ErrIntegrity }

func duplicateKeyError(key string) error {
	return &IntegrityError{Message: "duplicate graph node key: " + key}
}

func nodeNotFoundError(key string) error {
	return &NotFoundError{Message: "graph node not found: " + key}
}

// --- Relations and edges ---

// relation is a weighted edge stored on its source node.
//
// Concurrency: node and weight are guarded by mu.
type relation[T any] struct {
	mu     sync.RWMutex
	node   *GraphNode[T]
	weight float64
}

// snapshot returns the target and weight of r read under its lock.
//
// Postconditions:
//   - A nil receiver yields (nil, 0).
func (r *relation[T]) snapshot() (*GraphNode[T], float64) {
	if r == nil {
		return nil, 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.node, r.weight
}

// setWeight replaces the weight of r under its lock.
func (r *relation[T]) setWeight(weight float64) {
	r.mu.Lock()
	r.weight = weight
	r.mu.Unlock()
}

// Edge is an immutable copy of one outgoing relation of a node: its target
// and weight. Callers read edges through [GraphNode.Relations]; internally,
// edges carry validated relations into node operations, taken before any node
// lock is held so no relation lock is held while nodes mutate.
type Edge[T any] struct {
	Target *GraphNode[T]
	Weight float64
}

// collectEdges snapshots relations into edges.
//
// Postconditions:
//   - Nil relations and relations without a target are skipped.
//   - Order is preserved.
func collectEdges[T any](relations []*relation[T]) []Edge[T] {
	edges := make([]Edge[T], 0, len(relations))
	for _, rel := range relations {
		if target, weight := rel.snapshot(); target != nil {
			edges = append(edges, Edge[T]{Target: target, Weight: weight})
		}
	}
	return edges
}

// edgeTargets returns the targets of edges, in order. Duplicates are kept:
// every consumer (lockNodes, removeRelation, the undo log) de-duplicates.
func edgeTargets[T any](edges []Edge[T]) []*GraphNode[T] {
	targets := make([]*GraphNode[T], len(edges))
	for i, e := range edges {
		targets[i] = e.Target
	}
	return targets
}

// --- Types ---

// GraphNode is a vertex of a mixed graph. A directed node only ever holds
// outgoing relations; an undirected node mirrors its relations onto other
// undirected nodes.
//
// Callers read a node through its methods; it changes only through [Graph]
// and [Tx] operations.
//
// Concurrency: all methods are safe for concurrent use. Lock-protected fields
// are guarded by mu, except slot, which is guarded by the owning Graph's lock.
type GraphNode[T any] struct {
	mu        sync.RWMutex
	key       string
	directed  bool
	metadata  T
	relations []*relation[T]
	// inbound counts, per source node, the relations that point to this node,
	// so removing it never scans the graph for incoming relations.
	inbound map[*GraphNode[T]]int
	slot    int
}

// readNode returns read(n) under n's read lock; a nil node yields the zero
// value of V.
func readNode[T, V any](n *GraphNode[T], read func(*GraphNode[T]) V) V {
	if n == nil {
		var zero V
		return zero
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	return read(n)
}

// Key returns the key of n; a nil node yields "".
func (n *GraphNode[T]) Key() string {
	return readNode(n, func(n *GraphNode[T]) string { return n.key })
}

// Directed reports whether n is directed; a nil node yields false.
func (n *GraphNode[T]) Directed() bool {
	return readNode(n, func(n *GraphNode[T]) bool { return n.directed })
}

// Metadata returns the metadata of n; a nil node yields the zero value.
//
// Postconditions:
//   - The result is a copy of the stored value. If T holds references (a
//     pointer, map or slice), the referenced data is shared and must not be
//     mutated.
func (n *GraphNode[T]) Metadata() T {
	return readNode(n, func(n *GraphNode[T]) T { return n.metadata })
}

// Relations returns a snapshot of the outgoing relations of n, in insertion
// order; a nil node yields nil.
//
// Postconditions:
//   - The result is a fresh slice; later changes to n do not affect it.
func (n *GraphNode[T]) Relations() []Edge[T] {
	return readNode(n, func(n *GraphNode[T]) []Edge[T] { return collectEdges(n.relations) })
}

// Graph is a thread-safe collection of [GraphNode] vertices.
//
// Concurrency: all methods are safe for concurrent use. Mutations are
// serialized through transactions (see [Tx]).
type Graph[T any] struct {
	mu      sync.RWMutex
	journal Journal[T]
	// nodes keeps insertion order; a nil entry marks a removed node until the
	// list is compacted at commit.
	nodes []*GraphNode[T]
	// index maps each key to its live node, for O(1) lookup and key
	// uniqueness within the graph.
	index map[string]*GraphNode[T]
	// holes counts the nil entries of nodes: slots left by removed nodes,
	// which keep removal O(1) by not shifting later nodes. compactIfSparse
	// closes them at commit once they make up half of nodes, so
	// len(nodes) == len(index) + holes at all times.
	holes int
}

// Option configures a [Graph] created by [New].
type Option[T any] func(*Graph[T])

// WithJournal makes commits durable: every committed transaction is appended
// to journal before the commit returns.
func WithJournal[T any](journal Journal[T]) Option[T] {
	return func(g *Graph[T]) { g.journal = journal }
}

// New returns an empty graph configured by opts.
//
// Postconditions:
//   - The result is non-nil and has no nodes.
func New[T any](opts ...Option[T]) *Graph[T] {
	g := &Graph[T]{index: make(map[string]*GraphNode[T])}
	for _, opt := range opts {
		opt(g)
	}
	return g
}

// Len returns the number of committed nodes of g; a nil graph yields 0.
//
// Concurrency: blocks while a transaction is open.
func (g *Graph[T]) Len() int {
	if g == nil {
		return 0
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.index)
}

// Nodes returns the committed nodes of g in insertion order; a nil graph
// yields nil.
//
// Postconditions:
//   - The result is a fresh slice; later changes to g do not affect it.
//
// Concurrency: blocks while a transaction is open.
func (g *Graph[T]) Nodes() []*GraphNode[T] {
	if g == nil {
		return nil
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.liveNodes()
}

// Close discards the in-memory nodes of g. Nothing is journaled: the journal
// still holds every committed node and can be replayed into a new graph. g is
// empty afterwards and may be reused. A nil graph is a no-op.
//
// Concurrency: waits for an open transaction on g to end.
func (g *Graph[T]) Close() error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	clear(g.nodes)
	g.nodes = g.nodes[:0]
	clear(g.index)
	g.holes = 0
	return nil
}

// --- Node set helpers ---

// uniqueNodes returns the non-nil nodes of nodes without duplicates.
//
// Postconditions:
//   - First-seen order is preserved.
//   - The result never aliases nodes.
func uniqueNodes[T any](nodes []*GraphNode[T]) []*GraphNode[T] {
	unique := make([]*GraphNode[T], 0, len(nodes))
	seen := make(map[*GraphNode[T]]bool, len(nodes))
	for _, node := range nodes {
		if node != nil && !seen[node] {
			seen[node] = true
			unique = append(unique, node)
		}
	}
	return unique
}

// lockNodes write-locks every distinct non-nil node in address order and
// returns a function that releases them in reverse order.
//
// Preconditions:
//   - The caller holds none of the given node locks.
//
// Postconditions:
//   - The returned function must be called exactly once.
func lockNodes[T any](nodes ...*GraphNode[T]) func() {
	unique := uniqueNodes(nodes)
	slices.SortFunc(unique, func(a, b *GraphNode[T]) int {
		return cmp.Compare(reflect.ValueOf(a).Pointer(), reflect.ValueOf(b).Pointer())
	})

	for _, node := range unique {
		node.mu.Lock()
	}
	return func() {
		for _, node := range slices.Backward(unique) {
			node.mu.Unlock()
		}
	}
}

// filterRelations compacts relations in place, dropping every relation whose
// target fails keepTarget.
//
// Postconditions:
//   - Relations without a target are always kept.
//   - The vacated tail of the backing array is cleared for garbage collection.
//   - The dropped relations are returned in order.
func filterRelations[T any](relations []*relation[T], keepTarget func(*GraphNode[T]) bool) (kept, dropped []*relation[T]) {
	kept = relations[:0]
	for _, rel := range relations {
		if target, _ := rel.snapshot(); target != nil && !keepTarget(target) {
			dropped = append(dropped, rel)
			continue
		}
		kept = append(kept, rel)
	}
	clear(relations[len(kept):])
	return kept, dropped
}

// removeRelationsTo drops every relation of owner that points to a node in
// targets, and reports whether any was dropped.
//
// Preconditions:
//   - The caller holds the write locks of owner and of every node in targets.
//
// Postconditions:
//   - The inbound counts of the dropped relations' targets are updated.
func removeRelationsTo[T any](owner *GraphNode[T], targets map[*GraphNode[T]]bool) bool {
	kept, dropped := filterRelations(owner.relations, func(target *GraphNode[T]) bool {
		return !targets[target]
	})
	owner.relations = kept
	for _, rel := range dropped {
		target, _ := rel.snapshot()
		target.dropInbound(owner)
	}
	return len(dropped) > 0
}

// upsertRelation sets the weight of the relation from owner to dst, appending
// a new relation when none exists.
//
// Preconditions:
//   - The caller holds the write locks of owner and dst.
//
// Postconditions:
//   - Exactly one relation of owner targets dst, with the given weight; it is
//     returned. A new relation is counted in dst's inbound relations.
func upsertRelation[T any](owner, dst *GraphNode[T], weight float64) *relation[T] {
	for _, existing := range owner.relations {
		if target, _ := existing.snapshot(); target == dst {
			existing.setWeight(weight)
			return existing
		}
	}
	rel := &relation[T]{node: dst, weight: weight}
	owner.relations = append(owner.relations, rel)
	dst.addInbound(owner)
	return rel
}

// addInbound counts one more relation from source to n.
//
// Preconditions:
//   - The caller holds n's write lock.
func (n *GraphNode[T]) addInbound(source *GraphNode[T]) {
	if n.inbound == nil {
		n.inbound = make(map[*GraphNode[T]]int)
	}
	n.inbound[source]++
}

// dropInbound counts one relation less from source to n.
//
// Preconditions:
//   - The caller holds n's write lock.
func (n *GraphNode[T]) dropInbound(source *GraphNode[T]) {
	if n.inbound[source] <= 1 {
		delete(n.inbound, source)
		return
	}
	n.inbound[source]--
}

// --- Node operations (internal: callers go through Graph and Tx) ---

// newNode creates a node with relations to the edge targets. Key uniqueness
// is the graph's concern (see [Tx.Add]).
//
// Postconditions:
//   - The node holds one relation per distinct target; a repeated target
//     keeps its last weight. Relations between two undirected nodes are
//     mirrored onto the target.
//
// Concurrency: acquires the targets' locks.
func newNode[T any](key string, metadata T, directed bool, edges []Edge[T]) *GraphNode[T] {
	node := &GraphNode[T]{key: key, metadata: metadata, directed: directed}
	node.addEdges(edges)
	return node
}

// update replaces the metadata and direction of n and, when replaceRelations
// is true, its outgoing relations; edges are then added under the new
// direction.
//
// Postconditions:
//   - With replaceRelations, every existing relation of n (and its undirected
//     mirror) is removed before edges are added.
//
// Errors:
//   - [*IntegrityError] if n is nil.
//
// Concurrency: acquires the locks of n, its relation targets and edge targets;
// the caller must hold none of them.
func (n *GraphNode[T]) update(metadata T, directed bool, edges []Edge[T], replaceRelations bool) (*GraphNode[T], error) {
	if n == nil {
		return nil, &IntegrityError{Message: "cannot update a nil graph node"}
	}

	if replaceRelations {
		n.removeRelation(n.targets()...)
	}

	n.mu.Lock()
	n.metadata = metadata
	n.directed = directed
	n.mu.Unlock()

	n.addEdges(edges)
	return n, nil
}

// destroy severs every relation from or to n.
//
// Postconditions:
//   - n has no relations, and undirected targets lose their mirror relation.
//   - No node keeps a relation to n.
//   - A nil receiver is a no-op.
//   - The cost is proportional to the relations of n, in both directions.
//
// Concurrency: acquires node locks; the caller must hold none.
func (n *GraphNode[T]) destroy() {
	if n == nil {
		return
	}
	n.removeRelation(n.targets()...)
	for _, source := range n.referrers() {
		source.removeRelation(n)
	}
}

// state returns a consistent snapshot of the key and metadata of n.
func (n *GraphNode[T]) state() (string, T) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.key, n.metadata
}

// targets returns the targets of n's outgoing relations, read under its lock.
func (n *GraphNode[T]) targets() []*GraphNode[T] {
	return readNode(n, func(n *GraphNode[T]) []*GraphNode[T] {
		return edgeTargets(collectEdges(n.relations))
	})
}

// referrers returns the nodes, other than n, holding a relation to n.
func (n *GraphNode[T]) referrers() []*GraphNode[T] {
	n.mu.RLock()
	defer n.mu.RUnlock()
	sources := make([]*GraphNode[T], 0, len(n.inbound))
	for source := range n.inbound {
		if source != n {
			sources = append(sources, source)
		}
	}
	return sources
}

// addEdges adds a relation from n to every edge target.
func (n *GraphNode[T]) addEdges(edges []Edge[T]) {
	for _, e := range edges {
		n.addRelation(e.Target, e.Weight)
	}
}

// addRelation creates or reweights the relation from n to target.
//
// Postconditions:
//   - n holds exactly one relation to target, with the given weight; it is
//     returned.
//   - When n and target are both undirected, target holds the mirror relation
//     with the same weight.
//   - A nil receiver or target yields nil and changes nothing.
//
// Concurrency: write-locks n and target; the caller must hold neither.
func (n *GraphNode[T]) addRelation(target *GraphNode[T], weight float64) *relation[T] {
	if n == nil || target == nil {
		return nil
	}

	unlock := lockNodes(n, target)
	defer unlock()

	rel := upsertRelation(n, target, weight)
	if !n.directed && !target.directed {
		upsertRelation(target, n, weight)
	}
	return rel
}

// removeRelation removes the relations from n to each of targets.
//
// Postconditions:
//   - n holds no relation to any target.
//   - When n is undirected, every undirected target loses its relation to n;
//     directed targets keep theirs.
//   - The boolean reports whether any relation was removed. A nil receiver or
//     no non-nil target yields false and changes nothing.
//
// Concurrency: write-locks n and every target; the caller must hold none.
func (n *GraphNode[T]) removeRelation(targets ...*GraphNode[T]) bool {
	if n == nil {
		return false
	}
	targetSet := make(map[*GraphNode[T]]bool, len(targets))
	for _, target := range targets {
		if target != nil {
			targetSet[target] = true
		}
	}
	if len(targetSet) == 0 {
		return false
	}

	unlock := lockNodes(slices.Concat(targets, []*GraphNode[T]{n})...)
	defer unlock()

	removed := removeRelationsTo(n, targetSet)
	if n.directed {
		return removed
	}

	receiver := map[*GraphNode[T]]bool{n: true}
	for target := range targetSet {
		if !target.directed && removeRelationsTo(target, receiver) {
			removed = true
		}
	}
	return removed
}

// --- Graph structure ---
//
// Preconditions shared by the helpers below: the caller holds g.mu, for
// writing when the helper changes g.

// lookup returns the node of g with key, or nil.
func (g *Graph[T]) lookup(key string) *GraphNode[T] {
	return g.index[key]
}

// isMember reports whether n is a node of g.
func (g *Graph[T]) isMember(n *GraphNode[T]) bool {
	return n != nil && g.index[n.Key()] == n
}

// all yields the nodes of g in insertion order, skipping removed slots.
func (g *Graph[T]) all() iter.Seq[*GraphNode[T]] {
	return func(yield func(*GraphNode[T]) bool) {
		for _, n := range g.nodes {
			if n != nil && !yield(n) {
				return
			}
		}
	}
}

// liveNodes returns the nodes of g in insertion order, skipping removed slots.
func (g *Graph[T]) liveNodes() []*GraphNode[T] {
	return slices.AppendSeq(make([]*GraphNode[T], 0, len(g.index)), g.all())
}

// appendNode adds n to g and returns a function that undoes it.
//
// Postconditions:
//   - The undo function is valid only while every later structural change
//     has been undone first.
func (g *Graph[T]) appendNode(n *GraphNode[T]) (undo func()) {
	key := n.Key()
	n.slot = len(g.nodes)
	g.nodes = append(g.nodes, n)
	g.index[key] = n
	return func() {
		g.nodes[n.slot] = nil
		g.nodes = g.nodes[:n.slot]
		delete(g.index, key)
	}
}

// unlinkNode removes n from g in O(1), leaving a hole in the node list, and
// returns a function that undoes it.
//
// Postconditions:
//   - The undo function is valid only while every later structural change
//     has been undone first.
func (g *Graph[T]) unlinkNode(n *GraphNode[T]) (undo func()) {
	key := n.Key()
	g.nodes[n.slot] = nil
	g.holes++
	delete(g.index, key)
	return func() {
		g.nodes[n.slot] = n
		g.holes--
		g.index[key] = n
	}
}

// compactIfSparse closes the holes left by removed nodes once they make up at
// least half of the node list, so removals cost amortized O(1).
func (g *Graph[T]) compactIfSparse() {
	if g.holes == 0 || 2*g.holes < len(g.nodes) {
		return
	}
	kept := g.nodes[:0]
	for _, n := range g.nodes {
		if n != nil {
			n.slot = len(kept)
			kept = append(kept, n)
		}
	}
	clear(g.nodes[len(kept):])
	g.nodes = kept
	g.holes = 0
}

// parseRelationMaps validates relation maps of the form
// {"Node": *GraphNode[T], "Weight": number} and converts them to edges.
//
// Errors:
//   - [*IntegrityError] if any map is nil, its Node is not a non-nil node of g,
//     or its Weight is invalid (see parseWeight).
func (g *Graph[T]) parseRelationMaps(relations []map[string]any) ([]Edge[T], error) {
	edges := make([]Edge[T], 0, len(relations))
	for _, relMap := range relations {
		e, err := g.parseRelationMap(relMap)
		if err != nil {
			return nil, err
		}
		edges = append(edges, e)
	}
	return edges, nil
}

// parseRelationMap validates one relation map.
func (g *Graph[T]) parseRelationMap(relMap map[string]any) (Edge[T], error) {
	if relMap == nil {
		return Edge[T]{}, &IntegrityError{Message: "relation map cannot be nil"}
	}

	target, ok := relMap["Node"].(*GraphNode[T])
	if !ok || target == nil {
		return Edge[T]{}, &IntegrityError{Message: "relation Node must be a non-nil graph node"}
	}
	if !g.isMember(target) {
		return Edge[T]{}, &IntegrityError{Message: "relation target does not belong to graph"}
	}

	weight, err := parseWeight(relMap["Weight"])
	if err != nil {
		return Edge[T]{}, err
	}
	return Edge[T]{Target: target, Weight: weight}, nil
}

// maxExactInt is 2^53, the largest integer magnitude a float64 holds exactly.
const maxExactInt = 1 << 53

func errWeightTooLarge() error {
	return &IntegrityError{Message: "relation Weight is too large to be represented exactly"}
}

// parseWeight converts a relation weight of any Go numeric type to float64.
//
// Errors:
//   - [*IntegrityError] if value is not a number, is NaN or infinite, or is
//     an integer whose magnitude exceeds 2^53 and so would lose precision.
func parseWeight(value any) (float64, error) {
	var weight float64
	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.Float32, reflect.Float64:
		weight = rv.Float()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v := rv.Int()
		if v < -maxExactInt || v > maxExactInt {
			return 0, errWeightTooLarge()
		}
		weight = float64(v)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		v := rv.Uint()
		if v > maxExactInt {
			return 0, errWeightTooLarge()
		}
		weight = float64(v)
	default:
		return 0, &IntegrityError{Message: "relation Weight must be a number"}
	}
	if math.IsNaN(weight) || math.IsInf(weight, 0) {
		return 0, &IntegrityError{Message: "relation Weight must be finite"}
	}
	return weight, nil
}

// --- Graph operations ---

// Add creates a node and appends it to g as a single-operation transaction.
//
// Preconditions:
//   - g is non-nil.
//   - key is not used by g.
//   - Every relation map is {"Node": node of g, "Weight": number} with a
//     finite weight (see parseWeight).
//
// Postconditions:
//   - The node is appended to g with the given relations; relations between
//     two undirected nodes are mirrored onto the target.
//   - With a journal, the operation is durable when Add returns.
//
// Errors:
//   - [*IntegrityError] if g is nil, key is taken, or a relation map is
//     invalid.
//   - A wrapped journal error if the commit could not be made durable.
//
// In every error case g is left unchanged.
//
// Concurrency: safe for concurrent use. Must not be called from inside a
// transaction on g; use [Tx.Add] there.
func (g *Graph[T]) Add(key string, metadata T, directed bool, relations ...map[string]any) (*GraphNode[T], error) {
	if g == nil {
		return nil, &IntegrityError{Message: "cannot add a node to a nil graph"}
	}

	return g.nodeTransaction(func(tx *Tx[T]) (*GraphNode[T], error) {
		return tx.Add(key, metadata, directed, relations...)
	})
}

// Update replaces the metadata, direction and outgoing relations of the node
// of g with key, as a single-operation transaction.
//
// Preconditions:
//   - g is non-nil and holds a node with key.
//   - Relation maps follow the format described in [Graph.Add].
//
// Postconditions:
//   - Every existing relation of the node (and its undirected mirror) is
//     removed, then the given relations are added under the new direction.
//     Calling Update with no relations therefore clears the node's relations.
//   - With a journal, the operation is durable when Update returns.
//
// Errors:
//   - [*IntegrityError] if g is nil or a relation map is invalid.
//   - [*NotFoundError] if no node has key.
//   - A wrapped journal error if the commit could not be made durable.
//
// In every error case the graph is left unchanged.
//
// Concurrency: safe for concurrent use. Must not be called from inside a
// transaction on g; use [Tx.Update] there.
func (g *Graph[T]) Update(key string, metadata T, directed bool, relations ...map[string]any) (*GraphNode[T], error) {
	if g == nil {
		return nil, &IntegrityError{Message: "cannot update a node in a nil graph"}
	}

	return g.nodeTransaction(func(tx *Tx[T]) (*GraphNode[T], error) {
		return tx.Update(key, metadata, directed, relations...)
	})
}

// nodeTransaction runs op as a single-operation transaction and returns the
// node it produced.
//
// Postconditions:
//   - On error the result is nil, even if op returned a node before the
//     commit failed and rolled it back.
func (g *Graph[T]) nodeTransaction(op func(tx *Tx[T]) (*GraphNode[T], error)) (*GraphNode[T], error) {
	var node *GraphNode[T]
	err := g.Transaction(func(tx *Tx[T]) (err error) {
		node, err = op(tx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return node, nil
}

// Remove deletes the node with key from g and destroys it, as a
// single-operation transaction.
//
// Postconditions:
//   - The node is removed from g.
//   - The node has no relations, and no node keeps a relation to it.
//   - The key is released and may be reused.
//   - With a journal, the operation is durable when Remove returns.
//
// Errors:
//   - [*NotFoundError] if g is nil or holds no node with key.
//   - A wrapped journal error if the commit could not be made durable; the
//     node is then restored.
//
// Concurrency: safe for concurrent use. Must not be called from inside a
// transaction on g; use [Tx.Remove] there.
func (g *Graph[T]) Remove(key string) error {
	if g == nil {
		return nodeNotFoundError(key)
	}
	return g.Transaction(func(tx *Tx[T]) error {
		return tx.Remove(key)
	})
}

// FindByKey returns the committed node of g with key, in O(1).
//
// Errors:
//   - [*NotFoundError] if g is nil or holds no node with key.
//
// Concurrency: safe for concurrent use; blocks while a transaction is open.
// Must not be called from inside a transaction on g; use [Tx.FindByKey] there.
func (g *Graph[T]) FindByKey(key string) (*GraphNode[T], error) {
	if g == nil {
		return nil, nodeNotFoundError(key)
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.findLocked(key)
}

// findLocked implements FindByKey for a caller holding g.mu.
func (g *Graph[T]) findLocked(key string) (*GraphNode[T], error) {
	if node := g.lookup(key); node != nil {
		return node, nil
	}
	return nil, nodeNotFoundError(key)
}

// FindByMetaData returns every committed node of g whose metadata, formatted
// with [fmt.Sprint], contains query, ignoring case.
//
// Postconditions:
//   - Matches follow insertion order; an empty query matches every node.
//
// Errors:
//   - [*NotFoundError] if g is nil or no node matches.
//
// Concurrency: safe for concurrent use; blocks while a transaction is open.
// Must not be called from inside a transaction on g; use [Tx.FindByMetaData]
// there.
func (g *Graph[T]) FindByMetaData(query string) ([]*GraphNode[T], error) {
	return allMatches(g.scan(matchMetadata[T](query)), query)
}

// --- Search helpers ---

// scan runs scanLocked under g's read lock.
//
// Postconditions:
//   - A nil graph or predicate yields nil.
func (g *Graph[T]) scan(predicate func(key string, metadata T) bool) []*GraphNode[T] {
	if g == nil || predicate == nil {
		return nil
	}

	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.scanLocked(predicate)
}

// scanLocked returns, in insertion order, the nodes of g whose key and
// metadata satisfy predicate. It visits each node once, in O(V).
//
// Preconditions:
//   - The caller holds g.mu (read or write) and predicate is non-nil.
func (g *Graph[T]) scanLocked(predicate func(key string, metadata T) bool) []*GraphNode[T] {
	var matches []*GraphNode[T]
	for node := range g.all() {
		key, metadata := node.state()
		if predicate(key, metadata) {
			matches = append(matches, node)
		}
	}
	return matches
}

// matchMetadata returns a predicate selecting nodes whose formatted metadata
// contains query, ignoring case.
func matchMetadata[T any](query string) func(string, T) bool {
	needle := strings.ToLower(query)
	return func(_ string, metadata T) bool {
		return strings.Contains(strings.ToLower(fmt.Sprint(metadata)), needle)
	}
}

// allMatches returns matches unchanged.
//
// Errors:
//   - [*NotFoundError] naming query if matches is empty.
func allMatches[T any](matches []*GraphNode[T], query string) ([]*GraphNode[T], error) {
	if len(matches) == 0 {
		return nil, &NotFoundError{Message: "graph nodes not found for metadata query: " + query}
	}
	return matches, nil
}

// --- Shortest paths ---

// Path is a route between two nodes of a graph.
type Path[T any] struct {
	// Nodes lists the nodes from source to target, both included.
	Nodes []*GraphNode[T]
	// Cost is the sum of the relation weights along the path.
	Cost float64
}

// ShortestPathOptions configures [Graph.ShortestPathWith]; see
// [sssp.Options]. The default Delta is the mean positive weight of the
// relations reachable from the source.
type ShortestPathOptions = sssp.Options

// ShortestPath returns the path of least total weight from source to target
// along outgoing relations, using Delta-Stepping with the default options
// (see [Graph.ShortestPathWith]).
func (g *Graph[T]) ShortestPath(source, target string) (Path[T], error) {
	return g.ShortestPathWith(source, target, ShortestPathOptions{})
}

// ShortestPathWith returns the path of least total weight from source to
// target along outgoing relations (an undirected relation can be followed
// both ways, since it is stored on both endpoints), computed with parallel
// Delta-Stepping (see package [sssp]).
//
// Specification:
//   - Under g's read lock, the part of g reachable from source is copied
//     into a compact adjacency view, in O(V + E) of that part. The search
//     then runs on the view without holding any lock, so it never blocks
//     writers for longer than the copy.
//   - The result describes the committed graph at the time of the copy.
//
// Errors:
//   - [*NotFoundError] if g is nil or source or target is not a node of g.
//   - [ErrInvalidOptions] for invalid options.
//   - [ErrNoPath] if target is unreachable from source.
//   - [ErrNegativeWeight] if the search meets a negative relation weight.
//
// Concurrency: safe for concurrent use; blocks while a transaction is open.
// Must not be called from inside a transaction on g; use
// [Tx.ShortestPathWith] there.
func (g *Graph[T]) ShortestPathWith(source, target string, opts ShortestPathOptions) (Path[T], error) {
	if g == nil {
		return Path[T]{}, nodeNotFoundError(source)
	}
	g.mu.RLock()
	view, err := g.pathViewLocked(source, target)
	g.mu.RUnlock()
	if err != nil {
		return Path[T]{}, err
	}
	return view.shortestPath(opts)
}

// pathView is the adjacency of the nodes reachable from a source, in
// compressed sparse row form, numbered in discovery order (the source is 0).
type pathView[T any] struct {
	nodes   []*GraphNode[T]
	offsets []int // edges of node v: targets[offsets[v]:offsets[v+1]]
	targets []int
	weights []float64
	target  *GraphNode[T]
	to      int // number of target, or -1 if unreachable
}

// pathViewLocked copies the part of g reachable from source by a
// breadth-first walk.
//
// Preconditions:
//   - The caller holds g.mu (read or write).
//
// Errors:
//   - [*NotFoundError] if source or target is not a node of g.
func (g *Graph[T]) pathViewLocked(source, target string) (*pathView[T], error) {
	from, err := g.findLocked(source)
	if err != nil {
		return nil, err
	}
	to, err := g.findLocked(target)
	if err != nil {
		return nil, err
	}

	view := &pathView[T]{nodes: []*GraphNode[T]{from}, offsets: []int{0}, target: to, to: -1}
	number := map[*GraphNode[T]]int{from: 0}
	for v := 0; v < len(view.nodes); v++ {
		for _, e := range view.nodes[v].Relations() {
			u, seen := number[e.Target]
			if !seen {
				u = len(view.nodes)
				number[e.Target] = u
				view.nodes = append(view.nodes, e.Target)
			}
			view.targets = append(view.targets, u)
			view.weights = append(view.weights, e.Weight)
		}
		view.offsets = append(view.offsets, len(view.targets))
	}
	if n, ok := number[to]; ok {
		view.to = n
	}
	return view, nil
}

func (v *pathView[T]) edges(n int) ([]int, []float64) {
	lo, hi := v.offsets[n], v.offsets[n+1]
	return v.targets[lo:hi], v.weights[lo:hi]
}

// shortestPath searches the view from its source to its target.
func (v *pathView[T]) shortestPath(opts ShortestPathOptions) (Path[T], error) {
	opts, err := opts.Normalize(sssp.MeanPositive(v.weights))
	if err != nil {
		return Path[T]{}, fmt.Errorf("%w: %w", ErrInvalidOptions, err)
	}
	to := v.to
	if to < 0 {
		return Path[T]{}, fmt.Errorf("%w: %q -> %q", ErrNoPath, v.nodes[0].Key(), v.target.Key())
	}

	result, err := sssp.Search(len(v.nodes), v.edges, 0, to, opts)
	if err != nil {
		if negative, ok := errors.AsType[*sssp.NegativeWeightError](err); ok {
			return Path[T]{}, fmt.Errorf("%w: %q -> %q", ErrNegativeWeight, v.nodes[negative.From].Key(), v.nodes[negative.To].Key())
		}
		return Path[T]{}, err
	}
	numbers := result.Path(to)
	nodes := make([]*GraphNode[T], len(numbers))
	for i, n := range numbers {
		nodes[i] = v.nodes[n]
	}
	return Path[T]{Nodes: nodes, Cost: result.Dist[to]}, nil
}

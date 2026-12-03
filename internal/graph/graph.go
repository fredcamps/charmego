// Package graph implements a generic, thread-safe, in-memory mixed graph whose
// vertices hold weighted relations that may be directed or undirected.
//
// Specification:
//   - Node keys are unique per metadata type T across every graph in the
//     process. A package-level registry enforces this.
//   - A relation between two undirected nodes is symmetric: creating, updating
//     or removing it affects both endpoints. When either endpoint is directed,
//     the relation exists only on the source node.
//   - Relation weights are finite float64 values (costs, distances,
//     similarities or probabilities); [DEFAULT_WEIGHT] is the zero weight.
//   - Locks are always acquired in the order Graph -> node registry ->
//     GraphNode -> Relation, and GraphNode locks are taken in address order,
//     so concurrent operations cannot deadlock.
//
// Transactions (see [Tx]) give graph mutations ACID guarantees:
//   - Atomicity: a transaction's operations are all kept on commit or all
//     undone on rollback, including relation mirrors and registry keys.
//   - Consistency: every operation validates its input before mutating, so a
//     failed operation leaves the graph untouched.
//   - Isolation: a transaction holds the graph's write lock until it ends, so
//     transactions are serializable and readers never see uncommitted state.
//   - Durability: with [WithJournal], a commit returns only after its
//     operations are durably appended to the journal; [Replay] rebuilds a
//     graph from it. Without a journal, commits are durable in memory only.
//
// [Graph.Add], [Graph.Update] and [Graph.Remove] each run as a single-operation
// transaction. The low-level [NewNode] and [GraphNode.Update], and direct
// writes to exported fields, bypass transactions and their guarantees.
package graph

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
)

// DEFAULT_WEIGHT is the weight of a relation that carries no explicit cost.
const DEFAULT_WEIGHT = 0

// ErrIntegrity is the sentinel that every [IntegrityError] matches through
// [errors.Is].
var ErrIntegrity = errors.New("graph integrity violation")

// NodeRegistry tracks every live [GraphNode], grouped by metadata type and
// indexed by key, to enforce key uniqueness across graphs.
//
// Concurrency: the embedded mutex guards nodes; it must be acquired after any
// Graph lock and before any GraphNode lock.
type NodeRegistry struct {
	sync.Mutex
	nodes map[reflect.Type]map[string]any
}

var nodeRegistry = NodeRegistry{nodes: make(map[reflect.Type]map[string]any)}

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
	if n == nil || n.Message == "" {
		return "Graph node not found"
	}
	return n.Message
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
	if e == nil || e.Message == "" {
		return ErrIntegrity.Error()
	}
	return e.Message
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

// --- Relation ---

// Relation is a weighted edge pointing to a target [GraphNode].
//
// Concurrency: Node and Weight are guarded by an internal lock; read them via
// the graph's operations rather than directly while the graph is shared.
type Relation[T any] struct {
	mu     sync.RWMutex
	Node   *GraphNode[T]
	Weight float64
}

// snapshot returns the target and weight of r read under its lock.
//
// Postconditions:
//   - A nil receiver yields (nil, 0).
func (r *Relation[T]) snapshot() (*GraphNode[T], float64) {
	if r == nil {
		return nil, 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.Node, r.Weight
}

// setWeight replaces the weight of r under its lock.
func (r *Relation[T]) setWeight(weight float64) {
	r.mu.Lock()
	r.Weight = weight
	r.mu.Unlock()
}

// toMap returns r in the map form accepted by [Graph.Add] and [Graph.Update].
//
// Postconditions:
//   - A nil receiver yields nil.
//   - Otherwise the map holds "Node" (*GraphNode[T]) and "Weight" (float64).
func (r *Relation[T]) toMap() map[string]any {
	if r == nil {
		return nil
	}
	node, weight := r.snapshot()
	return map[string]any{"Node": node, "Weight": weight}
}

// edge is an immutable copy of a relation's target and weight. Edges are taken
// before any node lock is held, so no Relation lock is held while nodes mutate.
type edge[T any] struct {
	target *GraphNode[T]
	weight float64
}

// collectEdges snapshots relations into edges.
//
// Postconditions:
//   - Nil relations and relations without a target are skipped.
//   - Order is preserved.
func collectEdges[T any](relations []*Relation[T]) []edge[T] {
	edges := make([]edge[T], 0, len(relations))
	for _, rel := range relations {
		if target, weight := rel.snapshot(); target != nil {
			edges = append(edges, edge[T]{target: target, weight: weight})
		}
	}
	return edges
}

// --- Types ---

// GraphNode is a vertex of a mixed graph. A directed node only ever holds
// outgoing relations; an undirected node mirrors its relations onto other
// undirected nodes.
//
// Concurrency: all fields are guarded by an internal lock; mutate a node only
// through [Graph] or [GraphNode] methods.
type GraphNode[T any] struct {
	Directed  bool
	Key       string
	metadata  T
	Relations []*Relation[T]
	mu        sync.RWMutex
}

// Graph is a thread-safe collection of [GraphNode] vertices.
//
// Concurrency: all methods are safe for concurrent use. Mutations are
// serialized through transactions (see [Tx]).
type Graph[T any] struct {
	mu      sync.RWMutex
	journal Journal[T]
	Nodes   []*GraphNode[T]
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
	g := &Graph[T]{}
	for _, opt := range opts {
		opt(g)
	}
	return g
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

// relationTargets returns the distinct non-nil targets of relations.
func relationTargets[T any](relations []*Relation[T]) []*GraphNode[T] {
	targets := make([]*GraphNode[T], 0, len(relations))
	for _, rel := range relations {
		target, _ := rel.snapshot()
		targets = append(targets, target)
	}
	return uniqueNodes(targets)
}

// filterRelations compacts relations in place, dropping every relation whose
// target fails keepTarget.
//
// Postconditions:
//   - Relations without a target are always kept.
//   - The vacated tail of the backing array is cleared for garbage collection.
//   - The boolean reports whether any relation was dropped.
func filterRelations[T any](relations []*Relation[T], keepTarget func(*GraphNode[T]) bool) ([]*Relation[T], bool) {
	kept := relations[:0]
	removed := false
	for _, rel := range relations {
		if target, _ := rel.snapshot(); target != nil && !keepTarget(target) {
			removed = true
			continue
		}
		kept = append(kept, rel)
	}
	clear(relations[len(kept):])
	return kept, removed
}

// removeRelationsTo drops from *relations every relation whose target key is
// in keys and reports whether any was dropped.
//
// Preconditions:
//   - The caller holds the write lock of the node owning relations.
func removeRelationsTo[T any](relations *[]*Relation[T], keys map[string]bool) bool {
	kept, removed := filterRelations(*relations, func(target *GraphNode[T]) bool {
		return !keys[target.Key]
	})
	*relations = kept
	return removed
}

// upsertRelation sets the weight of the relation in *relations whose target
// has dst's key, or appends a new relation to dst when none exists.
//
// Preconditions:
//   - The caller holds the write locks of the node owning relations and of dst.
//
// Postconditions:
//   - Exactly one relation in *relations targets dst's key, with the given
//     weight; it is returned.
func upsertRelation[T any](relations *[]*Relation[T], dst *GraphNode[T], weight float64) *Relation[T] {
	for _, existing := range *relations {
		if target, _ := existing.snapshot(); target != nil && target.Key == dst.Key {
			existing.setWeight(weight)
			return existing
		}
	}
	rel := &Relation[T]{Node: dst, Weight: weight}
	*relations = append(*relations, rel)
	return rel
}

// --- Registry helpers ---
//
// Preconditions shared by every registry helper: the caller holds
// nodeRegistry's lock.

// registryBucket returns the key index for metadata type T.
//
// Postconditions:
//   - When the bucket does not exist, it is created if create is true and nil
//     is returned otherwise.
func registryBucket[T any](create bool) map[string]any {
	typeOfT := reflect.TypeFor[T]()
	bucket := nodeRegistry.nodes[typeOfT]
	if bucket == nil && create {
		bucket = make(map[string]any)
		nodeRegistry.nodes[typeOfT] = bucket
	}
	return bucket
}

// unregisterKey deletes key from T's bucket, whoever owns it.
//
// Postconditions:
//   - An emptied bucket is deleted; a missing bucket or key is a no-op.
func unregisterKey[T any](key string) {
	typeOfT := reflect.TypeFor[T]()
	if bucket := nodeRegistry.nodes[typeOfT]; bucket != nil {
		delete(bucket, key)
		if len(bucket) == 0 {
			delete(nodeRegistry.nodes, typeOfT)
		}
	}
}

// ensureKeyAvailable checks that key is free for owner.
//
// Errors:
//   - [*IntegrityError] if key is registered to a node other than owner.
func ensureKeyAvailable[T any](key string, owner *GraphNode[T]) error {
	if current, taken := registryBucket[T](false)[key]; taken && current != owner {
		return duplicateKeyError(key)
	}
	return nil
}

// registerNode records n as the owner of key.
func registerNode[T any](key string, n *GraphNode[T]) {
	registryBucket[T](true)[key] = n
}

// releaseKey unregisters key only if it is owned by owner, so a node never
// releases a key that belongs to another node.
func releaseKey[T any](key string, owner *GraphNode[T]) {
	if current, ok := registryBucket[T](false)[key]; ok && current == owner {
		unregisterKey[T](key)
	}
}

// registeredNodes returns every node registered for metadata type T.
func registeredNodes[T any]() []*GraphNode[T] {
	bucket := registryBucket[T](false)
	nodes := make([]*GraphNode[T], 0, len(bucket))
	for _, value := range bucket {
		if node, ok := value.(*GraphNode[T]); ok && node != nil {
			nodes = append(nodes, node)
		}
	}
	return nodes
}

// --- GraphNode operations ---

// NewNode creates a node and registers its key.
//
// Preconditions:
//   - key is not registered for metadata type T.
//
// Postconditions:
//   - The node holds key, metadata and directed, plus one relation per distinct
//     target in relations; a repeated target keeps its last weight.
//   - Relations between two undirected nodes are mirrored onto the target.
//   - Nil relations and relations without a target are ignored.
//
// Errors:
//   - [*IntegrityError] if key is already registered; nothing is changed.
//
// Concurrency: safe for concurrent use.
func NewNode[T any](key string, metadata T, directed bool, relations ...*Relation[T]) (*GraphNode[T], error) {
	return newNode(key, metadata, directed, collectEdges(relations))
}

// newNode implements [NewNode] for pre-validated edges.
func newNode[T any](key string, metadata T, directed bool, edges []edge[T]) (*GraphNode[T], error) {
	node := &GraphNode[T]{Key: key, metadata: metadata, Directed: directed}

	nodeRegistry.Lock()
	defer nodeRegistry.Unlock()

	if err := ensureKeyAvailable(key, node); err != nil {
		return nil, err
	}
	node.addEdges(edges)
	registerNode(key, node)
	return node, nil
}

// Update replaces the key, metadata and direction of n and, when relations are
// given, its outgoing relations.
//
// Preconditions:
//   - n is non-nil.
//   - key is free or already owned by n.
//
// Postconditions:
//   - With no relations, existing relations are kept unchanged.
//   - With relations, every existing relation of n (and its undirected mirror)
//     is removed first, then the new relations are added under the new
//     direction. Passing only empty relations clears n.
//   - When key changes, the old key is released and may be reused.
//
// Errors:
//   - [*IntegrityError] if n is nil or key belongs to another node; n is left
//     unchanged.
//
// Concurrency: safe for concurrent use.
func (n *GraphNode[T]) Update(key string, metadata T, directed bool, relations ...*Relation[T]) (*GraphNode[T], error) {
	if n == nil {
		return nil, &IntegrityError{Message: "cannot update a nil graph node"}
	}
	return n.update(key, metadata, directed, collectEdges(relations), len(relations) > 0)
}

// update implements [GraphNode.Update]. When replaceRelations is false, edges
// are added on top of the existing relations.
//
// Preconditions:
//   - n is non-nil and the caller holds neither the registry nor any node lock.
func (n *GraphNode[T]) update(key string, metadata T, directed bool, edges []edge[T], replaceRelations bool) (*GraphNode[T], error) {
	nodeRegistry.Lock()
	defer nodeRegistry.Unlock()

	if err := ensureKeyAvailable(key, n); err != nil {
		return nil, err
	}

	oldKey, _, oldRelations := n.state()
	if replaceRelations {
		n.removeRelation(relationTargets(oldRelations)...)
	}

	n.mu.Lock()
	n.Key = key
	n.metadata = metadata
	n.Directed = directed
	n.mu.Unlock()

	n.addEdges(edges)

	if oldKey != key {
		releaseKey(oldKey, n)
	}
	registerNode(key, n)
	return n, nil
}

// destroy unregisters n and severs every relation from or to it.
//
// Postconditions:
//   - n has no relations to its former targets, and undirected targets lose
//     their mirror relation to n.
//   - No node registered for T keeps a relation to n.
//   - n's key is released if n owns it.
//   - A nil receiver is a no-op.
//
// Concurrency: acquires the registry lock; the caller must hold neither it nor
// any node lock.
func (n *GraphNode[T]) destroy() {
	if n == nil {
		return
	}

	nodeRegistry.Lock()
	defer nodeRegistry.Unlock()

	key, _, outgoing := n.state()
	n.removeRelation(relationTargets(outgoing)...)
	for _, other := range registeredNodes[T]() {
		if other != n {
			other.removeRelation(n)
		}
	}
	releaseKey(key, n)
}

// state returns a consistent snapshot of the key, metadata and relations of n.
//
// Postconditions:
//   - The returned relations slice is a copy and may be used without locks.
func (n *GraphNode[T]) state() (string, T, []*Relation[T]) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.Key, n.metadata, slices.Clone(n.Relations)
}

// key returns the key of n read under its lock.
func (n *GraphNode[T]) key() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.Key
}

// addEdges adds a relation from n to every edge target.
func (n *GraphNode[T]) addEdges(edges []edge[T]) {
	for _, e := range edges {
		n.addRelation(e.target, e.weight)
	}
}

// addRelation creates or reweights the relation from n to target.
//
// Postconditions:
//   - n holds exactly one relation to target's key, with the given weight; it
//     is returned.
//   - When n and target are both undirected, target holds the mirror relation
//     with the same weight.
//   - A nil receiver or target yields nil and changes nothing.
//
// Concurrency: write-locks n and target; the caller must hold neither.
func (n *GraphNode[T]) addRelation(target *GraphNode[T], weight float64) *Relation[T] {
	if n == nil || target == nil {
		return nil
	}

	unlock := lockNodes(n, target)
	defer unlock()

	rel := upsertRelation(&n.Relations, target, weight)
	if !n.Directed && !target.Directed {
		upsertRelation(&target.Relations, n, weight)
	}
	return rel
}

// removeRelation removes the relations from n to each of targets.
//
// Postconditions:
//   - n holds no relation to any target key.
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
	unique := uniqueNodes(targets)
	if len(unique) == 0 {
		return false
	}

	unlock := lockNodes(append(unique, n)...)
	defer unlock()

	targetKeys := make(map[string]bool, len(unique))
	for _, target := range unique {
		targetKeys[target.Key] = true
	}

	removed := removeRelationsTo(&n.Relations, targetKeys)
	if n.Directed {
		return removed
	}

	receiverKey := map[string]bool{n.Key: true}
	for _, target := range unique {
		if !target.Directed && removeRelationsTo(&target.Relations, receiverKey) {
			removed = true
		}
	}
	return removed
}

// --- Graph helpers ---
//
// Preconditions shared by the helpers below: the caller holds g.mu.

// members returns the set of non-nil nodes of g.
func (g *Graph[T]) members() map[*GraphNode[T]]bool {
	set := make(map[*GraphNode[T]]bool, len(g.Nodes))
	for _, node := range g.Nodes {
		if node != nil {
			set[node] = true
		}
	}
	return set
}

// findNodeByKey returns the node of g with key and its index in g.Nodes.
//
// Postconditions:
//   - Yields (nil, -1) when no node has key.
func (g *Graph[T]) findNodeByKey(key string) (*GraphNode[T], int) {
	for i, node := range g.Nodes {
		if node != nil && node.key() == key {
			return node, i
		}
	}
	return nil, -1
}

// parseRelationMaps validates relation maps of the form
// {"Node": *GraphNode[T], "Weight": number} and converts them to edges.
//
// Errors:
//   - [*IntegrityError] if any map is nil, its Node is not a non-nil node of g,
//     or its Weight is invalid (see parseWeight).
func (g *Graph[T]) parseRelationMaps(relations []map[string]any) ([]edge[T], error) {
	members := g.members()
	edges := make([]edge[T], 0, len(relations))
	for _, relMap := range relations {
		e, err := parseRelationMap(relMap, members)
		if err != nil {
			return nil, err
		}
		edges = append(edges, e)
	}
	return edges, nil
}

// parseRelationMap validates one relation map against members.
func parseRelationMap[T any](relMap map[string]any, members map[*GraphNode[T]]bool) (edge[T], error) {
	if relMap == nil {
		return edge[T]{}, &IntegrityError{Message: "relation map cannot be nil"}
	}

	target, ok := relMap["Node"].(*GraphNode[T])
	if !ok || target == nil {
		return edge[T]{}, &IntegrityError{Message: "relation Node must be a non-nil graph node"}
	}
	if !members[target] {
		return edge[T]{}, &IntegrityError{Message: "relation target does not belong to graph"}
	}

	weight, err := parseWeight(relMap["Weight"])
	if err != nil {
		return edge[T]{}, err
	}
	return edge[T]{target: target, weight: weight}, nil
}

// maxExactInt is 2^53, the largest integer magnitude a float64 holds exactly.
const maxExactInt = 1 << 53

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
		if v := rv.Int(); v < -maxExactInt || v > maxExactInt {
			return 0, &IntegrityError{Message: "relation Weight is too large to be represented exactly"}
		}
		weight = float64(rv.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if rv.Uint() > maxExactInt {
			return 0, &IntegrityError{Message: "relation Weight is too large to be represented exactly"}
		}
		weight = float64(rv.Uint())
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
//   - key is not used by g nor registered for metadata type T.
//   - Every relation map is {"Node": node of g, "Weight": number} with a
//     finite weight (see parseWeight).
//
// Postconditions:
//   - The node is appended to g.Nodes with the given relations; relations
//     between two undirected nodes are mirrored onto the target.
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

	var node *GraphNode[T]
	err := g.Transaction(func(tx *Tx[T]) (err error) {
		node, err = tx.Add(key, metadata, directed, relations...)
		return err
	})
	if err != nil {
		return nil, err
	}
	return node, nil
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

	var node *GraphNode[T]
	err := g.Transaction(func(tx *Tx[T]) (err error) {
		node, err = tx.Update(key, metadata, directed, relations...)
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
//   - The node is removed from g.Nodes.
//   - The node has no relations, and no registered node keeps a relation to
//     it (see destroy).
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

// FindByKey returns the committed node of g with key.
//
// Errors:
//   - [*NotFoundError] if g is nil or holds no node with key.
//
// Concurrency: safe for concurrent use; blocks while a transaction is open.
// Must not be called from inside a transaction on g; use [Tx.FindByKey] there.
func (g *Graph[T]) FindByKey(key string) (*GraphNode[T], error) {
	return firstMatch(g.bfsFind(matchKey[T](key)), key)
}

// FindByMetaData returns every committed node of g whose metadata, formatted
// with [fmt.Sprint], contains query, ignoring case.
//
// Postconditions:
//   - Matches follow g.Nodes order; an empty query matches every node.
//
// Errors:
//   - [*NotFoundError] if g is nil or no node matches.
//
// Concurrency: safe for concurrent use; blocks while a transaction is open.
// Must not be called from inside a transaction on g; use [Tx.FindByMetaData]
// there.
func (g *Graph[T]) FindByMetaData(query string) ([]*GraphNode[T], error) {
	return allMatches(g.bfsFind(matchMetadata[T](query)), query)
}

// --- Search helpers ---

// bfsFind runs bfsFindLocked under g's read lock.
//
// Postconditions:
//   - A nil graph or predicate yields nil.
func (g *Graph[T]) bfsFind(predicate func(key string, metadata T) bool) []*GraphNode[T] {
	if g == nil || predicate == nil {
		return nil
	}

	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.bfsFindLocked(predicate)
}

// bfsFindLocked traverses g breadth-first in O(V + E) and returns the nodes
// whose key and metadata satisfy predicate.
//
// Preconditions:
//   - The caller holds g.mu (read or write) and predicate is non-nil.
//
// Postconditions:
//   - Each node of g is visited once; relations to nodes outside g are not
//     followed.
//   - Matches are returned in visit order, which starts with g.Nodes order.
func (g *Graph[T]) bfsFindLocked(predicate func(key string, metadata T) bool) []*GraphNode[T] {
	members := g.members()
	visited := make(map[*GraphNode[T]]bool, len(members))
	queue := make([]*GraphNode[T], 0, len(members))
	enqueue := func(node *GraphNode[T]) {
		if members[node] && !visited[node] {
			visited[node] = true
			queue = append(queue, node)
		}
	}

	for _, node := range g.Nodes {
		enqueue(node)
	}

	var matches []*GraphNode[T]
	for head := 0; head < len(queue); head++ {
		key, metadata, relations := queue[head].state()
		if predicate(key, metadata) {
			matches = append(matches, queue[head])
		}
		for _, target := range relationTargets(relations) {
			enqueue(target)
		}
	}
	return matches
}

// matchKey returns a predicate selecting the node with key.
func matchKey[T any](key string) func(string, T) bool {
	return func(nodeKey string, _ T) bool { return nodeKey == key }
}

// matchMetadata returns a predicate selecting nodes whose formatted metadata
// contains query, ignoring case.
func matchMetadata[T any](query string) func(string, T) bool {
	needle := strings.ToLower(query)
	return func(_ string, metadata T) bool {
		return strings.Contains(strings.ToLower(fmt.Sprint(metadata)), needle)
	}
}

// firstMatch returns the first of matches.
//
// Errors:
//   - [*NotFoundError] naming key if matches is empty.
func firstMatch[T any](matches []*GraphNode[T], key string) (*GraphNode[T], error) {
	if len(matches) == 0 {
		return nil, nodeNotFoundError(key)
	}
	return matches[0], nil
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

package graph

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
)

// ErrTxDone is returned by every [Tx] method called after the transaction was
// committed or rolled back.
var ErrTxDone = errors.New("graph transaction has already been committed or rolled back")

// Tx is an ACID transaction over a [Graph].
//
// Specification:
//   - Atomicity: Commit keeps every successful operation; Rollback, or a
//     failed journal append during Commit, restores the graph, every touched
//     node, relation and registry key to their state before the transaction.
//   - Consistency: each operation validates its input before mutating. A
//     failed operation changes nothing and the transaction stays usable.
//   - Isolation: the transaction holds the graph's write lock from Begin until
//     Commit or Rollback, so transactions on a graph are serializable and
//     other readers only ever observe committed state.
//   - Durability: when the graph has a journal, Commit returns only after the
//     transaction's operations are appended to it.
//
// Concurrency: a Tx may be shared between goroutines; its methods are
// serialized. Every Tx must end with exactly one Commit or Rollback, or the
// graph stays locked. Inside a transaction, use the Tx methods only: calling
// [Graph] methods on the same graph deadlocks.
type Tx[T any] struct {
	mu      sync.Mutex
	graph   *Graph[T]
	journal Journal[T]
	undo    undoLog[T]
	ops     []Op[T]
	done    bool
}

// Begin starts a transaction on g, waiting for any open transaction or reader
// to finish first.
//
// Postconditions:
//   - The caller owns g's write lock until it calls Commit or Rollback.
//
// Errors:
//   - [*IntegrityError] if g is nil.
func (g *Graph[T]) Begin() (*Tx[T], error) {
	if g == nil {
		return nil, &IntegrityError{Message: "cannot begin a transaction on a nil graph"}
	}
	return g.begin(g.journal), nil
}

// begin starts a transaction that commits to journal (nil for none).
func (g *Graph[T]) begin(journal Journal[T]) *Tx[T] {
	g.mu.Lock()
	return &Tx[T]{graph: g, journal: journal, undo: newUndoLog[T]()}
}

// Transaction runs fn inside a transaction on g.
//
// Preconditions:
//   - fn must not call Commit or Rollback itself.
//
// Postconditions:
//   - If fn returns nil, the transaction is committed and the result of
//     Commit is returned.
//   - If fn returns an error or panics, the transaction is rolled back; the
//     error is returned or the panic re-raised.
//
// Errors:
//   - [*IntegrityError] if g is nil.
func (g *Graph[T]) Transaction(fn func(tx *Tx[T]) error) error {
	if g == nil {
		return &IntegrityError{Message: "cannot begin a transaction on a nil graph"}
	}
	return g.run(g.journal, fn)
}

// run implements [Graph.Transaction] with an explicit journal.
func (g *Graph[T]) run(journal Journal[T], fn func(tx *Tx[T]) error) error {
	tx := g.begin(journal)
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := fn(tx); err != nil {
		return err
	}
	committed = true
	return tx.Commit()
}

// Commit ends the transaction and keeps its changes.
//
// Postconditions:
//   - With a journal, the transaction's operations are durably appended
//     before Commit returns. A transaction without successful operations
//     appends nothing.
//   - The graph lock is released.
//
// Errors:
//   - [ErrTxDone] if the transaction has already ended.
//   - A wrapped journal error if the append fails; the transaction is then
//     rolled back.
func (tx *Tx[T]) Commit() error {
	if err := tx.acquire(); err != nil {
		return err
	}
	defer tx.finish()

	if tx.journal != nil && len(tx.ops) > 0 {
		if err := tx.journal.Append(tx.ops); err != nil {
			tx.undo.restore(tx.graph)
			return fmt.Errorf("graph: commit rolled back, journal append failed: %w", err)
		}
	}
	return nil
}

// Rollback ends the transaction and undoes all of its changes.
//
// Postconditions:
//   - The graph, every node and relation the transaction touched, and the
//     registry keys it used are restored to their state at Begin.
//   - The graph lock is released.
//
// Errors:
//   - [ErrTxDone] if the transaction has already ended.
func (tx *Tx[T]) Rollback() error {
	if err := tx.acquire(); err != nil {
		return err
	}
	defer tx.finish()

	tx.undo.restore(tx.graph)
	return nil
}

// Add creates a node inside the transaction. It has the semantics of
// [Graph.Add], except that the change is only kept if the transaction commits.
//
// Errors:
//   - [ErrTxDone] if the transaction has ended.
//   - [*IntegrityError] as for [Graph.Add].
func (tx *Tx[T]) Add(key string, metadata T, directed bool, relations ...map[string]any) (*GraphNode[T], error) {
	if err := tx.acquire(); err != nil {
		return nil, err
	}
	defer tx.mu.Unlock()

	g := tx.graph
	if existing, _ := g.findNodeByKey(key); existing != nil {
		return nil, duplicateKeyError(key)
	}
	edges, err := g.parseRelationMaps(relations)
	if err != nil {
		return nil, err
	}

	tx.undo.saveGraphNodes(g)
	tx.undo.saveKey(key)
	tx.undo.saveNodes(edgeTargets(edges)...)

	node, err := newNode(key, metadata, directed, edges)
	if err != nil {
		return nil, err
	}
	g.Nodes = append(g.Nodes, node)
	tx.record(OpAdd, key, metadata, directed, edges)
	return node, nil
}

// Update replaces a node's metadata, direction and relations inside the
// transaction. It has the semantics of [Graph.Update], except that the change
// is only kept if the transaction commits.
//
// Errors:
//   - [ErrTxDone] if the transaction has ended.
//   - [*IntegrityError] or [*NotFoundError] as for [Graph.Update].
func (tx *Tx[T]) Update(key string, metadata T, directed bool, relations ...map[string]any) (*GraphNode[T], error) {
	if err := tx.acquire(); err != nil {
		return nil, err
	}
	defer tx.mu.Unlock()

	g := tx.graph
	node, _ := g.findNodeByKey(key)
	if node == nil {
		return nil, nodeNotFoundError(key)
	}
	edges, err := g.parseRelationMaps(relations)
	if err != nil {
		return nil, err
	}

	_, _, current := node.state()
	tx.undo.saveKey(key)
	tx.undo.saveNodes(node)
	tx.undo.saveNodes(relationTargets(current)...)
	tx.undo.saveNodes(edgeTargets(edges)...)

	updated, err := node.update(key, metadata, directed, edges, true)
	if err != nil {
		return nil, err
	}
	tx.record(OpUpdate, key, metadata, directed, edges)
	return updated, nil
}

// Remove deletes a node inside the transaction. It has the semantics of
// [Graph.Remove], except that the change is only kept if the transaction
// commits.
//
// Errors:
//   - [ErrTxDone] if the transaction has ended.
//   - [*NotFoundError] if the graph holds no node with key.
func (tx *Tx[T]) Remove(key string) error {
	if err := tx.acquire(); err != nil {
		return err
	}
	defer tx.mu.Unlock()

	g := tx.graph
	node, index := g.findNodeByKey(key)
	if node == nil {
		return nodeNotFoundError(key)
	}

	_, _, outgoing := node.state()
	tx.undo.saveGraphNodes(g)
	tx.undo.saveKey(key)
	tx.undo.saveNodes(node)
	tx.undo.saveNodes(relationTargets(outgoing)...)
	tx.undo.saveNodes(nodesReferencing(node)...)

	node.destroy()
	g.Nodes = slices.Delete(g.Nodes, index, index+1)
	var zero T
	tx.record(OpRemove, key, zero, false, nil)
	return nil
}

// FindByKey returns the node with key as seen by the transaction, including
// its own uncommitted changes.
//
// Errors:
//   - [ErrTxDone] if the transaction has ended.
//   - [*NotFoundError] if no node has key.
func (tx *Tx[T]) FindByKey(key string) (*GraphNode[T], error) {
	if err := tx.acquire(); err != nil {
		return nil, err
	}
	defer tx.mu.Unlock()
	return firstMatch(tx.graph.bfsFindLocked(matchKey[T](key)), key)
}

// FindByMetaData returns the nodes matching query as seen by the transaction,
// including its own uncommitted changes. Matching follows
// [Graph.FindByMetaData].
//
// Errors:
//   - [ErrTxDone] if the transaction has ended.
//   - [*NotFoundError] if no node matches.
func (tx *Tx[T]) FindByMetaData(query string) ([]*GraphNode[T], error) {
	if err := tx.acquire(); err != nil {
		return nil, err
	}
	defer tx.mu.Unlock()
	return allMatches(tx.graph.bfsFindLocked(matchMetadata[T](query)), query)
}

// acquire locks tx for one method call.
//
// Postconditions:
//   - On success the caller holds tx.mu and must release it.
//
// Errors:
//   - [ErrTxDone] if tx is nil or has ended; tx.mu is then not held.
func (tx *Tx[T]) acquire() error {
	if tx == nil {
		return ErrTxDone
	}
	tx.mu.Lock()
	if tx.done {
		tx.mu.Unlock()
		return ErrTxDone
	}
	return nil
}

// finish marks tx as ended and releases the graph lock and tx.mu.
//
// Preconditions:
//   - The caller holds tx.mu and tx has not ended.
func (tx *Tx[T]) finish() {
	tx.done = true
	tx.graph.mu.Unlock()
	tx.mu.Unlock()
}

// record appends a successful operation to the journal record of tx.
// Operations are only recorded when tx commits to a journal.
func (tx *Tx[T]) record(kind OpKind, key string, metadata T, directed bool, edges []edge[T]) {
	if tx.journal == nil {
		return
	}
	var specs []EdgeSpec
	for _, e := range edges {
		specs = append(specs, EdgeSpec{Key: e.target.key(), Weight: e.weight})
	}
	tx.ops = append(tx.ops, Op[T]{Kind: kind, Key: key, Metadata: metadata, Directed: directed, Relations: specs})
}

// apply replays one journaled operation inside tx.
//
// Errors:
//   - [*IntegrityError] for an unknown operation kind.
//   - [*NotFoundError] if a relation names a key missing from the graph.
//   - Any error of the replayed operation.
func (tx *Tx[T]) apply(op Op[T]) error {
	switch op.Kind {
	case OpAdd, OpUpdate:
		relations, err := tx.relationMaps(op.Relations)
		if err != nil {
			return err
		}
		if op.Kind == OpAdd {
			_, err = tx.Add(op.Key, op.Metadata, op.Directed, relations...)
		} else {
			_, err = tx.Update(op.Key, op.Metadata, op.Directed, relations...)
		}
		return err
	case OpRemove:
		return tx.Remove(op.Key)
	default:
		return &IntegrityError{Message: "unknown journal operation: " + string(op.Kind)}
	}
}

// relationMaps resolves journaled relation specs to relation maps of the
// transaction's graph.
//
// Errors:
//   - [*NotFoundError] if a spec names a key missing from the graph.
func (tx *Tx[T]) relationMaps(specs []EdgeSpec) ([]map[string]any, error) {
	relations := make([]map[string]any, 0, len(specs))
	for _, spec := range specs {
		node, _ := tx.graph.findNodeByKey(spec.Key)
		if node == nil {
			return nil, nodeNotFoundError(spec.Key)
		}
		relations = append(relations, map[string]any{"Node": node, "Weight": spec.Weight})
	}
	return relations, nil
}

// edgeTargets returns the targets of edges.
func edgeTargets[T any](edges []edge[T]) []*GraphNode[T] {
	targets := make([]*GraphNode[T], len(edges))
	for i, e := range edges {
		targets[i] = e.target
	}
	return targets
}

// nodesReferencing returns every registered node, other than n, that holds a
// relation to n's key.
//
// Concurrency: acquires the registry lock; the caller must hold neither it
// nor any node lock.
func nodesReferencing[T any](n *GraphNode[T]) []*GraphNode[T] {
	key := n.key()

	nodeRegistry.Lock()
	defer nodeRegistry.Unlock()

	var referencing []*GraphNode[T]
	for _, other := range registeredNodes[T]() {
		if other == n {
			continue
		}
		_, _, relations := other.state()
		for _, rel := range relations {
			if target, _ := rel.snapshot(); target != nil && target.Key == key {
				referencing = append(referencing, other)
				break
			}
		}
	}
	return referencing
}

// --- Undo log ---

// undoLog records, the first time each is touched by a transaction, the state
// of graph nodes, registry keys and the graph's node list, so a rollback can
// restore them exactly.
type undoLog[T any] struct {
	nodes      map[*GraphNode[T]]nodeSnapshot[T]
	keys       map[string]keySnapshot
	graphNodes []*GraphNode[T]
	savedGraph bool
}

// nodeSnapshot is the full state of a node, including the identity and
// contents of each relation it holds.
type nodeSnapshot[T any] struct {
	key       string
	metadata  T
	directed  bool
	relations []relationSnapshot[T]
}

type relationSnapshot[T any] struct {
	rel    *Relation[T]
	target *GraphNode[T]
	weight float64
}

// keySnapshot is the registry entry of a key: its owner, if registered.
type keySnapshot struct {
	owner      any
	registered bool
}

func newUndoLog[T any]() undoLog[T] {
	return undoLog[T]{
		nodes: make(map[*GraphNode[T]]nodeSnapshot[T]),
		keys:  make(map[string]keySnapshot),
	}
}

// saveGraphNodes records g.Nodes unless already recorded.
//
// Preconditions:
//   - The caller holds g.mu for writing.
func (u *undoLog[T]) saveGraphNodes(g *Graph[T]) {
	if !u.savedGraph {
		u.graphNodes = slices.Clone(g.Nodes)
		u.savedGraph = true
	}
}

// saveKey records the registry entry of key unless already recorded.
//
// Concurrency: acquires the registry lock.
func (u *undoLog[T]) saveKey(key string) {
	if _, saved := u.keys[key]; saved {
		return
	}
	nodeRegistry.Lock()
	defer nodeRegistry.Unlock()
	owner, registered := registryBucket[T](false)[key]
	u.keys[key] = keySnapshot{owner: owner, registered: registered}
}

// saveNodes records the state of each non-nil node unless already recorded.
//
// Concurrency: read-locks each node; the caller must hold no node lock.
func (u *undoLog[T]) saveNodes(nodes ...*GraphNode[T]) {
	for _, n := range nodes {
		if n == nil {
			continue
		}
		if _, saved := u.nodes[n]; !saved {
			u.nodes[n] = n.capture()
		}
	}
}

// restore puts every recorded node, registry key and the graph's node list
// back to its recorded state.
//
// Preconditions:
//   - The caller holds g.mu for writing and no registry or node lock.
func (u *undoLog[T]) restore(g *Graph[T]) {
	nodeRegistry.Lock()
	defer nodeRegistry.Unlock()

	unlock := lockNodes(slices.Collect(maps.Keys(u.nodes))...)
	for n, snapshot := range u.nodes {
		snapshot.restoreInto(n)
	}
	unlock()

	for key, snapshot := range u.keys {
		if snapshot.registered {
			registryBucket[T](true)[key] = snapshot.owner
		} else {
			unregisterKey[T](key)
		}
	}

	if u.savedGraph {
		g.Nodes = u.graphNodes
	}
}

// capture returns the full state of n read under its lock.
func (n *GraphNode[T]) capture() nodeSnapshot[T] {
	n.mu.RLock()
	defer n.mu.RUnlock()

	relations := make([]relationSnapshot[T], len(n.Relations))
	for i, rel := range n.Relations {
		target, weight := rel.snapshot()
		relations[i] = relationSnapshot[T]{rel: rel, target: target, weight: weight}
	}
	return nodeSnapshot[T]{key: n.Key, metadata: n.metadata, directed: n.Directed, relations: relations}
}

// restoreInto overwrites n with the snapshot, reusing the original Relation
// values so existing references to them stay valid.
//
// Preconditions:
//   - The caller holds n's write lock.
func (s nodeSnapshot[T]) restoreInto(n *GraphNode[T]) {
	n.Key = s.key
	n.metadata = s.metadata
	n.Directed = s.directed

	relations := make([]*Relation[T], len(s.relations))
	for i, r := range s.relations {
		if r.rel != nil {
			r.rel.mu.Lock()
			r.rel.Node = r.target
			r.rel.Weight = r.weight
			r.rel.mu.Unlock()
		}
		relations[i] = r.rel
	}
	n.Relations = relations
}

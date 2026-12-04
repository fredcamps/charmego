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
//     failed journal append during Commit, restores the graph and every
//     touched node and relation to their state before the transaction.
//   - Consistency: each operation validates its input before mutating. A
//     failed operation changes nothing and the transaction stays usable.
//   - Isolation: the transaction holds the graph's write lock from Begin until
//     Commit or Rollback, so transactions on a graph are serializable and
//     other readers only ever observe committed state.
//   - Durability: when the graph has a journal, Commit returns only after the
//     transaction's operations are appended to it.
//   - Cost: each operation costs time proportional to the relations it
//     touches, and so does its rollback; nothing scans the whole graph.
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
			tx.undo.restore()
			return fmt.Errorf("graph: commit rolled back, journal append failed: %w", err)
		}
	}
	tx.graph.compactIfSparse()
	return nil
}

// Rollback ends the transaction and undoes all of its changes.
//
// Postconditions:
//   - The graph and every node and relation the transaction touched are
//     restored to their state at Begin.
//   - The graph lock is released.
//
// Errors:
//   - [ErrTxDone] if the transaction has already ended.
func (tx *Tx[T]) Rollback() error {
	if err := tx.acquire(); err != nil {
		return err
	}
	defer tx.finish()

	tx.undo.restore()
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
	if g.lookup(key) != nil {
		return nil, duplicateKeyError(key)
	}
	edges, err := g.parseRelationMaps(relations)
	if err != nil {
		return nil, err
	}

	tx.undo.saveNodes(edgeTargets(edges)...)

	node := newNode(key, metadata, directed, edges)
	tx.undo.saveCreated(node)
	tx.undo.push(g.appendNode(node))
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
	node := g.lookup(key)
	if node == nil {
		return nil, nodeNotFoundError(key)
	}
	edges, err := g.parseRelationMaps(relations)
	if err != nil {
		return nil, err
	}

	tx.undo.saveNodes(node)
	tx.undo.saveNodes(node.targets()...)
	tx.undo.saveNodes(edgeTargets(edges)...)

	updated, err := node.update(metadata, directed, edges, true)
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
	node := g.lookup(key)
	if node == nil {
		return nodeNotFoundError(key)
	}

	tx.undo.saveNodes(node)
	tx.undo.saveNodes(node.targets()...)
	tx.undo.saveNodes(node.referrers()...)

	node.destroy()
	tx.undo.push(g.unlinkNode(node))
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
	return tx.graph.findLocked(key)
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
	return allMatches(tx.graph.scanLocked(matchMetadata[T](query)), query)
}

// ShortestPath returns the shortest path from source to target as seen by
// the transaction, including its own uncommitted changes, with the default
// options. Search follows [Graph.ShortestPathWith].
func (tx *Tx[T]) ShortestPath(source, target string) (Path[T], error) {
	return tx.ShortestPathWith(source, target, ShortestPathOptions{})
}

// ShortestPathWith returns the shortest path from source to target as seen
// by the transaction, including its own uncommitted changes. Search follows
// [Graph.ShortestPathWith].
//
// Errors:
//   - [ErrTxDone] if the transaction has ended.
//   - Otherwise as [Graph.ShortestPathWith].
func (tx *Tx[T]) ShortestPathWith(source, target string, opts ShortestPathOptions) (Path[T], error) {
	if err := tx.acquire(); err != nil {
		return Path[T]{}, err
	}
	view, err := tx.graph.pathViewLocked(source, target)
	tx.mu.Unlock()
	if err != nil {
		return Path[T]{}, err
	}
	return view.shortestPath(opts)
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
func (tx *Tx[T]) record(kind OpKind, key string, metadata T, directed bool, edges []Edge[T]) {
	if tx.journal == nil {
		return
	}
	var specs []EdgeSpec
	for _, e := range edges {
		specs = append(specs, EdgeSpec{Key: e.Target.Key(), Weight: e.Weight})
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
		node := tx.graph.lookup(spec.Key)
		if node == nil {
			return nil, nodeNotFoundError(spec.Key)
		}
		relations = append(relations, map[string]any{"Node": node, "Weight": spec.Weight})
	}
	return relations, nil
}

// --- Undo log ---

// undoLog records what a transaction changed so a rollback can restore it
// exactly:
//   - the state of every node it touched, captured before the first change;
//   - an undo step for every structural change to the graph (node added or
//     removed), replayed in reverse order.
//
// Invariant: every node whose relations a transaction changes, or that is the
// target of such a relation, is recorded, so restoring the recorded nodes
// also restores every inbound count they affect.
type undoLog[T any] struct {
	nodes   map[*GraphNode[T]]nodeSnapshot[T]
	actions []func()
}

// nodeSnapshot is the full state of a node, including the identity and
// contents of each relation it holds.
type nodeSnapshot[T any] struct {
	key       string
	metadata  T
	directed  bool
	relations []relationSnapshot[T]
}

// relationSnapshot is a relation value and the edge it held.
type relationSnapshot[T any] struct {
	rel *relation[T]
	Edge[T]
}

func newUndoLog[T any]() undoLog[T] {
	return undoLog[T]{
		nodes: make(map[*GraphNode[T]]nodeSnapshot[T]),
	}
}

// push records a structural undo step.
func (u *undoLog[T]) push(undo func()) {
	u.actions = append(u.actions, undo)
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

// saveCreated records a node created by the transaction as having no
// relations, so a rollback detaches it from its targets before it is
// discarded.
func (u *undoLog[T]) saveCreated(n *GraphNode[T]) {
	snapshot := n.capture()
	snapshot.relations = nil
	u.nodes[n] = snapshot
}

// restore puts every recorded node and structural change back to its
// recorded state.
//
// Preconditions:
//   - The caller holds the graph's write lock and no node lock.
func (u *undoLog[T]) restore() {
	unlock := lockNodes(slices.Collect(maps.Keys(u.nodes))...)
	for n, snapshot := range u.nodes {
		snapshot.restoreInto(n)
	}
	unlock()

	for _, undo := range slices.Backward(u.actions) {
		undo()
	}
}

// capture returns the full state of n read under its lock.
func (n *GraphNode[T]) capture() nodeSnapshot[T] {
	n.mu.RLock()
	defer n.mu.RUnlock()

	relations := make([]relationSnapshot[T], len(n.relations))
	for i, rel := range n.relations {
		target, weight := rel.snapshot()
		relations[i] = relationSnapshot[T]{rel: rel, Edge: Edge[T]{Target: target, Weight: weight}}
	}
	return nodeSnapshot[T]{key: n.key, metadata: n.metadata, directed: n.directed, relations: relations}
}

// restoreInto overwrites n with the snapshot, reusing the original relation
// values so existing references to them stay valid, and moves the inbound
// counts of n's current targets to the restored ones.
//
// Preconditions:
//   - The caller holds the write locks of n and of every target of n's
//     current and recorded relations.
func (s nodeSnapshot[T]) restoreInto(n *GraphNode[T]) {
	for _, rel := range n.relations {
		if target, _ := rel.snapshot(); target != nil {
			target.dropInbound(n)
		}
	}

	n.key = s.key
	n.metadata = s.metadata
	n.directed = s.directed

	relations := make([]*relation[T], len(s.relations))
	for i, r := range s.relations {
		if r.rel != nil {
			r.rel.mu.Lock()
			r.rel.node = r.Target
			r.rel.weight = r.Weight
			r.rel.mu.Unlock()
		}
		if r.Target != nil {
			r.Target.addInbound(n)
		}
		relations[i] = r.rel
	}
	n.relations = relations
}

package store

import (
	"errors"
	"fmt"
	"maps"

	"github.com/fredcamps/charmego/internal/graph"
	"github.com/fredcamps/charmego/internal/vector"
)

// ErrConflict is matched by errors for a [OpCheck] whose expectation does
// not hold: the record changed since the caller read it.
var ErrConflict = errors.New("store: precondition failed")

// OpKind is the kind of one operation of a batch.
type OpKind uint8

// The operations of a batch.
const (
	OpInsert OpKind = iota + 1 // Record; fails if the ID exists
	OpUpsert                   // Record; inserts or replaces
	OpUpdate                   // Record; fails if the ID is missing
	OpDelete                   // ID; fails if the ID is missing
	OpCheck                    // ID, Exists, MatchMetadata, Metadata; writes nothing
)

// Op is one operation of a batch (see [Store.Apply]).
type Op struct {
	Kind OpKind
	// Record is written by OpInsert, OpUpsert and OpUpdate.
	Record Record
	// ID is the record deleted by OpDelete or checked by OpCheck.
	ID string
	// Exists is what OpCheck expects: that the record exists (true) or not.
	Exists bool
	// MatchMetadata makes OpCheck also require, for an existing record, that
	// its stored metadata equals Metadata exactly. Stored values are in
	// their schema's canonical form, as Get returns them.
	MatchMetadata bool
	Metadata      map[string]string
}

// id returns the ID the operation acts on.
func (op Op) id() string {
	if op.Kind == OpDelete || op.Kind == OpCheck {
		return op.ID
	}
	return op.Record.ID
}

// validate checks the fields every engine needs.
func (op Op) validate() error {
	if op.Kind < OpInsert || op.Kind > OpCheck {
		return fmt.Errorf("%w: unknown operation kind %d", ErrInvalid, op.Kind)
	}
	if op.id() == "" {
		return fmt.Errorf("%w: empty record ID", ErrInvalid)
	}
	return nil
}

// check evaluates an OpCheck against the current state of its record.
func (op Op) check(exists bool, metadata map[string]string) error {
	switch {
	case op.Exists && !exists:
		return fmt.Errorf("%w: record %q does not exist", ErrConflict, op.ID)
	case !op.Exists && exists:
		return fmt.Errorf("%w: record %q exists", ErrConflict, op.ID)
	case exists && op.MatchMetadata && !maps.Equal(op.Metadata, metadata):
		return fmt.Errorf("%w: metadata of record %q changed", ErrConflict, op.ID)
	}
	return nil
}

// batchError names the failing operation of a batch.
func batchError(i int, err error) error {
	return fmt.Errorf("operation %d: %w", i, err)
}

// --- Graph engines ---

// Apply runs ops in one graph transaction.
func (s *graphStore) Apply(ops []Op) error {
	for i, op := range ops {
		if err := op.validate(); err != nil {
			return batchError(i, err)
		}
	}
	return s.transact(func(tx *graph.Tx[graphMetadata]) error {
		for i, op := range ops {
			if err := applyGraphOp(tx, op); err != nil {
				return batchError(i, err)
			}
		}
		return nil
	})
}

// transact runs fn in one transaction of the open graph.
func (s *graphStore) transact(fn func(tx *graph.Tx[graphMetadata]) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	return graphError(s.graph.Transaction(fn))
}

// applyGraphOp applies one validated operation inside tx.
func applyGraphOp(tx *graph.Tx[graphMetadata], op Op) error {
	switch op.Kind {
	case OpDelete:
		return tx.Remove(op.ID)
	case OpCheck:
		node, err := tx.FindByKey(op.ID)
		return op.check(err == nil, node.Metadata())
	}

	rec := op.Record
	if len(rec.Vector) > 0 {
		return fmt.Errorf("%w: graph engine does not store vectors", ErrUnsupported)
	}
	relations, err := resolveEdges(tx, rec.Edges)
	if err != nil {
		return err
	}
	_, findErr := tx.FindByKey(rec.ID)
	exists := findErr == nil
	switch {
	case op.Kind == OpInsert && exists:
		return fmt.Errorf("%w: %s", ErrExists, rec.ID)
	case op.Kind == OpUpdate && !exists:
		return fmt.Errorf("%w: %s", ErrNotFound, rec.ID)
	case exists:
		_, err = tx.Update(rec.ID, maps.Clone(rec.Metadata), rec.Directed, relations...)
	default:
		_, err = tx.Add(rec.ID, maps.Clone(rec.Metadata), rec.Directed, relations...)
	}
	return err
}

// Apply runs ops as one write of the graph and invalidates the snapshot.
func (s *olapStore) Apply(ops []Op) error {
	return s.write(func() error { return s.graphStore.Apply(ops) })
}

// --- DiskANN engine ---

// Apply runs ops in one vector database transaction.
func (s *diskannStore) Apply(ops []Op) error {
	ids, err := vectorOpIDs(ops)
	if err != nil {
		return err
	}
	return vectorError(s.db.Transaction(func(tx *vector.Tx) error {
		for i, op := range ops {
			if err := applyDiskANNOp(tx, op, ids[i]); err != nil {
				return batchError(i, err)
			}
		}
		return nil
	}))
}

func applyDiskANNOp(tx *vector.Tx, op Op, id uint64) error {
	rec := op.Record
	switch op.Kind {
	case OpInsert:
		return tx.Insert(id, rec.Vector, rec.Metadata)
	case OpUpsert:
		return tx.Upsert(id, rec.Vector, rec.Metadata)
	case OpUpdate:
		return tx.Update(id, rec.Vector, rec.Metadata)
	case OpDelete:
		return tx.Delete(id)
	default: // OpCheck
		stored, err := tx.Get(id)
		if err != nil && !errors.Is(err, vector.ErrNotFound) {
			return err
		}
		return op.check(err == nil, stored.Metadata)
	}
}

// vectorOpIDs validates ops for a vector engine and parses their IDs.
func vectorOpIDs(ops []Op) ([]uint64, error) {
	ids := make([]uint64, len(ops))
	for i, op := range ops {
		if err := op.validate(); err != nil {
			return nil, batchError(i, err)
		}
		if op.Kind <= OpUpdate {
			if err := requireVectorRecord(op.Record); err != nil {
				return nil, batchError(i, err)
			}
		}
		id, err := parseID(op.id())
		if err != nil {
			return nil, batchError(i, err)
		}
		ids[i] = id
	}
	return ids, nil
}

// --- HNSW engine ---

// hnswUndo restores one record of an hnswStore.
type hnswUndo struct {
	id       uint64
	existed  bool
	vector   []float32
	metadata map[string]string
}

// Apply runs ops under the store's lock; if one fails, the ones before it
// are undone.
func (s *hnswStore) Apply(ops []Op) error {
	ids, err := vectorOpIDs(ops)
	if err != nil {
		return err
	}
	for i, op := range ops {
		if op.Kind <= OpUpdate {
			if err := s.validate(op.Record.Vector); err != nil {
				return batchError(i, err)
			}
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	var undo []hnswUndo
	for i, op := range ops {
		if err := s.applyLocked(op, ids[i], &undo); err != nil {
			s.rollbackLocked(undo)
			return batchError(i, err)
		}
	}
	return nil
}

// applyLocked applies one operation, recording how to undo it. The caller
// holds s.mu for writing.
func (s *hnswStore) applyLocked(op Op, id uint64, undo *[]hnswUndo) error {
	vec, exists := s.index.Get(id)
	if op.Kind == OpCheck {
		return op.check(exists, s.metadata[id])
	}
	switch {
	case op.Kind == OpInsert && exists:
		return fmt.Errorf("%w: %s", ErrExists, op.id())
	case (op.Kind == OpUpdate || op.Kind == OpDelete) && !exists:
		return fmt.Errorf("%w: %s", ErrNotFound, op.id())
	}

	*undo = append(*undo, hnswUndo{id: id, existed: exists, vector: vec, metadata: s.metadata[id]})
	if op.Kind == OpDelete {
		s.index.Delete(id)
		delete(s.metadata, id)
		return nil
	}
	if err := s.index.Upsert(id, op.Record.Vector); err != nil {
		*undo = (*undo)[:len(*undo)-1] // nothing changed
		return wrap(ErrInvalid, err)
	}
	s.metadata[id] = maps.Clone(op.Record.Metadata)
	return nil
}

// rollbackLocked undoes applied operations, newest first.
func (s *hnswStore) rollbackLocked(undo []hnswUndo) {
	for i := len(undo) - 1; i >= 0; i-- {
		u := undo[i]
		if !u.existed {
			s.index.Delete(u.id)
			delete(s.metadata, u.id)
			continue
		}
		_ = s.index.Upsert(u.id, u.vector) // it was stored before, so it is valid
		s.metadata[u.id] = u.metadata
	}
}

// --- Schema wrapper ---

// Apply checks and normalizes every written record against the schema, then
// applies ops to the wrapped store.
func (s *schemaStore) Apply(ops []Op) error {
	checked := make([]Op, len(ops))
	for i, op := range ops {
		if op.Kind >= OpInsert && op.Kind <= OpUpdate {
			rec, err := s.schema.apply(op.Record)
			if err != nil {
				return batchError(i, err)
			}
			op.Record = rec
		}
		checked[i] = op
	}
	return s.Store.Apply(checked)
}

// --- Router ---

// Apply routes [Store.Apply] to route.
func (r *Router) Apply(route string, ops []Op) error {
	return r.with(route, func(s Store) error { return s.Apply(ops) })
}

package vector

import (
	"fmt"
	"maps"
	"sync"
)

// Tx is an ACID write transaction (see the package documentation).
//
// Specification:
//   - Writes are buffered in the transaction and invisible to other readers
//     until Commit.
//   - Get and Search inside the transaction see committed state plus the
//     transaction's own writes.
//   - A failed write changes nothing and the transaction stays usable.
//
// Concurrency: a Tx may be shared between goroutines; its methods are
// serialized. Every Tx must end with exactly one Commit or Rollback, or other
// writers, Checkpoint and Close wait forever.
type Tx struct {
	mu      sync.Mutex
	db      *DB
	ops     []op
	overlay map[uint64]*Record // nil value: deleted in this transaction
	done    bool
}

// Begin starts a write transaction, waiting for the open one, if any.
//
// Errors:
//   - [ErrClosed] if the database is closed.
func (db *DB) Begin() (*Tx, error) {
	db.writer.Lock()
	db.mu.RLock()
	closed := db.closed
	db.mu.RUnlock()
	if closed {
		db.writer.Unlock()
		return nil, ErrClosed
	}
	return &Tx{db: db, overlay: make(map[uint64]*Record)}, nil
}

// Transaction runs fn inside a write transaction.
//
// Preconditions:
//   - fn must not call Commit or Rollback itself.
//
// Postconditions:
//   - If fn returns nil the transaction is committed and Commit's result is
//     returned; if fn returns an error or panics it is rolled back and the
//     error returned or the panic re-raised.
//
// Errors:
//   - [ErrClosed]; fn's error; Commit's error.
func (db *DB) Transaction(fn func(tx *Tx) error) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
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

// Commit makes the transaction's writes durable and visible, atomically.
//
// Postconditions:
//   - On success the writes are in the synced log and visible to readers.
//   - If the log append fails nothing is applied, as after Rollback.
//   - The transaction has ended either way.
//
// Errors:
//   - [ErrTxDone]; a wrapped log error.
func (tx *Tx) Commit() error {
	if err := tx.acquire(); err != nil {
		return err
	}
	defer tx.finish()
	if len(tx.ops) == 0 {
		return nil
	}

	db := tx.db
	db.mu.RLock()
	lsn := db.st.lsn + 1
	db.mu.RUnlock()

	if err := db.log.Append(lsn, encodeOps(tx.ops)); err != nil {
		return fmt.Errorf("vector: commit aborted: %w", err)
	}

	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.st.apply(tx.ops); err != nil {
		return fmt.Errorf("vector: apply committed transaction: %w", err)
	}
	db.st.lsn = lsn
	return nil
}

// Rollback discards the transaction's writes.
//
// Errors:
//   - [ErrTxDone] if the transaction has already ended.
func (tx *Tx) Rollback() error {
	if err := tx.acquire(); err != nil {
		return err
	}
	tx.finish()
	return nil
}

// Insert adds a record.
//
// Errors:
//   - [ErrTxDone]; [ErrExists] if id already has a record in the
//     transaction's view; [ErrDimension] or [ErrInvalidVector].
func (tx *Tx) Insert(id uint64, vector []float32, metadata map[string]string) error {
	return tx.write(id, vector, metadata, func(exists bool) error {
		if exists {
			return fmt.Errorf("%w: %d", ErrExists, id)
		}
		return nil
	})
}

// Upsert inserts or replaces a record.
//
// Errors:
//   - [ErrTxDone]; [ErrDimension] or [ErrInvalidVector].
func (tx *Tx) Upsert(id uint64, vector []float32, metadata map[string]string) error {
	return tx.write(id, vector, metadata, func(bool) error { return nil })
}

// Update replaces an existing record.
//
// Errors:
//   - [ErrTxDone]; [ErrNotFound] if id has no record in the transaction's
//     view; [ErrDimension] or [ErrInvalidVector].
func (tx *Tx) Update(id uint64, vector []float32, metadata map[string]string) error {
	return tx.write(id, vector, metadata, func(exists bool) error {
		if !exists {
			return fmt.Errorf("%w: %d", ErrNotFound, id)
		}
		return nil
	})
}

// Delete removes a record.
//
// Errors:
//   - [ErrTxDone]; [ErrNotFound] if id has no record in the transaction's
//     view.
func (tx *Tx) Delete(id uint64) error {
	if err := tx.acquire(); err != nil {
		return err
	}
	defer tx.mu.Unlock()

	if !tx.exists(id) {
		return fmt.Errorf("%w: %d", ErrNotFound, id)
	}
	tx.ops = append(tx.ops, op{kind: opDelete, record: Record{ID: id}})
	tx.overlay[id] = nil
	return nil
}

// write validates and buffers an upsert; check decides from whether id
// exists in the transaction's view.
func (tx *Tx) write(id uint64, vector []float32, metadata map[string]string, check func(exists bool) error) error {
	if err := tx.acquire(); err != nil {
		return err
	}
	defer tx.mu.Unlock()

	rec, err := tx.db.newRecord(id, vector, metadata)
	if err != nil {
		return err
	}
	if err := check(tx.exists(id)); err != nil {
		return err
	}
	tx.ops = append(tx.ops, op{kind: opUpsert, record: rec})
	tx.overlay[id] = &rec
	return nil
}

// Get returns a copy of the record with id as seen by the transaction.
//
// Errors:
//   - [ErrTxDone]; [ErrNotFound]; any segment read error.
func (tx *Tx) Get(id uint64) (Record, error) {
	if err := tx.acquire(); err != nil {
		return Record{}, err
	}
	defer tx.mu.Unlock()

	if rec, ok := tx.overlay[id]; ok {
		if rec == nil {
			return Record{}, fmt.Errorf("%w: %d", ErrNotFound, id)
		}
		return rec.clone(), nil
	}
	tx.db.mu.RLock()
	defer tx.db.mu.RUnlock()
	return getRecord(tx.db.st, id)
}

// Search returns up to k records nearest to query as seen by the
// transaction, closest first. Records written by the transaction are
// compared exactly; committed records through the indexes.
//
// Errors:
//   - [ErrTxDone]; [ErrDimension] or [ErrInvalidVector]; any segment read
//     error.
func (tx *Tx) Search(query []float32, k int) ([]Result, error) {
	if err := tx.acquire(); err != nil {
		return nil, err
	}
	defer tx.mu.Unlock()
	if err := tx.db.validate(query); err != nil {
		return nil, err
	}

	tx.db.mu.RLock()
	results, err := tx.db.st.search(query, k, func(id uint64) bool {
		_, written := tx.overlay[id]
		return written
	})
	tx.db.mu.RUnlock()
	if err != nil {
		return nil, err
	}

	dist := tx.db.opts.Metric.Func()
	for _, rec := range tx.overlay {
		if rec != nil {
			results = append(results, Result{ID: rec.ID, Distance: dist(query, rec.Vector), Metadata: maps.Clone(rec.Metadata)})
		}
	}
	return topK(results, k), nil
}

// exists reports whether id has a record in the transaction's view.
//
// Preconditions:
//   - The caller holds tx.mu.
func (tx *Tx) exists(id uint64) bool {
	if rec, ok := tx.overlay[id]; ok {
		return rec != nil
	}
	tx.db.mu.RLock()
	defer tx.db.mu.RUnlock()
	return tx.db.st.exists(id)
}

// acquire locks tx for one method call.
//
// Errors:
//   - [ErrTxDone] if tx is nil or has ended; tx.mu is then not held.
func (tx *Tx) acquire() error {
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

// finish ends tx and releases the database writer lock and tx.mu.
func (tx *Tx) finish() {
	tx.done = true
	tx.ops, tx.overlay = nil, nil
	tx.db.writer.Unlock()
	tx.mu.Unlock()
}

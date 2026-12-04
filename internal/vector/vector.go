// Package vector implements an embedded vector database with ACID
// transactions, combining an in-memory HNSW index with an on-disk DiskANN
// index.
//
// Specification:
//   - A record is a uint64 ID, a float32 vector of the database dimension and
//     optional string metadata. Search returns the k nearest live records
//     under the configured metric (approximate nearest neighbor search).
//   - Writes go to a write-ahead log, then to an in-memory HNSW memtable.
//     Checkpoint compacts the memtable and the previous on-disk segment into
//     a new DiskANN segment and empties the log.
//
// ACID guarantees:
//   - Atomicity: a transaction's writes are buffered privately and become
//     visible together on commit, or not at all. Commit writes them to the
//     log as one checksummed record, so a crash never leaves part of a
//     transaction.
//   - Consistency: every write is validated (dimension, finite values,
//     non-zero vectors for cosine, ID existence for Insert, Update and
//     Delete) against the transaction's own view before it is accepted.
//   - Isolation: write transactions are serialized (one at a time) and see
//     their own writes; readers never wait for them and only see committed
//     state. Write transactions are therefore serializable, and reads are
//     read-committed with atomic visibility.
//   - Durability: commit returns only after the log record is synced to
//     disk; Open replays the log on top of the last segment. Segments are
//     written to a temporary file, synced and atomically renamed, and record
//     the last log sequence number they contain so replay never applies an
//     operation twice.
//
// On-disk layout of a database directory: segment.dann (DiskANN index with
// metadata) and wal.log (write-ahead log). A directory must be opened by one
// DB at a time.
package vector

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/fredcamps/charmego/internal/vector/diskann"
	"github.com/fredcamps/charmego/internal/vector/distance"
	"github.com/fredcamps/charmego/internal/vector/wal"
)

const (
	segmentFile = "segment.dann"
	walFile     = "wal.log"
)

var (
	// ErrNotFound is returned when an ID has no live record.
	ErrNotFound = errors.New("vector: record not found")
	// ErrExists is returned when inserting an ID that already has a record.
	ErrExists = errors.New("vector: record already exists")
	// ErrDimension is returned for a vector of the wrong length.
	ErrDimension = errors.New("vector: dimension mismatch")
	// ErrInvalidVector is returned for a vector with NaN or infinite values,
	// or a zero vector under the cosine metric.
	ErrInvalidVector = errors.New("vector: invalid vector")
	// ErrTxDone is returned when using a committed or rolled back transaction.
	ErrTxDone = errors.New("vector: transaction has already been committed or rolled back")
	// ErrClosed is returned when using a closed database.
	ErrClosed = errors.New("vector: database is closed")
)

// Options configures a database. Dim is required; zero values elsewhere
// take the defaults of the hnsw and diskann packages.
type Options struct {
	// Dim is the vector dimension.
	Dim int
	// Metric is the distance metric; defaults to [distance.L2].
	Metric distance.Metric

	// M, EfConstruction and EfSearch configure the HNSW memtable.
	M, EfConstruction, EfSearch int

	// R, BuildL and Alpha configure DiskANN segment builds; SearchL is the
	// DiskANN candidate list size for queries.
	R, BuildL, SearchL int
	Alpha              float64

	// Seed makes index construction deterministic.
	Seed uint64
}

func (o *Options) normalize() error {
	if o.Dim <= 0 {
		return fmt.Errorf("vector: dimension must be positive, got %d", o.Dim)
	}
	if o.Metric == 0 {
		o.Metric = distance.L2
	}
	if !o.Metric.Valid() {
		return fmt.Errorf("vector: invalid metric %d", o.Metric)
	}
	if o.SearchL <= 0 {
		o.SearchL = diskann.DefaultL
	}
	return nil
}

// Record is a stored vector.
type Record struct {
	ID       uint64
	Vector   []float32
	Metadata map[string]string
}

func (r Record) clone() Record {
	return Record{ID: r.ID, Vector: slices.Clone(r.Vector), Metadata: maps.Clone(r.Metadata)}
}

// Result is one search hit.
type Result struct {
	ID       uint64
	Distance float32
	Metadata map[string]string
}

// DB is an open vector database.
//
// Concurrency: safe for concurrent use. Lock order: writer -> mu.
type DB struct {
	dir    string
	opts   Options
	writer sync.Mutex   // held by the open write transaction or checkpoint
	mu     sync.RWMutex // guards st and closed
	log    *wal.Log
	st     *state
	closed bool
}

// Open opens or creates the database in dir.
//
// Postconditions:
//   - Every transaction committed before the last shutdown or crash is
//     present; nothing else is.
//   - Leftover temporary files from an interrupted checkpoint are removed.
//
// Errors:
//   - A descriptive error for invalid options, or if the stored segment has
//     a different dimension or metric.
//   - [diskann.ErrCorrupt] for a damaged segment; any I/O error.
func Open(dir string, opts Options) (*DB, error) {
	if err := opts.normalize(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("vector: create directory: %w", err)
	}
	leftovers, _ := filepath.Glob(filepath.Join(dir, segmentFile+".tmp-*"))
	for _, path := range leftovers {
		_ = os.Remove(path)
	}

	st, err := openState(dir, opts)
	if err != nil {
		return nil, err
	}
	log, err := wal.Open(filepath.Join(dir, walFile))
	if err != nil {
		_ = st.close()
		return nil, err
	}

	err = log.Replay(func(lsn uint64, payload []byte) error {
		if lsn <= st.lsn {
			return nil // already in the segment
		}
		ops, err := decodeOps(payload)
		if err != nil {
			return err
		}
		if err := st.apply(ops); err != nil {
			return err
		}
		st.lsn = lsn
		return nil
	})
	if err != nil {
		_ = log.Close()
		_ = st.close()
		return nil, fmt.Errorf("vector: replay log: %w", err)
	}

	return &DB{dir: dir, opts: opts, log: log, st: st}, nil
}

// openState loads the segment of dir, if any.
func openState(dir string, opts Options) (*state, error) {
	segment, err := diskann.Open(filepath.Join(dir, segmentFile))
	if errors.Is(err, os.ErrNotExist) {
		return newState(opts, nil, map[uint64]map[string]string{})
	}
	if err != nil {
		return nil, err
	}

	if segment.Dim() != opts.Dim || segment.Metric() != opts.Metric {
		_ = segment.Close()
		return nil, fmt.Errorf("vector: segment has dimension %d and metric %s, options have %d and %s",
			segment.Dim(), segment.Metric(), opts.Dim, opts.Metric)
	}
	metadata, err := decodeMetadata(segment.Extra())
	if err == nil {
		var st *state
		if st, err = newState(opts, segment, metadata); err == nil {
			return st, nil
		}
	}
	_ = segment.Close()
	return nil, err
}

// Close waits for the open write transaction, if any, then closes the
// database. Closing twice is a no-op.
func (db *DB) Close() error {
	db.writer.Lock()
	defer db.writer.Unlock()

	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	return errors.Join(db.log.Close(), db.st.close())
}

// --- Single-operation writes ---

// Insert adds a record as a single-operation transaction.
//
// Errors:
//   - [ErrExists] if id already has a record.
//   - [ErrDimension] or [ErrInvalidVector] for an invalid vector.
//   - [ErrClosed], or a wrapped log error if the commit could not be made
//     durable; nothing is written then.
func (db *DB) Insert(id uint64, vector []float32, metadata map[string]string) error {
	return db.Transaction(func(tx *Tx) error { return tx.Insert(id, vector, metadata) })
}

// Upsert inserts or replaces a record as a single-operation transaction.
//
// Errors: as for [DB.Insert], except that an existing id is replaced.
func (db *DB) Upsert(id uint64, vector []float32, metadata map[string]string) error {
	return db.Transaction(func(tx *Tx) error { return tx.Upsert(id, vector, metadata) })
}

// Update replaces an existing record as a single-operation transaction.
//
// Errors: as for [DB.Insert], with [ErrNotFound] if id has no record.
func (db *DB) Update(id uint64, vector []float32, metadata map[string]string) error {
	return db.Transaction(func(tx *Tx) error { return tx.Update(id, vector, metadata) })
}

// Delete removes a record as a single-operation transaction.
//
// Errors:
//   - [ErrNotFound] if id has no record.
//   - [ErrClosed], or a wrapped log error if the commit could not be made
//     durable.
func (db *DB) Delete(id uint64) error {
	return db.Transaction(func(tx *Tx) error { return tx.Delete(id) })
}

// --- Reads ---

// Get returns a copy of the committed record with id.
//
// Errors:
//   - [ErrNotFound] if id has no record; [ErrClosed]; any segment read error.
//
// Concurrency: never waits for write transactions.
func (db *DB) Get(id uint64) (Record, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return Record{}, ErrClosed
	}
	return getRecord(db.st, id)
}

func getRecord(st *state, id uint64) (Record, error) {
	rec, ok, err := st.get(id)
	if err != nil {
		return Record{}, err
	}
	if !ok {
		return Record{}, fmt.Errorf("%w: %d", ErrNotFound, id)
	}
	return rec, nil
}

// Search returns up to k committed records nearest to query, closest first.
//
// Errors:
//   - [ErrDimension] or [ErrInvalidVector] for an invalid query; [ErrClosed];
//     any segment read error.
//
// Concurrency: never waits for write transactions.
func (db *DB) Search(query []float32, k int) ([]Result, error) {
	if err := db.validate(query); err != nil {
		return nil, err
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	return db.st.search(query, k, nil)
}

// ScanMetadata calls fn with the ID and a copy of the metadata of every
// committed live record, and stops at the first error fn returns, returning
// it. Vectors are read from disk but not passed to fn.
//
// Errors:
//   - [ErrClosed]; any segment read error; the first error of fn.
//
// Concurrency: holds the read lock throughout, so commits and checkpoints
// wait until the scan ends; fn must not call back into db.
func (db *DB) ScanMetadata(fn func(id uint64, metadata map[string]string) error) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return ErrClosed
	}
	return db.st.scanMetadata(fn)
}

// Len returns the number of committed live records.
func (db *DB) Len() int {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.st.live
}

// --- Checkpoint ---

// Checkpoint compacts every committed record into a new DiskANN segment and
// empties the log.
//
// Postconditions:
//   - On success the memtable is empty, deleted records are purged from
//     disk, and the log holds no records.
//   - On failure the committed state is unchanged and still durable.
//   - A crash at any point leaves either the old segment and full log, or the
//     new segment and a log whose records it already contains.
//
// Errors:
//   - [ErrClosed]; any build or I/O error.
//
// Concurrency: waits for the open write transaction and blocks new ones
// while it runs; reads continue on the previous state.
func (db *DB) Checkpoint() error {
	db.writer.Lock()
	defer db.writer.Unlock()

	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return ErrClosed
	}
	st := db.st
	unchanged := len(st.records) == 0 && len(st.tombstones) == 0 && (st.segment != nil || st.live == 0)
	items, metadata, err := st.liveItems()
	db.mu.RUnlock()
	if err != nil || unchanged {
		return err
	}

	extra, err := encodeMetadata(metadata)
	if err != nil {
		return err
	}
	path := filepath.Join(db.dir, segmentFile)
	cfg := diskann.Config{
		Dim: db.opts.Dim, Metric: db.opts.Metric,
		R: db.opts.R, L: db.opts.BuildL, Alpha: db.opts.Alpha, Seed: db.opts.Seed,
	}
	if err := diskann.Build(path, cfg, items, st.lsn, extra); err != nil {
		return fmt.Errorf("vector: checkpoint: %w", err)
	}
	segment, err := diskann.Open(path)
	if err != nil {
		return fmt.Errorf("vector: checkpoint: %w", err)
	}
	next, err := newState(db.opts, segment, metadata)
	if err != nil {
		_ = segment.Close()
		return err
	}

	db.mu.Lock()
	db.st = next
	db.mu.Unlock()

	return errors.Join(st.close(), db.log.Reset())
}

// --- Validation ---

// validate checks a vector against the database dimension and metric.
func (db *DB) validate(vector []float32) error {
	if len(vector) != db.opts.Dim {
		return fmt.Errorf("%w: got %d, want %d", ErrDimension, len(vector), db.opts.Dim)
	}
	var norm float64
	for _, v := range vector {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("%w: contains NaN or infinity", ErrInvalidVector)
		}
		norm += f * f
	}
	if db.opts.Metric == distance.Cosine && norm == 0 {
		return fmt.Errorf("%w: zero vector has no cosine direction", ErrInvalidVector)
	}
	return nil
}

// newRecord validates vector and returns a record holding private copies.
func (db *DB) newRecord(id uint64, vector []float32, metadata map[string]string) (Record, error) {
	if err := db.validate(vector); err != nil {
		return Record{}, err
	}
	rec := Record{ID: id, Vector: vector, Metadata: metadata}
	return rec.clone(), nil
}

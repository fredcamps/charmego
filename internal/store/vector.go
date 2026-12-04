package store

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"sync"

	"github.com/fredcamps/charmego/internal/vector"
	"github.com/fredcamps/charmego/internal/vector/distance"
	"github.com/fredcamps/charmego/internal/vector/hnsw"
)

// parseID converts a record ID to the uint64 form of the vector engines.
//
// Errors:
//   - [ErrInvalid] if id is not the decimal form of a uint64.
func parseID(id string) (uint64, error) {
	n, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: vector record ID must be a uint64, got %q", ErrInvalid, id)
	}
	return n, nil
}

func formatID(id uint64) string { return strconv.FormatUint(id, 10) }

// --- DiskANN engine ---

// diskannStore is the [EngineDiskANN] implementation of [Store]: a durable
// [vector.DB].
type diskannStore struct {
	db *vector.DB
}

var _ Store = (*diskannStore)(nil)

func openDiskANN(dir string, opts vector.Options) (*diskannStore, error) {
	db, err := vector.Open(dir, opts)
	if err != nil {
		return nil, wrap(ErrInvalid, err)
	}
	return &diskannStore{db: db}, nil
}

func (s *diskannStore) Engine() Engine { return EngineDiskANN }

func (s *diskannStore) Insert(rec Record) error {
	return s.write(rec, s.db.Insert)
}

func (s *diskannStore) Upsert(rec Record) error {
	return s.write(rec, s.db.Upsert)
}

func (s *diskannStore) Update(rec Record) error {
	return s.write(rec, s.db.Update)
}

func (s *diskannStore) write(rec Record, op func(uint64, []float32, map[string]string) error) error {
	if err := requireVectorRecord(rec); err != nil {
		return err
	}
	id, err := parseID(rec.ID)
	if err != nil {
		return err
	}
	return vectorError(op(id, rec.Vector, rec.Metadata))
}

func (s *diskannStore) Delete(id string) error {
	n, err := parseID(id)
	if err != nil {
		return err
	}
	return vectorError(s.db.Delete(n))
}

func (s *diskannStore) Get(id string) (Record, error) {
	n, err := parseID(id)
	if err != nil {
		return Record{}, err
	}
	rec, err := s.db.Get(n)
	if err != nil {
		return Record{}, vectorError(err)
	}
	return Record{ID: id, Vector: rec.Vector, Metadata: rec.Metadata}, nil
}

// Search returns the q.K nearest records to q.Vector. Hit records carry ID
// and Metadata; use Get for the vector.
func (s *diskannStore) Search(q Query) ([]Hit, error) {
	if err := requireVectorQuery(q); err != nil {
		return nil, err
	}
	results, err := s.db.Search(q.Vector, q.K)
	if err != nil {
		return nil, vectorError(err)
	}
	hits := make([]Hit, len(results))
	for i, r := range results {
		hits[i] = Hit{Record: Record{ID: formatID(r.ID), Metadata: r.Metadata}, Distance: r.Distance}
	}
	return hits, nil
}

func (s *diskannStore) Len() int { return s.db.Len() }

// scanRecords calls fn with the ID and metadata of every record.
func (s *diskannStore) scanRecords(fn func(Record) error) error {
	return vectorError(s.db.ScanMetadata(func(id uint64, metadata map[string]string) error {
		return fn(Record{ID: formatID(id), Metadata: metadata})
	}))
}

func (s *diskannStore) Close() error { return s.db.Close() }

// vectorError maps the errors of package vector to store sentinels.
func vectorError(err error) error {
	switch {
	case errors.Is(err, vector.ErrNotFound):
		return wrap(ErrNotFound, err)
	case errors.Is(err, vector.ErrExists):
		return wrap(ErrExists, err)
	case errors.Is(err, vector.ErrDimension), errors.Is(err, vector.ErrInvalidVector):
		return wrap(ErrInvalid, err)
	case errors.Is(err, vector.ErrClosed):
		return wrap(ErrClosed, err)
	default:
		return err
	}
}

// --- HNSW engine ---

// hnswStore is the [EngineHNSW] implementation of [Store]: an in-memory HNSW
// index plus record metadata.
//
// Concurrency: mu guards every field and makes each write atomic.
type hnswStore struct {
	mu       sync.RWMutex
	index    *hnsw.Index
	metric   distance.Metric
	metadata map[uint64]map[string]string
	closed   bool
}

var _ Store = (*hnswStore)(nil)

func openHNSW(opts vector.Options) (*hnswStore, error) {
	if opts.R != 0 || opts.BuildL != 0 || opts.SearchL != 0 || opts.Alpha != 0 {
		return nil, fmt.Errorf("%w: hnsw engine takes no DiskANN options (R, BuildL, SearchL, Alpha)", ErrInvalid)
	}
	metric := metricOr(opts.Metric, distance.L2)
	index, err := hnsw.New(hnsw.Config{
		Dim:            opts.Dim,
		Metric:         metric,
		M:              opts.M,
		EfConstruction: opts.EfConstruction,
		EfSearch:       opts.EfSearch,
		Seed:           opts.Seed,
	})
	if err != nil {
		return nil, wrap(ErrInvalid, err)
	}
	return &hnswStore{index: index, metric: metric, metadata: make(map[uint64]map[string]string)}, nil
}

func metricOr(m, fallback distance.Metric) distance.Metric {
	if m == 0 {
		return fallback
	}
	return m
}

func (s *hnswStore) Engine() Engine { return EngineHNSW }

func (s *hnswStore) Insert(rec Record) error {
	return s.write(rec, func(exists bool) error {
		if exists {
			return fmt.Errorf("%w: %s", ErrExists, rec.ID)
		}
		return nil
	})
}

func (s *hnswStore) Upsert(rec Record) error {
	return s.write(rec, func(bool) error { return nil })
}

func (s *hnswStore) Update(rec Record) error {
	return s.write(rec, func(exists bool) error {
		if !exists {
			return fmt.Errorf("%w: %s", ErrNotFound, rec.ID)
		}
		return nil
	})
}

// write validates rec, lets check accept or refuse it given whether its ID
// exists, then stores it.
func (s *hnswStore) write(rec Record, check func(exists bool) error) error {
	if err := requireVectorRecord(rec); err != nil {
		return err
	}
	id, err := parseID(rec.ID)
	if err != nil {
		return err
	}
	if err := s.validate(rec.Vector); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	_, exists := s.index.Get(id)
	if err := check(exists); err != nil {
		return err
	}
	if err := s.index.Upsert(id, rec.Vector); err != nil {
		return wrap(ErrInvalid, err)
	}
	s.metadata[id] = maps.Clone(rec.Metadata)
	return nil
}

// validate rejects vectors with non-finite values, and zero vectors under the
// cosine metric. The dimension is checked by the index.
func (s *hnswStore) validate(v []float32) error {
	zero := true
	for _, x := range v {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return fmt.Errorf("%w: vector has a non-finite value", ErrInvalid)
		}
		zero = zero && x == 0
	}
	if zero && s.metric == distance.Cosine {
		return fmt.Errorf("%w: zero vector under cosine metric", ErrInvalid)
	}
	return nil
}

func (s *hnswStore) Delete(id string) error {
	n, err := parseID(id)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if !s.index.Delete(n) {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	delete(s.metadata, n)
	return nil
}

func (s *hnswStore) Get(id string) (Record, error) {
	n, err := parseID(id)
	if err != nil {
		return Record{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return Record{}, ErrClosed
	}
	vec, ok := s.index.Get(n)
	if !ok {
		return Record{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return Record{ID: id, Vector: vec, Metadata: maps.Clone(s.metadata[n])}, nil
}

// Search returns the q.K nearest records to q.Vector. Hit records carry ID
// and Metadata; use Get for the vector.
func (s *hnswStore) Search(q Query) ([]Hit, error) {
	if err := requireVectorQuery(q); err != nil {
		return nil, err
	}
	if err := s.validate(q.Vector); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	results, err := s.index.Search(q.Vector, q.K, nil)
	if err != nil {
		return nil, wrap(ErrInvalid, err)
	}
	hits := make([]Hit, len(results))
	for i, r := range results {
		hits[i] = Hit{Record: Record{ID: formatID(r.ID), Metadata: maps.Clone(s.metadata[r.ID])}, Distance: r.Distance}
	}
	return hits, nil
}

func (s *hnswStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return 0
	}
	return s.index.Len()
}

// scanRecords calls fn with the ID and metadata of every record, by ID.
func (s *hnswStore) scanRecords(fn func(Record) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	for _, id := range slices.Sorted(maps.Keys(s.metadata)) {
		if err := fn(Record{ID: formatID(id), Metadata: maps.Clone(s.metadata[id])}); err != nil {
			return err
		}
	}
	return nil
}

// Close discards the index. Closing twice is a no-op.
func (s *hnswStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.index = nil
	s.metadata = nil
	return nil
}

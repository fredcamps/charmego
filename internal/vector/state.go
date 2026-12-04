package vector

import (
	"maps"
	"slices"

	"github.com/fredcamps/charmego/internal/vector/diskann"
	"github.com/fredcamps/charmego/internal/vector/hnsw"
)

// state is the committed content of a DB: an immutable DiskANN segment
// overlaid by an in-memory HNSW memtable holding every change since the
// segment was built.
//
// Specification:
//   - A record in the memtable shadows the segment record with the same ID.
//   - A tombstone hides a segment record that was deleted after the build.
//   - An ID is live if it is in the memtable, or in the segment without a
//     tombstone and without a memtable record.
//
// Concurrency: guarded by DB.mu; mutated only by commit and checkpoint.
type state struct {
	opts       Options
	mem        *hnsw.Index
	records    map[uint64]Record
	tombstones map[uint64]struct{}
	segment    *diskann.Index
	segMeta    map[uint64]map[string]string
	lsn        uint64
	live       int
}

func newState(opts Options, segment *diskann.Index, segMeta map[uint64]map[string]string) (*state, error) {
	mem, err := hnsw.New(hnsw.Config{
		Dim: opts.Dim, Metric: opts.Metric,
		M: opts.M, EfConstruction: opts.EfConstruction, EfSearch: opts.EfSearch, Seed: opts.Seed,
	})
	if err != nil {
		return nil, err
	}
	s := &state{
		opts:       opts,
		mem:        mem,
		records:    make(map[uint64]Record),
		tombstones: make(map[uint64]struct{}),
		segment:    segment,
		segMeta:    segMeta,
	}
	if segment != nil {
		s.lsn = segment.LSN()
		s.live = segment.Len()
	}
	return s, nil
}

func (s *state) close() error {
	if s.segment == nil {
		return nil
	}
	return s.segment.Close()
}

// shadowed reports whether the segment's copy of id is hidden.
func (s *state) shadowed(id uint64) bool {
	if _, ok := s.records[id]; ok {
		return true
	}
	_, ok := s.tombstones[id]
	return ok
}

func (s *state) exists(id uint64) bool {
	if _, ok := s.records[id]; ok {
		return true
	}
	return !s.shadowed(id) && s.segment != nil && s.segment.Has(id)
}

// get returns a copy of the live record with id.
func (s *state) get(id uint64) (Record, bool, error) {
	if rec, ok := s.records[id]; ok {
		return rec.clone(), true, nil
	}
	if s.shadowed(id) || s.segment == nil {
		return Record{}, false, nil
	}
	vector, ok, err := s.segment.Get(id)
	if err != nil || !ok {
		return Record{}, false, err
	}
	return Record{ID: id, Vector: vector, Metadata: maps.Clone(s.segMeta[id])}, true, nil
}

// apply makes ops part of the committed state.
//
// Preconditions:
//   - ops were validated when they were added to their transaction.
func (s *state) apply(ops []op) error {
	for _, o := range ops {
		id := o.record.ID
		existed := s.exists(id)
		switch o.kind {
		case opUpsert:
			if err := s.mem.Upsert(id, o.record.Vector); err != nil {
				return err
			}
			s.records[id] = o.record.clone()
			delete(s.tombstones, id)
			if !existed {
				s.live++
			}
		case opDelete:
			s.mem.Delete(id)
			delete(s.records, id)
			if s.segment != nil && s.segment.Has(id) {
				s.tombstones[id] = struct{}{}
			}
			if existed {
				s.live--
			}
		}
	}
	return nil
}

// search returns the k live records nearest to query that skip does not
// exclude, merging the memtable and the segment.
func (s *state) search(query []float32, k int, skip func(uint64) bool) ([]Result, error) {
	if skip == nil {
		skip = func(uint64) bool { return false }
	}

	memHits, err := s.mem.Search(query, k, skip)
	if err != nil {
		return nil, err
	}
	results := make([]Result, 0, 2*k)
	for _, h := range memHits {
		results = append(results, Result{ID: h.ID, Distance: h.Distance, Metadata: maps.Clone(s.records[h.ID].Metadata)})
	}

	if s.segment != nil {
		segHits, err := s.segment.Search(query, k, s.opts.SearchL, func(id uint64) bool {
			return s.shadowed(id) || skip(id)
		})
		if err != nil {
			return nil, err
		}
		for _, h := range segHits {
			results = append(results, Result{ID: h.ID, Distance: h.Distance, Metadata: maps.Clone(s.segMeta[h.ID])})
		}
	}
	return topK(results, k), nil
}

// liveItems returns every live record, as checkpoint input.
func (s *state) liveItems() ([]diskann.Item, map[uint64]map[string]string, error) {
	items := make([]diskann.Item, 0, s.live)
	metadata := make(map[uint64]map[string]string, s.live)
	if s.segment != nil {
		err := s.segment.Scan(func(id uint64, vector []float32) error {
			if !s.shadowed(id) {
				items = append(items, diskann.Item{ID: id, Vector: vector})
				if m := s.segMeta[id]; len(m) > 0 {
					metadata[id] = m
				}
			}
			return nil
		})
		if err != nil {
			return nil, nil, err
		}
	}
	for _, id := range slices.Sorted(maps.Keys(s.records)) {
		rec := s.records[id]
		items = append(items, diskann.Item{ID: id, Vector: rec.Vector})
		if len(rec.Metadata) > 0 {
			metadata[id] = rec.Metadata
		}
	}
	return items, metadata, nil
}

// scanMetadata calls fn with the ID and a copy of the metadata of every live
// record: segment records first, in file order, then memtable records by ID.
// It stops at the first error fn returns.
func (s *state) scanMetadata(fn func(id uint64, metadata map[string]string) error) error {
	if s.segment != nil {
		err := s.segment.Scan(func(id uint64, _ []float32) error {
			if s.shadowed(id) {
				return nil
			}
			return fn(id, maps.Clone(s.segMeta[id]))
		})
		if err != nil {
			return err
		}
	}
	for _, id := range slices.Sorted(maps.Keys(s.records)) {
		if err := fn(id, maps.Clone(s.records[id].Metadata)); err != nil {
			return err
		}
	}
	return nil
}

// topK sorts results by distance (then ID) and keeps the first k.
func topK(results []Result, k int) []Result {
	if k <= 0 {
		return nil
	}
	slices.SortFunc(results, func(a, b Result) int {
		switch {
		case a.Distance < b.Distance:
			return -1
		case a.Distance > b.Distance:
			return 1
		case a.ID < b.ID:
			return -1
		case a.ID > b.ID:
			return 1
		default:
			return 0
		}
	})
	return results[:min(k, len(results))]
}

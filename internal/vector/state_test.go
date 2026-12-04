package vector

import (
	"errors"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/fredcamps/charmego/internal/vector/diskann"
	"github.com/fredcamps/charmego/internal/vector/distance"
)

// newTestState returns a state over a DiskANN segment holding segment (nil
// for no segment), recorded at lsn.
func newTestState(t *testing.T, segment []Record, lsn uint64) *state {
	t.Helper()
	opts := testOptions(2, distance.L2)
	if err := opts.normalize(); err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if segment == nil {
		st, err := newState(opts, nil, map[uint64]map[string]string{})
		if err != nil {
			t.Fatalf("newState: %v", err)
		}
		return st
	}

	items := make([]diskann.Item, len(segment))
	metadata := make(map[uint64]map[string]string)
	for i, rec := range segment {
		items[i] = diskann.Item{ID: rec.ID, Vector: rec.Vector}
		if len(rec.Metadata) > 0 {
			metadata[rec.ID] = rec.Metadata
		}
	}
	path := filepath.Join(t.TempDir(), segmentFile)
	cfg := diskann.Config{Dim: opts.Dim, Metric: opts.Metric, R: opts.R, L: opts.BuildL, Seed: opts.Seed}
	if err := diskann.Build(path, cfg, items, lsn, nil); err != nil {
		t.Fatalf("Build: %v", err)
	}
	seg, err := diskann.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	st, err := newState(opts, seg, metadata)
	if err != nil {
		t.Fatalf("newState: %v", err)
	}
	t.Cleanup(func() { _ = st.close() })
	return st
}

func upsertOp(id uint64, vector []float32, metadata map[string]string) op {
	return op{kind: opUpsert, record: Record{ID: id, Vector: vector, Metadata: metadata}}
}

func deleteOp(id uint64) op { return op{kind: opDelete, record: Record{ID: id}} }

func resultIDs(results []Result) []uint64 {
	ids := make([]uint64, len(results))
	for i, r := range results {
		ids[i] = r.ID
	}
	return ids
}

// segmentRecords is the segment used by most tests: three points on the x axis.
func segmentRecords() []Record {
	return []Record{
		{ID: 1, Vector: []float32{1, 0}, Metadata: map[string]string{"src": "seg"}},
		{ID: 2, Vector: []float32{2, 0}, Metadata: map[string]string{"src": "seg"}},
		{ID: 3, Vector: []float32{3, 0}},
	}
}

func TestNewState(t *testing.T) {
	t.Run("invalid options", func(t *testing.T) {
		if _, err := newState(Options{Dim: 0, Metric: distance.L2}, nil, nil); err == nil {
			t.Fatal("expected error for zero dimension")
		}
	})

	t.Run("without segment", func(t *testing.T) {
		st := newTestState(t, nil, 0)
		if st.lsn != 0 || st.live != 0 || st.segment != nil {
			t.Fatalf("state = lsn %d live %d", st.lsn, st.live)
		}
		if err := st.close(); err != nil {
			t.Fatalf("close without segment: %v", err)
		}
	})

	t.Run("with segment", func(t *testing.T) {
		st := newTestState(t, segmentRecords(), 7)
		if st.lsn != 7 || st.live != 3 {
			t.Fatalf("state = lsn %d live %d, want 7 and 3", st.lsn, st.live)
		}
	})
}

func TestState_apply(t *testing.T) {
	st := newTestState(t, segmentRecords(), 0)

	steps := []struct {
		name       string
		op         op
		wantLive   int
		exists     map[uint64]bool
		tombstoned []uint64
	}{
		{"update a segment record shadows it", upsertOp(2, []float32{20, 0}, nil), 3,
			map[uint64]bool{1: true, 2: true, 3: true}, nil},
		{"delete a segment record leaves a tombstone", deleteOp(3), 2,
			map[uint64]bool{3: false}, []uint64{3}},
		{"insert a memtable-only record", upsertOp(4, []float32{4, 0}, nil), 3,
			map[uint64]bool{4: true}, []uint64{3}},
		{"delete a memtable-only record leaves no tombstone", deleteOp(4), 2,
			map[uint64]bool{4: false}, []uint64{3}},
		{"re-inserting a deleted segment record clears its tombstone", upsertOp(3, []float32{30, 0}, nil), 3,
			map[uint64]bool{3: true}, nil},
		{"upserting a live record twice counts it once", upsertOp(3, []float32{31, 0}, nil), 3,
			map[uint64]bool{3: true}, nil},
		{"deleting a record that does not exist changes nothing", deleteOp(99), 3,
			map[uint64]bool{99: false}, nil},
		{"delete a shadowed segment record", deleteOp(2), 2,
			map[uint64]bool{2: false}, []uint64{2}},
	}
	for _, step := range steps {
		if err := st.apply([]op{step.op}); err != nil {
			t.Fatalf("%s: apply: %v", step.name, err)
		}
		if st.live != step.wantLive {
			t.Fatalf("%s: live = %d, want %d", step.name, st.live, step.wantLive)
		}
		for id, want := range step.exists {
			if got := st.exists(id); got != want {
				t.Fatalf("%s: exists(%d) = %v, want %v", step.name, id, got, want)
			}
		}
		if got := slices.Sorted(maps.Keys(st.tombstones)); !slices.Equal(got, step.tombstoned) {
			t.Fatalf("%s: tombstones = %v, want %v", step.name, got, step.tombstoned)
		}
	}

	t.Run("records are stored as copies", func(t *testing.T) {
		vector, metadata := []float32{5, 5}, map[string]string{"k": "v"}
		_ = st.apply([]op{upsertOp(5, vector, metadata)})
		vector[0], metadata["k"] = 0, "changed"
		if rec := st.records[5]; rec.Vector[0] != 5 || rec.Metadata["k"] != "v" {
			t.Fatalf("stored record aliased the op: %+v", rec)
		}
	})

	t.Run("an invalid vector stops the batch", func(t *testing.T) {
		err := st.apply([]op{upsertOp(6, []float32{6, 6}, nil), upsertOp(7, []float32{1}, nil)})
		if err == nil {
			t.Fatal("expected dimension error")
		}
	})
}

func TestState_get(t *testing.T) {
	st := newTestState(t, segmentRecords(), 0)
	_ = st.apply([]op{upsertOp(2, []float32{20, 0}, map[string]string{"src": "mem"}), deleteOp(3)})

	tests := []struct {
		id     uint64
		found  bool
		vector []float32
		src    string
	}{
		{1, true, []float32{1, 0}, "seg"},  // segment record
		{2, true, []float32{20, 0}, "mem"}, // memtable shadows segment
		{3, false, nil, ""},                // tombstoned
		{9, false, nil, ""},                // never existed
	}
	for _, tt := range tests {
		rec, ok, err := st.get(tt.id)
		if err != nil || ok != tt.found {
			t.Fatalf("get(%d) = %v, %v", tt.id, ok, err)
		}
		if ok && (!slices.Equal(rec.Vector, tt.vector) || rec.Metadata["src"] != tt.src) {
			t.Fatalf("get(%d) = %+v", tt.id, rec)
		}
	}

	t.Run("results are copies", func(t *testing.T) {
		for _, id := range []uint64{1, 2} {
			rec, _, _ := st.get(id)
			rec.Vector[0], rec.Metadata["src"] = -1, "changed"
			if again, _, _ := st.get(id); again.Vector[0] == -1 || again.Metadata["src"] == "changed" {
				t.Fatalf("get(%d) returned shared data", id)
			}
		}
	})

	t.Run("without segment", func(t *testing.T) {
		if _, ok, err := newTestState(t, nil, 0).get(1); ok || err != nil {
			t.Fatalf("get = %v, %v", ok, err)
		}
	})

	t.Run("closed segment", func(t *testing.T) {
		closed := newTestState(t, segmentRecords(), 0)
		_ = closed.close()
		if _, _, err := closed.get(1); !errors.Is(err, diskann.ErrClosed) {
			t.Fatalf("get = %v, want ErrClosed", err)
		}
	})
}

func TestState_search(t *testing.T) {
	st := newTestState(t, segmentRecords(), 0)
	// Memtable: 2 moves far away, 3 is deleted, 4 is new and closest to the origin.
	_ = st.apply([]op{
		upsertOp(2, []float32{20, 0}, map[string]string{"src": "mem"}),
		deleteOp(3),
		upsertOp(4, []float32{0.5, 0}, map[string]string{"src": "mem"}),
	})
	query := []float32{0, 0}

	results, err := st.search(query, 10, nil)
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if got := resultIDs(results); !slices.Equal(got, []uint64{4, 1, 2}) {
		t.Fatalf("search ids = %v, want [4 1 2]", got)
	}
	if results[0].Distance != 0.25 || results[2].Distance != 400 {
		t.Fatalf("distances = %v, %v: shadowed record used its segment vector", results[0].Distance, results[2].Distance)
	}
	if results[0].Metadata["src"] != "mem" || results[1].Metadata["src"] != "seg" || results[2].Metadata["src"] != "mem" {
		t.Fatalf("metadata = %v %v %v", results[0].Metadata, results[1].Metadata, results[2].Metadata)
	}

	t.Run("k limits merged results", func(t *testing.T) {
		results, _ := st.search(query, 2, nil)
		if got := resultIDs(results); !slices.Equal(got, []uint64{4, 1}) {
			t.Fatalf("ids = %v", got)
		}
	})

	t.Run("skip applies to memtable and segment", func(t *testing.T) {
		results, _ := st.search(query, 10, func(id uint64) bool { return id == 4 || id == 1 })
		if got := resultIDs(results); !slices.Equal(got, []uint64{2}) {
			t.Fatalf("ids = %v", got)
		}
	})

	t.Run("k zero", func(t *testing.T) {
		if results, err := st.search(query, 0, nil); err != nil || results != nil {
			t.Fatalf("search = %v, %v", results, err)
		}
	})

	t.Run("without segment", func(t *testing.T) {
		mem := newTestState(t, nil, 0)
		_ = mem.apply([]op{upsertOp(1, []float32{1, 1}, nil)})
		if results, err := mem.search(query, 5, nil); err != nil || len(results) != 1 {
			t.Fatalf("search = %v, %v", results, err)
		}
	})

	t.Run("wrong query dimension", func(t *testing.T) {
		if _, err := st.search([]float32{1}, 1, nil); err == nil {
			t.Fatal("expected dimension error")
		}
	})

	t.Run("closed segment", func(t *testing.T) {
		closed := newTestState(t, segmentRecords(), 0)
		_ = closed.close()
		if _, err := closed.search(query, 1, nil); !errors.Is(err, diskann.ErrClosed) {
			t.Fatalf("search = %v, want ErrClosed", err)
		}
	})
}

func TestState_liveItems(t *testing.T) {
	st := newTestState(t, segmentRecords(), 0)
	_ = st.apply([]op{
		upsertOp(9, []float32{9, 0}, map[string]string{"src": "mem"}),
		upsertOp(2, []float32{20, 0}, nil),
		deleteOp(3),
		upsertOp(5, []float32{5, 0}, nil),
	})

	items, metadata, err := st.liveItems()
	if err != nil {
		t.Fatalf("liveItems: %v", err)
	}
	var ids []uint64
	for _, it := range items {
		ids = append(ids, it.ID)
	}
	// Unshadowed segment records in file order, then memtable records by ID.
	if !slices.Equal(ids, []uint64{1, 2, 5, 9}) {
		t.Fatalf("ids = %v, want [1 2 5 9]", ids)
	}
	if items[1].Vector[0] != 20 {
		t.Fatalf("record 2 vector = %v, want the memtable version", items[1].Vector)
	}
	if len(items) != st.live {
		t.Fatalf("%d items, live = %d", len(items), st.live)
	}
	want := map[uint64]map[string]string{1: {"src": "seg"}, 9: {"src": "mem"}}
	if !maps.EqualFunc(metadata, want, maps.Equal) {
		t.Fatalf("metadata = %v, want %v (empty metadata omitted)", metadata, want)
	}

	t.Run("empty", func(t *testing.T) {
		items, metadata, err := newTestState(t, nil, 0).liveItems()
		if err != nil || len(items) != 0 || len(metadata) != 0 {
			t.Fatalf("liveItems = %v, %v, %v", items, metadata, err)
		}
	})

	t.Run("closed segment", func(t *testing.T) {
		closed := newTestState(t, segmentRecords(), 0)
		_ = closed.close()
		if _, _, err := closed.liveItems(); !errors.Is(err, diskann.ErrClosed) {
			t.Fatalf("liveItems = %v, want ErrClosed", err)
		}
	})
}

func TestTopK(t *testing.T) {
	results := []Result{
		{ID: 5, Distance: 2},
		{ID: 3, Distance: 1},
		{ID: 1, Distance: 2},
		{ID: 3, Distance: 1}, // exact duplicate
		{ID: 2, Distance: 0.5},
	}
	tests := []struct {
		name string
		k    int
		want []uint64
	}{
		{"orders by distance then ID", 10, []uint64{2, 3, 3, 1, 5}},
		{"keeps the first k", 3, []uint64{2, 3, 3}},
		{"zero k", 0, nil},
		{"negative k", -1, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := topK(slices.Clone(results), tt.k)
			if ids := resultIDs(got); !slices.Equal(ids, tt.want) && !(len(ids) == 0 && tt.want == nil) {
				t.Fatalf("topK = %v, want %v", ids, tt.want)
			}
		})
	}
}

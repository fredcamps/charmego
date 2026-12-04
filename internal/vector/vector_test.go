package vector

import (
	"cmp"
	"errors"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/fredcamps/charmego/internal/vector/diskann"
	"github.com/fredcamps/charmego/internal/vector/distance"
	"github.com/fredcamps/charmego/internal/vector/wal"
)

func testOptions(dim int, metric distance.Metric) Options {
	return Options{Dim: dim, Metric: metric, M: 8, EfConstruction: 64, R: 16, BuildL: 32, SearchL: 32, Seed: 1}
}

func openDB(t *testing.T, dir string, opts Options) *DB {
	t.Helper()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func randomVector(rng *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	for d := range v {
		v[d] = float32(rng.NormFloat64())
	}
	return v
}

func mustGet(t *testing.T, db *DB, id uint64) Record {
	t.Helper()
	rec, err := db.Get(id)
	if err != nil {
		t.Fatalf("Get(%d): %v", id, err)
	}
	return rec
}

func assertMissing(t *testing.T, db *DB, id uint64) {
	t.Helper()
	if _, err := db.Get(id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(%d) = %v, want ErrNotFound", id, err)
	}
}

// --- Open ---

func TestOpen_errors(t *testing.T) {
	t.Run("invalid options", func(t *testing.T) {
		for _, opts := range []Options{{Dim: 0}, {Dim: 2, Metric: 9}} {
			if _, err := Open(t.TempDir(), opts); err == nil {
				t.Fatalf("Open(%+v) succeeded", opts)
			}
		}
	})

	t.Run("directory is a file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "file")
		_ = os.WriteFile(path, nil, 0o600)
		if _, err := Open(path, testOptions(2, distance.L2)); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("segment with other dimension", func(t *testing.T) {
		dir := t.TempDir()
		db := openDB(t, dir, testOptions(2, distance.L2))
		_ = db.Insert(1, []float32{1, 2}, nil)
		_ = db.Checkpoint()
		_ = db.Close()
		if _, err := Open(dir, testOptions(3, distance.L2)); err == nil {
			t.Fatal("expected dimension mismatch error")
		}
	})

	t.Run("corrupt segment", func(t *testing.T) {
		dir := t.TempDir()
		_ = os.WriteFile(filepath.Join(dir, segmentFile), []byte("garbage that is long enough for a header....................................."), 0o600)
		if _, err := Open(dir, testOptions(2, distance.L2)); !errors.Is(err, diskann.ErrCorrupt) {
			t.Fatalf("Open = %v, want ErrCorrupt", err)
		}
	})

	t.Run("undecodable log record", func(t *testing.T) {
		dir := t.TempDir()
		log, _ := wal.Open(filepath.Join(dir, walFile))
		_ = log.Append(1, []byte{1, 9})
		_ = log.Close()
		if _, err := Open(dir, testOptions(2, distance.L2)); !errors.Is(err, errCorruptRecord) {
			t.Fatalf("Open = %v, want corrupt record", err)
		}
	})

	t.Run("unappliable log record", func(t *testing.T) {
		dir := t.TempDir()
		log, _ := wal.Open(filepath.Join(dir, walFile))
		_ = log.Append(1, encodeOps([]op{{kind: opUpsert, record: Record{ID: 1, Vector: []float32{1}}}}))
		_ = log.Close()
		if _, err := Open(dir, testOptions(2, distance.L2)); err == nil {
			t.Fatal("expected replay error")
		}
	})
}

// --- Single-operation writes and reads ---

func TestDB_CRUD(t *testing.T) {
	// Every scenario runs with the base records in the memtable and again in
	// the DiskANN segment, so shadowing and tombstones are covered.
	for _, checkpoint := range []bool{false, true} {
		name := "memtable"
		if checkpoint {
			name = "segment"
		}
		t.Run(name, func(t *testing.T) {
			db := openDB(t, t.TempDir(), testOptions(3, distance.L2))
			if err := db.Insert(1, []float32{1, 0, 0}, map[string]string{"color": "red"}); err != nil {
				t.Fatalf("Insert: %v", err)
			}
			_ = db.Insert(2, []float32{0, 1, 0}, nil)
			if checkpoint {
				if err := db.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint: %v", err)
				}
			}

			rec := mustGet(t, db, 1)
			if !slices.Equal(rec.Vector, []float32{1, 0, 0}) || rec.Metadata["color"] != "red" {
				t.Fatalf("Get(1) = %+v", rec)
			}
			if err := db.Insert(1, []float32{0, 0, 1}, nil); !errors.Is(err, ErrExists) {
				t.Fatalf("Insert duplicate = %v", err)
			}
			if err := db.Update(3, []float32{0, 0, 1}, nil); !errors.Is(err, ErrNotFound) {
				t.Fatalf("Update missing = %v", err)
			}
			if err := db.Update(1, []float32{5, 5, 5}, map[string]string{"color": "blue"}); err != nil {
				t.Fatalf("Update: %v", err)
			}
			if rec := mustGet(t, db, 1); rec.Vector[0] != 5 || rec.Metadata["color"] != "blue" {
				t.Fatalf("Get after Update = %+v", rec)
			}
			if err := db.Upsert(3, []float32{0, 0, 3}, nil); err != nil {
				t.Fatalf("Upsert new: %v", err)
			}
			if err := db.Upsert(2, []float32{0, 2, 0}, nil); err != nil {
				t.Fatalf("Upsert existing: %v", err)
			}
			if db.Len() != 3 {
				t.Fatalf("Len = %d, want 3", db.Len())
			}

			if err := db.Delete(2); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if err := db.Delete(2); !errors.Is(err, ErrNotFound) {
				t.Fatalf("Delete twice = %v", err)
			}
			assertMissing(t, db, 2)
			if db.Len() != 2 {
				t.Fatalf("Len = %d, want 2", db.Len())
			}

			// A deleted ID can be inserted again.
			if err := db.Insert(2, []float32{9, 9, 9}, nil); err != nil {
				t.Fatalf("re-Insert: %v", err)
			}
			if rec := mustGet(t, db, 2); rec.Vector[0] != 9 {
				t.Fatalf("re-inserted vector = %v", rec.Vector)
			}

			results, err := db.Search([]float32{5, 5, 5}, 10)
			if err != nil {
				t.Fatalf("Search: %v", err)
			}
			if len(results) != 3 || results[0].ID != 1 || results[0].Distance != 0 || results[0].Metadata["color"] != "blue" {
				t.Fatalf("Search = %+v", results)
			}
		})
	}
}

func TestDB_validation(t *testing.T) {
	db := openDB(t, t.TempDir(), testOptions(2, distance.Cosine))
	nan, inf := float32(math.NaN()), float32(math.Inf(1))
	tests := []struct {
		name   string
		vector []float32
		want   error
	}{
		{"wrong dimension", []float32{1}, ErrDimension},
		{"NaN", []float32{nan, 1}, ErrInvalidVector},
		{"infinity", []float32{1, inf}, ErrInvalidVector},
		{"zero vector under cosine", []float32{0, 0}, ErrInvalidVector},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := db.Insert(1, tt.vector, nil); !errors.Is(err, tt.want) {
				t.Fatalf("Insert = %v, want %v", err, tt.want)
			}
			if _, err := db.Search(tt.vector, 1); !errors.Is(err, tt.want) {
				t.Fatalf("Search = %v, want %v", err, tt.want)
			}
		})
	}
	if db.Len() != 0 {
		t.Fatal("invalid writes must not be stored")
	}
	if got, err := db.Search([]float32{1, 1}, 0); err != nil || got != nil {
		t.Fatalf("Search k=0 = %v, %v", got, err)
	}
}

func TestDB_recordsAreCopies(t *testing.T) {
	db := openDB(t, t.TempDir(), testOptions(2, distance.L2))
	vector, metadata := []float32{1, 2}, map[string]string{"k": "v"}
	_ = db.Insert(1, vector, metadata)
	vector[0], metadata["k"] = 99, "changed"

	rec := mustGet(t, db, 1)
	if rec.Vector[0] != 1 || rec.Metadata["k"] != "v" {
		t.Fatalf("stored record changed with caller's input: %+v", rec)
	}
	rec.Vector[0], rec.Metadata["k"] = 42, "x"
	if again := mustGet(t, db, 1); again.Vector[0] != 1 || again.Metadata["k"] != "v" {
		t.Fatalf("stored record changed through Get result: %+v", again)
	}
}

func TestDB_Search(t *testing.T) {
	for _, metric := range []distance.Metric{distance.L2, distance.Cosine, distance.InnerProduct} {
		t.Run(metric.String(), func(t *testing.T) {
			const dim, k = 12, 10
			rng := rand.New(rand.NewPCG(5, 6))
			db := openDB(t, t.TempDir(), testOptions(dim, metric))
			live := make(map[uint64][]float32)

			// 200 records on disk, then a memtable that updates, deletes and
			// adds records on top of them.
			for id := range uint64(200) {
				live[id] = randomVector(rng, dim)
				_ = db.Insert(id, live[id], map[string]string{"id": "seg"})
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			for id := uint64(0); id < 30; id++ {
				live[id] = randomVector(rng, dim)
				_ = db.Update(id, live[id], map[string]string{"id": "mem"})
			}
			for id := uint64(30); id < 60; id++ {
				delete(live, id)
				_ = db.Delete(id)
			}
			for id := uint64(200); id < 300; id++ {
				live[id] = randomVector(rng, dim)
				_ = db.Insert(id, live[id], map[string]string{"id": "mem"})
			}
			for id := uint64(290); id < 300; id++ {
				delete(live, id)
				_ = db.Delete(id)
			}
			if db.Len() != len(live) {
				t.Fatalf("Len = %d, want %d", db.Len(), len(live))
			}

			dist := metric.Func()
			var hits, total int
			for range 30 {
				query := randomVector(rng, dim)
				results, err := db.Search(query, k)
				if err != nil {
					t.Fatalf("Search: %v", err)
				}
				if len(results) != k {
					t.Fatalf("got %d results", len(results))
				}
				for _, r := range results {
					vector, ok := live[r.ID]
					if !ok {
						t.Fatalf("deleted record %d returned", r.ID)
					}
					if math.Abs(float64(r.Distance-dist(query, vector))) > 1e-5 {
						t.Fatalf("record %d returned with a stale vector", r.ID)
					}
					wantTag := "seg"
					if r.ID < 30 || r.ID >= 200 {
						wantTag = "mem"
					}
					if r.Metadata["id"] != wantTag {
						t.Fatalf("record %d metadata = %v", r.ID, r.Metadata)
					}
				}

				ids := slices.Collect(func(yield func(uint64) bool) {
					for id := range live {
						if !yield(id) {
							return
						}
					}
				})
				slices.SortFunc(ids, func(a, b uint64) int {
					return cmp.Or(cmp.Compare(dist(query, live[a]), dist(query, live[b])), cmp.Compare(a, b))
				})
				for _, r := range results {
					if slices.Contains(ids[:k], r.ID) {
						hits++
					}
				}
				total += k
			}
			if recall := float64(hits) / float64(total); recall < 0.9 {
				t.Fatalf("recall@%d = %.3f, want >= 0.9", k, recall)
			}
		})
	}
}

// --- Durability ---

func TestDB_durability(t *testing.T) {
	opts := testOptions(3, distance.L2)

	t.Run("log replay", func(t *testing.T) {
		dir := t.TempDir()
		db := openDB(t, dir, opts)
		_ = db.Insert(1, []float32{1, 2, 3}, map[string]string{"a": "b"})
		_ = db.Insert(2, []float32{4, 5, 6}, nil)
		_ = db.Delete(2)
		_ = db.Close()

		db = openDB(t, dir, opts)
		if rec := mustGet(t, db, 1); rec.Vector[2] != 3 || rec.Metadata["a"] != "b" {
			t.Fatalf("replayed record = %+v", rec)
		}
		assertMissing(t, db, 2)
		if db.Len() != 1 {
			t.Fatalf("Len = %d, want 1", db.Len())
		}
	})

	t.Run("segment plus log", func(t *testing.T) {
		dir := t.TempDir()
		db := openDB(t, dir, opts)
		_ = db.Insert(1, []float32{1, 1, 1}, map[string]string{"on": "disk"})
		_ = db.Insert(2, []float32{2, 2, 2}, nil)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		_ = db.Delete(1)
		_ = db.Insert(3, []float32{3, 3, 3}, nil)
		_ = db.Close()

		db = openDB(t, dir, opts)
		assertMissing(t, db, 1)
		mustGet(t, db, 2)
		mustGet(t, db, 3)
		if db.Len() != 2 {
			t.Fatalf("Len = %d, want 2", db.Len())
		}

		// Compacting again purges the tombstone from disk.
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("second Checkpoint: %v", err)
		}
		_ = db.Close()
		segment, err := diskann.Open(filepath.Join(dir, segmentFile))
		if err != nil {
			t.Fatalf("open segment: %v", err)
		}
		defer segment.Close()
		if segment.Len() != 2 || segment.Has(1) {
			t.Fatalf("segment has %d records, has(1)=%v", segment.Len(), segment.Has(1))
		}
	})

	t.Run("crash between segment install and log reset", func(t *testing.T) {
		dir := t.TempDir()
		db := openDB(t, dir, opts)
		_ = db.Insert(1, []float32{1, 1, 1}, nil)
		_ = db.Insert(2, []float32{2, 2, 2}, nil)
		_ = db.Delete(1)
		staleLog, _ := os.ReadFile(filepath.Join(dir, walFile))
		_ = db.Checkpoint()
		_ = db.Close()

		// Put back the log the checkpoint had emptied, as if the process died
		// right after renaming the new segment into place.
		_ = os.WriteFile(filepath.Join(dir, walFile), staleLog, 0o600)

		db = openDB(t, dir, opts)
		assertMissing(t, db, 1)
		mustGet(t, db, 2)
		if db.Len() != 1 {
			t.Fatalf("Len = %d, want 1: replay applied operations twice", db.Len())
		}
		if err := db.Insert(5, []float32{5, 5, 5}, nil); err != nil {
			t.Fatalf("Insert after recovery: %v", err)
		}
	})

	t.Run("torn log tail and leftover temp files", func(t *testing.T) {
		dir := t.TempDir()
		db := openDB(t, dir, opts)
		_ = db.Insert(1, []float32{1, 1, 1}, nil)
		_ = db.Close()

		f, _ := os.OpenFile(filepath.Join(dir, walFile), os.O_APPEND|os.O_WRONLY, 0)
		_, _ = f.Write([]byte{9, 0, 0, 0, 1, 2})
		_ = f.Close()
		leftover := filepath.Join(dir, segmentFile+".tmp-123")
		_ = os.WriteFile(leftover, []byte("partial"), 0o600)

		db = openDB(t, dir, opts)
		mustGet(t, db, 1)
		if _, err := os.Stat(leftover); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("leftover temporary segment not removed")
		}
		if err := db.Insert(2, []float32{2, 2, 2}, nil); err != nil {
			t.Fatalf("Insert after torn tail: %v", err)
		}
	})

	t.Run("failed log append aborts the commit", func(t *testing.T) {
		db := openDB(t, t.TempDir(), opts)
		_ = db.Insert(1, []float32{1, 1, 1}, nil)
		_ = db.log.Close()

		if err := db.Insert(2, []float32{2, 2, 2}, nil); !errors.Is(err, wal.ErrClosed) {
			t.Fatalf("Insert = %v, want log error", err)
		}
		assertMissing(t, db, 2)
		if db.Len() != 1 {
			t.Fatalf("Len = %d, want 1", db.Len())
		}
	})

	t.Run("everything deleted", func(t *testing.T) {
		dir := t.TempDir()
		db := openDB(t, dir, opts)
		_ = db.Insert(1, []float32{1, 1, 1}, nil)
		_ = db.Checkpoint()
		_ = db.Delete(1)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		_ = db.Close()

		db = openDB(t, dir, opts)
		if got, err := db.Search([]float32{1, 1, 1}, 3); err != nil || len(got) != 0 || db.Len() != 0 {
			t.Fatalf("empty database: %v, %v, len %d", got, err, db.Len())
		}
	})
}

func TestDB_Checkpoint(t *testing.T) {
	opts := testOptions(2, distance.L2)

	t.Run("no changes is a no-op", func(t *testing.T) {
		dir := t.TempDir()
		db := openDB(t, dir, opts)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint empty: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, segmentFile)); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("empty checkpoint wrote a segment")
		}
		_ = db.Insert(1, []float32{1, 1}, nil)
		_ = db.Checkpoint()
		info, _ := os.Stat(filepath.Join(dir, segmentFile))
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint unchanged: %v", err)
		}
		if again, _ := os.Stat(filepath.Join(dir, segmentFile)); !os.SameFile(info, again) {
			t.Fatal("unchanged checkpoint rewrote the segment")
		}
	})

	t.Run("failure keeps committed state", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("permissions are not enforced for root")
		}
		dir := t.TempDir()
		db := openDB(t, dir, opts)
		_ = db.Insert(1, []float32{1, 1}, nil)

		_ = os.Chmod(dir, 0o500)
		err := db.Checkpoint()
		_ = os.Chmod(dir, 0o700)
		if err == nil {
			t.Fatal("expected checkpoint error in read-only directory")
		}
		mustGet(t, db, 1)
		if err := db.Insert(2, []float32{2, 2}, nil); err != nil {
			t.Fatalf("Insert after failed checkpoint: %v", err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("retry Checkpoint: %v", err)
		}
	})
}

func TestDB_closed(t *testing.T) {
	db := openDB(t, t.TempDir(), testOptions(2, distance.L2))
	_ = db.Insert(1, []float32{1, 1}, nil)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	if _, err := db.Begin(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Begin = %v", err)
	}
	if err := db.Insert(2, []float32{1, 1}, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Insert = %v", err)
	}
	if _, err := db.Get(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get = %v", err)
	}
	if _, err := db.Search([]float32{1, 1}, 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Search = %v", err)
	}
	if err := db.Checkpoint(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Checkpoint = %v", err)
	}
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestDB_ScanMetadata(t *testing.T) {
	db := openDB(t, t.TempDir(), testOptions(2, distance.L2))
	mustDo(t, db.Insert(1, []float32{1, 0}, map[string]string{"k": "segment"}))
	mustDo(t, db.Insert(2, []float32{0, 1}, nil))
	mustDo(t, db.Insert(3, []float32{1, 1}, map[string]string{"k": "shadowed"}))
	mustDo(t, db.Checkpoint())
	mustDo(t, db.Upsert(3, []float32{1, 1}, map[string]string{"k": "memtable"}))
	mustDo(t, db.Delete(2))
	mustDo(t, db.Insert(4, []float32{2, 2}, map[string]string{"k": "new"}))

	got := map[uint64]string{}
	err := db.ScanMetadata(func(id uint64, md map[string]string) error {
		got[id] = md["k"]
		md["k"] = "mutated"
		return nil
	})
	mustDo(t, err)
	want := map[uint64]string{1: "segment", 3: "memtable", 4: "new"}
	if !maps.Equal(got, want) {
		t.Fatalf("ScanMetadata = %v, want %v", got, want)
	}
	if rec, _ := db.Get(1); rec.Metadata["k"] != "segment" {
		t.Fatal("ScanMetadata exposed stored metadata")
	}

	stop := errors.New("stop")
	for _, failAt := range []uint64{1, 4} {
		err := db.ScanMetadata(func(id uint64, _ map[string]string) error {
			if id == failAt {
				return stop
			}
			return nil
		})
		if !errors.Is(err, stop) {
			t.Fatalf("stop at %d: err = %v", failAt, err)
		}
	}

	mustDo(t, db.Close())
	if err := db.ScanMetadata(func(uint64, map[string]string) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed: err = %v", err)
	}
}

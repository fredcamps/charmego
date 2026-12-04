package diskann

import (
	"cmp"
	"errors"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/fredcamps/charmego/internal/vector/distance"
)

func randomItems(n, dim int, seed uint64) []Item {
	rng := rand.New(rand.NewPCG(seed, seed+1))
	items := make([]Item, n)
	for i := range items {
		v := make([]float32, dim)
		for d := range v {
			v[d] = float32(rng.NormFloat64())
		}
		items[i] = Item{ID: uint64(1000 + i), Vector: v}
	}
	return items
}

func bruteForce(items []Item, query []float32, k int, dist distance.Func) []uint64 {
	sorted := slices.Clone(items)
	slices.SortFunc(sorted, func(a, b Item) int {
		return cmp.Or(cmp.Compare(dist(query, a.Vector), dist(query, b.Vector)), cmp.Compare(a.ID, b.ID))
	})
	ids := make([]uint64, 0, k)
	for _, it := range sorted[:min(k, len(sorted))] {
		ids = append(ids, it.ID)
	}
	return ids
}

func buildAndOpen(t *testing.T, cfg Config, items []Item, lsn uint64, extra []byte) (*Index, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "segment.dann")
	if err := Build(path, cfg, items, lsn, extra); err != nil {
		t.Fatalf("Build: %v", err)
	}
	x, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = x.Close() })
	return x, path
}

func TestIndex_SearchRecall(t *testing.T) {
	for _, metric := range []distance.Metric{distance.L2, distance.Cosine, distance.InnerProduct} {
		t.Run(metric.String(), func(t *testing.T) {
			const n, dim, k = 600, 16, 10
			items := randomItems(n, dim, 1)
			x, _ := buildAndOpen(t, Config{Dim: dim, Metric: metric, R: 24, L: 48, Seed: 3}, items, 0, nil)

			var total float64
			queries := randomItems(40, dim, 2)
			for _, q := range queries {
				got, err := x.Search(q.Vector, k, 40, nil)
				if err != nil {
					t.Fatalf("Search: %v", err)
				}
				if len(got) != k || !slices.IsSortedFunc(got, func(a, b Result) int { return cmp.Compare(a.Distance, b.Distance) }) {
					t.Fatalf("got %d unsorted results", len(got))
				}
				want := bruteForce(items, q.Vector, k, metric.Func())
				for _, r := range got {
					if slices.Contains(want, r.ID) {
						total++
					}
				}
			}
			if avg := total / float64(len(queries)*k); avg < 0.9 {
				t.Fatalf("recall@%d = %.3f, want >= 0.9", k, avg)
			}
		})
	}
}

func TestIndex_accessors(t *testing.T) {
	items := randomItems(50, 4, 5)
	x, _ := buildAndOpen(t, Config{Dim: 4, Metric: distance.L2, R: 8}, items, 42, []byte("meta"))

	if x.Len() != 50 || x.Dim() != 4 || x.Metric() != distance.L2 || x.LSN() != 42 || string(x.Extra()) != "meta" {
		t.Fatalf("accessors: len=%d dim=%d metric=%v lsn=%d extra=%q", x.Len(), x.Dim(), x.Metric(), x.LSN(), x.Extra())
	}
	if !x.Has(items[3].ID) || x.Has(1) {
		t.Fatal("Has reports wrong membership")
	}
	v, ok, err := x.Get(items[3].ID)
	if err != nil || !ok || !slices.Equal(v, items[3].Vector) {
		t.Fatalf("Get = %v, %v, %v", v, ok, err)
	}
	if _, ok, err := x.Get(1); ok || err != nil {
		t.Fatalf("Get missing = %v, %v", ok, err)
	}

	var scanned []uint64
	err = x.Scan(func(id uint64, vector []float32) error {
		scanned = append(scanned, id)
		return nil
	})
	if err != nil || len(scanned) != 50 || scanned[0] != items[0].ID {
		t.Fatalf("Scan = %d ids, %v", len(scanned), err)
	}
	stop := errors.New("stop")
	if err := x.Scan(func(uint64, []float32) error { return stop }); !errors.Is(err, stop) {
		t.Fatalf("Scan error = %v", err)
	}
}

func TestIndex_SearchEdgeCases(t *testing.T) {
	items := randomItems(100, 4, 6)
	x, _ := buildAndOpen(t, Config{Dim: 4, Metric: distance.L2, R: 8, L: 16}, items, 0, nil)

	if _, err := x.Search([]float32{1}, 1, 10, nil); !errors.Is(err, ErrDimension) {
		t.Fatalf("wrong dim = %v", err)
	}
	if got, _ := x.Search(items[0].Vector, 0, 10, nil); got != nil {
		t.Fatalf("k=0 = %v", got)
	}
	got, _ := x.Search(items[0].Vector, 1, 10, nil)
	if len(got) != 1 || got[0].ID != items[0].ID || got[0].Distance != 0 {
		t.Fatalf("exact match = %+v", got)
	}
	if got, _ := x.Search(items[0].Vector, 500, 10, nil); len(got) != 100 {
		t.Fatalf("k>n returned %d", len(got))
	}

	// Skipping most items still yields k results when they exist.
	skip := func(id uint64) bool { return id < 1090 }
	got, _ = x.Search(items[0].Vector, 5, 5, skip)
	if len(got) != 5 {
		t.Fatalf("got %d results, want 5", len(got))
	}
	for _, r := range got {
		if skip(r.ID) {
			t.Fatalf("skipped id %d returned", r.ID)
		}
	}
}

func TestBuild_empty(t *testing.T) {
	x, _ := buildAndOpen(t, Config{Dim: 3, Metric: distance.Cosine}, nil, 9, nil)
	if x.Len() != 0 || x.LSN() != 9 {
		t.Fatalf("empty index: len=%d lsn=%d", x.Len(), x.LSN())
	}
	if got, err := x.Search([]float32{1, 0, 0}, 3, 10, nil); err != nil || got != nil {
		t.Fatalf("Search empty = %v, %v", got, err)
	}
}

func TestBuild_singleItem(t *testing.T) {
	x, _ := buildAndOpen(t, Config{Dim: 2, Metric: distance.L2}, []Item{{ID: 7, Vector: []float32{1, 2}}}, 0, nil)
	got, err := x.Search([]float32{0, 0}, 3, 10, nil)
	if err != nil || len(got) != 1 || got[0].ID != 7 {
		t.Fatalf("Search = %+v, %v", got, err)
	}
}

func TestBuild_errors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.dann")
	tests := []struct {
		name  string
		cfg   Config
		items []Item
	}{
		{"zero dimension", Config{Metric: distance.L2}, nil},
		{"invalid metric", Config{Dim: 2}, nil},
		{"wrong vector length", Config{Dim: 2, Metric: distance.L2}, []Item{{ID: 1, Vector: []float32{1}}}},
		{"duplicate id", Config{Dim: 1, Metric: distance.L2}, []Item{{ID: 1, Vector: []float32{1}}, {ID: 1, Vector: []float32{2}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := Build(path, tt.cfg, tt.items, 0, nil); err == nil {
				t.Fatal("expected error")
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("failed build must not create the file")
			}
		})
	}

	if err := Build(filepath.Join(t.TempDir(), "missing", "x.dann"), Config{Dim: 1, Metric: distance.L2}, nil, 0, nil); err == nil {
		t.Fatal("expected error for missing directory")
	}
}

func TestBuild_replacesAtomically(t *testing.T) {
	cfg := Config{Dim: 2, Metric: distance.L2}
	x, path := buildAndOpen(t, cfg, []Item{{ID: 1, Vector: []float32{1, 1}}}, 1, nil)

	if err := Build(path, cfg, []Item{{ID: 2, Vector: []float32{2, 2}}, {ID: 3, Vector: []float32{3, 3}}}, 2, nil); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	// The open index keeps reading the old file.
	if v, ok, err := x.Get(1); err != nil || !ok || v[0] != 1 {
		t.Fatalf("old index Get = %v, %v, %v", v, ok, err)
	}
	y, err := Open(path)
	if err != nil {
		t.Fatalf("Open rebuilt: %v", err)
	}
	defer y.Close()
	if y.Len() != 2 || y.LSN() != 2 {
		t.Fatalf("rebuilt index: len=%d lsn=%d", y.Len(), y.LSN())
	}
	if leftovers, _ := filepath.Glob(path + ".tmp-*"); len(leftovers) != 0 {
		t.Fatalf("temporary files left: %v", leftovers)
	}
}

func TestOpen_corrupt(t *testing.T) {
	cfg := Config{Dim: 2, Metric: distance.L2}
	dir := t.TempDir()
	good := filepath.Join(dir, "good.dann")
	if err := Build(good, cfg, randomItems(10, 2, 1), 0, nil); err != nil {
		t.Fatalf("Build: %v", err)
	}
	data, _ := os.ReadFile(good)

	write := func(name string, content []byte) string {
		path := filepath.Join(dir, name)
		_ = os.WriteFile(path, content, 0o600)
		return path
	}
	flipped := slices.Clone(data)
	flipped[headerSize+3] ^= 0xff

	for name, path := range map[string]string{
		"flipped byte": write("flipped.dann", flipped),
		"truncated":    write("truncated.dann", data[:len(data)-10]),
		"tiny":         write("tiny.dann", data[:10]),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Open(path); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Open = %v, want ErrCorrupt", err)
			}
		})
	}

	t.Run("bad header with valid checksum", func(t *testing.T) {
		path := filepath.Join(dir, "badheader.dann")
		if err := Build(path, cfg, nil, 0, nil); err != nil {
			t.Fatalf("Build: %v", err)
		}
		raw, _ := os.ReadFile(path)
		raw[0] = 'X'
		rewriteChecksum(raw)
		_ = os.WriteFile(path, raw, 0o600)
		if _, err := Open(path); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "unknown format") {
			t.Fatalf("Open = %v", err)
		}

		raw[0] = 'C'
		raw[16] = 0 // dim 0
		rewriteChecksum(raw)
		_ = os.WriteFile(path, raw, 0o600)
		if _, err := Open(path); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "inconsistent") {
			t.Fatalf("Open = %v", err)
		}
	})

	if _, err := Open(filepath.Join(dir, "missing.dann")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Open missing = %v", err)
	}
}

func rewriteChecksum(raw []byte) {
	sum := crc32.Checksum(raw[:len(raw)-4], crcTable)
	raw[len(raw)-4] = byte(sum)
	raw[len(raw)-3] = byte(sum >> 8)
	raw[len(raw)-2] = byte(sum >> 16)
	raw[len(raw)-1] = byte(sum >> 24)
}

func TestIndex_closed(t *testing.T) {
	items := randomItems(5, 2, 1)
	x, _ := buildAndOpen(t, Config{Dim: 2, Metric: distance.L2}, items, 0, nil)
	if err := x.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := x.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := x.Search(items[0].Vector, 1, 4, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Search = %v", err)
	}
	if _, _, err := x.Get(items[0].ID); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get = %v", err)
	}
	if err := x.Scan(func(uint64, []float32) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Scan = %v", err)
	}
}

func TestIndex_concurrentSearch(t *testing.T) {
	items := randomItems(200, 8, 2)
	x, _ := buildAndOpen(t, Config{Dim: 8, Metric: distance.L2, R: 16, L: 32}, items, 0, nil)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 20 {
				if _, err := x.Search(items[(i*20+j)%200].Vector, 5, 20, nil); err != nil {
					t.Errorf("Search: %v", err)
				}
			}
		})
	}
	wg.Wait()
}

package hnsw

import (
	"cmp"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/fredcamps/charmego/internal/vector/distance"
)

func randomVectors(n, dim int, seed uint64) [][]float32 {
	rng := rand.New(rand.NewPCG(seed, seed+1))
	out := make([][]float32, n)
	for i := range out {
		out[i] = make([]float32, dim)
		for d := range out[i] {
			out[i][d] = float32(rng.NormFloat64())
		}
	}
	return out
}

// bruteForce returns the IDs of the k vectors nearest to query.
func bruteForce(vectors map[uint64][]float32, query []float32, k int, dist distance.Func) []uint64 {
	ids := make([]uint64, 0, len(vectors))
	for id := range vectors {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b uint64) int {
		da, db := dist(query, vectors[a]), dist(query, vectors[b])
		switch {
		case da < db:
			return -1
		case da > db:
			return 1
		}
		return int(a) - int(b)
	})
	return ids[:min(k, len(ids))]
}

func recall(got []Result, want []uint64) float64 {
	hits := 0
	for _, r := range got {
		if slices.Contains(want, r.ID) {
			hits++
		}
	}
	return float64(hits) / float64(len(want))
}

func newIndex(t *testing.T, dim int, metric distance.Metric) *Index {
	t.Helper()
	x, err := New(Config{Dim: dim, Metric: metric, M: 12, EfConstruction: 100, Seed: 7})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return x
}

func TestNew(t *testing.T) {
	for _, cfg := range []Config{{Dim: 0, Metric: distance.L2}, {Dim: 4, Metric: 0}} {
		if _, err := New(cfg); err == nil {
			t.Fatalf("New(%+v) succeeded", cfg)
		}
	}
	x, err := New(Config{Dim: 4, Metric: distance.L2})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if x.cfg.M != DefaultM || x.cfg.EfConstruction != DefaultEfConstruction || x.cfg.EfSearch != DefaultEfSearch {
		t.Fatalf("defaults not applied: %+v", x.cfg)
	}
}

func TestIndex_SearchRecall(t *testing.T) {
	for _, metric := range []distance.Metric{distance.L2, distance.Cosine, distance.InnerProduct} {
		t.Run(metric.String(), func(t *testing.T) {
			const n, dim, k = 800, 16, 10
			x := newIndex(t, dim, metric)
			vectors := make(map[uint64][]float32, n)
			for i, v := range randomVectors(n, dim, 1) {
				vectors[uint64(i)] = v
				if err := x.Upsert(uint64(i), v); err != nil {
					t.Fatalf("Upsert: %v", err)
				}
			}

			var total float64
			queries := randomVectors(50, dim, 2)
			for _, q := range queries {
				got, err := x.Search(q, k, nil)
				if err != nil {
					t.Fatalf("Search: %v", err)
				}
				if len(got) != k || !slices.IsSortedFunc(got, func(a, b Result) int {
					return cmp.Compare(a.Distance, b.Distance)
				}) {
					t.Fatalf("got %d unsorted results", len(got))
				}
				total += recall(got, bruteForce(vectors, q, k, metric.Func()))
			}
			if avg := total / float64(len(queries)); avg < 0.9 {
				t.Fatalf("recall@%d = %.3f, want >= 0.9", k, avg)
			}
		})
	}
}

func TestIndex_UpsertDeleteGet(t *testing.T) {
	x := newIndex(t, 2, distance.L2)
	_ = x.Upsert(1, []float32{0, 0})
	_ = x.Upsert(2, []float32{10, 10})
	_ = x.Upsert(1, []float32{20, 20}) // replace

	if x.Len() != 2 {
		t.Fatalf("Len = %d, want 2", x.Len())
	}
	if v, ok := x.Get(1); !ok || !slices.Equal(v, []float32{20, 20}) {
		t.Fatalf("Get(1) = %v, %v", v, ok)
	}
	got, _ := x.Search([]float32{0, 0}, 2, nil)
	if len(got) != 2 || got[0].ID != 2 || got[1].ID != 1 {
		t.Fatalf("Search after replace = %+v", got)
	}

	if !x.Delete(2) || x.Delete(2) {
		t.Fatal("Delete should report existence once")
	}
	if _, ok := x.Get(2); ok {
		t.Fatal("deleted vector still readable")
	}
	got, _ = x.Search([]float32{0, 0}, 5, nil)
	if len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("Search after delete = %+v", got)
	}
}

func TestIndex_SearchEdgeCases(t *testing.T) {
	x := newIndex(t, 3, distance.L2)
	if got, err := x.Search([]float32{0, 0, 0}, 3, nil); err != nil || got != nil {
		t.Fatalf("empty index Search = %v, %v", got, err)
	}
	if err := x.Upsert(1, []float32{1}); !errors.Is(err, ErrDimension) {
		t.Fatalf("Upsert wrong dim = %v", err)
	}
	if _, err := x.Search([]float32{1}, 1, nil); !errors.Is(err, ErrDimension) {
		t.Fatalf("Search wrong dim = %v", err)
	}

	for i, v := range randomVectors(200, 3, 3) {
		_ = x.Upsert(uint64(i), v)
	}
	if got, _ := x.Search([]float32{0, 0, 0}, 0, nil); got != nil {
		t.Fatalf("k=0 Search = %v", got)
	}
	if got, _ := x.Search([]float32{0, 0, 0}, 500, nil); len(got) != 200 {
		t.Fatalf("k>n returned %d, want 200", len(got))
	}

	// Skipping or deleting most vectors still yields k results when they exist.
	for i := range 150 {
		x.Delete(uint64(i))
	}
	got, _ := x.Search([]float32{0, 0, 0}, 20, func(id uint64) bool { return id%2 == 0 })
	if len(got) != 20 {
		t.Fatalf("got %d results, want 20", len(got))
	}
	for _, r := range got {
		if r.ID < 150 || r.ID%2 == 0 {
			t.Fatalf("result %d should be excluded", r.ID)
		}
	}
}

func TestIndex_Concurrency(t *testing.T) {
	x := newIndex(t, 8, distance.L2)
	vectors := randomVectors(400, 8, 4)
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := w; i < len(vectors); i += 4 {
				_ = x.Upsert(uint64(i), vectors[i])
				if i%10 == 0 {
					x.Delete(uint64(i))
				}
			}
		})
		wg.Go(func() {
			for i := range 50 {
				_, _ = x.Search(vectors[i], 5, nil)
				_, _ = x.Get(uint64(i))
			}
		})
	}
	wg.Wait()
	if x.Len() != 360 {
		t.Fatalf("Len = %d, want 360", x.Len())
	}
}

func TestHeap(t *testing.T) {
	h := newHeap(func(a, b candidate) bool { return a.dist < b.dist })
	for _, d := range []float32{5, 1, 4, 2, 3} {
		h.push(candidate{dist: d})
	}
	for want := float32(1); want <= 5; want++ {
		if got := h.pop().dist; got != want {
			t.Fatalf("pop = %v, want %v", got, want)
		}
	}
}

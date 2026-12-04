package store

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/fredcamps/charmego/internal/olap"
	"github.com/fredcamps/charmego/internal/vector"
)

func openOLAPStore(t *testing.T, path string) Analytical {
	t.Helper()
	s := openStore(t, Config{Engine: EngineGraphOLAP, Path: path})
	analytical, ok := s.(Analytical)
	if !ok {
		t.Fatalf("%T does not implement Analytical", s)
	}
	return analytical
}

func snapshotOf(t *testing.T, s Analytical) *olap.Snapshot {
	t.Helper()
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func TestOLAPStore_analytics(t *testing.T) {
	s := openOLAPStore(t, "")
	if s.Engine() != EngineGraphOLAP {
		t.Fatalf("Engine = %q", s.Engine())
	}
	mustOK(t, s.Insert(Record{ID: "lisbon", Metadata: map[string]string{"country": "PT"}}))
	mustOK(t, s.Insert(Record{ID: "porto", Metadata: map[string]string{"country": "PT"}, Edges: []Edge{{To: "lisbon", Weight: 3}}}))
	mustOK(t, s.Insert(Record{ID: "madrid", Metadata: map[string]string{"country": "ES"}, Edges: []Edge{{To: "lisbon", Weight: 6}}}))
	mustOK(t, s.Insert(Record{ID: "paris", Directed: true}))

	snap := snapshotOf(t, s)
	if snap.Len() != 4 || snap.EdgeCount() != 4 { // two undirected relations, stored both ways
		t.Fatalf("Len = %d, EdgeCount = %d", snap.Len(), snap.EdgeCount())
	}
	path, err := snap.ShortestPath("porto", "madrid")
	if err != nil || path.Cost != 9 || !slices.Equal(path.Nodes, []string{"porto", "lisbon", "madrid"}) {
		t.Fatalf("ShortestPath = (%+v, %v)", path, err)
	}
	if top, _ := snap.TopByDegree(1, olap.In); top[0].ID != "lisbon" {
		t.Fatalf("TopByDegree = %v", top)
	}
	if comps := snap.ConnectedComponents(); len(comps) != 2 || len(comps[0]) != 3 {
		t.Fatalf("ConnectedComponents = %v", comps)
	}
	if counts := snap.CountBy("country"); counts["PT"] != 2 || counts["ES"] != 1 {
		t.Fatalf("CountBy = %v", counts)
	}

	// Point reads behave as in the graph engine.
	if got, err := s.Get("porto"); err != nil || len(got.Edges) != 1 {
		t.Fatalf("Get = (%+v, %v)", got, err)
	}
	if hits, _ := s.Search(Query{Text: "PT"}); len(hits) != 2 {
		t.Fatalf("Search = %v", hits)
	}
}

func TestOLAPStore_snapshotCaching(t *testing.T) {
	s := openOLAPStore(t, "")
	mustOK(t, s.Insert(Record{ID: "a"}))
	first := snapshotOf(t, s)
	if snapshotOf(t, s) != first {
		t.Fatal("snapshot rebuilt without a write")
	}

	// A failed write does not invalidate the snapshot.
	mustErr(t, s.Insert(Record{ID: "a"}), ErrExists)
	if snapshotOf(t, s) != first {
		t.Fatal("failed write invalidated the snapshot")
	}

	// Each successful write invalidates it; old snapshots stay unchanged.
	steps := []struct {
		name  string
		write func() error
		want  int
	}{
		{"insert", func() error { return s.Insert(Record{ID: "b", Edges: []Edge{{To: "a", Weight: 1}}}) }, 2},
		{"upsert", func() error { return s.Upsert(Record{ID: "c"}) }, 3},
		{"update", func() error { return s.Update(Record{ID: "b"}) }, 3},
		{"delete", func() error { return s.Delete("c") }, 2},
	}
	previous := first
	for _, step := range steps {
		mustOK(t, step.write())
		next := snapshotOf(t, s)
		if next == previous || next.Len() != step.want {
			t.Fatalf("after %s: snapshot reused or Len = %d, want %d", step.name, next.Len(), step.want)
		}
		previous = next
	}
	if first.Len() != 1 {
		t.Fatal("a later write changed an earlier snapshot")
	}
	if previous.EdgeCount() != 0 {
		t.Fatalf("update to no edges left %d edges", previous.EdgeCount())
	}
}

func TestOLAPStore_closedAndReopen(t *testing.T) {
	journal := filepath.Join(t.TempDir(), "olap.journal")
	s, err := Open(Config{Engine: EngineGraphOLAP, Path: journal})
	mustOK(t, err)
	analytical := s.(Analytical)
	mustOK(t, s.Insert(Record{ID: "a"}))
	mustOK(t, s.Insert(Record{ID: "b", Edges: []Edge{{To: "a", Weight: 2}}}))
	mustOK(t, s.Close())
	_, err = analytical.Snapshot()
	mustErr(t, err, ErrClosed)
	mustErr(t, s.Insert(Record{ID: "c"}), ErrClosed)

	reopened := openOLAPStore(t, journal)
	if snap := snapshotOf(t, reopened); snap.Len() != 2 || snap.EdgeCount() != 2 {
		t.Fatalf("after reopen: Len = %d, EdgeCount = %d", snap.Len(), snap.EdgeCount())
	}
}

func TestOLAPStore_rejectsVectors(t *testing.T) {
	s := openOLAPStore(t, "")
	mustErr(t, s.Insert(Record{ID: "a", Vector: []float32{1}}), ErrUnsupported)
	_, err := s.Search(Query{Vector: []float32{1}})
	mustErr(t, err, ErrUnsupported)
}

// Snapshots taken while writers run are always consistent: every edge's
// target exists, so Build never fails, and the race detector sees no races.
func TestOLAPStore_concurrentWritesAndSnapshots(t *testing.T) {
	s := openOLAPStore(t, "")
	mustOK(t, s.Insert(Record{ID: "hub"}))
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range 25 {
				id := fmt.Sprintf("w%d-%d", w, i)
				if err := s.Insert(Record{ID: id, Edges: []Edge{{To: "hub", Weight: 1}}}); err != nil {
					t.Error(err)
				}
				if i%5 == 0 {
					if err := s.Delete(id); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			for range 20 {
				snap, err := s.Snapshot()
				if err != nil {
					t.Error(err)
					return
				}
				if _, err := snap.PageRank(olap.PageRankOptions{Workers: 2, MaxIterations: 5}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if snap := snapshotOf(t, s); snap.Len() != 1+4*20 {
		t.Fatalf("final Len = %d, want %d", snap.Len(), 1+4*20)
	}
}

func TestRouter_Snapshot(t *testing.T) {
	r, err := NewRouter(
		Config{Name: "analytics", Engine: EngineGraphOLAP},
		Config{Name: "vectors", Engine: EngineHNSW, Vector: vector.Options{Dim: 2}},
	)
	mustOK(t, err)
	t.Cleanup(func() { _ = r.Close() })

	mustOK(t, r.Insert("analytics", Record{ID: "a"}))
	snap, err := r.Snapshot("analytics")
	if err != nil || snap.Len() != 1 {
		t.Fatalf("Snapshot = (%v, %v)", snap, err)
	}
	_, err = r.Snapshot("vectors")
	mustErr(t, err, ErrUnsupported)
	_, err = r.Snapshot("missing")
	if !errors.Is(err, ErrNoRoute) {
		t.Fatalf("missing route err = %v", err)
	}
}

func TestOpen_olapJournalError(t *testing.T) {
	if _, err := Open(Config{Engine: EngineGraphOLAP, Path: t.TempDir()}); err == nil {
		t.Fatal("opening a directory as a journal succeeded")
	}
}

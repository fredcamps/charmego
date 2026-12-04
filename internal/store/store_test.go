package store

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/fredcamps/charmego/internal/vector"
	"github.com/fredcamps/charmego/internal/vector/distance"
)

func openStore(t *testing.T, cfg Config) Store {
	t.Helper()
	s, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open(%+v): %v", cfg, err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// engines returns one config per engine, with fresh paths.
func engines(t *testing.T) []Config {
	dir := t.TempDir()
	return []Config{
		{Name: "graph", Engine: EngineGraph},
		{Name: "graph-journal", Engine: EngineGraph, Path: filepath.Join(dir, "graph.journal")},
		{Name: "graph-olap", Engine: EngineGraphOLAP, Path: filepath.Join(dir, "olap.journal")},
		{Name: "hnsw", Engine: EngineHNSW, Vector: vector.Options{Dim: 2, Seed: 1}},
		{Name: "diskann", Engine: EngineDiskANN, Path: filepath.Join(dir, "vectors"), Vector: vector.Options{Dim: 2, Seed: 1}},
	}
}

func isGraph(e Engine) bool { return e == EngineGraph || e == EngineGraphOLAP }

// record returns a record the engine accepts.
func record(engine Engine, id string, x float32, md map[string]string) Record {
	rec := Record{ID: id, Metadata: md}
	if !isGraph(engine) {
		rec.Vector = []float32{x, 1}
	}
	return rec
}

func mustErr(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
}

func mustOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestStore_contract(t *testing.T) {
	for _, cfg := range engines(t) {
		t.Run(cfg.Name, func(t *testing.T) {
			s := openStore(t, cfg)
			e := cfg.Engine
			if s.Engine() != e {
				t.Fatalf("Engine() = %q, want %q", s.Engine(), e)
			}

			mustOK(t, s.Insert(record(e, "1", 1, map[string]string{"city": "Lisbon"})))
			mustErr(t, s.Insert(record(e, "1", 1, nil)), ErrExists)
			mustErr(t, s.Update(record(e, "2", 2, nil)), ErrNotFound)
			mustErr(t, s.Delete("2"), ErrNotFound)
			_, err := s.Get("2")
			mustErr(t, err, ErrNotFound)

			got, err := s.Get("1")
			mustOK(t, err)
			if got.ID != "1" || got.Metadata["city"] != "Lisbon" {
				t.Fatalf("Get = %+v", got)
			}
			if !isGraph(e) && !slices.Equal(got.Vector, []float32{1, 1}) {
				t.Fatalf("Get vector = %v", got.Vector)
			}
			got.Metadata["city"] = "changed"
			if again, _ := s.Get("1"); again.Metadata["city"] != "Lisbon" {
				t.Fatal("Get returned metadata shared with the store")
			}

			mustOK(t, s.Update(record(e, "1", 3, map[string]string{"city": "Porto"})))
			mustOK(t, s.Upsert(record(e, "2", 5, map[string]string{"city": "Braga"})))
			mustOK(t, s.Upsert(record(e, "2", 6, map[string]string{"city": "Faro"})))
			if got, _ := s.Get("2"); got.Metadata["city"] != "Faro" {
				t.Fatalf("after upsert Get = %+v", got)
			}
			if s.Len() != 2 {
				t.Fatalf("Len = %d, want 2", s.Len())
			}

			mustOK(t, s.Delete("1"))
			if s.Len() != 1 {
				t.Fatalf("Len after delete = %d, want 1", s.Len())
			}

			mustOK(t, s.Close())
			mustOK(t, s.Close())
			mustErr(t, s.Insert(record(e, "3", 1, nil)), ErrClosed)
			_, err = s.Get("2")
			mustErr(t, err, ErrClosed)
		})
	}
}

func TestStore_search(t *testing.T) {
	for _, cfg := range engines(t) {
		t.Run(cfg.Name, func(t *testing.T) {
			s := openStore(t, cfg)
			e := cfg.Engine
			for i, city := range []string{"Lisbon", "Porto", "Lagos"} {
				mustOK(t, s.Insert(record(e, string(rune('1'+i)), float32(i*10), map[string]string{"city": city})))
			}

			var hits []Hit
			var err error
			if isGraph(e) {
				hits, err = s.Search(Query{Text: "L", K: 5})
			} else {
				hits, err = s.Search(Query{Vector: []float32{0, 1}, K: 2})
			}
			mustOK(t, err)
			if len(hits) != 2 || hits[0].Record.ID != "1" || hits[0].Record.Metadata["city"] != "Lisbon" {
				t.Fatalf("hits = %+v", hits)
			}
			if isGraph(e) {
				if hits[1].Record.ID != "3" {
					t.Fatalf("second hit = %+v, want 3 (Lagos)", hits[1])
				}
				if limited, _ := s.Search(Query{K: 1}); len(limited) != 1 {
					t.Fatalf("K=1 returned %d hits", len(limited))
				}
				if none, err := s.Search(Query{Text: "zzz"}); err != nil || len(none) != 0 {
					t.Fatalf("no match = (%v, %v), want empty", none, err)
				}
			} else if hits[1].Record.ID != "2" || hits[0].Distance > hits[1].Distance {
				t.Fatalf("hits not nearest first: %+v", hits)
			}

			mustOK(t, s.Close())
			_, err = s.Search(Query{Text: "x", Vector: []float32{0, 1}, K: 1})
			if err == nil {
				t.Fatal("search after close succeeded")
			}
		})
	}
}

func TestStore_unsupportedAndInvalid(t *testing.T) {
	for _, cfg := range engines(t) {
		t.Run(cfg.Name, func(t *testing.T) {
			s := openStore(t, cfg)
			if isGraph(cfg.Engine) {
				mustErr(t, s.Insert(Record{ID: "1", Vector: []float32{1}}), ErrUnsupported)
				_, err := s.Search(Query{Vector: []float32{1}})
				mustErr(t, err, ErrUnsupported)
				mustErr(t, s.Insert(Record{}), ErrInvalid)
				return
			}
			mustErr(t, s.Insert(Record{ID: "1", Vector: []float32{1, 1}, Edges: []Edge{{To: "2"}}}), ErrUnsupported)
			mustErr(t, s.Insert(Record{ID: "1", Vector: []float32{1, 1}, Directed: true}), ErrUnsupported)
			mustErr(t, s.Insert(Record{ID: "x", Vector: []float32{1, 1}}), ErrInvalid)
			mustErr(t, s.Insert(Record{ID: "1", Vector: []float32{1, 2, 3}}), ErrInvalid)
			mustErr(t, s.Insert(Record{ID: "1", Vector: []float32{float32(math.NaN()), 1}}), ErrInvalid)
			mustErr(t, s.Delete("x"), ErrInvalid)
			_, err := s.Get("-1")
			mustErr(t, err, ErrInvalid)
			_, err = s.Search(Query{Vector: []float32{1, 1}, Text: "a", K: 1})
			mustErr(t, err, ErrUnsupported)
			_, err = s.Search(Query{Vector: []float32{1, 1}})
			mustErr(t, err, ErrInvalid)
			_, err = s.Search(Query{Vector: []float32{1}, K: 1})
			mustErr(t, err, ErrInvalid)
			if s.Len() != 0 {
				t.Fatalf("invalid writes changed the store: Len = %d", s.Len())
			}
		})
	}
}

func TestGraphStore_edges(t *testing.T) {
	s := openStore(t, Config{Engine: EngineGraph})
	mustOK(t, s.Insert(Record{ID: "a"}))
	mustOK(t, s.Insert(Record{ID: "d", Directed: true}))
	mustOK(t, s.Insert(Record{ID: "b", Edges: []Edge{{To: "a", Weight: 1.5}, {To: "d", Weight: -2}}}))
	mustErr(t, s.Insert(Record{ID: "c", Edges: []Edge{{To: "missing"}}}), ErrInvalid)
	if _, err := s.Get("c"); !errors.Is(err, ErrNotFound) {
		t.Fatal("failed insert left a node behind")
	}

	b, _ := s.Get("b")
	want := []Edge{{To: "a", Weight: 1.5}, {To: "d", Weight: -2}}
	if !slices.Equal(b.Edges, want) {
		t.Fatalf("b edges = %v, want %v", b.Edges, want)
	}
	if a, _ := s.Get("a"); !slices.Equal(a.Edges, []Edge{{To: "b", Weight: 1.5}}) {
		t.Fatalf("undirected mirror missing: a edges = %v", a.Edges)
	}
	if d, _ := s.Get("d"); !d.Directed || len(d.Edges) != 0 {
		t.Fatalf("directed target got a mirror: %+v", d)
	}

	mustOK(t, s.Update(Record{ID: "b", Edges: []Edge{{To: "d", Weight: 7}}}))
	if a, _ := s.Get("a"); len(a.Edges) != 0 {
		t.Fatalf("update kept old mirror: %v", a.Edges)
	}
	mustOK(t, s.Delete("d"))
	if b, _ := s.Get("b"); len(b.Edges) != 0 {
		t.Fatalf("delete kept relation to removed node: %v", b.Edges)
	}
}

func TestStore_durableReopen(t *testing.T) {
	dir := t.TempDir()
	for _, cfg := range []Config{
		{Engine: EngineGraph, Path: filepath.Join(dir, "g.journal")},
		{Engine: EngineGraphOLAP, Path: filepath.Join(dir, "olap.journal")},
		{Engine: EngineDiskANN, Path: filepath.Join(dir, "v"), Vector: vector.Options{Dim: 2}},
	} {
		t.Run(string(cfg.Engine), func(t *testing.T) {
			s, err := Open(cfg)
			mustOK(t, err)
			mustOK(t, s.Insert(record(cfg.Engine, "7", 3, map[string]string{"k": "v"})))
			mustOK(t, s.Close())

			reopened := openStore(t, cfg)
			got, err := reopened.Get("7")
			mustOK(t, err)
			if got.Metadata["k"] != "v" || reopened.Len() != 1 {
				t.Fatalf("after reopen Get = %+v, Len = %d", got, reopened.Len())
			}
		})
	}
}

func TestOpen_invalidConfig(t *testing.T) {
	dir := t.TempDir()
	for name, cfg := range map[string]Config{
		"unknown engine":         {Engine: "btree"},
		"empty engine":           {},
		"graph with vector opts": {Engine: EngineGraph, Vector: vector.Options{Dim: 2}},
		"olap with vector opts":  {Engine: EngineGraphOLAP, Vector: vector.Options{Dim: 2}},
		"hnsw with path":         {Engine: EngineHNSW, Path: dir, Vector: vector.Options{Dim: 2}},
		"hnsw with diskann opts": {Engine: EngineHNSW, Vector: vector.Options{Dim: 2, R: 8}},
		"hnsw without dim":       {Engine: EngineHNSW},
		"diskann without path":   {Engine: EngineDiskANN, Vector: vector.Options{Dim: 2}},
		"diskann without dim":    {Engine: EngineDiskANN, Path: dir},
	} {
		t.Run(name, func(t *testing.T) {
			if s, err := Open(cfg); !errors.Is(err, ErrInvalid) {
				if s != nil {
					_ = s.Close()
				}
				t.Fatalf("err = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestOpen_graphJournalError(t *testing.T) {
	if _, err := Open(Config{Engine: EngineGraph, Path: t.TempDir()}); err == nil {
		t.Fatal("opening a directory as a journal succeeded")
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Config{Engine: EngineGraph, Path: filepath.Join(file, "g.journal")}); err == nil {
		t.Fatal("journal under a regular file succeeded")
	}
}

func TestOpen_graphCreatesJournalDirectory(t *testing.T) {
	s := openStore(t, Config{Engine: EngineGraph, Path: filepath.Join(t.TempDir(), "a", "b", "g.journal")})
	mustOK(t, s.Insert(Record{ID: "1"}))
}

func TestHNSWStore_cosineZeroVector(t *testing.T) {
	s := openStore(t, Config{Engine: EngineHNSW, Vector: vector.Options{Dim: 2, Metric: distance.Cosine}})
	mustErr(t, s.Insert(Record{ID: "1", Vector: []float32{0, 0}}), ErrInvalid)
	_, err := s.Search(Query{Vector: []float32{0, 0}, K: 1})
	mustErr(t, err, ErrInvalid)
	mustOK(t, s.Close())
	mustErr(t, s.Delete("1"), ErrClosed)
	mustErr(t, s.Upsert(Record{ID: "1", Vector: []float32{1, 0}}), ErrClosed)
	if s.Len() != 0 {
		t.Fatal("Len after close is not 0")
	}
}

func TestHNSWStore_concurrentWriters(t *testing.T) {
	s := openStore(t, Config{Engine: EngineHNSW, Vector: vector.Options{Dim: 2, Seed: 1}})
	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for range 50 {
		wg.Go(func() { errs <- s.Insert(Record{ID: "1", Vector: []float32{1, 1}}) })
	}
	wg.Wait()
	close(errs)
	inserted := 0
	for err := range errs {
		if err == nil {
			inserted++
		} else if !errors.Is(err, ErrExists) {
			t.Fatal(err)
		}
	}
	if inserted != 1 || s.Len() != 1 {
		t.Fatalf("inserted %d times, Len = %d; want exactly once", inserted, s.Len())
	}
}

func TestRouter(t *testing.T) {
	cfgs := engines(t)
	r, err := NewRouter(cfgs...)
	mustOK(t, err)
	t.Cleanup(func() { _ = r.Close() })

	if got := r.Routes(); !slices.Equal(got, []string{"diskann", "graph", "graph-journal", "graph-olap", "hnsw"}) {
		t.Fatalf("Routes = %v", got)
	}
	for _, cfg := range cfgs {
		s, err := r.Route(cfg.Name)
		mustOK(t, err)
		if s.Engine() != cfg.Engine {
			t.Fatalf("route %q engine = %q", cfg.Name, s.Engine())
		}
	}

	// Each route is a separate store: the same vector ID lives in both.
	for _, name := range []string{"hnsw", "diskann"} {
		mustOK(t, r.Insert(name, record(EngineHNSW, "1", 1, map[string]string{"route": name})))
		mustOK(t, r.Upsert(name, record(EngineHNSW, "2", 2, nil)))
		mustOK(t, r.Update(name, record(EngineHNSW, "2", 3, nil)))
		got, err := r.Get(name, "1")
		mustOK(t, err)
		if got.Metadata["route"] != name {
			t.Fatalf("route %q returned %+v", name, got)
		}
		hits, err := r.Search(name, Query{Vector: []float32{1, 1}, K: 1})
		mustOK(t, err)
		if len(hits) != 1 || hits[0].Record.ID != "1" {
			t.Fatalf("route %q search = %+v", name, hits)
		}
		mustOK(t, r.Delete(name, "2"))
	}
	mustOK(t, r.Insert("graph", Record{ID: "g1"}))
	if hits, err := r.Search("graph", Query{}); err != nil || len(hits) != 1 {
		t.Fatalf("graph search = (%v, %v)", hits, err)
	}

	mustErr(t, r.Insert("nope", Record{ID: "1"}), ErrNoRoute)
	_, err = r.Get("nope", "1")
	mustErr(t, err, ErrNoRoute)
	_, err = r.Search("nope", Query{})
	mustErr(t, err, ErrNoRoute)

	mustOK(t, r.Close())
	mustOK(t, r.Close())
	_, err = r.Route("graph")
	mustErr(t, err, ErrClosed)
}

func TestRouter_graphRoutesAreIndependent(t *testing.T) {
	r, err := NewRouter(
		Config{Name: "users", Engine: EngineGraph},
		Config{Name: "places", Engine: EngineGraph},
	)
	mustOK(t, err)
	t.Cleanup(func() { _ = r.Close() })

	mustOK(t, r.Insert("users", Record{ID: "1", Metadata: map[string]string{"name": "Ana"}}))
	mustOK(t, r.Insert("places", Record{ID: "1", Metadata: map[string]string{"name": "Lisbon"}}))
	for route, want := range map[string]string{"users": "Ana", "places": "Lisbon"} {
		got, err := r.Get(route, "1")
		mustOK(t, err)
		if got.Metadata["name"] != want {
			t.Fatalf("route %q Get = %+v, want name %q", route, got, want)
		}
	}
	mustOK(t, r.Delete("users", "1"))
	if _, err := r.Get("places", "1"); err != nil {
		t.Fatalf("delete in one route affected another: %v", err)
	}
}

func TestNewRouter_invalid(t *testing.T) {
	journal := filepath.Join(t.TempDir(), "g.journal")
	for name, cfgs := range map[string][]Config{
		"empty name":     {{Engine: EngineGraph}},
		"duplicate name": {{Name: "a", Engine: EngineGraph, Path: journal}, {Name: "a", Engine: EngineGraph}},
		"bad config":     {{Name: "a", Engine: EngineGraph, Path: journal}, {Name: "b", Engine: "nope"}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := NewRouter(cfgs...); !errors.Is(err, ErrInvalid) {
				t.Fatalf("err = %v, want ErrInvalid", err)
			}
		})
	}
	// The stores opened before a failure are closed: the journal can be
	// reopened and its keys loaded again.
	s := openStore(t, Config{Engine: EngineGraph, Path: journal})
	mustOK(t, s.Insert(Record{ID: "k"}))
}

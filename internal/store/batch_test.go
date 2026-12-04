package store

import (
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestApply_everyEngine(t *testing.T) {
	for _, cfg := range engines(t) {
		t.Run(cfg.Name, func(t *testing.T) {
			s := openStore(t, cfg)
			rec := func(id string, x float32, md map[string]string) Record { return record(cfg.Engine, id, x, md) }
			mustOK(t, s.Insert(rec("1", 1, map[string]string{"v": "a"})))

			// A successful batch applies every operation in order.
			mustOK(t, s.Apply([]Op{
				{Kind: OpCheck, ID: "1", Exists: true, MatchMetadata: true, Metadata: map[string]string{"v": "a"}},
				{Kind: OpCheck, ID: "2", Exists: false},
				{Kind: OpInsert, Record: rec("2", 2, map[string]string{"v": "b"})},
				{Kind: OpUpdate, Record: rec("1", 3, map[string]string{"v": "c"})},
				{Kind: OpUpsert, Record: rec("3", 4, nil)},
				{Kind: OpDelete, ID: "3"},
				{Kind: OpCheck, ID: "3", Exists: false},
			}))
			if got, _ := s.Get("1"); got.Metadata["v"] != "c" {
				t.Fatalf("record 1 = %+v", got)
			}
			if _, err := s.Get("2"); err != nil {
				t.Fatal(err)
			}
			if s.Len() != 2 {
				t.Fatalf("Len = %d, want 2", s.Len())
			}
			mustOK(t, s.Apply(nil))

			// A failing operation undoes the ones before it.
			failing := map[string]struct {
				op   Op
				want error
			}{
				"insert existing": {Op{Kind: OpInsert, Record: rec("1", 1, nil)}, ErrExists},
				"update missing":  {Op{Kind: OpUpdate, Record: rec("9", 1, nil)}, ErrNotFound},
				"delete missing":  {Op{Kind: OpDelete, ID: "9"}, ErrNotFound},
				"check exists":    {Op{Kind: OpCheck, ID: "9", Exists: true}, ErrConflict},
				"check absent":    {Op{Kind: OpCheck, ID: "1", Exists: false}, ErrConflict},
				"check metadata":  {Op{Kind: OpCheck, ID: "1", Exists: true, MatchMetadata: true, Metadata: map[string]string{"v": "a"}}, ErrConflict},
				"unknown kind":    {Op{Kind: 99, ID: "1"}, ErrInvalid},
				"empty ID":        {Op{Kind: OpDelete}, ErrInvalid},
			}
			for name, tc := range failing {
				err := s.Apply([]Op{
					{Kind: OpUpsert, Record: rec("1", 5, map[string]string{"v": "changed"})},
					{Kind: OpDelete, ID: "2"},
					{Kind: OpInsert, Record: rec("4", 6, nil)},
					tc.op,
				})
				if !errors.Is(err, tc.want) {
					t.Errorf("%s: err = %v, want %v", name, err, tc.want)
				}
				if err != nil && !strings.Contains(err.Error(), "operation 3") {
					t.Errorf("%s: error %q does not name the operation", name, err)
				}
				if got, _ := s.Get("1"); got.Metadata["v"] != "c" {
					t.Errorf("%s: record 1 changed to %+v", name, got)
				}
				if _, err := s.Get("2"); err != nil {
					t.Errorf("%s: record 2 lost: %v", name, err)
				}
				if _, err := s.Get("4"); !errors.Is(err, ErrNotFound) {
					t.Errorf("%s: record 4 kept: %v", name, err)
				}
			}
		})
	}
}

func TestApply_engineRules(t *testing.T) {
	for _, cfg := range engines(t) {
		t.Run(cfg.Name, func(t *testing.T) {
			s := openStore(t, cfg)
			if isGraph(cfg.Engine) {
				mustErr(t, s.Apply([]Op{{Kind: OpInsert, Record: Record{ID: "a", Vector: []float32{1}}}}), ErrUnsupported)
				mustErr(t, s.Apply([]Op{{Kind: OpInsert, Record: Record{ID: "a", Edges: []Edge{{To: "missing"}}}}}), ErrInvalid)
				return
			}
			mustErr(t, s.Apply([]Op{{Kind: OpInsert, Record: Record{ID: "x", Vector: []float32{1, 1}}}}), ErrInvalid)
			mustErr(t, s.Apply([]Op{{Kind: OpInsert, Record: Record{ID: "1"}}}), ErrInvalid)
			mustErr(t, s.Apply([]Op{{Kind: OpInsert, Record: Record{ID: "1", Vector: []float32{1}}}}), ErrInvalid)
			mustErr(t, s.Apply([]Op{{Kind: OpInsert, Record: Record{ID: "1", Vector: []float32{1, 1}, Directed: true}}}), ErrUnsupported)
			if s.Len() != 0 {
				t.Fatalf("Len = %d after rejected batches", s.Len())
			}
		})
	}
}

func TestApply_closed(t *testing.T) {
	for _, cfg := range engines(t) {
		t.Run(cfg.Name, func(t *testing.T) {
			s, err := Open(cfg)
			mustOK(t, err)
			mustOK(t, s.Close())
			mustErr(t, s.Apply([]Op{{Kind: OpUpsert, Record: record(cfg.Engine, "1", 1, nil)}}), ErrClosed)
		})
	}
}

func TestApply_schema(t *testing.T) {
	cfg := Config{Name: "g", Engine: EngineGraph, Schema: citySchema()}
	s := openStore(t, cfg)
	mustOK(t, s.Apply([]Op{{Kind: OpInsert, Record: Record{ID: "a", Metadata: map[string]string{"name": "A", "population": "042"}}}}))
	// Checks compare against the canonical stored values.
	mustOK(t, s.Apply([]Op{{Kind: OpCheck, ID: "a", Exists: true, MatchMetadata: true, Metadata: map[string]string{"name": "A", "population": "42"}}}))
	err := s.Apply([]Op{
		{Kind: OpUpsert, Record: Record{ID: "b", Metadata: map[string]string{"name": "B"}}},
		{Kind: OpUpsert, Record: Record{ID: "c", Metadata: map[string]string{"population": "1"}}}, // name is required
	})
	mustErr(t, err, ErrInvalid)
	if !strings.Contains(err.Error(), "operation 1") {
		t.Fatalf("err = %v", err)
	}
	if s.Len() != 1 {
		t.Fatalf("Len = %d, want 1", s.Len())
	}
}

func TestApply_snapshotInvalidated(t *testing.T) {
	s := openStore(t, Config{Name: "o", Engine: EngineGraphOLAP}).(Analytical)
	mustOK(t, s.Insert(Record{ID: "a"}))
	before, _ := s.Snapshot()
	mustOK(t, s.Apply([]Op{{Kind: OpInsert, Record: Record{ID: "b"}}}))
	after, _ := s.Snapshot()
	if before.Len() != 1 || after.Len() != 2 {
		t.Fatalf("snapshot sizes = %d, %d", before.Len(), after.Len())
	}
}

func TestRouter_Apply(t *testing.T) {
	r, err := NewRouter(Config{Name: "g", Engine: EngineGraph})
	mustOK(t, err)
	defer r.Close()
	mustOK(t, r.Apply("g", []Op{{Kind: OpInsert, Record: Record{ID: "a"}}}))
	mustErr(t, r.Apply("missing", nil), ErrNoRoute)
}

// Concurrent compare-and-set increments never lose an update.
func TestApply_compareAndSet(t *testing.T) {
	for _, cfg := range engines(t) {
		t.Run(cfg.Name, func(t *testing.T) {
			s := openStore(t, cfg)
			mustOK(t, s.Insert(record(cfg.Engine, "1", 1, map[string]string{"n": "0"})))
			const workers, increments = 8, 25
			var wg sync.WaitGroup
			for range workers {
				wg.Go(func() {
					for done := 0; done < increments; {
						cur, err := s.Get("1")
						if err != nil {
							t.Error(err)
							return
						}
						n, _ := strconv.Atoi(cur.Metadata["n"])
						next := record(cfg.Engine, "1", 1, map[string]string{"n": strconv.Itoa(n + 1)})
						err = s.Apply([]Op{
							{Kind: OpCheck, ID: "1", Exists: true, MatchMetadata: true, Metadata: cur.Metadata},
							{Kind: OpUpdate, Record: next},
						})
						switch {
						case err == nil:
							done++
						case !errors.Is(err, ErrConflict):
							t.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
			if got, _ := s.Get("1"); got.Metadata["n"] != strconv.Itoa(workers*increments) {
				t.Fatalf("counter = %s, want %d", got.Metadata["n"], workers*increments)
			}
		})
	}
}

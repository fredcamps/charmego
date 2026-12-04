package graph

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"
)

// keys returns the keys of path's nodes.
func keys[T any](path Path[T]) []string {
	out := make([]string, len(path.Nodes))
	for i, n := range path.Nodes {
		out[i] = n.Key()
	}
	return out
}

// pathGraph builds:
//
//	a -1-> b -1-> d      (directed)
//	a -5-> d
//	c -2- d              (undirected, mirrored)
//	e                    (isolated)
func pathGraph(t *testing.T) *Graph[int] {
	t.Helper()
	g := New[int]()
	must := func(n *GraphNode[int], err error) *GraphNode[int] {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	d := must(g.Add("d", 0, false))
	b := must(g.Add("b", 0, true, rel(d, 1)))
	must(g.Add("a", 0, true, rel(b, 1), rel(d, 5)))
	must(g.Add("c", 0, false, rel(d, 2)))
	must(g.Add("e", 0, true))
	return g
}

func TestGraph_ShortestPath(t *testing.T) {
	g := pathGraph(t)
	for _, tc := range []struct {
		from, to string
		want     []string
		cost     float64
	}{
		{"a", "d", []string{"a", "b", "d"}, 2},
		{"a", "c", []string{"a", "b", "d", "c"}, 4}, // through the mirrored relation
		{"c", "d", []string{"c", "d"}, 2},
		{"d", "c", []string{"d", "c"}, 2},
		{"b", "b", []string{"b"}, 0},
	} {
		for _, delta := range []float64{0, 0.5, 100} {
			path, err := g.ShortestPathWith(tc.from, tc.to, ShortestPathOptions{Delta: delta})
			if err != nil {
				t.Fatalf("%s -> %s (delta %v): %v", tc.from, tc.to, delta, err)
			}
			if got := keys(path); !slices.Equal(got, tc.want) || path.Cost != tc.cost {
				t.Errorf("%s -> %s (delta %v) = %v cost %v, want %v cost %v", tc.from, tc.to, delta, got, path.Cost, tc.want, tc.cost)
			}
		}
	}
	if path, err := g.ShortestPath("a", "d"); err != nil || path.Cost != 2 {
		t.Fatalf("ShortestPath default = (%v, %v)", keys(path), err)
	}
}

func TestGraph_ShortestPath_errors(t *testing.T) {
	g := pathGraph(t)
	for _, tc := range []struct {
		from, to string
		want     error
	}{
		{"d", "a", ErrNoPath}, // a is directed: no relation reaches it
		{"a", "e", ErrNoPath},
	} {
		if _, err := g.ShortestPath(tc.from, tc.to); !errors.Is(err, tc.want) {
			t.Errorf("%s -> %s err = %v, want %v", tc.from, tc.to, err, tc.want)
		}
	}
	for _, pair := range [][2]string{{"missing", "a"}, {"a", "missing"}} {
		_, err := g.ShortestPath(pair[0], pair[1])
		assertNotFoundError(t, err)
	}
	var nilGraph *Graph[int]
	_, err := nilGraph.ShortestPath("a", "b")
	assertNotFoundError(t, err)

	for _, opts := range []ShortestPathOptions{{Delta: -1}, {Delta: math.NaN()}, {Workers: -1}} {
		if _, err := g.ShortestPathWith("a", "d", opts); !errors.Is(err, ErrInvalidOptions) {
			t.Errorf("options %+v err = %v, want ErrInvalidOptions", opts, err)
		}
	}

	x, _ := g.FindByKey("e")
	if _, err := g.Add("n", 0, true, rel(x, -1)); err != nil {
		t.Fatal(err)
	}
	_, err = g.ShortestPath("n", "e")
	if !errors.Is(err, ErrNegativeWeight) || err.Error() != `graph: negative relation weight: "n" -> "e"` {
		t.Fatalf("negative weight err = %v", err)
	}
}

// A hub with many leaves makes frontiers large enough to search in parallel.
func TestGraph_ShortestPath_parallel(t *testing.T) {
	const leaves = 1000
	g := New[int]()
	sink, _ := g.Add("sink", 0, true)
	var relations []map[string]any
	for i := range leaves {
		leaf, err := g.Add(fmt.Sprint("leaf", i), 0, true, rel(sink, leaves-i))
		if err != nil {
			t.Fatal(err)
		}
		relations = append(relations, rel(leaf, 1))
	}
	if _, err := g.Add("hub", 0, true, relations...); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for _, workers := range []int{1, 4, 8} {
		wg.Go(func() {
			path, err := g.ShortestPathWith("hub", "sink", ShortestPathOptions{Delta: 2000, Workers: workers})
			want := []string{"hub", fmt.Sprint("leaf", leaves-1), "sink"}
			if err != nil || !slices.Equal(keys(path), want) || path.Cost != 2 {
				t.Errorf("workers %d: (%v cost %v, %v), want %v cost 2", workers, keys(path), path.Cost, err, want)
			}
		})
	}
	wg.Wait()
}

func TestTx_ShortestPath(t *testing.T) {
	g := pathGraph(t)
	err := g.Transaction(func(tx *Tx[int]) error {
		d, _ := tx.FindByKey("d")
		if _, err := tx.Update("a", 0, true, rel(d, 1)); err != nil {
			return err
		}
		if _, err := tx.ShortestPath("a", "missing"); err == nil {
			t.Error("tx path to a missing node succeeded")
		}
		path, err := tx.ShortestPath("a", "d") // sees the uncommitted update
		if err != nil {
			return err
		}
		if !slices.Equal(keys(path), []string{"a", "d"}) || path.Cost != 1 {
			t.Errorf("tx path = %v cost %v", keys(path), path.Cost)
		}
		return errors.New("roll back")
	})
	if err == nil {
		t.Fatal("expected rollback error")
	}
	if path, _ := g.ShortestPath("a", "d"); path.Cost != 2 {
		t.Fatalf("after rollback cost = %v, want 2", path.Cost)
	}

	tx, err := g.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ShortestPath("a", "d"); !errors.Is(err, ErrTxDone) {
		t.Fatalf("ended tx err = %v, want ErrTxDone", err)
	}
	if _, err := tx.ShortestPathWith("a", "d", ShortestPathOptions{}); !errors.Is(err, ErrTxDone) {
		t.Fatalf("ended tx err = %v, want ErrTxDone", err)
	}
}

func BenchmarkGraph_ShortestPath(b *testing.B) {
	g, ids := benchmarkGraph(b, 10_000)
	for b.Loop() {
		if _, err := g.ShortestPath(ids[len(ids)-1], ids[0]); err != nil && !errors.Is(err, ErrNoPath) {
			b.Fatal(err)
		}
	}
}

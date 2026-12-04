package graph

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"testing"
)

type city struct {
	Name       string
	Population int
}

// buildNode creates a node outside any graph, with relations given as
// relation values, for testing node-level operations.
func buildNode[T any](key string, metadata T, directed bool, relations ...*relation[T]) *GraphNode[T] {
	return newNode(key, metadata, directed, collectEdges(relations))
}

// updateNode updates n with relations given as relation values; passing any
// relation (even an empty one) replaces n's relations.
func updateNode[T any](n *GraphNode[T], metadata T, directed bool, relations ...*relation[T]) (*GraphNode[T], error) {
	return n.update(metadata, directed, collectEdges(relations), len(relations) > 0)
}

// edgeWeight reports the weight of the relation from -> to, if any.
func edgeWeight[T any](from, to *GraphNode[T]) (float64, bool) {
	from.mu.RLock()
	defer from.mu.RUnlock()
	for _, rel := range from.relations {
		if node, weight := rel.snapshot(); node == to {
			return weight, true
		}
	}
	return 0, false
}

func assertEdge[T any](t *testing.T, from, to *GraphNode[T], want float64) {
	t.Helper()
	got, ok := edgeWeight(from, to)
	if !ok {
		t.Fatalf("expected edge %s -> %s, found none", from.Key(), to.Key())
	}
	if got != want {
		t.Fatalf("edge %s -> %s weight = %v, want %v", from.Key(), to.Key(), got, want)
	}
}

func assertNoEdge[T any](t *testing.T, from, to *GraphNode[T]) {
	t.Helper()
	if w, ok := edgeWeight(from, to); ok {
		t.Fatalf("unexpected edge %s -> %s (weight %v)", from.Key(), to.Key(), w)
	}
}

func assertRelationCount[T any](t *testing.T, n *GraphNode[T], want int) {
	t.Helper()
	n.mu.RLock()
	got := len(n.relations)
	n.mu.RUnlock()
	if got != want {
		t.Fatalf("node %s has %d relations, want %d", n.Key(), got, want)
	}
}

func assertIntegrityError(t *testing.T, err error) {
	t.Helper()
	var ie *IntegrityError
	if !errors.As(err, &ie) {
		t.Fatalf("expected *IntegrityError, got %T (%v)", err, err)
	}
	if !errors.Is(err, ErrIntegrity) {
		t.Fatalf("expected errors.Is(err, ErrIntegrity) for %v", err)
	}
}

func assertNotFoundError(t *testing.T, err error) {
	t.Helper()
	var nf *NotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("expected *NotFoundError, got %T (%v)", err, err)
	}
}

func rel[T any](n *GraphNode[T], weight any) map[string]any {
	return map[string]any{"Node": n, "Weight": weight}
}

// --- Errors ---

func TestNotFoundError_Error(t *testing.T) {
	var nilErr *NotFoundError
	tests := []struct {
		name string
		err  *NotFoundError
		want string
	}{
		{"nil receiver", nilErr, "Graph node not found"},
		{"empty message", &NotFoundError{}, "Graph node not found"},
		{"custom message", &NotFoundError{Message: "missing x"}, "missing x"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Fatalf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestIntegrityError_Error(t *testing.T) {
	var nilErr *IntegrityError
	tests := []struct {
		name string
		err  *IntegrityError
		want string
	}{
		{"nil receiver", nilErr, ErrIntegrity.Error()},
		{"empty message", &IntegrityError{}, ErrIntegrity.Error()},
		{"custom message", &IntegrityError{Message: "dup"}, "dup"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Fatalf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestIntegrityError_Is(t *testing.T) {
	err := &IntegrityError{Message: "boom"}
	if !err.Is(ErrIntegrity) {
		t.Fatal("Is(ErrIntegrity) = false, want true")
	}
	if err.Is(errors.New("other")) {
		t.Fatal("Is(other) = true, want false")
	}
	if !errors.Is(fmt.Errorf("wrapped: %w", err), ErrIntegrity) {
		t.Fatal("wrapped IntegrityError does not match ErrIntegrity")
	}
	if errors.Is(&NotFoundError{}, ErrIntegrity) {
		t.Fatal("NotFoundError must not match ErrIntegrity")
	}
}

// --- Relation ---

func TestRelation_snapshot(t *testing.T) {
	var nilRel *relation[int]
	if n, w := nilRel.snapshot(); n != nil || w != 0 {
		t.Fatalf("nil snapshot = (%v, %v), want (nil, 0)", n, w)
	}

	target := &GraphNode[int]{key: "t"}
	r := &relation[int]{node: target, weight: -12.5}
	if n, w := r.snapshot(); n != target || w != -12.5 {
		t.Fatalf("snapshot = (%v, %v), want (target, -12.5)", n, w)
	}
}

// --- Constructors ---

func TestNew(t *testing.T) {
	g := New[city]()
	if g == nil {
		t.Fatal("New returned nil")
	}
	if len(g.Nodes()) != 0 {
		t.Fatalf("new graph has %d nodes, want 0", len(g.Nodes()))
	}
	if New[city]() == g {
		t.Fatal("New must return distinct graphs")
	}
}

func TestNewNode(t *testing.T) {
	t.Run("no relations", func(t *testing.T) {
		md := city{"Lisbon", 500}
		n := buildNode("a", md, true)
		if n.Key() != "a" || !n.directed || n.metadata != md || len(n.relations) != 0 {
			t.Fatalf("unexpected node %+v", n)
		}
	})

	t.Run("nil relations are ignored", func(t *testing.T) {
		n := buildNode("a", city{}, false, nil, &relation[city]{weight: 9})
		assertRelationCount(t, n, 0)
	})

	directionCases := []struct {
		name           string
		nodeDirected   bool
		targetDirected bool
		weight         float64
		wantReverse    bool
	}{
		{"undirected to undirected", false, false, 7.5, true},
		{"directed to undirected", true, false, -3.25, false},
		{"undirected to directed", false, true, DEFAULT_WEIGHT, false},
		{"directed to directed", true, true, math.MaxFloat64, false},
	}
	for _, tc := range directionCases {
		t.Run(tc.name, func(t *testing.T) {
			target := buildNode("target", city{}, tc.targetDirected)
			n := buildNode("n", city{}, tc.nodeDirected, &relation[city]{node: target, weight: tc.weight})
			assertEdge(t, n, target, tc.weight)
			if tc.wantReverse {
				assertEdge(t, target, n, tc.weight)
			} else {
				assertNoEdge(t, target, n)
			}
		})
	}

	t.Run("multiple targets with different weights", func(t *testing.T) {
		a := buildNode("a", city{}, false)
		b := buildNode("b", city{}, true)
		c := buildNode("c", city{}, false)
		n := buildNode("n", city{}, false,
			&relation[city]{node: a, weight: -1e12},
			&relation[city]{node: b, weight: 1},
			&relation[city]{node: c, weight: 100},
		)
		assertRelationCount(t, n, 3)
		assertEdge(t, n, a, -1e12)
		assertEdge(t, n, b, 1)
		assertEdge(t, n, c, 100)
		assertEdge(t, a, n, -1e12)
		assertNoEdge(t, b, n)
		assertEdge(t, c, n, 100)
	})

	t.Run("repeated target keeps last weight", func(t *testing.T) {
		a := buildNode("a", city{}, false)
		n := buildNode("n", city{}, false,
			&relation[city]{node: a, weight: 1},
			&relation[city]{node: a, weight: 42},
		)
		assertRelationCount(t, n, 1)
		assertRelationCount(t, a, 1)
		assertEdge(t, n, a, 42)
		assertEdge(t, a, n, 42)
	})
}

// --- GraphNode.update ---

func TestGraphNode_Update(t *testing.T) {
	t.Run("nil receiver", func(t *testing.T) {
		var n *GraphNode[city]
		got, err := updateNode(n, city{}, false)
		assertIntegrityError(t, err)
		if got != nil {
			t.Fatal("expected nil node")
		}
	})

	t.Run("without relations keeps existing edges", func(t *testing.T) {
		a := buildNode("a", city{}, false)
		n := buildNode("n", city{"Old", 1}, false, &relation[city]{node: a, weight: 5})

		got, err := updateNode(n, city{"New", 2}, false)
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if got != n || n.metadata != (city{"New", 2}) {
			t.Fatalf("metadata not updated: %+v", n.metadata)
		}
		assertEdge(t, n, a, 5)
		assertEdge(t, a, n, 5)
	})

	t.Run("replacing relations clears undirected reverse edges", func(t *testing.T) {
		a := buildNode("a", city{}, false)
		b := buildNode("b", city{}, false)
		n := buildNode("n", city{}, false, &relation[city]{node: a, weight: 1})

		if _, err := updateNode(n, city{}, false, &relation[city]{node: b, weight: 8}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertNoEdge(t, n, a)
		assertNoEdge(t, a, n)
		assertEdge(t, n, b, 8)
		assertEdge(t, b, n, 8)
	})

	t.Run("undirected to directed", func(t *testing.T) {
		a := buildNode("a", city{}, false)
		c := buildNode("c", city{}, false)
		n := buildNode("n", city{}, false, &relation[city]{node: a, weight: 2})

		if _, err := updateNode(n, city{}, true, &relation[city]{node: c, weight: 4}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		if !n.directed {
			t.Fatal("node should be directed")
		}
		assertNoEdge(t, n, a)
		assertNoEdge(t, a, n)
		assertEdge(t, n, c, 4)
		assertNoEdge(t, c, n)
	})

	t.Run("directed to undirected", func(t *testing.T) {
		b := buildNode("b", city{}, false)
		n := buildNode("n", city{}, true, &relation[city]{node: b, weight: 1})
		assertNoEdge(t, b, n)

		if _, err := updateNode(n, city{}, false, &relation[city]{node: b, weight: 9}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertEdge(t, n, b, 9)
		assertEdge(t, b, n, 9)
	})

	t.Run("empty relation clears all edges", func(t *testing.T) {
		a := buildNode("a", city{}, false)
		b := buildNode("b", city{}, true)
		n := buildNode("n", city{}, false,
			&relation[city]{node: a, weight: 1},
			&relation[city]{node: b, weight: 2},
		)
		if _, err := updateNode(n, city{}, false, &relation[city]{}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertRelationCount(t, n, 0)
		assertNoEdge(t, a, n)
	})
}

// --- Graph.Add ---

func TestGraph_Add(t *testing.T) {
	t.Run("nil graph", func(t *testing.T) {
		var g *Graph[city]
		n, err := g.Add("a", city{}, false)
		assertIntegrityError(t, err)
		if n != nil {
			t.Fatal("expected nil node")
		}
	})

	t.Run("adds node", func(t *testing.T) {
		g := New[city]()
		n, err := g.Add("a", city{"Porto", 200}, true)
		if err != nil {
			t.Fatalf("Add: %v", err)
		}
		if len(g.Nodes()) != 1 || g.Nodes()[0] != n {
			t.Fatalf("graph nodes = %v", g.Nodes())
		}
		if n.Key() != "a" || !n.directed || n.metadata != (city{"Porto", 200}) {
			t.Fatalf("unexpected node %+v", n)
		}
	})

	t.Run("duplicate key in same graph", func(t *testing.T) {
		g := New[city]()
		_, _ = g.Add("a", city{}, false)
		_, err := g.Add("a", city{}, false)
		assertIntegrityError(t, err)
		if len(g.Nodes()) != 1 {
			t.Fatalf("graph has %d nodes, want 1", len(g.Nodes()))
		}
	})

	t.Run("same key in different graphs", func(t *testing.T) {
		g1, g2 := New[city](), New[city]()
		a1, err1 := g1.Add("a", city{Name: "one"}, false)
		a2, err2 := g2.Add("a", city{Name: "two"}, false)
		if err1 != nil || err2 != nil {
			t.Fatalf("Add = %v, %v; graphs must not share keys", err1, err2)
		}
		if found, _ := g2.FindByKey("a"); found != a2 || found == a1 {
			t.Fatal("graphs resolved a key to another graph's node")
		}
	})

	directionCases := []struct {
		name           string
		nodeDirected   bool
		targetDirected bool
		weight         any
		want           float64
		wantReverse    bool
	}{
		{"undirected to undirected", false, false, 7, 7, true},
		{"directed to undirected", true, false, -3.5, -3.5, false},
		{"undirected to directed", false, true, DEFAULT_WEIGHT, DEFAULT_WEIGHT, false},
		{"directed to directed", true, true, int16(250), 250, false},
		{"float32 weight", false, false, float32(0.25), 0.25, true},
		{"uint8 weight", true, false, uint8(3), 3, false},
		{"largest exact int64", false, false, int64(1 << 53), 1 << 53, true},
		{"smallest exact int", true, false, -(1 << 53), -(1 << 53), false},
		{"max float weight", false, false, math.MaxFloat64, math.MaxFloat64, true},
		{"tiny probability", true, true, 1e-300, 1e-300, false},
	}
	for _, tc := range directionCases {
		t.Run(tc.name, func(t *testing.T) {
			g := New[city]()
			target, err := g.Add("target", city{}, tc.targetDirected)
			if err != nil {
				t.Fatalf("Add target: %v", err)
			}
			n, err := g.Add("n", city{}, tc.nodeDirected, rel(target, tc.weight))
			if err != nil {
				t.Fatalf("Add: %v", err)
			}
			assertEdge(t, n, target, tc.want)
			if tc.wantReverse {
				assertEdge(t, target, n, tc.want)
			} else {
				assertNoEdge(t, target, n)
			}
		})
	}

	t.Run("mixed graph with several weighted relations", func(t *testing.T) {
		g := New[city]()
		u1, _ := g.Add("u1", city{}, false)
		u2, _ := g.Add("u2", city{}, false)
		d1, _ := g.Add("d1", city{}, true)

		hub, err := g.Add("hub", city{}, false, rel(u1, 1), rel(u2, 20), rel(d1, 300))
		if err != nil {
			t.Fatalf("Add hub: %v", err)
		}
		dir, err := g.Add("dir", city{}, true, rel(hub, -5), rel(u1, 6))
		if err != nil {
			t.Fatalf("Add dir: %v", err)
		}

		assertRelationCount(t, hub, 3)
		assertEdge(t, hub, u1, 1)
		assertEdge(t, hub, u2, 20)
		assertEdge(t, hub, d1, 300)
		assertEdge(t, u1, hub, 1)
		assertEdge(t, u2, hub, 20)
		assertNoEdge(t, d1, hub)

		assertRelationCount(t, dir, 2)
		assertEdge(t, dir, hub, -5)
		assertEdge(t, dir, u1, 6)
		assertNoEdge(t, hub, dir)
		assertNoEdge(t, u1, dir)
	})

	invalidCases := []struct {
		name string
		rel  func(member, foreign *GraphNode[city]) map[string]any
	}{
		{"nil map", func(_, _ *GraphNode[city]) map[string]any { return nil }},
		{"missing node", func(_, _ *GraphNode[city]) map[string]any { return map[string]any{"Weight": 1} }},
		{"wrong node type", func(_, _ *GraphNode[city]) map[string]any {
			return map[string]any{"Node": &GraphNode[string]{}, "Weight": 1}
		}},
		{"nil node", func(_, _ *GraphNode[city]) map[string]any {
			return map[string]any{"Node": (*GraphNode[city])(nil), "Weight": 1}
		}},
		{"foreign node", func(_, f *GraphNode[city]) map[string]any { return rel(f, 1) }},
		{"missing weight", func(m, _ *GraphNode[city]) map[string]any { return map[string]any{"Node": m} }},
		{"string weight", func(m, _ *GraphNode[city]) map[string]any { return rel(m, "1") }},
		{"bool weight", func(m, _ *GraphNode[city]) map[string]any { return rel(m, true) }},
		{"NaN weight", func(m, _ *GraphNode[city]) map[string]any { return rel(m, math.NaN()) }},
		{"+Inf weight", func(m, _ *GraphNode[city]) map[string]any { return rel(m, math.Inf(1)) }},
		{"-Inf float32 weight", func(m, _ *GraphNode[city]) map[string]any { return rel(m, float32(math.Inf(-1))) }},
		{"int64 beyond 2^53", func(m, _ *GraphNode[city]) map[string]any { return rel(m, int64(1<<53+1)) }},
		{"int below -2^53", func(m, _ *GraphNode[city]) map[string]any { return rel(m, -(1<<53 + 1)) }},
		{"uint64 beyond 2^53", func(m, _ *GraphNode[city]) map[string]any { return rel(m, uint64(1<<53+1)) }},
	}
	for _, tc := range invalidCases {
		t.Run("invalid relation: "+tc.name, func(t *testing.T) {
			g := New[city]()
			member, _ := g.Add("member", city{}, false)
			foreign, _ := New[city]().Add("foreign", city{}, false)

			n, err := g.Add("n", city{}, false, rel(member, 1), tc.rel(member, foreign))
			assertIntegrityError(t, err)
			if n != nil || len(g.Nodes()) != 1 {
				t.Fatal("node must not be added on invalid relation")
			}
			assertRelationCount(t, member, 0)
		})
	}

	t.Run("slots left by removals are skipped and compacted", func(t *testing.T) {
		g := New[city]()
		for _, k := range []string{"x", "a", "y"} {
			if _, err := g.Add(k, city{}, false); err != nil {
				t.Fatalf("Add %s: %v", k, err)
			}
		}
		_ = g.Remove("x") // 1 hole in 3 slots: kept
		if g.holes != 1 || len(g.nodes) != 3 {
			t.Fatalf("holes=%d slots=%d, want 1 and 3", g.holes, len(g.nodes))
		}
		a, _ := g.FindByKey("a")
		b, err := g.Add("b", city{}, false, rel(a, 2))
		if err != nil {
			t.Fatalf("Add with relation: %v", err)
		}
		_ = g.Remove("y") // 2 holes in 4 slots: compacted
		if g.holes != 0 || len(g.nodes) != 2 {
			t.Fatalf("holes=%d slots=%d, want 0 and 2", g.holes, len(g.nodes))
		}
		if nodes := g.Nodes(); g.Len() != 2 || nodes[0] != a || nodes[1] != b || a.slot != 0 || b.slot != 1 {
			t.Fatalf("Nodes = %v, Len = %d", nodes, g.Len())
		}
		assertEdge(t, b, a, 2)
	})
}

// --- Graph.Update ---

func TestGraph_Update(t *testing.T) {
	t.Run("nil graph", func(t *testing.T) {
		var g *Graph[city]
		_, err := g.Update("a", city{}, false)
		assertIntegrityError(t, err)
	})

	t.Run("not found", func(t *testing.T) {
		g := New[city]()
		n, err := g.Update("missing", city{}, false)
		assertNotFoundError(t, err)
		if n != nil {
			t.Fatal("expected nil node")
		}
	})

	t.Run("invalid relation leaves node unchanged", func(t *testing.T) {
		g := New[city]()
		a, _ := g.Add("a", city{}, false)
		n, _ := g.Add("n", city{"Keep", 1}, false, rel(a, 4))

		_, err := g.Update(n.Key(), city{"Lost", 2}, true, rel(a, "bad"))
		assertIntegrityError(t, err)
		if n.metadata != (city{"Keep", 1}) || n.directed {
			t.Fatalf("node modified on failed update: %+v", n)
		}
		assertEdge(t, n, a, 4)
		assertEdge(t, a, n, 4)
	})

	t.Run("no relations clears outgoing and undirected reverse edges", func(t *testing.T) {
		g := New[city]()
		a, _ := g.Add("a", city{}, false)
		d, _ := g.Add("d", city{}, true)
		n, _ := g.Add("n", city{"Old", 1}, false, rel(a, 1), rel(d, 2))

		got, err := g.Update(n.Key(), city{"New", 2}, false)
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if got != n || n.metadata != (city{"New", 2}) {
			t.Fatalf("metadata = %+v", n.metadata)
		}
		assertRelationCount(t, n, 0)
		assertNoEdge(t, a, n)
	})

	t.Run("changes weights", func(t *testing.T) {
		g := New[city]()
		a, _ := g.Add("a", city{}, false)
		b, _ := g.Add("b", city{}, true)
		n, _ := g.Add("n", city{}, false, rel(a, 1), rel(b, 2))

		if _, err := g.Update(n.Key(), city{}, false, rel(a, 100), rel(b, int16(-200))); err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertEdge(t, n, a, 100)
		assertEdge(t, a, n, 100)
		assertEdge(t, n, b, -200)
		assertNoEdge(t, b, n)
	})

	t.Run("mixed directed and undirected nodes", func(t *testing.T) {
		g := New[city]()
		b, _ := g.Add("b", city{}, false)
		a, _ := g.Add("a", city{}, true, rel(b, 1))
		assertEdge(t, a, b, 1)
		assertNoEdge(t, b, a)

		// Undirected B -> directed A only adds B -> A.
		if _, err := g.Update(b.Key(), city{}, false, rel(a, 3)); err != nil {
			t.Fatalf("Update b: %v", err)
		}
		assertEdge(t, b, a, 3)
		assertEdge(t, a, b, 1)

		// Clearing directed A must not touch B -> A.
		if _, err := g.Update(a.Key(), city{}, true); err != nil {
			t.Fatalf("Update a: %v", err)
		}
		assertRelationCount(t, a, 0)
		assertEdge(t, b, a, 3)

		// Making A undirected with a relation to B creates both directions.
		if _, err := g.Update(a.Key(), city{}, false, rel(b, 9)); err != nil {
			t.Fatalf("Update a undirected: %v", err)
		}
		assertEdge(t, a, b, 9)
		assertEdge(t, b, a, 9)
		assertRelationCount(t, b, 1)
	})
}

// --- Graph.FindByKey ---

func TestGraph_FindByKey(t *testing.T) {
	g := New[city]()
	u, _ := g.Add("u", city{"U", 1}, false)
	d, _ := g.Add("d", city{"D", 2}, true, rel(u, 4))
	// Undirected cycle back through u.
	w, _ := g.Add("w", city{"W", 3}, false, rel(u, 2), rel(d, 5))

	for _, want := range []*GraphNode[city]{u, d, w} {
		got, err := g.FindByKey(want.Key())
		if err != nil {
			t.Fatalf("FindByKey(%q): %v", want.Key(), err)
		}
		if got != want {
			t.Fatalf("FindByKey(%q) returned wrong node", want.Key())
		}
	}

	t.Run("missing key", func(t *testing.T) {
		n, err := g.FindByKey("missing")
		assertNotFoundError(t, err)
		if n != nil {
			t.Fatal("expected nil node")
		}
	})

	t.Run("nil graph", func(t *testing.T) {
		var nilGraph *Graph[city]
		_, err := nilGraph.FindByKey("x")
		assertNotFoundError(t, err)
	})

	t.Run("removed node is not found", func(t *testing.T) {
		g := New[city]()
		n, _ := g.Add("n", city{}, false)
		_ = g.Remove(n.Key())
		if _, err := g.FindByKey(n.Key()); err == nil {
			t.Fatal("removed node still found")
		}
	})
}

// --- Graph.FindByMetaData ---

func TestGraph_FindByMetaData(t *testing.T) {
	g := New[city]()
	lisbon, _ := g.Add("lisbon", city{"Lisbon", 545}, false)
	porto, _ := g.Add("porto", city{"Porto", 231}, true, rel(lisbon, 3))
	faro, _ := g.Add("faro", city{"Faro", 64}, false, rel(lisbon, 7), rel(porto, 1))

	tests := []struct {
		name  string
		query string
		want  []*GraphNode[city]
	}{
		{"exact name", "Porto", []*GraphNode[city]{porto}},
		{"case insensitive", "LISBON", []*GraphNode[city]{lisbon}},
		{"partial match", "o", []*GraphNode[city]{lisbon, porto, faro}},
		{"numeric field", "64", []*GraphNode[city]{faro}},
		{"empty query matches all", "", []*GraphNode[city]{lisbon, porto, faro}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := g.FindByMetaData(tt.query)
			if err != nil {
				t.Fatalf("FindByMetaData(%q): %v", tt.query, err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("got %d nodes, want %d", len(got), len(tt.want))
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("result[%d] = %s, want %s", i, got[i].Key(), tt.want[i].Key())
				}
			}
		})
	}

	t.Run("no match", func(t *testing.T) {
		got, err := g.FindByMetaData("madrid")
		assertNotFoundError(t, err)
		if got != nil {
			t.Fatal("expected nil result")
		}
	})

	t.Run("nil graph", func(t *testing.T) {
		var nilGraph *Graph[city]
		_, err := nilGraph.FindByMetaData("x")
		assertNotFoundError(t, err)
	})

	t.Run("string metadata", func(t *testing.T) {
		sg := New[string]()
		n, _ := sg.Add("s", "Hello World", false)
		got, err := sg.FindByMetaData("world")
		if err != nil || len(got) != 1 || got[0] != n {
			t.Fatalf("FindByMetaData = %v, %v", got, err)
		}
	})
}

// --- Graph.Remove ---

func TestGraph_Remove(t *testing.T) {
	t.Run("nil graph", func(t *testing.T) {
		var g *Graph[city]
		assertNotFoundError(t, g.Remove("x"))
	})

	t.Run("missing key", func(t *testing.T) {
		assertNotFoundError(t, New[city]().Remove("missing"))
	})

	t.Run("removes node and every relation to it in a mixed graph", func(t *testing.T) {
		g := New[city]()
		target, _ := g.Add("target", city{}, false)
		u, _ := g.Add("u", city{}, false, rel(target, 1))    // u <-> target
		d, _ := g.Add("d", city{}, true, rel(target, 2))     // d -> target
		other, _ := g.Add("other", city{}, false, rel(u, 3)) // unrelated edge
		_, _ = g.Update(target.Key(), city{}, false, rel(u, 1), rel(d, 4), rel(other, 5))

		if err := g.Remove(target.Key()); err != nil {
			t.Fatalf("Remove: %v", err)
		}

		if g.Len() != 3 {
			t.Fatalf("graph has %d nodes, want 3", g.Len())
		}
		for _, n := range g.Nodes() {
			if n == target {
				t.Fatal("removed node still in graph")
			}
		}
		assertRelationCount(t, target, 0)
		assertNoEdge(t, u, target)
		assertNoEdge(t, d, target)
		assertNoEdge(t, other, target)
		assertEdge(t, other, u, 3)
		assertEdge(t, u, other, 3)

		if _, err := g.FindByKey(target.Key()); err == nil {
			t.Fatal("removed node still findable")
		}
		assertNotFoundError(t, g.Remove(target.Key()))

		if _, err := g.Add(target.Key(), city{}, false); err != nil {
			t.Fatalf("key should be reusable after Remove: %v", err)
		}
	})
}

// --- Internal helpers ---

func TestLockNodes(t *testing.T) {
	a, b := &GraphNode[int]{key: "a"}, &GraphNode[int]{key: "b"}
	unlock := lockNodes(b, nil, a, b, a)
	if a.mu.TryLock() || b.mu.TryLock() {
		t.Fatal("nodes should be locked")
	}
	unlock()
	for _, n := range []*GraphNode[int]{a, b} {
		if !n.mu.TryLock() {
			t.Fatalf("node %s still locked after unlock", n.Key())
		}
		n.mu.Unlock()
	}
	lockNodes[int]()()
}

func TestEdgeTargets(t *testing.T) {
	a, b := &GraphNode[int]{key: "a"}, &GraphNode[int]{key: "b"}
	got := edgeTargets(collectEdges([]*relation[int]{
		{node: a, weight: 1}, nil, {node: nil}, {node: b}, {node: a, weight: 2},
	}))
	if len(got) != 3 || got[0] != a || got[1] != b || got[2] != a {
		t.Fatalf("edgeTargets = %v", got)
	}
}

func TestFilterRelations(t *testing.T) {
	a, b := &GraphNode[int]{key: "a"}, &GraphNode[int]{key: "b"}
	relA, relB, relNil := &relation[int]{node: a}, &relation[int]{node: b}, &relation[int]{}
	backing := []*relation[int]{relA, relB, relNil}

	kept, dropped := filterRelations(backing, func(n *GraphNode[int]) bool { return n != a })
	if len(dropped) != 1 || dropped[0] != relA {
		t.Fatalf("dropped = %v, want [relA]", dropped)
	}
	if len(kept) != 2 || kept[0] != relB || kept[1] != relNil {
		t.Fatalf("kept = %v", kept)
	}
	if backing[2] != nil {
		t.Fatal("tail of backing array should be cleared")
	}

	kept, dropped = filterRelations(kept, func(*GraphNode[int]) bool { return true })
	if len(dropped) != 0 || len(kept) != 2 {
		t.Fatalf("keep-all: dropped=%v len=%d", dropped, len(kept))
	}
}

func TestGraphNode_addRelation(t *testing.T) {
	t.Run("nil receiver or target", func(t *testing.T) {
		var nilNode *GraphNode[int]
		n := &GraphNode[int]{key: "n"}
		if nilNode.addRelation(n, 1) != nil || n.addRelation(nil, 1) != nil {
			t.Fatal("expected nil relation")
		}
	})

	t.Run("upsert updates weight in both directions", func(t *testing.T) {
		a, b := &GraphNode[int]{key: "a"}, &GraphNode[int]{key: "b"}
		first := a.addRelation(b, 1)
		second := a.addRelation(b, 77)
		if first != second {
			t.Fatal("upsert should return the existing relation")
		}
		assertRelationCount(t, a, 1)
		assertRelationCount(t, b, 1)
		assertEdge(t, a, b, 77)
		assertEdge(t, b, a, 77)
	})

	t.Run("directed source or target adds one direction", func(t *testing.T) {
		for _, tc := range []struct{ srcDirected, dstDirected bool }{{true, false}, {false, true}, {true, true}} {
			src := &GraphNode[int]{key: "s", directed: tc.srcDirected}
			dst := &GraphNode[int]{key: "d", directed: tc.dstDirected}
			src.addRelation(dst, -9)
			assertEdge(t, src, dst, -9)
			assertNoEdge(t, dst, src)
		}
	})
}

func TestGraphNode_removeRelation(t *testing.T) {
	t.Run("no-op inputs", func(t *testing.T) {
		var nilNode *GraphNode[int]
		n := &GraphNode[int]{key: "n"}
		if nilNode.removeRelation(n) || n.removeRelation() || n.removeRelation(nil, nil) {
			t.Fatal("expected false for no-op inputs")
		}
		if n.removeRelation(&GraphNode[int]{key: "x"}) {
			t.Fatal("expected false when no relation exists")
		}
	})

	t.Run("undirected pair removes both directions", func(t *testing.T) {
		a, b, c := &GraphNode[int]{key: "a"}, &GraphNode[int]{key: "b"}, &GraphNode[int]{key: "c"}
		a.addRelation(b, 1)
		a.addRelation(c, 2)
		if !a.removeRelation(b, b) {
			t.Fatal("expected true")
		}
		assertNoEdge(t, a, b)
		assertNoEdge(t, b, a)
		assertEdge(t, a, c, 2)
		assertEdge(t, c, a, 2)
	})

	t.Run("directed receiver keeps reverse edges", func(t *testing.T) {
		a := &GraphNode[int]{key: "a", directed: true}
		b := &GraphNode[int]{key: "b"}
		a.addRelation(b, 1)
		b.addRelation(a, 2)
		if !a.removeRelation(b) {
			t.Fatal("expected true")
		}
		assertNoEdge(t, a, b)
		assertEdge(t, b, a, 2)
	})

	t.Run("undirected receiver keeps edges of directed target", func(t *testing.T) {
		a := &GraphNode[int]{key: "a"}
		b := &GraphNode[int]{key: "b", directed: true}
		a.addRelation(b, 1)
		b.addRelation(a, 2)
		a.removeRelation(b)
		assertNoEdge(t, a, b)
		assertEdge(t, b, a, 2)
	})

	t.Run("reports removal of reverse edge only", func(t *testing.T) {
		a, b := &GraphNode[int]{key: "a"}, &GraphNode[int]{key: "b"}
		b.relations = append(b.relations, &relation[int]{node: a, weight: 3})
		if !a.removeRelation(b) {
			t.Fatal("expected true when only reverse edge existed")
		}
		assertNoEdge(t, b, a)
	})
}

func TestGraphNode_destroy(t *testing.T) {
	type destroyProbe struct{ Label string }

	var nilNode *GraphNode[destroyProbe]
	nilNode.destroy()

	t.Run("node without relations", func(t *testing.T) {
		n := &GraphNode[destroyProbe]{key: "lonely"}
		n.destroy()
	})

	t.Run("removes all edges", func(t *testing.T) {
		a := buildNode("a", destroyProbe{}, false)
		b := buildNode("b", destroyProbe{}, false, &relation[destroyProbe]{node: a, weight: 1})
		c := buildNode("c", destroyProbe{}, true, &relation[destroyProbe]{node: a, weight: 2})
		d := buildNode("d", destroyProbe{}, false, &relation[destroyProbe]{node: b, weight: 3})
		a.addRelation(c, 4)

		a.destroy()

		assertRelationCount(t, a, 0)
		assertNoEdge(t, b, a)
		assertNoEdge(t, c, a)
		assertEdge(t, d, b, 3)
		assertEdge(t, b, d, 3)
	})
}

func TestGraph_scan(t *testing.T) {
	var nilGraph *Graph[int]
	if nilGraph.scan(func(string, int) bool { return true }) != nil {
		t.Fatal("nil graph should return nil")
	}

	g := New[int]()
	if g.scan(nil) != nil {
		t.Fatal("nil predicate should return nil")
	}

	// Edges to nodes outside the graph must not be traversed.
	outsider := buildNode("outsider", 99, false)
	member, _ := g.Add("member", 1, false)
	member.addRelation(outsider, 1)

	got := g.scan(func(string, int) bool { return true })
	if len(got) != 1 || got[0] != member {
		t.Fatalf("bfsFind visited %d nodes, want only the member", len(got))
	}
}

// --- Concurrency (run with -race) ---

func TestGraph_Concurrency(t *testing.T) {
	g := New[int]()
	hub, err := g.Add("hub", -1, false)
	if err != nil {
		t.Fatalf("Add hub: %v", err)
	}

	const n = 50
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			key := fmt.Sprint("n", i)
			if _, err := g.Add(key, i, i%2 == 0, rel(hub, i)); err != nil {
				t.Errorf("Add %s: %v", key, err)
			}
		})
		wg.Go(func() {
			_, _ = g.FindByKey(hub.Key())
			_, _ = g.FindByMetaData(fmt.Sprint(i))
		})
	}
	wg.Wait()

	if len(g.Nodes()) != n+1 {
		t.Fatalf("graph has %d nodes, want %d", len(g.Nodes()), n+1)
	}
	// Only undirected (odd) nodes create a hub -> node edge.
	assertRelationCount(t, hub, n/2)

	for i := range n {
		wg.Go(func() {
			key := fmt.Sprint("n", i)
			var err error
			if i%2 == 0 {
				err = g.Remove(key)
			} else {
				_, err = g.Update(key, i*10, false, rel(hub, 1))
			}
			if err != nil {
				t.Errorf("mutate %s: %v", key, err)
			}
		})
		wg.Go(func() { _, _ = g.FindByMetaData("0") })
	}
	wg.Wait()

	if len(g.Nodes()) != n/2+1 {
		t.Fatalf("graph has %d nodes, want %d", len(g.Nodes()), n/2+1)
	}
	assertRelationCount(t, hub, n/2)
	for _, node := range g.Nodes() {
		if node != hub {
			assertEdge(t, node, hub, 1)
			assertEdge(t, hub, node, 1)
		}
	}
}

// --- Read-only accessors ---

func TestGraphNode_accessors(t *testing.T) {
	var nilNode *GraphNode[city]
	if nilNode.Key() != "" || nilNode.Directed() || nilNode.Metadata() != (city{}) || nilNode.Relations() != nil {
		t.Fatal("nil node accessors should return zero values")
	}

	g := New[city]()
	a, _ := g.Add("a", city{"A", 1}, false)
	d, _ := g.Add("d", city{"D", 2}, true)
	n, _ := g.Add("n", city{"N", 3}, true, rel(a, 1.5), rel(d, -2))

	if n.Key() != "n" || !n.Directed() || n.Metadata() != (city{"N", 3}) {
		t.Fatalf("accessors = %q %v %+v", n.Key(), n.Directed(), n.Metadata())
	}
	edges := n.Relations()
	want := []Edge[city]{{Target: a, Weight: 1.5}, {Target: d, Weight: -2}}
	if !slices.Equal(edges, want) {
		t.Fatalf("Relations = %+v, want %+v", edges, want)
	}

	// The snapshot is independent of the node.
	edges[0].Weight = 99
	if n.Relations()[0].Weight != 1.5 {
		t.Fatal("Relations returned shared data")
	}
	_, _ = g.Update(n.Key(), city{"N", 3}, true)
	if len(edges) != 2 || len(n.Relations()) != 0 {
		t.Fatal("snapshot changed with the node, or node kept its relations")
	}
}

func TestGraph_LenAndNodes(t *testing.T) {
	var nilGraph *Graph[city]
	if nilGraph.Len() != 0 || nilGraph.Nodes() != nil {
		t.Fatal("nil graph should be empty")
	}

	g := New[city]()
	a, _ := g.Add("a", city{}, false)
	b, _ := g.Add("b", city{}, false)
	c, _ := g.Add("c", city{}, false)
	_ = g.Remove(b.Key())

	nodes := g.Nodes()
	if g.Len() != 2 || !slices.Equal(nodes, []*GraphNode[city]{a, c}) {
		t.Fatalf("Len = %d, Nodes = %v", g.Len(), nodes)
	}
	nodes[0] = nil
	if g.Nodes()[0] != a {
		t.Fatal("Nodes returned shared data")
	}
}

// --- Inbound relation bookkeeping ---

// checkInbound fails if any node's inbound counts differ from the relations
// that actually point to it.
func checkInbound[T any](t *testing.T, nodes []*GraphNode[T]) {
	t.Helper()
	want := make(map[*GraphNode[T]]map[*GraphNode[T]]int)
	for _, n := range nodes {
		for _, e := range n.Relations() {
			if want[e.Target] == nil {
				want[e.Target] = make(map[*GraphNode[T]]int)
			}
			want[e.Target][n]++
		}
	}
	for _, n := range nodes {
		n.mu.RLock()
		got := maps.Clone(n.inbound)
		n.mu.RUnlock()
		if len(got) == 0 && len(want[n]) == 0 {
			continue
		}
		if !maps.Equal(got, want[n]) {
			t.Fatalf("node %s inbound = %v, want %v", n.Key(), got, want[n])
		}
	}
}

func TestGraphNode_inbound(t *testing.T) {
	g := New[city]()
	a, _ := g.Add("a", city{}, false)
	b, _ := g.Add("b", city{}, false, rel(a, 1)) // a <-> b
	d, _ := g.Add("d", city{}, true, rel(a, 2))  // d -> a
	checkInbound(t, g.Nodes())
	if got := a.referrers(); len(got) != 2 {
		t.Fatalf("a referrers = %v, want b and d", got)
	}

	// Reweighting an existing relation does not count it twice.
	_, _ = g.Update(d.Key(), city{}, true, rel(a, 5))
	checkInbound(t, g.Nodes())

	// A self-loop counts the node as its own referrer, but referrers skips it.
	_, _ = g.Update(b.Key(), city{}, false, rel(a, 1), rel(b, 0))
	checkInbound(t, g.Nodes())
	if slices.Contains(b.referrers(), b) {
		t.Fatal("referrers must not include the node itself")
	}

	_ = g.Remove(a.Key())
	checkInbound(t, g.Nodes())
	if len(b.Relations()) != 1 || len(d.Relations()) != 0 {
		t.Fatalf("relations after removing a: b=%v d=%v", b.Relations(), d.Relations())
	}
}

func TestGraphNode_dropInbound(t *testing.T) {
	n, src := &GraphNode[int]{key: "n"}, &GraphNode[int]{key: "src"}
	n.addInbound(src)
	n.addInbound(src)
	n.dropInbound(src)
	if n.inbound[src] != 1 {
		t.Fatalf("count = %d, want 1", n.inbound[src])
	}
	n.dropInbound(src)
	n.dropInbound(src) // dropping a missing source is a no-op
	if _, ok := n.inbound[src]; ok {
		t.Fatal("source should be gone")
	}
}

// --- Concurrent readers through the accessors (run with -race) ---

func TestGraph_concurrentReadersAndWriters(t *testing.T) {
	g := New[int]()
	hub, _ := g.Add("hub", 0, false)

	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			key := fmt.Sprint("n", i)
			_, _ = g.Add(key, i, i%2 == 0, rel(hub, i))
			_, _ = g.Update(key, i*10, i%3 == 0, rel(hub, 1))
			if i%4 == 0 {
				_ = g.Remove(key)
			}
		})
		wg.Go(func() {
			for _, n := range g.Nodes() {
				_ = n.Key()
				_ = n.Directed()
				_ = n.Metadata()
				for _, e := range n.Relations() {
					_ = e.Target.Key()
				}
			}
			if n, err := g.FindByKey(hub.Key()); err == nil {
				_ = n.Relations()
			}
		})
	}
	wg.Wait()

	if g.Len() != 1+15 {
		t.Fatalf("Len = %d, want 16", g.Len())
	}
	checkInbound(t, g.Nodes())
}

// --- Benchmarks: operations must not depend on graph size ---

func benchmarkGraph(b *testing.B, size int) (*Graph[int], []string) {
	b.Helper()
	g := New[int]()
	keys := make([]string, size)
	var prev *GraphNode[int]
	for i := range size {
		keys[i] = fmt.Sprintf("%s/%d", b.Name(), i)
		var rels []map[string]any
		if prev != nil {
			rels = append(rels, rel(prev, 1))
		}
		prev, _ = g.Add(keys[i], i, false, rels...)
	}
	return g, keys
}

func BenchmarkGraph_Add(b *testing.B) {
	for _, size := range []int{1_000, 100_000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			g, keys := benchmarkGraph(b, size)
			last, _ := g.FindByKey(keys[len(keys)-1])
			for i := 0; b.Loop(); i++ {
				_, _ = g.Add(fmt.Sprintf("%s/extra-%d", b.Name(), i), i, false, rel(last, 1))
			}
		})
	}
}

func BenchmarkGraph_FindByKey(b *testing.B) {
	for _, size := range []int{1_000, 100_000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			g, keys := benchmarkGraph(b, size)
			for i := 0; b.Loop(); i++ {
				_, _ = g.FindByKey(keys[i%len(keys)])
			}
		})
	}
}

func BenchmarkGraph_RemoveAdd(b *testing.B) {
	for _, size := range []int{1_000, 100_000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			g, keys := benchmarkGraph(b, size)
			for i := 0; b.Loop(); i++ {
				key := keys[size/2]
				_ = g.Remove(key)
				_, _ = g.Add(key, i, false)
			}
		})
	}
}

func TestGraph_allStopsEarly(t *testing.T) {
	g := New[int]()
	for i := range 3 {
		if _, err := g.Add(fmt.Sprint("n", i), i, true); err != nil {
			t.Fatal(err)
		}
	}
	visited := 0
	for range g.all() {
		visited++
		break
	}
	if visited != 1 {
		t.Fatalf("visited %d nodes after break, want 1", visited)
	}
}

func TestGraph_Close(t *testing.T) {
	var nilGraph *Graph[int]
	if err := nilGraph.Close(); err != nil {
		t.Fatal(err)
	}

	g := New[int]()
	key := "closed"
	a, _ := g.Add(key, 1, false)
	if _, err := g.Add("other", 2, false, rel(a, 1)); err != nil {
		t.Fatal(err)
	}
	_ = g.Remove("other") // leave a hole
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if g.Len() != 0 || len(g.nodes) != 0 || g.holes != 0 {
		t.Fatalf("after Close: Len %d, slots %d, holes %d", g.Len(), len(g.nodes), g.holes)
	}

	// g is reusable, and its keys are free again.
	if _, err := g.Add(key, 4, false); err != nil || g.Len() != 1 {
		t.Fatalf("graph not reusable: %v", err)
	}
}

package graph

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
)

// The node registry is global and keyed by metadata type, so every test builds
// its keys from t.Name() to stay isolated from the others.

type city struct {
	Name       string
	Population int
}

var (
	runIDs  sync.Map // *testing.T -> int64
	nextRun atomic.Int64
)

// uk returns a registry key unique to this test run, so repeated runs
// (go test -count=N) never collide in the global registry.
func uk(t *testing.T, name string) string {
	t.Helper()
	id, _ := runIDs.LoadOrStore(t, nextRun.Add(1))
	return fmt.Sprintf("%s#%d/%s", t.Name(), id, name)
}

// edgeWeight reports the weight of the relation from -> to, if any.
func edgeWeight[T any](from, to *GraphNode[T]) (float64, bool) {
	from.mu.RLock()
	defer from.mu.RUnlock()
	for _, rel := range from.Relations {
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
		t.Fatalf("expected edge %s -> %s, found none", from.Key, to.Key)
	}
	if got != want {
		t.Fatalf("edge %s -> %s weight = %v, want %v", from.Key, to.Key, got, want)
	}
}

func assertNoEdge[T any](t *testing.T, from, to *GraphNode[T]) {
	t.Helper()
	if w, ok := edgeWeight(from, to); ok {
		t.Fatalf("unexpected edge %s -> %s (weight %v)", from.Key, to.Key, w)
	}
}

func assertRelationCount[T any](t *testing.T, n *GraphNode[T], want int) {
	t.Helper()
	n.mu.RLock()
	got := len(n.Relations)
	n.mu.RUnlock()
	if got != want {
		t.Fatalf("node %s has %d relations, want %d", n.Key, got, want)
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

func registered[T any](key string) (any, bool) {
	nodeRegistry.Lock()
	defer nodeRegistry.Unlock()
	bucket := registryBucket[T](false)
	if bucket == nil {
		return nil, false
	}
	v, ok := bucket[key]
	return v, ok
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

func TestRelation_snapshotAndToMap(t *testing.T) {
	var nilRel *Relation[int]
	if n, w := nilRel.snapshot(); n != nil || w != 0 {
		t.Fatalf("nil snapshot = (%v, %v), want (nil, 0)", n, w)
	}
	if m := nilRel.toMap(); m != nil {
		t.Fatalf("nil toMap = %v, want nil", m)
	}

	target := &GraphNode[int]{Key: "t"}
	r := &Relation[int]{Node: target, Weight: -12.5}
	if n, w := r.snapshot(); n != target || w != -12.5 {
		t.Fatalf("snapshot = (%v, %v), want (target, -12.5)", n, w)
	}
	m := r.toMap()
	if w, isFloat := m["Weight"].(float64); m["Node"] != target || !isFloat || w != -12.5 {
		t.Fatalf("toMap = %v (Weight %T)", m, m["Weight"])
	}
}

// --- Constructors ---

func TestNew(t *testing.T) {
	g := New[city]()
	if g == nil {
		t.Fatal("New returned nil")
	}
	if len(g.Nodes) != 0 {
		t.Fatalf("new graph has %d nodes, want 0", len(g.Nodes))
	}
	if New[city]() == g {
		t.Fatal("New must return distinct graphs")
	}
}

func TestNewNode(t *testing.T) {
	t.Run("no relations", func(t *testing.T) {
		md := city{"Lisbon", 500}
		n, err := NewNode(uk(t, "a"), md, true)
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		if n.Key != uk(t, "a") || !n.Directed || n.metadata != md || len(n.Relations) != 0 {
			t.Fatalf("unexpected node %+v", n)
		}
		if v, ok := registered[city](n.Key); !ok || v != n {
			t.Fatal("node not registered")
		}
	})

	t.Run("duplicate key", func(t *testing.T) {
		if _, err := NewNode(uk(t, "a"), city{}, false); err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		n, err := NewNode(uk(t, "a"), city{}, true)
		assertIntegrityError(t, err)
		if n != nil {
			t.Fatal("expected nil node on duplicate")
		}
	})

	t.Run("same key different metadata type", func(t *testing.T) {
		if _, err := NewNode(uk(t, "a"), city{}, false); err != nil {
			t.Fatalf("NewNode[city]: %v", err)
		}
		if _, err := NewNode(uk(t, "a"), "str", false); err != nil {
			t.Fatalf("NewNode[string] with same key: %v", err)
		}
	})

	t.Run("nil relations are ignored", func(t *testing.T) {
		n, err := NewNode(uk(t, "a"), city{}, false, nil, &Relation[city]{Weight: 9})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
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
			target, err := NewNode(uk(t, "target"), city{}, tc.targetDirected)
			if err != nil {
				t.Fatalf("NewNode target: %v", err)
			}
			n, err := NewNode(uk(t, "n"), city{}, tc.nodeDirected, &Relation[city]{Node: target, Weight: tc.weight})
			if err != nil {
				t.Fatalf("NewNode: %v", err)
			}
			assertEdge(t, n, target, tc.weight)
			if tc.wantReverse {
				assertEdge(t, target, n, tc.weight)
			} else {
				assertNoEdge(t, target, n)
			}
		})
	}

	t.Run("multiple targets with different weights", func(t *testing.T) {
		a, _ := NewNode(uk(t, "a"), city{}, false)
		b, _ := NewNode(uk(t, "b"), city{}, true)
		c, _ := NewNode(uk(t, "c"), city{}, false)
		n, err := NewNode(uk(t, "n"), city{}, false,
			&Relation[city]{Node: a, Weight: -1e12},
			&Relation[city]{Node: b, Weight: 1},
			&Relation[city]{Node: c, Weight: 100},
		)
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		assertRelationCount(t, n, 3)
		assertEdge(t, n, a, -1e12)
		assertEdge(t, n, b, 1)
		assertEdge(t, n, c, 100)
		assertEdge(t, a, n, -1e12)
		assertNoEdge(t, b, n)
		assertEdge(t, c, n, 100)
	})

	t.Run("repeated target keeps last weight", func(t *testing.T) {
		a, _ := NewNode(uk(t, "a"), city{}, false)
		n, err := NewNode(uk(t, "n"), city{}, false,
			&Relation[city]{Node: a, Weight: 1},
			&Relation[city]{Node: a, Weight: 42},
		)
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		assertRelationCount(t, n, 1)
		assertRelationCount(t, a, 1)
		assertEdge(t, n, a, 42)
		assertEdge(t, a, n, 42)
	})
}

// --- GraphNode.Update ---

func TestGraphNode_Update(t *testing.T) {
	t.Run("nil receiver", func(t *testing.T) {
		var n *GraphNode[city]
		got, err := n.Update("x", city{}, false)
		assertIntegrityError(t, err)
		if got != nil {
			t.Fatal("expected nil node")
		}
	})

	t.Run("without relations keeps existing edges", func(t *testing.T) {
		a, _ := NewNode(uk(t, "a"), city{}, false)
		n, _ := NewNode(uk(t, "n"), city{"Old", 1}, false, &Relation[city]{Node: a, Weight: 5})

		got, err := n.Update(n.Key, city{"New", 2}, false)
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if got != n || n.metadata != (city{"New", 2}) {
			t.Fatalf("metadata not updated: %+v", n.metadata)
		}
		assertEdge(t, n, a, 5)
		assertEdge(t, a, n, 5)
	})

	t.Run("rename frees old key", func(t *testing.T) {
		oldKey, newKey := uk(t, "old"), uk(t, "new")
		n, _ := NewNode(oldKey, city{}, false)
		if _, err := n.Update(newKey, city{}, false); err != nil {
			t.Fatalf("Update: %v", err)
		}
		if n.Key != newKey {
			t.Fatalf("Key = %q, want %q", n.Key, newKey)
		}
		if _, ok := registered[city](oldKey); ok {
			t.Fatal("old key still registered")
		}
		if v, ok := registered[city](newKey); !ok || v != n {
			t.Fatal("new key not registered to node")
		}
		if _, err := NewNode(oldKey, city{}, false); err != nil {
			t.Fatalf("old key should be reusable: %v", err)
		}
	})

	t.Run("rename to taken key fails and leaves node intact", func(t *testing.T) {
		_, _ = NewNode(uk(t, "taken"), city{}, false)
		a, _ := NewNode(uk(t, "a"), city{}, false)
		n, _ := NewNode(uk(t, "n"), city{"Keep", 1}, false, &Relation[city]{Node: a, Weight: 3})

		got, err := n.Update(uk(t, "taken"), city{"Lost", 2}, true, &Relation[city]{})
		assertIntegrityError(t, err)
		if got != nil {
			t.Fatal("expected nil node on collision")
		}
		if n.Key != uk(t, "n") || n.metadata != (city{"Keep", 1}) || n.Directed {
			t.Fatalf("node modified on failed update: %+v", n)
		}
		assertEdge(t, n, a, 3)
	})

	t.Run("replacing relations clears undirected reverse edges", func(t *testing.T) {
		a, _ := NewNode(uk(t, "a"), city{}, false)
		b, _ := NewNode(uk(t, "b"), city{}, false)
		n, _ := NewNode(uk(t, "n"), city{}, false, &Relation[city]{Node: a, Weight: 1})

		if _, err := n.Update(n.Key, city{}, false, &Relation[city]{Node: b, Weight: 8}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertNoEdge(t, n, a)
		assertNoEdge(t, a, n)
		assertEdge(t, n, b, 8)
		assertEdge(t, b, n, 8)
	})

	t.Run("undirected to directed", func(t *testing.T) {
		a, _ := NewNode(uk(t, "a"), city{}, false)
		c, _ := NewNode(uk(t, "c"), city{}, false)
		n, _ := NewNode(uk(t, "n"), city{}, false, &Relation[city]{Node: a, Weight: 2})

		if _, err := n.Update(n.Key, city{}, true, &Relation[city]{Node: c, Weight: 4}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		if !n.Directed {
			t.Fatal("node should be directed")
		}
		assertNoEdge(t, n, a)
		assertNoEdge(t, a, n)
		assertEdge(t, n, c, 4)
		assertNoEdge(t, c, n)
	})

	t.Run("directed to undirected", func(t *testing.T) {
		b, _ := NewNode(uk(t, "b"), city{}, false)
		n, _ := NewNode(uk(t, "n"), city{}, true, &Relation[city]{Node: b, Weight: 1})
		assertNoEdge(t, b, n)

		if _, err := n.Update(n.Key, city{}, false, &Relation[city]{Node: b, Weight: 9}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertEdge(t, n, b, 9)
		assertEdge(t, b, n, 9)
	})

	t.Run("empty relation clears all edges", func(t *testing.T) {
		a, _ := NewNode(uk(t, "a"), city{}, false)
		b, _ := NewNode(uk(t, "b"), city{}, true)
		n, _ := NewNode(uk(t, "n"), city{}, false,
			&Relation[city]{Node: a, Weight: 1},
			&Relation[city]{Node: b, Weight: 2},
		)
		if _, err := n.Update(n.Key, city{}, false, &Relation[city]{}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertRelationCount(t, n, 0)
		assertNoEdge(t, a, n)
	})

	t.Run("registers an unregistered node", func(t *testing.T) {
		n := &GraphNode[city]{Key: uk(t, "loose")}
		if _, err := n.Update(n.Key, city{"X", 1}, false); err != nil {
			t.Fatalf("Update: %v", err)
		}
		if v, ok := registered[city](n.Key); !ok || v != n {
			t.Fatal("node not registered after update")
		}
	})
}

// --- Graph.Add ---

func TestGraph_Add(t *testing.T) {
	t.Run("nil graph", func(t *testing.T) {
		var g *Graph[city]
		n, err := g.Add(uk(t, "a"), city{}, false)
		assertIntegrityError(t, err)
		if n != nil {
			t.Fatal("expected nil node")
		}
	})

	t.Run("adds node", func(t *testing.T) {
		g := New[city]()
		n, err := g.Add(uk(t, "a"), city{"Porto", 200}, true)
		if err != nil {
			t.Fatalf("Add: %v", err)
		}
		if len(g.Nodes) != 1 || g.Nodes[0] != n {
			t.Fatalf("graph nodes = %v", g.Nodes)
		}
		if n.Key != uk(t, "a") || !n.Directed || n.metadata != (city{"Porto", 200}) {
			t.Fatalf("unexpected node %+v", n)
		}
	})

	t.Run("duplicate key in same graph", func(t *testing.T) {
		g := New[city]()
		_, _ = g.Add(uk(t, "a"), city{}, false)
		_, err := g.Add(uk(t, "a"), city{}, false)
		assertIntegrityError(t, err)
		if len(g.Nodes) != 1 {
			t.Fatalf("graph has %d nodes, want 1", len(g.Nodes))
		}
	})

	t.Run("duplicate key across graphs", func(t *testing.T) {
		g1, g2 := New[city](), New[city]()
		if _, err := g1.Add(uk(t, "a"), city{}, false); err != nil {
			t.Fatalf("Add: %v", err)
		}
		_, err := g2.Add(uk(t, "a"), city{}, false)
		assertIntegrityError(t, err)
		if len(g2.Nodes) != 0 {
			t.Fatal("node added to second graph despite error")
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
			target, err := g.Add(uk(t, "target"), city{}, tc.targetDirected)
			if err != nil {
				t.Fatalf("Add target: %v", err)
			}
			n, err := g.Add(uk(t, "n"), city{}, tc.nodeDirected, rel(target, tc.weight))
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
		u1, _ := g.Add(uk(t, "u1"), city{}, false)
		u2, _ := g.Add(uk(t, "u2"), city{}, false)
		d1, _ := g.Add(uk(t, "d1"), city{}, true)

		hub, err := g.Add(uk(t, "hub"), city{}, false, rel(u1, 1), rel(u2, 20), rel(d1, 300))
		if err != nil {
			t.Fatalf("Add hub: %v", err)
		}
		dir, err := g.Add(uk(t, "dir"), city{}, true, rel(hub, -5), rel(u1, 6))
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
			member, _ := g.Add(uk(t, "member"), city{}, false)
			foreign, _ := New[city]().Add(uk(t, "foreign"), city{}, false)

			n, err := g.Add(uk(t, "n"), city{}, false, rel(member, 1), tc.rel(member, foreign))
			assertIntegrityError(t, err)
			if n != nil || len(g.Nodes) != 1 {
				t.Fatal("node must not be added on invalid relation")
			}
			assertRelationCount(t, member, 0)
			if _, ok := registered[city](uk(t, "n")); ok {
				t.Fatal("key must not be registered on invalid relation")
			}
		})
	}

	t.Run("nil slots in graph are skipped", func(t *testing.T) {
		g := New[city]()
		g.Nodes = append(g.Nodes, nil)
		a, err := g.Add(uk(t, "a"), city{}, false)
		if err != nil {
			t.Fatalf("Add: %v", err)
		}
		if _, err := g.Add(uk(t, "b"), city{}, false, rel(a, 2)); err != nil {
			t.Fatalf("Add with relation: %v", err)
		}
		if len(g.Nodes) != 3 {
			t.Fatalf("graph has %d slots, want 3", len(g.Nodes))
		}
	})
}

// --- Graph.Update ---

func TestGraph_Update(t *testing.T) {
	t.Run("nil graph", func(t *testing.T) {
		var g *Graph[city]
		_, err := g.Update(uk(t, "a"), city{}, false)
		assertIntegrityError(t, err)
	})

	t.Run("not found", func(t *testing.T) {
		g := New[city]()
		n, err := g.Update(uk(t, "missing"), city{}, false)
		assertNotFoundError(t, err)
		if n != nil {
			t.Fatal("expected nil node")
		}
	})

	t.Run("invalid relation leaves node unchanged", func(t *testing.T) {
		g := New[city]()
		a, _ := g.Add(uk(t, "a"), city{}, false)
		n, _ := g.Add(uk(t, "n"), city{"Keep", 1}, false, rel(a, 4))

		_, err := g.Update(n.Key, city{"Lost", 2}, true, rel(a, "bad"))
		assertIntegrityError(t, err)
		if n.metadata != (city{"Keep", 1}) || n.Directed {
			t.Fatalf("node modified on failed update: %+v", n)
		}
		assertEdge(t, n, a, 4)
		assertEdge(t, a, n, 4)
	})

	t.Run("no relations clears outgoing and undirected reverse edges", func(t *testing.T) {
		g := New[city]()
		a, _ := g.Add(uk(t, "a"), city{}, false)
		d, _ := g.Add(uk(t, "d"), city{}, true)
		n, _ := g.Add(uk(t, "n"), city{"Old", 1}, false, rel(a, 1), rel(d, 2))

		got, err := g.Update(n.Key, city{"New", 2}, false)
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
		a, _ := g.Add(uk(t, "a"), city{}, false)
		b, _ := g.Add(uk(t, "b"), city{}, true)
		n, _ := g.Add(uk(t, "n"), city{}, false, rel(a, 1), rel(b, 2))

		if _, err := g.Update(n.Key, city{}, false, rel(a, 100), rel(b, int16(-200))); err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertEdge(t, n, a, 100)
		assertEdge(t, a, n, 100)
		assertEdge(t, n, b, -200)
		assertNoEdge(t, b, n)
	})

	t.Run("mixed directed and undirected nodes", func(t *testing.T) {
		g := New[city]()
		b, _ := g.Add(uk(t, "b"), city{}, false)
		a, _ := g.Add(uk(t, "a"), city{}, true, rel(b, 1))
		assertEdge(t, a, b, 1)
		assertNoEdge(t, b, a)

		// Undirected B -> directed A only adds B -> A.
		if _, err := g.Update(b.Key, city{}, false, rel(a, 3)); err != nil {
			t.Fatalf("Update b: %v", err)
		}
		assertEdge(t, b, a, 3)
		assertEdge(t, a, b, 1)

		// Clearing directed A must not touch B -> A.
		if _, err := g.Update(a.Key, city{}, true); err != nil {
			t.Fatalf("Update a: %v", err)
		}
		assertRelationCount(t, a, 0)
		assertEdge(t, b, a, 3)

		// Making A undirected with a relation to B creates both directions.
		if _, err := g.Update(a.Key, city{}, false, rel(b, 9)); err != nil {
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
	g.Nodes = append(g.Nodes, nil)
	u, _ := g.Add(uk(t, "u"), city{"U", 1}, false)
	d, _ := g.Add(uk(t, "d"), city{"D", 2}, true, rel(u, 4))
	// Undirected cycle back through u.
	w, _ := g.Add(uk(t, "w"), city{"W", 3}, false, rel(u, 2), rel(d, 5))

	for _, want := range []*GraphNode[city]{u, d, w} {
		got, err := g.FindByKey(want.Key)
		if err != nil {
			t.Fatalf("FindByKey(%q): %v", want.Key, err)
		}
		if got != want {
			t.Fatalf("FindByKey(%q) returned wrong node", want.Key)
		}
	}

	t.Run("missing key", func(t *testing.T) {
		n, err := g.FindByKey(uk(t, "missing"))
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

	t.Run("finds renamed node", func(t *testing.T) {
		g := New[city]()
		n, _ := g.Add(uk(t, "old"), city{}, false)
		if _, err := n.Update(uk(t, "new"), city{}, false); err != nil {
			t.Fatalf("Update: %v", err)
		}
		if got, err := g.FindByKey(uk(t, "new")); err != nil || got != n {
			t.Fatalf("FindByKey(new) = %v, %v", got, err)
		}
		if _, err := g.FindByKey(uk(t, "old")); err == nil {
			t.Fatal("old key should no longer be found")
		}
	})
}

// --- Graph.FindByMetaData ---

func TestGraph_FindByMetaData(t *testing.T) {
	g := New[city]()
	lisbon, _ := g.Add(uk(t, "lisbon"), city{"Lisbon", 545}, false)
	porto, _ := g.Add(uk(t, "porto"), city{"Porto", 231}, true, rel(lisbon, 3))
	faro, _ := g.Add(uk(t, "faro"), city{"Faro", 64}, false, rel(lisbon, 7), rel(porto, 1))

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
					t.Fatalf("result[%d] = %s, want %s", i, got[i].Key, tt.want[i].Key)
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
		n, _ := sg.Add(uk(t, "s"), "Hello World", false)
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
		assertNotFoundError(t, New[city]().Remove(uk(t, "missing")))
	})

	t.Run("removes node and every relation to it in a mixed graph", func(t *testing.T) {
		g := New[city]()
		g.Nodes = append(g.Nodes, nil)
		target, _ := g.Add(uk(t, "target"), city{}, false)
		u, _ := g.Add(uk(t, "u"), city{}, false, rel(target, 1))    // u <-> target
		d, _ := g.Add(uk(t, "d"), city{}, true, rel(target, 2))     // d -> target
		other, _ := g.Add(uk(t, "other"), city{}, false, rel(u, 3)) // unrelated edge
		_, _ = g.Update(target.Key, city{}, false, rel(u, 1), rel(d, 4), rel(other, 5))

		if err := g.Remove(target.Key); err != nil {
			t.Fatalf("Remove: %v", err)
		}

		if len(g.Nodes) != 4 {
			t.Fatalf("graph has %d slots, want 4", len(g.Nodes))
		}
		for _, n := range g.Nodes {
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

		if _, err := g.FindByKey(target.Key); err == nil {
			t.Fatal("removed node still findable")
		}
		if _, ok := registered[city](target.Key); ok {
			t.Fatal("removed key still registered")
		}
		assertNotFoundError(t, g.Remove(target.Key))

		if _, err := g.Add(target.Key, city{}, false); err != nil {
			t.Fatalf("key should be reusable after Remove: %v", err)
		}
	})
}

// --- Internal helpers ---

func TestLockNodes(t *testing.T) {
	a, b := &GraphNode[int]{Key: "a"}, &GraphNode[int]{Key: "b"}
	unlock := lockNodes(b, nil, a, b, a)
	if a.mu.TryLock() || b.mu.TryLock() {
		t.Fatal("nodes should be locked")
	}
	unlock()
	for _, n := range []*GraphNode[int]{a, b} {
		if !n.mu.TryLock() {
			t.Fatalf("node %s still locked after unlock", n.Key)
		}
		n.mu.Unlock()
	}
	lockNodes[int]()()
}

func TestRelationTargets(t *testing.T) {
	a, b := &GraphNode[int]{Key: "a"}, &GraphNode[int]{Key: "b"}
	got := relationTargets([]*Relation[int]{
		{Node: a, Weight: 1}, nil, {Node: nil}, {Node: b}, {Node: a, Weight: 2},
	})
	if len(got) != 2 || got[0] != a || got[1] != b {
		t.Fatalf("relationTargets = %v", got)
	}
}

func TestFilterRelations(t *testing.T) {
	a, b := &GraphNode[int]{Key: "a"}, &GraphNode[int]{Key: "b"}
	relA, relB, relNil := &Relation[int]{Node: a}, &Relation[int]{Node: b}, &Relation[int]{}
	backing := []*Relation[int]{relA, relB, relNil}

	kept, removed := filterRelations(backing, func(n *GraphNode[int]) bool { return n != a })
	if !removed {
		t.Fatal("removed = false, want true")
	}
	if len(kept) != 2 || kept[0] != relB || kept[1] != relNil {
		t.Fatalf("kept = %v", kept)
	}
	if backing[2] != nil {
		t.Fatal("tail of backing array should be cleared")
	}

	kept, removed = filterRelations(kept, func(*GraphNode[int]) bool { return true })
	if removed || len(kept) != 2 {
		t.Fatalf("keep-all: removed=%v len=%d", removed, len(kept))
	}
}

func TestRegistryBucketAndUnregisterKey(t *testing.T) {
	type probe struct{}
	nodeRegistry.Lock()
	defer nodeRegistry.Unlock()

	if registryBucket[probe](false) != nil {
		t.Fatal("bucket should not exist yet")
	}
	unregisterKey[probe]("absent") // no bucket: no-op

	bucket := registryBucket[probe](true)
	bucket["a"], bucket["b"] = 1, 2
	unregisterKey[probe]("a")
	if registryBucket[probe](false) == nil {
		t.Fatal("bucket removed while still holding keys")
	}
	unregisterKey[probe]("b")
	if registryBucket[probe](false) != nil {
		t.Fatal("empty bucket should be deleted")
	}
}

func TestGraphNode_addRelation(t *testing.T) {
	t.Run("nil receiver or target", func(t *testing.T) {
		var nilNode *GraphNode[int]
		n := &GraphNode[int]{Key: "n"}
		if nilNode.addRelation(n, 1) != nil || n.addRelation(nil, 1) != nil {
			t.Fatal("expected nil relation")
		}
	})

	t.Run("upsert updates weight in both directions", func(t *testing.T) {
		a, b := &GraphNode[int]{Key: "a"}, &GraphNode[int]{Key: "b"}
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
			src := &GraphNode[int]{Key: "s", Directed: tc.srcDirected}
			dst := &GraphNode[int]{Key: "d", Directed: tc.dstDirected}
			src.addRelation(dst, -9)
			assertEdge(t, src, dst, -9)
			assertNoEdge(t, dst, src)
		}
	})
}

func TestGraphNode_removeRelation(t *testing.T) {
	t.Run("no-op inputs", func(t *testing.T) {
		var nilNode *GraphNode[int]
		n := &GraphNode[int]{Key: "n"}
		if nilNode.removeRelation(n) || n.removeRelation() || n.removeRelation(nil, nil) {
			t.Fatal("expected false for no-op inputs")
		}
		if n.removeRelation(&GraphNode[int]{Key: "x"}) {
			t.Fatal("expected false when no relation exists")
		}
	})

	t.Run("undirected pair removes both directions", func(t *testing.T) {
		a, b, c := &GraphNode[int]{Key: "a"}, &GraphNode[int]{Key: "b"}, &GraphNode[int]{Key: "c"}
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
		a := &GraphNode[int]{Key: "a", Directed: true}
		b := &GraphNode[int]{Key: "b"}
		a.addRelation(b, 1)
		b.addRelation(a, 2)
		if !a.removeRelation(b) {
			t.Fatal("expected true")
		}
		assertNoEdge(t, a, b)
		assertEdge(t, b, a, 2)
	})

	t.Run("undirected receiver keeps edges of directed target", func(t *testing.T) {
		a := &GraphNode[int]{Key: "a"}
		b := &GraphNode[int]{Key: "b", Directed: true}
		a.addRelation(b, 1)
		b.addRelation(a, 2)
		a.removeRelation(b)
		assertNoEdge(t, a, b)
		assertEdge(t, b, a, 2)
	})

	t.Run("reports removal of reverse edge only", func(t *testing.T) {
		a, b := &GraphNode[int]{Key: "a"}, &GraphNode[int]{Key: "b"}
		b.Relations = append(b.Relations, &Relation[int]{Node: a, Weight: 3})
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

	t.Run("unregistered type", func(t *testing.T) {
		type unregistered struct{}
		n := &GraphNode[unregistered]{Key: "lonely"}
		n.destroy()
	})

	t.Run("removes all edges and registry entry", func(t *testing.T) {
		a, _ := NewNode(uk(t, "a"), destroyProbe{}, false)
		b, _ := NewNode(uk(t, "b"), destroyProbe{}, false, &Relation[destroyProbe]{Node: a, Weight: 1})
		c, _ := NewNode(uk(t, "c"), destroyProbe{}, true, &Relation[destroyProbe]{Node: a, Weight: 2})
		d, _ := NewNode(uk(t, "d"), destroyProbe{}, false, &Relation[destroyProbe]{Node: b, Weight: 3})
		a.addRelation(c, 4)

		a.destroy()

		assertRelationCount(t, a, 0)
		assertNoEdge(t, b, a)
		assertNoEdge(t, c, a)
		assertEdge(t, d, b, 3)
		assertEdge(t, b, d, 3)
		if _, ok := registered[destroyProbe](a.Key); ok {
			t.Fatal("destroyed key still registered")
		}
		if _, err := NewNode(a.Key, destroyProbe{}, false); err != nil {
			t.Fatalf("key should be reusable: %v", err)
		}
	})
}

func TestGraph_bfsFind(t *testing.T) {
	var nilGraph *Graph[int]
	if nilGraph.bfsFind(func(string, int) bool { return true }) != nil {
		t.Fatal("nil graph should return nil")
	}

	g := New[int]()
	if g.bfsFind(nil) != nil {
		t.Fatal("nil predicate should return nil")
	}

	// Edges to nodes outside the graph must not be traversed.
	outsider, _ := NewNode(uk(t, "outsider"), 99, false)
	member, _ := g.Add(uk(t, "member"), 1, false)
	member.addRelation(outsider, 1)

	got := g.bfsFind(func(string, int) bool { return true })
	if len(got) != 1 || got[0] != member {
		t.Fatalf("bfsFind visited %d nodes, want only the member", len(got))
	}
}

// --- Concurrency (run with -race) ---

func TestGraph_Concurrency(t *testing.T) {
	g := New[int]()
	hub, err := g.Add(uk(t, "hub"), -1, false)
	if err != nil {
		t.Fatalf("Add hub: %v", err)
	}

	const n = 50
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			key := uk(t, fmt.Sprint("n", i))
			if _, err := g.Add(key, i, i%2 == 0, rel(hub, i)); err != nil {
				t.Errorf("Add %s: %v", key, err)
			}
		})
		wg.Go(func() {
			_, _ = g.FindByKey(hub.Key)
			_, _ = g.FindByMetaData(fmt.Sprint(i))
		})
	}
	wg.Wait()

	if len(g.Nodes) != n+1 {
		t.Fatalf("graph has %d nodes, want %d", len(g.Nodes), n+1)
	}
	// Only undirected (odd) nodes create a hub -> node edge.
	assertRelationCount(t, hub, n/2)

	for i := range n {
		wg.Go(func() {
			key := uk(t, fmt.Sprint("n", i))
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

	if len(g.Nodes) != n/2+1 {
		t.Fatalf("graph has %d nodes, want %d", len(g.Nodes), n/2+1)
	}
	assertRelationCount(t, hub, n/2)
	for _, node := range g.Nodes {
		if node != hub {
			assertEdge(t, node, hub, 1)
			assertEdge(t, hub, node, 1)
		}
	}
}

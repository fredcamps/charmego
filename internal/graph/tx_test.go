package graph

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"sync"
	"testing"
)

// nodeShape is a comparable view of a node: key, direction, metadata and
// outgoing edge weights by target key.
type nodeShape struct {
	Key      string
	Directed bool
	Metadata any
	Edges    map[string]float64
}

// shapeOf returns the committed shape of every node of g, in g.Nodes order.
func shapeOf[T any](g *Graph[T]) []nodeShape {
	g.mu.RLock()
	defer g.mu.RUnlock()

	shapes := make([]nodeShape, 0, len(g.Nodes))
	for _, n := range g.Nodes {
		if n == nil {
			shapes = append(shapes, nodeShape{})
			continue
		}
		snap := n.capture()
		edges := make(map[string]float64, len(snap.relations))
		for _, r := range snap.relations {
			if r.target != nil {
				edges[r.target.key()] = r.weight
			}
		}
		shapes = append(shapes, nodeShape{Key: snap.key, Directed: snap.directed, Metadata: snap.metadata, Edges: edges})
	}
	return shapes
}

func assertShape[T any](t *testing.T, g *Graph[T], want []nodeShape) {
	t.Helper()
	if got := shapeOf(g); !reflect.DeepEqual(got, want) {
		t.Fatalf("graph shape changed\n got: %+v\nwant: %+v", got, want)
	}
}

func assertUnlocked[T any](t *testing.T, g *Graph[T]) {
	t.Helper()
	if !g.mu.TryLock() {
		t.Fatal("graph is still locked")
	}
	g.mu.Unlock()
}

// memJournal is an in-memory Journal that can be made to fail.
type memJournal[T any] struct {
	mu      sync.Mutex
	fail    error
	records [][]Op[T]
}

func (j *memJournal[T]) Append(ops []Op[T]) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.fail != nil {
		return j.fail
	}
	j.records = append(j.records, append([]Op[T](nil), ops...))
	return nil
}

func (j *memJournal[T]) setFail(err error) {
	j.mu.Lock()
	j.fail = err
	j.mu.Unlock()
}

// mixedGraph builds: u1 <-> u2 (7), d -> u1 (-3), u2 -> d (11), u1 <-> u3 (0).
type mixedFixture struct {
	g          *Graph[city]
	u1, u2, u3 *GraphNode[city]
	d          *GraphNode[city]
}

func newMixedFixture(t *testing.T, opts ...Option[city]) mixedFixture {
	t.Helper()
	g := New(opts...)
	must := func(n *GraphNode[city], err error) *GraphNode[city] {
		t.Helper()
		if err != nil {
			t.Fatalf("fixture: %v", err)
		}
		return n
	}
	u1 := must(g.Add(uk(t, "u1"), city{"Lisbon", 545}, false))
	u2 := must(g.Add(uk(t, "u2"), city{"Porto", 231}, false, rel(u1, 7)))
	d := must(g.Add(uk(t, "d"), city{"Faro", 64}, true, rel(u1, -3)))
	must(g.Update(u2.Key, city{"Porto", 231}, false, rel(u1, 7), rel(d, 11)))
	u3 := must(g.Add(uk(t, "u3"), city{"Braga", 193}, false, rel(u1, DEFAULT_WEIGHT)))
	return mixedFixture{g: g, u1: u1, u2: u2, u3: u3, d: d}
}

// --- Begin / Commit / Rollback ---

func TestGraph_Begin(t *testing.T) {
	var nilGraph *Graph[city]
	tx, err := nilGraph.Begin()
	assertIntegrityError(t, err)
	if tx != nil {
		t.Fatal("expected nil tx")
	}

	g := New[city]()
	tx, err = g.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if g.mu.TryRLock() {
		t.Fatal("readers must be blocked while a transaction is open")
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	assertUnlocked(t, g)
}

func TestTx_Commit(t *testing.T) {
	g := New[city]()
	tx, _ := g.Begin()
	a, err := tx.Add(uk(t, "a"), city{"A", 1}, false)
	if err != nil {
		t.Fatalf("Add a: %v", err)
	}
	b, err := tx.Add(uk(t, "b"), city{"B", 2}, true, rel(a, 4))
	if err != nil {
		t.Fatalf("Add b: %v", err)
	}
	if _, err := tx.Update(a.Key, city{"A2", 1}, false, rel(b, 2)); err != nil {
		t.Fatalf("Update a: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	assertUnlocked(t, g)
	if got, err := g.FindByKey(a.Key); err != nil || got != a || a.metadata.Name != "A2" {
		t.Fatalf("committed a not visible: %v, %v", got, err)
	}
	assertEdge(t, a, b, 2) // b is directed: no mirror b -> a with weight 2
	assertEdge(t, b, a, 4) // b's own directed edge is untouched

	if err := tx.Commit(); !errors.Is(err, ErrTxDone) {
		t.Fatalf("second Commit = %v, want ErrTxDone", err)
	}
	if err := tx.Rollback(); !errors.Is(err, ErrTxDone) {
		t.Fatalf("Rollback after Commit = %v, want ErrTxDone", err)
	}
}

func TestTx_Rollback(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T, tx *Tx[city], f mixedFixture)
	}{
		{"add undirected node linked to undirected and directed nodes", func(t *testing.T, tx *Tx[city], f mixedFixture) {
			if _, err := tx.Add(uk(t, "n"), city{"New", 1}, false, rel(f.u1, 9), rel(f.d, -4)); err != nil {
				t.Fatalf("Add: %v", err)
			}
		}},
		{"add directed node", func(t *testing.T, tx *Tx[city], f mixedFixture) {
			if _, err := tx.Add(uk(t, "n"), city{"New", 1}, true, rel(f.u2, 100)); err != nil {
				t.Fatalf("Add: %v", err)
			}
		}},
		{"update undirected to directed with new weights", func(t *testing.T, tx *Tx[city], f mixedFixture) {
			if _, err := tx.Update(f.u1.Key, city{"Changed", 0}, true, rel(f.u3, 50)); err != nil {
				t.Fatalf("Update: %v", err)
			}
		}},
		{"update directed to undirected", func(t *testing.T, tx *Tx[city], f mixedFixture) {
			if _, err := tx.Update(f.d.Key, city{"Changed", 0}, false, rel(f.u1, 1), rel(f.u2, 2)); err != nil {
				t.Fatalf("Update: %v", err)
			}
		}},
		{"update clearing relations", func(t *testing.T, tx *Tx[city], f mixedFixture) {
			if _, err := tx.Update(f.u2.Key, city{}, false); err != nil {
				t.Fatalf("Update: %v", err)
			}
		}},
		{"remove hub with incoming directed edge", func(t *testing.T, tx *Tx[city], f mixedFixture) {
			if err := tx.Remove(f.u1.Key); err != nil {
				t.Fatalf("Remove: %v", err)
			}
		}},
		{"remove directed node", func(t *testing.T, tx *Tx[city], f mixedFixture) {
			if err := tx.Remove(f.d.Key); err != nil {
				t.Fatalf("Remove: %v", err)
			}
		}},
		{"many operations", func(t *testing.T, tx *Tx[city], f mixedFixture) {
			n, err := tx.Add(uk(t, "n"), city{"New", 1}, false, rel(f.u1, 9))
			if err != nil {
				t.Fatalf("Add: %v", err)
			}
			if _, err := tx.Update(f.u3.Key, city{}, true, rel(n, 3), rel(f.d, 8)); err != nil {
				t.Fatalf("Update: %v", err)
			}
			if err := tx.Remove(f.u1.Key); err != nil {
				t.Fatalf("Remove u1: %v", err)
			}
			if err := tx.Remove(n.Key); err != nil {
				t.Fatalf("Remove n: %v", err)
			}
			if _, err := tx.Add(n.Key, city{"Again", 2}, true, rel(f.u2, 5)); err != nil {
				t.Fatalf("re-Add n: %v", err)
			}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newMixedFixture(t)
			before := shapeOf(f.g)
			beforeNodes := append([]*GraphNode[city](nil), f.g.Nodes...)
			u1Relations := append([]*Relation[city](nil), f.u1.Relations...)

			tx, _ := f.g.Begin()
			tt.run(t, tx, f)
			if err := tx.Rollback(); err != nil {
				t.Fatalf("Rollback: %v", err)
			}

			assertUnlocked(t, f.g)
			assertShape(t, f.g, before)
			if !reflect.DeepEqual(f.g.Nodes, beforeNodes) {
				t.Fatal("node identities changed after rollback")
			}
			if !reflect.DeepEqual(f.u1.Relations, u1Relations) {
				t.Fatal("relation identities changed after rollback")
			}
			for _, n := range beforeNodes {
				if v, ok := registered[city](n.Key); !ok || v != n {
					t.Fatalf("registry entry for %s not restored", n.Key)
				}
			}
			if _, ok := registered[city](uk(t, "n")); ok {
				t.Fatal("key added in rolled back transaction is still registered")
			}
			if _, err := f.g.Add(uk(t, "n"), city{}, false); err != nil {
				t.Fatalf("key of rolled back Add should be free: %v", err)
			}
		})
	}
}

func TestTx_failedOperationKeepsTransactionUsable(t *testing.T) {
	f := newMixedFixture(t)
	tx, _ := f.g.Begin()

	_, err := tx.Add(f.u1.Key, city{}, false)
	assertIntegrityError(t, err)
	_, err = tx.Add(uk(t, "x"), city{}, false, rel(f.u1, "bad"))
	assertIntegrityError(t, err)
	_, err = tx.Update(uk(t, "missing"), city{}, false)
	assertNotFoundError(t, err)
	_, err = tx.Update(f.u1.Key, city{}, false, rel(f.u1, math.NaN()))
	assertIntegrityError(t, err)
	assertNotFoundError(t, tx.Remove(uk(t, "missing")))

	n, err := tx.Add(uk(t, "n"), city{"Ok", 1}, false, rel(f.u1, 2))
	if err != nil {
		t.Fatalf("Add after failures: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	assertEdge(t, n, f.u1, 2)
	assertEdge(t, f.u1, n, 2)
}

func TestTx_endedTransaction(t *testing.T) {
	g := New[city]()
	tx, _ := g.Begin()
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	if _, err := tx.Add("x", city{}, false); !errors.Is(err, ErrTxDone) {
		t.Fatalf("Add = %v", err)
	}
	if _, err := tx.Update("x", city{}, false); !errors.Is(err, ErrTxDone) {
		t.Fatalf("Update = %v", err)
	}
	if err := tx.Remove("x"); !errors.Is(err, ErrTxDone) {
		t.Fatalf("Remove = %v", err)
	}
	if _, err := tx.FindByKey("x"); !errors.Is(err, ErrTxDone) {
		t.Fatalf("FindByKey = %v", err)
	}
	if _, err := tx.FindByMetaData("x"); !errors.Is(err, ErrTxDone) {
		t.Fatalf("FindByMetaData = %v", err)
	}
	if err := tx.Rollback(); !errors.Is(err, ErrTxDone) {
		t.Fatalf("second Rollback = %v", err)
	}

	var nilTx *Tx[city]
	if err := nilTx.Commit(); !errors.Is(err, ErrTxDone) {
		t.Fatalf("nil Commit = %v", err)
	}
}

func TestTx_reads(t *testing.T) {
	f := newMixedFixture(t)
	tx, _ := f.g.Begin()
	n, _ := tx.Add(uk(t, "n"), city{"Coimbra", 140}, true, rel(f.u1, 1))

	if got, err := tx.FindByKey(n.Key); err != nil || got != n {
		t.Fatalf("tx.FindByKey own write = %v, %v", got, err)
	}
	got, err := tx.FindByMetaData("coimbra")
	if err != nil || len(got) != 1 || got[0] != n {
		t.Fatalf("tx.FindByMetaData own write = %v, %v", got, err)
	}
	_, err = tx.FindByKey(uk(t, "missing"))
	assertNotFoundError(t, err)
	_, err = tx.FindByMetaData("madrid")
	assertNotFoundError(t, err)

	if f.g.mu.TryRLock() {
		t.Fatal("outside readers must not see an open transaction")
	}
	_ = tx.Rollback()

	_, err = f.g.FindByKey(n.Key)
	assertNotFoundError(t, err)
}

// --- Transaction helper ---

func TestGraph_Transaction(t *testing.T) {
	t.Run("nil graph", func(t *testing.T) {
		var g *Graph[city]
		assertIntegrityError(t, g.Transaction(func(*Tx[city]) error { return nil }))
	})

	t.Run("commits on success", func(t *testing.T) {
		g := New[city]()
		err := g.Transaction(func(tx *Tx[city]) error {
			a, err := tx.Add(uk(t, "a"), city{}, false)
			if err != nil {
				return err
			}
			_, err = tx.Add(uk(t, "b"), city{}, false, rel(a, 3))
			return err
		})
		if err != nil {
			t.Fatalf("Transaction: %v", err)
		}
		if len(g.Nodes) != 2 {
			t.Fatalf("graph has %d nodes, want 2", len(g.Nodes))
		}
		assertUnlocked(t, g)
	})

	t.Run("rolls back on error", func(t *testing.T) {
		f := newMixedFixture(t)
		before := shapeOf(f.g)
		abort := errors.New("abort")
		err := f.g.Transaction(func(tx *Tx[city]) error {
			if err := tx.Remove(f.u1.Key); err != nil {
				return err
			}
			if _, err := tx.Add(uk(t, "n"), city{}, false, rel(f.u2, 1)); err != nil {
				return err
			}
			return abort
		})
		if !errors.Is(err, abort) {
			t.Fatalf("Transaction = %v, want abort", err)
		}
		assertShape(t, f.g, before)
		assertUnlocked(t, f.g)
	})

	t.Run("rolls back on panic", func(t *testing.T) {
		f := newMixedFixture(t)
		before := shapeOf(f.g)
		func() {
			defer func() {
				if r := recover(); r != "boom" {
					t.Fatalf("recovered %v, want boom", r)
				}
			}()
			_ = f.g.Transaction(func(tx *Tx[city]) error {
				_ = tx.Remove(f.d.Key)
				panic("boom")
			})
		}()
		assertShape(t, f.g, before)
		assertUnlocked(t, f.g)
	})

	t.Run("fn ending the transaction itself", func(t *testing.T) {
		g := New[city]()
		err := g.Transaction(func(tx *Tx[city]) error { return tx.Commit() })
		if !errors.Is(err, ErrTxDone) {
			t.Fatalf("Transaction after inner Commit = %v, want ErrTxDone", err)
		}
		err = g.Transaction(func(tx *Tx[city]) error {
			_ = tx.Rollback()
			return nil
		})
		if !errors.Is(err, ErrTxDone) {
			t.Fatalf("Transaction = %v, want ErrTxDone", err)
		}
		assertUnlocked(t, g)
	})
}

// --- Durability through the journal ---

func TestTx_commitJournal(t *testing.T) {
	journal := &memJournal[city]{}
	f := newMixedFixture(t, WithJournal[city](journal))
	fixtureRecords := len(journal.records)

	err := f.g.Transaction(func(tx *Tx[city]) error {
		n, err := tx.Add(uk(t, "n"), city{"N", 1}, true, rel(f.u1, 5), rel(f.d, -2))
		if err != nil {
			return err
		}
		_, _ = tx.Add(n.Key, city{}, false) // failed operations are not journaled
		if _, err := tx.Update(f.u2.Key, city{"P", 2}, false); err != nil {
			return err
		}
		return tx.Remove(f.u3.Key)
	})
	if err != nil {
		t.Fatalf("Transaction: %v", err)
	}

	if len(journal.records) != fixtureRecords+1 {
		t.Fatalf("journal has %d records, want %d", len(journal.records), fixtureRecords+1)
	}
	want := []Op[city]{
		{Kind: OpAdd, Key: uk(t, "n"), Metadata: city{"N", 1}, Directed: true,
			Relations: []EdgeSpec{{Key: f.u1.Key, Weight: 5}, {Key: f.d.Key, Weight: -2}}},
		{Kind: OpUpdate, Key: f.u2.Key, Metadata: city{"P", 2}},
		{Kind: OpRemove, Key: f.u3.Key},
	}
	if got := journal.records[len(journal.records)-1]; !reflect.DeepEqual(got, want) {
		t.Fatalf("journal record\n got: %+v\nwant: %+v", got, want)
	}

	t.Run("rolled back and empty transactions are not journaled", func(t *testing.T) {
		count := len(journal.records)
		_ = f.g.Transaction(func(tx *Tx[city]) error {
			_, _ = tx.Add(uk(t, "x"), city{}, false)
			return errors.New("abort")
		})
		_ = f.g.Transaction(func(*Tx[city]) error { return nil })
		_ = f.g.Remove(uk(t, "missing"))
		if len(journal.records) != count {
			t.Fatalf("journal grew from %d to %d records", count, len(journal.records))
		}
	})
}

func TestTx_commitJournalFailureRollsBack(t *testing.T) {
	journal := &memJournal[city]{}
	f := newMixedFixture(t, WithJournal[city](journal))
	before := shapeOf(f.g)
	diskFull := errors.New("disk full")
	journal.setFail(diskFull)

	_, err := f.g.Add(uk(t, "n"), city{}, false, rel(f.u1, 1))
	if !errors.Is(err, diskFull) {
		t.Fatalf("Add = %v, want disk full", err)
	}
	_, err = f.g.Update(f.u1.Key, city{}, true)
	if !errors.Is(err, diskFull) {
		t.Fatalf("Update = %v, want disk full", err)
	}
	if err := f.g.Remove(f.u1.Key); !errors.Is(err, diskFull) {
		t.Fatalf("Remove = %v, want disk full", err)
	}

	assertShape(t, f.g, before)
	assertUnlocked(t, f.g)
	if _, ok := registered[city](uk(t, "n")); ok {
		t.Fatal("key of failed commit is still registered")
	}

	journal.setFail(nil)
	if err := f.g.Remove(f.u1.Key); err != nil {
		t.Fatalf("Remove after recovery: %v", err)
	}
}

func TestTx_apply(t *testing.T) {
	g := New[city]()
	tx, _ := g.Begin()
	defer func() { _ = tx.Rollback() }()

	assertIntegrityError(t, tx.apply(Op[city]{Kind: "rename", Key: "x"}))
	assertNotFoundError(t, tx.apply(Op[city]{
		Kind: OpAdd, Key: uk(t, "x"), Relations: []EdgeSpec{{Key: uk(t, "missing")}},
	}))
}

// --- Isolation under concurrency (run with -race) ---

func TestGraph_TransactionIsolation(t *testing.T) {
	g := New[int]()
	abort := errors.New("abort")

	const pairs = 40
	var wg sync.WaitGroup
	for i := range pairs {
		wg.Go(func() {
			err := g.Transaction(func(tx *Tx[int]) error {
				a, err := tx.Add(uk(t, fmt.Sprint("a", i)), i, false)
				if err != nil {
					return err
				}
				if _, err := tx.Add(uk(t, fmt.Sprint("b", i)), i, false, rel(a, i)); err != nil {
					return err
				}
				if i%2 == 1 {
					return abort
				}
				return nil
			})
			if (i%2 == 1) != errors.Is(err, abort) {
				t.Errorf("pair %d: Transaction = %v", i, err)
			}
		})
		wg.Go(func() {
			nodes, _ := g.FindByMetaData("")
			if len(nodes)%2 != 0 {
				t.Errorf("reader saw %d nodes: a partial transaction leaked", len(nodes))
			}
			for _, n := range nodes {
				if _, _, rels := n.state(); len(rels) != 1 {
					t.Errorf("reader saw node %s with %d relations", n.Key, len(rels))
				}
			}
		})
	}
	wg.Wait()

	if len(g.Nodes) != pairs {
		t.Fatalf("graph has %d nodes, want %d", len(g.Nodes), pairs)
	}
	for _, n := range g.Nodes {
		if n.metadata%2 == 1 {
			t.Fatalf("node %s from an aborted transaction was kept", n.Key)
		}
	}
}

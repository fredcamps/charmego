package vector

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/fredcamps/charmego/internal/vector/distance"
)

func TestTx_commitIsAtomic(t *testing.T) {
	db := openDB(t, t.TempDir(), testOptions(2, distance.L2))
	_ = db.Insert(1, []float32{1, 1}, nil)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_ = tx.Insert(2, []float32{2, 2}, nil)
	_ = tx.Update(1, []float32{3, 3}, nil)
	_ = tx.Insert(3, []float32{4, 4}, nil)
	_ = tx.Delete(3)

	// Readers see none of it, and do not wait for the transaction.
	assertMissing(t, db, 2)
	if mustGet(t, db, 1).Vector[0] != 1 || db.Len() != 1 {
		t.Fatal("uncommitted write visible to readers")
	}
	if db.writer.TryLock() {
		t.Fatal("a second writer must wait for the open transaction")
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if mustGet(t, db, 2).Vector[0] != 2 || mustGet(t, db, 1).Vector[0] != 3 || db.Len() != 2 {
		t.Fatal("committed writes not all visible")
	}
	assertMissing(t, db, 3)
	if !db.writer.TryLock() {
		t.Fatal("writer lock not released by Commit")
	}
	db.writer.Unlock()
}

func TestTx_rollback(t *testing.T) {
	db := openDB(t, t.TempDir(), testOptions(2, distance.L2))
	_ = db.Insert(1, []float32{1, 1}, nil)
	_ = db.Checkpoint()

	tx, _ := db.Begin()
	_ = tx.Delete(1)
	_ = tx.Insert(2, []float32{2, 2}, nil)
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	mustGet(t, db, 1)
	assertMissing(t, db, 2)
	if db.Len() != 1 {
		t.Fatalf("Len = %d, want 1", db.Len())
	}
}

func TestTx_seesOwnWrites(t *testing.T) {
	db := openDB(t, t.TempDir(), testOptions(2, distance.L2))
	_ = db.Insert(1, []float32{0, 0}, nil)
	_ = db.Insert(2, []float32{1, 0}, nil)
	_ = db.Checkpoint()
	_ = db.Insert(3, []float32{2, 0}, nil)

	tx, _ := db.Begin()
	defer func() { _ = tx.Rollback() }()

	_ = tx.Delete(1)
	_ = tx.Update(2, []float32{10, 0}, map[string]string{"v": "2"})
	_ = tx.Insert(4, []float32{0.5, 0}, nil)

	if _, err := tx.Get(1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("tx.Get deleted = %v", err)
	}
	if rec, err := tx.Get(2); err != nil || rec.Vector[0] != 10 || rec.Metadata["v"] != "2" {
		t.Fatalf("tx.Get updated = %+v, %v", rec, err)
	}
	if rec, err := tx.Get(3); err != nil || rec.Vector[0] != 2 {
		t.Fatalf("tx.Get committed = %+v, %v", rec, err)
	}
	if _, err := tx.Get(9); !errors.Is(err, ErrNotFound) {
		t.Fatalf("tx.Get missing = %v", err)
	}

	results, err := tx.Search([]float32{0, 0}, 10)
	if err != nil {
		t.Fatalf("tx.Search: %v", err)
	}
	var ids []uint64
	for _, r := range results {
		ids = append(ids, r.ID)
	}
	if !slices.Equal(ids, []uint64{4, 3, 2}) {
		t.Fatalf("tx.Search ids = %v, want [4 3 2]", ids)
	}

	if err := tx.Insert(4, []float32{1, 1}, nil); !errors.Is(err, ErrExists) {
		t.Fatalf("tx.Insert own write = %v", err)
	}
	if err := tx.Update(1, []float32{1, 1}, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("tx.Update own delete = %v", err)
	}
	if err := tx.Insert(1, []float32{7, 7}, nil); err != nil {
		t.Fatalf("tx.Insert after own delete: %v", err)
	}
	if _, err := tx.Search([]float32{1}, 1); !errors.Is(err, ErrDimension) {
		t.Fatalf("tx.Search wrong dim = %v", err)
	}
	if err := tx.Upsert(5, []float32{math.Float32frombits(0x7fc00000), 0}, nil); !errors.Is(err, ErrInvalidVector) {
		t.Fatalf("tx.Upsert NaN = %v", err)
	}
}

func TestTx_ended(t *testing.T) {
	db := openDB(t, t.TempDir(), testOptions(2, distance.L2))
	tx, _ := db.Begin()
	_ = tx.Commit()

	v := []float32{1, 1}
	checks := map[string]error{
		"Commit":   tx.Commit(),
		"Rollback": tx.Rollback(),
		"Insert":   tx.Insert(1, v, nil),
		"Upsert":   tx.Upsert(1, v, nil),
		"Update":   tx.Update(1, v, nil),
		"Delete":   tx.Delete(1),
	}
	_, checks["Get"] = tx.Get(1)
	_, checks["Search"] = tx.Search(v, 1)
	var nilTx *Tx
	checks["nil Commit"] = nilTx.Commit()
	for name, err := range checks {
		if !errors.Is(err, ErrTxDone) {
			t.Errorf("%s = %v, want ErrTxDone", name, err)
		}
	}
}

func TestDB_Transaction(t *testing.T) {
	db := openDB(t, t.TempDir(), testOptions(2, distance.L2))

	abort := errors.New("abort")
	err := db.Transaction(func(tx *Tx) error {
		_ = tx.Insert(1, []float32{1, 1}, nil)
		return abort
	})
	if !errors.Is(err, abort) {
		t.Fatalf("Transaction = %v", err)
	}
	assertMissing(t, db, 1)

	func() {
		defer func() { _ = recover() }()
		_ = db.Transaction(func(tx *Tx) error {
			_ = tx.Insert(1, []float32{1, 1}, nil)
			panic("boom")
		})
	}()
	assertMissing(t, db, 1)

	if err := db.Transaction(func(tx *Tx) error { return tx.Commit() }); !errors.Is(err, ErrTxDone) {
		t.Fatalf("inner Commit = %v", err)
	}
	if err := db.Transaction(func(tx *Tx) error { return tx.Insert(1, []float32{1, 1}, nil) }); err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	mustGet(t, db, 1)
}

func TestDB_concurrentTransactions(t *testing.T) {
	db := openDB(t, t.TempDir(), testOptions(4, distance.L2))
	abort := errors.New("abort")

	const writers = 30
	var wg sync.WaitGroup
	for i := range uint64(writers) {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(i, i))
			err := db.Transaction(func(tx *Tx) error {
				if err := tx.Insert(2*i, randomVector(rng, 4), nil); err != nil {
					return err
				}
				if err := tx.Insert(2*i+1, randomVector(rng, 4), nil); err != nil {
					return err
				}
				if i%3 == 0 {
					return abort
				}
				return nil
			})
			if (i%3 == 0) != errors.Is(err, abort) {
				t.Errorf("writer %d: %v", i, err)
			}
		})
		wg.Go(func() {
			if n := db.Len(); n%2 != 0 {
				t.Errorf("reader saw %d records: half a transaction leaked", n)
			}
			if _, err := db.Search([]float32{0, 0, 0, 0}, 5); err != nil {
				t.Errorf("Search: %v", err)
			}
		})
		if i%10 == 0 {
			wg.Go(func() {
				if err := db.Checkpoint(); err != nil {
					t.Errorf("Checkpoint: %v", err)
				}
			})
		}
	}
	wg.Wait()

	if want := 2 * (writers - writers/3); db.Len() != want {
		t.Fatalf("Len = %d, want %d", db.Len(), want)
	}
}

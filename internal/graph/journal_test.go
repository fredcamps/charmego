package graph

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"
)

// simulateRestart destroys every node of g so their keys are free again, as
// if the process had restarted, without journaling anything.
func simulateRestart[T any](g *Graph[T]) {
	for _, n := range g.Nodes {
		n.destroy()
	}
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read journal: %v", err)
	}
	return strings.SplitAfter(string(data), "\n")
}

func TestFileJournal_roundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "graph.wal")
	journal, err := OpenFileJournal[city](path)
	if err != nil {
		t.Fatalf("OpenFileJournal: %v", err)
	}

	f := newMixedFixture(t, WithJournal[city](journal))
	err = f.g.Transaction(func(tx *Tx[city]) error {
		n, err := tx.Add(uk(t, "n"), city{"Évora", 53}, true, rel(f.u1, -9.75), rel(f.d, 0.1))
		if err != nil {
			return err
		}
		if _, err := tx.Update(f.u3.Key, city{"Braga", 194}, false, rel(n, 1)); err != nil {
			return err
		}
		return tx.Remove(f.u2.Key)
	})
	if err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	want := shapeOf(f.g)
	records := len(readLines(t, path))

	simulateRestart(f.g)
	if err := journal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenFileJournal[city](path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	g := New(WithJournal[city](reopened))
	if err := reopened.Replay(g); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	assertShape(t, g, want)
	if got := len(readLines(t, path)); got != records {
		t.Fatalf("replay re-journaled operations: %d lines, want %d", got, records)
	}

	if _, err := g.Add(uk(t, "after"), city{}, false); err != nil {
		t.Fatalf("Add after replay: %v", err)
	}
	if got := len(readLines(t, path)); got != records+1 {
		t.Fatalf("journal has %d lines, want %d", got, records+1)
	}
}

func TestOpenFileJournal_truncatesIncompleteRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "graph.wal")
	complete := `[{"kind":"add","key":"` + uk(t, "a") + `","metadata":{"Name":"A","Population":1}}]` + "\n"
	torn := `[{"kind":"add","key":"` + uk(t, "b")
	if err := os.WriteFile(path, []byte(complete+torn), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}

	// Replay straight from the file also ignores the torn tail.
	file, _ := os.Open(path)
	g := New[city]()
	if err := Replay(file, g); err != nil {
		t.Fatalf("Replay with torn tail: %v", err)
	}
	file.Close()
	if len(g.Nodes) != 1 || g.Nodes[0].Key != uk(t, "a") {
		t.Fatalf("replayed %d nodes, want only a", len(g.Nodes))
	}
	simulateRestart(g)

	journal, err := OpenFileJournal[city](path)
	if err != nil {
		t.Fatalf("OpenFileJournal: %v", err)
	}
	defer journal.Close()

	data, _ := os.ReadFile(path)
	if string(data) != complete {
		t.Fatalf("journal = %q, want only the complete record", data)
	}
	if err := journal.Append([]Op[city]{{Kind: OpRemove, Key: uk(t, "a")}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if lines := readLines(t, path); len(lines) != 3 || lines[2] != "" {
		t.Fatalf("journal lines = %q", lines)
	}
}

func TestReplay_errors(t *testing.T) {
	t.Run("nil graph", func(t *testing.T) {
		assertIntegrityError(t, Replay[city](strings.NewReader(""), nil))
	})

	t.Run("read error", func(t *testing.T) {
		err := Replay(iotest.ErrReader(errors.New("io")), New[city]())
		if err == nil || !strings.Contains(err.Error(), "record 1") {
			t.Fatalf("Replay = %v", err)
		}
	})

	t.Run("corrupt record", func(t *testing.T) {
		err := Replay(strings.NewReader("[]\nnot json\n"), New[city]())
		if err == nil || !strings.Contains(err.Error(), "decode journal record 2") {
			t.Fatalf("Replay = %v", err)
		}
	})

	t.Run("failing record is rolled back as a whole", func(t *testing.T) {
		record := `[{"kind":"add","key":"` + uk(t, "x") + `","metadata":{}},` +
			`{"kind":"update","key":"` + uk(t, "missing") + `","metadata":{}}]` + "\n"
		g := New[city]()
		err := Replay(strings.NewReader(record), g)
		assertNotFoundError(t, err)
		if !strings.Contains(err.Error(), "replay journal record 1") {
			t.Fatalf("Replay = %v", err)
		}
		if len(g.Nodes) != 0 {
			t.Fatal("partially applied record was kept")
		}
		if _, ok := registered[city](uk(t, "x")); ok {
			t.Fatal("key from rolled back record is registered")
		}
	})
}

func TestFileJournal_errors(t *testing.T) {
	t.Run("open in missing directory", func(t *testing.T) {
		_, err := OpenFileJournal[city](filepath.Join(t.TempDir(), "missing", "graph.wal"))
		if err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("replay missing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "graph.wal")
		journal, _ := OpenFileJournal[city](path)
		defer journal.Close()
		_ = os.Remove(path)
		if err := journal.Replay(New[city]()); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("append after close", func(t *testing.T) {
		journal, _ := OpenFileJournal[city](filepath.Join(t.TempDir(), "graph.wal"))
		if err := journal.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := journal.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
		if err := journal.Append(nil); !errors.Is(err, ErrJournalClosed) {
			t.Fatalf("Append = %v, want ErrJournalClosed", err)
		}
	})

	t.Run("unencodable metadata", func(t *testing.T) {
		journal, _ := OpenFileJournal[func()](filepath.Join(t.TempDir(), "graph.wal"))
		defer journal.Close()
		if err := journal.Append([]Op[func()]{{Kind: OpAdd, Metadata: func() {}}}); err == nil {
			t.Fatal("expected encode error")
		}
	})

	t.Run("seek failure", func(t *testing.T) {
		journal, _ := OpenFileJournal[city](filepath.Join(t.TempDir(), "graph.wal"))
		_ = journal.file.Close()
		if err := journal.Append(nil); err == nil {
			t.Fatal("expected error")
		}
		journal.file = nil
	})

	t.Run("write failure leaves no partial record", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "graph.wal")
		journal, _ := OpenFileJournal[city](path)
		_ = journal.file.Close()
		readOnly, _ := os.Open(path)
		journal.file = readOnly
		defer journal.Close()

		if err := journal.Append([]Op[city]{{Kind: OpRemove, Key: "x"}}); err == nil {
			t.Fatal("expected write error")
		}
		if data, _ := os.ReadFile(path); len(data) != 0 {
			t.Fatalf("journal = %q, want empty", data)
		}
	})
}

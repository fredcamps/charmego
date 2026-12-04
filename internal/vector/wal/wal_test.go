package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

type entry struct {
	lsn     uint64
	payload string
}

func replayAll(t *testing.T, l *Log) []entry {
	t.Helper()
	var out []entry
	if err := l.Replay(func(lsn uint64, payload []byte) error {
		out = append(out, entry{lsn, string(payload)})
		return nil
	}); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	return out
}

func openLog(t *testing.T, path string) *Log {
	t.Helper()
	l, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func TestLog_appendReplayReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	l := openLog(t, path)
	want := []entry{{1, "a"}, {2, ""}, {5, "ccc"}}
	for _, e := range want {
		if err := l.Append(e.lsn, []byte(e.payload)); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if got := replayAll(t, l); !slices.Equal(got, want) {
		t.Fatalf("Replay = %v, want %v", got, want)
	}
	if l.Size() != 3*frameHeader+4 {
		t.Fatalf("Size = %d", l.Size())
	}

	// Appends continue after a replay.
	if err := l.Append(6, []byte("d")); err != nil {
		t.Fatalf("Append after replay: %v", err)
	}
	_ = l.Close()

	reopened := openLog(t, path)
	if got := replayAll(t, reopened); len(got) != 4 || got[3] != (entry{6, "d"}) {
		t.Fatalf("after reopen = %v", got)
	}
	if err := reopened.Append(6, nil); !errors.Is(err, ErrOrder) {
		t.Fatalf("non-increasing lsn = %v", err)
	}
}

func TestOpen_truncatesDamagedTail(t *testing.T) {
	tests := []struct {
		name   string
		damage func(data []byte) []byte
	}{
		{"torn header", func(d []byte) []byte { return append(d, 1, 2, 3) }},
		{"torn payload", func(d []byte) []byte { return d[:len(d)-1] }},
		{"bad checksum", func(d []byte) []byte { d[len(d)-1] ^= 0xff; return d }},
		{"lsn going back", func(d []byte) []byte {
			first := slices.Clone(d[:frameHeader+1])
			return append(d, first...)
		}},
		{"huge length", func(d []byte) []byte {
			return append(d, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "wal.log")
			l := openLog(t, path)
			_ = l.Append(1, []byte("x"))
			_ = l.Append(2, []byte("y"))
			_ = l.Close()

			data, _ := os.ReadFile(path)
			_ = os.WriteFile(path, tt.damage(data), 0o600)

			reopened := openLog(t, path)
			got := replayAll(t, reopened)
			if len(got) == 0 || got[0] != (entry{1, "x"}) {
				t.Fatalf("Replay = %v", got)
			}
			if err := reopened.Append(10, []byte("z")); err != nil {
				t.Fatalf("Append after repair: %v", err)
			}
			if got := replayAll(t, reopened); got[len(got)-1] != (entry{10, "z"}) {
				t.Fatalf("Replay after repair = %v", got)
			}
		})
	}
}

func TestLog_Reset(t *testing.T) {
	l := openLog(t, filepath.Join(t.TempDir(), "wal.log"))
	_ = l.Append(7, []byte("x"))
	if err := l.Reset(); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if got := replayAll(t, l); len(got) != 0 || l.Size() != 0 {
		t.Fatalf("after Reset: %v, size %d", got, l.Size())
	}
	if err := l.Append(1, []byte("y")); err != nil {
		t.Fatalf("Append after Reset: %v", err)
	}
}

func TestLog_ReplayStopsOnError(t *testing.T) {
	l := openLog(t, filepath.Join(t.TempDir(), "wal.log"))
	_ = l.Append(1, nil)
	_ = l.Append(2, nil)
	stop := errors.New("stop")
	calls := 0
	err := l.Replay(func(uint64, []byte) error { calls++; return stop })
	if !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("Replay = %v after %d calls", err, calls)
	}
	if err := l.Append(3, nil); err != nil {
		t.Fatalf("Append after failed replay: %v", err)
	}
	if got := replayAll(t, l); len(got) != 3 {
		t.Fatalf("records = %v", got)
	}
}

func TestLog_errors(t *testing.T) {
	if _, err := Open(filepath.Join(t.TempDir(), "missing", "wal.log")); err == nil {
		t.Fatal("Open in missing directory succeeded")
	}

	l := openLog(t, filepath.Join(t.TempDir(), "wal.log"))
	_ = l.Close()
	if err := l.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := l.Append(1, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append = %v", err)
	}
	if err := l.Replay(func(uint64, []byte) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Replay = %v", err)
	}
	if err := l.Reset(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Reset = %v", err)
	}

	t.Run("write failure", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "wal.log")
		l := openLog(t, path)
		_ = l.Append(1, []byte("ok"))
		_ = l.file.Close()
		readOnly, _ := os.Open(path)
		l.file = readOnly

		if err := l.Append(2, []byte("fail")); err == nil {
			t.Fatal("expected write error")
		}
		if err := l.Reset(); err == nil {
			t.Fatal("expected reset error")
		}
		if got := replayAll(t, l); len(got) != 1 {
			t.Fatalf("records after failed append = %v", got)
		}
	})
}

func TestLog_concurrentAppend(t *testing.T) {
	l := openLog(t, filepath.Join(t.TempDir(), "wal.log"))
	var (
		mu   sync.Mutex
		next uint64
		wg   sync.WaitGroup
	)
	for range 8 {
		wg.Go(func() {
			for range 10 {
				mu.Lock()
				next++
				err := l.Append(next, []byte(fmt.Sprint(next)))
				mu.Unlock()
				if err != nil {
					t.Errorf("Append: %v", err)
				}
			}
		})
	}
	wg.Wait()
	if got := replayAll(t, l); len(got) != 80 {
		t.Fatalf("records = %d, want 80", len(got))
	}
}

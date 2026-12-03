package graph

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

// ErrJournalClosed is returned when appending to a closed [FileJournal].
var ErrJournalClosed = errors.New("graph journal is closed")

// OpKind names a journaled graph operation.
type OpKind string

// Journaled operation kinds.
const (
	OpAdd    OpKind = "add"
	OpUpdate OpKind = "update"
	OpRemove OpKind = "remove"
)

// EdgeSpec is a journaled relation: its target's key and its weight.
type EdgeSpec struct {
	Key    string  `json:"key"`
	Weight float64 `json:"weight"`
}

// Op is one committed graph operation as stored in a [Journal]. Relations are
// stored by target key so the operation can be replayed on a fresh graph.
type Op[T any] struct {
	Kind      OpKind     `json:"kind"`
	Key       string     `json:"key"`
	Metadata  T          `json:"metadata"`
	Directed  bool       `json:"directed,omitempty"`
	Relations []EdgeSpec `json:"relations,omitempty"`
}

// Journal is the write-ahead log that makes transactions durable.
//
// Specification:
//   - Append receives the operations of one committed transaction, in order.
//   - When Append returns nil, the record must survive a process crash; when
//     it returns an error, the record must not be replayed later.
//   - Records must be replayed in append order, one transaction per record.
//
// Concurrency: implementations must be safe for concurrent use.
type Journal[T any] interface {
	Append(ops []Op[T]) error
}

// FileJournal is a [Journal] stored as an append-only file with one JSON
// record per line, synced to disk on every append.
//
// Specification:
//   - A record is a JSON array of [Op] values followed by a newline; the
//     newline marks the record as complete.
//   - An incomplete trailing record, left by a crash during an append, is
//     discarded on open and ignored by [Replay].
//
// Preconditions:
//   - T must round-trip through encoding/json.
//
// Concurrency: safe for concurrent use.
type FileJournal[T any] struct {
	mu   sync.Mutex
	path string
	file *os.File
}

// OpenFileJournal opens or creates the journal file at path.
//
// Postconditions:
//   - Any incomplete trailing record is truncated, so new records start on a
//     fresh line.
//   - The file is created with permissions 0600 if it does not exist.
//
// Errors:
//   - Any error from opening, reading or truncating the file.
func OpenFileJournal[T any](path string) (*FileJournal[T], error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("graph: open journal: %w", err)
	}

	end, err := completeRecordsEnd(file)
	if err == nil {
		err = file.Truncate(end)
	}
	if err == nil {
		_, err = file.Seek(end, io.SeekStart)
	}
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("graph: open journal: %w", err)
	}
	return &FileJournal[T]{path: path, file: file}, nil
}

// completeRecordsEnd returns the offset just past the last newline in file.
func completeRecordsEnd(file *os.File) (int64, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	reader := bufio.NewReader(file)
	var end int64
	for {
		line, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			return end, nil
		}
		if err != nil {
			return 0, err
		}
		end += int64(len(line))
	}
}

// Append writes ops as one record and syncs it to disk.
//
// Postconditions:
//   - On success the record is complete and on stable storage.
//   - On failure the file is truncated back to its previous end, so no
//     partial record remains (best effort if the file itself is failing).
//
// Errors:
//   - [ErrJournalClosed] if the journal was closed.
//   - Any encoding, write or sync error.
func (j *FileJournal[T]) Append(ops []Op[T]) error {
	record, err := json.Marshal(ops)
	if err != nil {
		return fmt.Errorf("graph: encode journal record: %w", err)
	}
	record = append(record, '\n')

	j.mu.Lock()
	defer j.mu.Unlock()

	if j.file == nil {
		return ErrJournalClosed
	}
	offset, err := j.file.Seek(0, io.SeekCurrent)
	if err != nil {
		return fmt.Errorf("graph: append journal record: %w", err)
	}
	if _, err = j.file.Write(record); err == nil {
		err = j.file.Sync()
	}
	if err != nil {
		_ = j.file.Truncate(offset)
		_, _ = j.file.Seek(offset, io.SeekStart)
		return fmt.Errorf("graph: append journal record: %w", err)
	}
	return nil
}

// Replay applies every complete record of the journal file to g (see
// [Replay]).
func (j *FileJournal[T]) Replay(g *Graph[T]) error {
	file, err := os.Open(j.path)
	if err != nil {
		return fmt.Errorf("graph: replay journal: %w", err)
	}
	defer file.Close()
	return Replay(file, g)
}

// Close closes the journal file.
//
// Postconditions:
//   - Later appends fail with [ErrJournalClosed]; closing twice is a no-op.
func (j *FileJournal[T]) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.file == nil {
		return nil
	}
	err := j.file.Close()
	j.file = nil
	return err
}

// Replay rebuilds g by applying, in order, every complete record read from r,
// each record as one transaction.
//
// Preconditions:
//   - g is non-nil, and its nodes and the registry hold none of the keys the
//     journal adds (typically g is empty in a fresh process).
//
// Postconditions:
//   - Replayed operations are not appended to g's journal again.
//   - An incomplete trailing record (no final newline) is ignored.
//   - Records applied before an error stay applied; the failing record is
//     rolled back as a whole.
//
// Errors:
//   - [*IntegrityError] if g is nil.
//   - A wrapped error naming the 1-based record number if a record cannot be
//     decoded or applied.
func Replay[T any](r io.Reader, g *Graph[T]) error {
	if g == nil {
		return &IntegrityError{Message: "cannot replay a journal into a nil graph"}
	}

	reader := bufio.NewReader(r)
	for record := 1; ; record++ {
		line, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("graph: read journal record %d: %w", record, err)
		}

		var ops []Op[T]
		if err := json.Unmarshal(line, &ops); err != nil {
			return fmt.Errorf("graph: decode journal record %d: %w", record, err)
		}
		err = g.run(nil, func(tx *Tx[T]) error {
			for _, op := range ops {
				if err := tx.apply(op); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("graph: replay journal record %d: %w", record, err)
		}
	}
}

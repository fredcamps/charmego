// Package wal implements a write-ahead log: an append-only file of
// checksummed records, each tagged with a log sequence number (LSN).
//
// Specification:
//   - A record is framed as payload length (uint32), CRC-32C (uint32) of the
//     LSN and payload, LSN (uint64), then the payload, all little endian.
//   - Append returns only after the record is synced to stable storage; a
//     failed append leaves no partial record behind (best effort if the file
//     itself is failing).
//   - On Open, the log is truncated at the first incomplete or corrupt
//     record. Since records are synced one after another, only the tail can
//     be damaged by a crash; what follows it was never acknowledged.
//   - LSNs are chosen by the caller and must strictly increase.
//
// Concurrency: a Log is safe for concurrent use.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

const frameHeader = 16

// MaxPayload bounds a record's payload, so a corrupt length cannot trigger a
// huge allocation.
const MaxPayload = 1 << 30

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var (
	// ErrClosed is returned when using a closed log.
	ErrClosed = errors.New("wal: log is closed")
	// ErrOrder is returned when appending an LSN that does not increase.
	ErrOrder = errors.New("wal: lsn must increase")
	// ErrTooLarge is returned for a payload above MaxPayload.
	ErrTooLarge = errors.New("wal: payload too large")
)

// Log is an open write-ahead log file.
type Log struct {
	mu      sync.Mutex
	file    *os.File
	end     int64
	lastLSN uint64
}

// Open opens or creates the log at path.
//
// Postconditions:
//   - Any damaged tail is truncated; new records are appended after the last
//     valid one.
//   - The file is created with permissions 0600.
//
// Errors:
//   - Any I/O error.
func Open(path string) (*Log, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("wal: open: %w", err)
	}

	l := &Log{file: file}
	err = l.scan(func(lsn uint64, _ []byte) error {
		l.lastLSN = lsn
		return nil
	})
	if err == nil {
		err = file.Truncate(l.end)
	}
	if err == nil {
		_, err = file.Seek(l.end, io.SeekStart)
	}
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("wal: open: %w", err)
	}
	return l, nil
}

// scan reads valid records from the start of the file, stopping silently at
// the first damaged one, and sets l.end past the last valid record.
func (l *Log) scan(fn func(lsn uint64, payload []byte) error) error {
	r := bufio.NewReader(io.NewSectionReader(l.file, 0, 1<<62))
	var offset int64
	defer func() { l.end = offset }()

	var header [frameHeader]byte
	var previous uint64
	for {
		if _, err := io.ReadFull(r, header[:]); err != nil {
			return nil
		}
		length := binary.LittleEndian.Uint32(header[0:])
		sum := binary.LittleEndian.Uint32(header[4:])
		lsn := binary.LittleEndian.Uint64(header[8:])
		if length > MaxPayload || (offset > 0 && lsn <= previous) {
			return nil
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil
		}
		if crc32.Update(crc32.Checksum(header[8:16], crcTable), crcTable, payload) != sum {
			return nil
		}
		if err := fn(lsn, payload); err != nil {
			return err
		}
		previous = lsn
		offset += frameHeader + int64(length)
	}
}

// Append durably writes one record.
//
// Errors:
//   - [ErrClosed], [ErrOrder] or [ErrTooLarge]; any write or sync error.
func (l *Log) Append(lsn uint64, payload []byte) error {
	if len(payload) > MaxPayload {
		return ErrTooLarge
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.file == nil {
		return ErrClosed
	}
	if l.end > 0 && lsn <= l.lastLSN {
		return fmt.Errorf("%w: %d after %d", ErrOrder, lsn, l.lastLSN)
	}

	frame := make([]byte, frameHeader+len(payload))
	binary.LittleEndian.PutUint32(frame[0:], uint32(len(payload)))
	binary.LittleEndian.PutUint64(frame[8:], lsn)
	copy(frame[frameHeader:], payload)
	binary.LittleEndian.PutUint32(frame[4:], crc32.Checksum(frame[8:], crcTable))

	_, err := l.file.WriteAt(frame, l.end)
	if err == nil {
		err = l.file.Sync()
	}
	if err != nil {
		_ = l.file.Truncate(l.end)
		return fmt.Errorf("wal: append: %w", err)
	}
	l.end += int64(len(frame))
	l.lastLSN = lsn
	return nil
}

// Replay calls fn for every record in order, stopping at fn's first error.
//
// Errors:
//   - [ErrClosed]; fn's error.
func (l *Log) Replay(fn func(lsn uint64, payload []byte) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return ErrClosed
	}
	end := l.end
	defer func() { l.end = end }()
	return l.scan(fn)
}

// Reset durably empties the log, typically after a checkpoint made every
// record redundant.
//
// Postconditions:
//   - The next Append may use any LSN.
//
// Errors:
//   - [ErrClosed]; any truncate or sync error.
func (l *Log) Reset() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return ErrClosed
	}
	if err := l.file.Truncate(0); err != nil {
		return fmt.Errorf("wal: reset: %w", err)
	}
	if err := l.file.Sync(); err != nil {
		return fmt.Errorf("wal: reset: %w", err)
	}
	l.end, l.lastLSN = 0, 0
	return nil
}

// Size returns the number of bytes of valid records.
func (l *Log) Size() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.end
}

// Close closes the log. Closing twice is a no-op.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}

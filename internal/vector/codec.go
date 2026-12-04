package vector

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"math"
)

// errCorruptRecord is returned when a log record cannot be decoded.
var errCorruptRecord = errors.New("vector: corrupt log record")

type opKind byte

const (
	opUpsert opKind = 1
	opDelete opKind = 2
)

// op is one write of a transaction. Deletes only use record.ID.
type op struct {
	kind   opKind
	record Record
}

// encodeOps serializes a transaction's ops as one WAL payload:
//
//	uvarint count, then per op: kind byte, uint64 ID, and for upserts
//	uvarint dim, dim float32, uvarint metadata count, then
//	(uvarint length, bytes) for each key and value.
func encodeOps(ops []op) []byte {
	buf := binary.AppendUvarint(nil, uint64(len(ops)))
	for _, o := range ops {
		buf = append(buf, byte(o.kind))
		buf = binary.LittleEndian.AppendUint64(buf, o.record.ID)
		if o.kind != opUpsert {
			continue
		}
		buf = binary.AppendUvarint(buf, uint64(len(o.record.Vector)))
		for _, v := range o.record.Vector {
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(v))
		}
		buf = binary.AppendUvarint(buf, uint64(len(o.record.Metadata)))
		for key, value := range o.record.Metadata {
			buf = appendString(buf, key)
			buf = appendString(buf, value)
		}
	}
	return buf
}

func appendString(buf []byte, s string) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(s)))
	return append(buf, s...)
}

// decodeOps parses a payload written by encodeOps.
//
// Errors:
//   - errCorruptRecord if the payload is malformed or has trailing bytes.
func decodeOps(data []byte) ([]op, error) {
	r := bytes.NewReader(data)
	count, err := readLength(r)
	if err != nil {
		return nil, err
	}

	ops := make([]op, 0, count)
	for range count {
		kind, err := r.ReadByte()
		if err != nil {
			return nil, corrupt(err)
		}
		var o op
		o.kind = opKind(kind)
		if err := binary.Read(r, binary.LittleEndian, &o.record.ID); err != nil {
			return nil, corrupt(err)
		}
		switch o.kind {
		case opDelete:
		case opUpsert:
			if o.record.Vector, err = readVector(r); err != nil {
				return nil, err
			}
			if o.record.Metadata, err = readMetadata(r); err != nil {
				return nil, err
			}
		default:
			return nil, corrupt(fmt.Errorf("unknown op kind %d", kind))
		}
		ops = append(ops, o)
	}
	if r.Len() != 0 {
		return nil, corrupt(errors.New("trailing bytes"))
	}
	return ops, nil
}

func readVector(r *bytes.Reader) ([]float32, error) {
	dim, err := readLength(r)
	if err != nil {
		return nil, err
	}
	if dim*4 > r.Len() {
		return nil, corrupt(io.ErrUnexpectedEOF)
	}
	vector := make([]float32, dim)
	for i := range vector {
		var bits uint32
		_ = binary.Read(r, binary.LittleEndian, &bits)
		vector[i] = math.Float32frombits(bits)
	}
	return vector, nil
}

func readMetadata(r *bytes.Reader) (map[string]string, error) {
	count, err := readLength(r)
	if err != nil || count == 0 {
		return nil, err
	}
	metadata := make(map[string]string, count)
	for range count {
		key, err := readString(r)
		if err != nil {
			return nil, err
		}
		value, err := readString(r)
		if err != nil {
			return nil, err
		}
		metadata[key] = value
	}
	return metadata, nil
}

func readString(r *bytes.Reader) (string, error) {
	n, err := readLength(r)
	if err != nil {
		return "", err
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", corrupt(err)
	}
	return string(buf), nil
}

// readLength reads a uvarint bounded by the bytes left, so corrupt input
// cannot cause a huge allocation.
func readLength(r *bytes.Reader) (int, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return 0, corrupt(err)
	}
	if n > uint64(r.Len()) {
		return 0, corrupt(io.ErrUnexpectedEOF)
	}
	return int(n), nil
}

func corrupt(err error) error { return fmt.Errorf("%w: %w", errCorruptRecord, err) }

// encodeMetadata serializes segment metadata for the DiskANN extra section.
func encodeMetadata(metadata map[uint64]map[string]string) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(metadata); err != nil {
		return nil, fmt.Errorf("vector: encode metadata: %w", err)
	}
	return buf.Bytes(), nil
}

// decodeMetadata parses bytes written by encodeMetadata.
func decodeMetadata(data []byte) (map[uint64]map[string]string, error) {
	metadata := make(map[uint64]map[string]string)
	if len(data) == 0 {
		return metadata, nil
	}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&metadata); err != nil {
		return nil, fmt.Errorf("vector: decode metadata: %w", err)
	}
	return metadata, nil
}

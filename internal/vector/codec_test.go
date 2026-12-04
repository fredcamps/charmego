package vector

import (
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
)

func TestCodec_roundTrip(t *testing.T) {
	ops := []op{
		{kind: opUpsert, record: Record{ID: 1, Vector: []float32{1.5, -2, 0}, Metadata: map[string]string{"a": "b", "": "empty key"}}},
		{kind: opDelete, record: Record{ID: 2}},
		{kind: opUpsert, record: Record{ID: 3, Vector: []float32{}}},
	}
	got, err := decodeOps(encodeOps(ops))
	if err != nil {
		t.Fatalf("decodeOps: %v", err)
	}
	ops[2].record.Vector = []float32{}
	if !reflect.DeepEqual(got, ops) {
		t.Fatalf("round trip\n got: %+v\nwant: %+v", got, ops)
	}
}

func TestCodec_corrupt(t *testing.T) {
	valid := encodeOps([]op{{kind: opUpsert, record: Record{ID: 1, Vector: []float32{1, 2}, Metadata: map[string]string{"k": "v"}}}})
	tests := map[string][]byte{
		"empty":              {},
		"count beyond data":  {5},
		"missing kind":       {1},
		"unknown kind":       append([]byte{1, 7}, make([]byte, 8)...),
		"truncated id":       {1, byte(opDelete), 1, 2},
		"truncated vector":   valid[:len(valid)-8],
		"truncated metadata": valid[:len(valid)-1],
		"trailing bytes":     append(append([]byte{}, valid...), 0),
		"bad dim varint":     binary.LittleEndian.AppendUint64([]byte{1, byte(opUpsert)}, 1),
	}
	for name, data := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeOps(data); !errors.Is(err, errCorruptRecord) {
				t.Fatalf("decodeOps = %v, want errCorruptRecord", err)
			}
		})
	}

	// Truncation inside a metadata key and value.
	keyCut := encodeOps([]op{{kind: opUpsert, record: Record{ID: 1, Vector: []float32{}, Metadata: map[string]string{"key": ""}}}})
	if _, err := decodeOps(keyCut[:len(keyCut)-3]); !errors.Is(err, errCorruptRecord) {
		t.Fatalf("cut key = %v", err)
	}
}

func TestCodec_metadata(t *testing.T) {
	in := map[uint64]map[string]string{1: {"a": "b"}, 2: {}}
	data, err := encodeMetadata(in)
	if err != nil {
		t.Fatalf("encodeMetadata: %v", err)
	}
	out, err := decodeMetadata(data)
	if err != nil || out[1]["a"] != "b" {
		t.Fatalf("decodeMetadata = %v, %v", out, err)
	}
	if out, err := decodeMetadata(nil); err != nil || len(out) != 0 {
		t.Fatalf("decode empty = %v, %v", out, err)
	}
	if _, err := decodeMetadata([]byte("garbage")); err == nil {
		t.Fatal("expected decode error")
	}
}

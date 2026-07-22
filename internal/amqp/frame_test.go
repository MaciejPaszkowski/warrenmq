package amqp

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
)

func TestFieldArrayRoundTripWithNestedTableAndTimestamp(t *testing.T) {
	w := NewWriter()
	w.WriteTable(Table{"x-death": []interface{}{Table{"queue": "tasks", "count": int64(2), "time": Timestamp(123)}}})
	decoded, err := NewReader(w.Bytes()).ReadTable()
	if err != nil {
		t.Fatal(err)
	}
	array, ok := decoded["x-death"].([]interface{})
	if !ok || len(array) != 1 {
		t.Fatalf("array = %#v", decoded["x-death"])
	}
	entry, ok := array[0].(Table)
	if !ok || entry["queue"] != "tasks" || entry["count"] != int64(2) {
		t.Fatalf("entry = %#v", array[0])
	}
	if entry["time"] != Timestamp(123) {
		t.Fatalf("timestamp = %#v", entry["time"])
	}
}

func TestStrictTableCodecIsDeterministicAndLossless(t *testing.T) {
	first := Table{
		"z": []interface{}{int8(-1), uint16(2), Timestamp(3), []byte{4, 5}},
		"a": Table{"signed": int32(-7), "unsigned": uint64(9), "float": float32(1.5)},
	}
	second := Table{
		"a": Table{"float": float32(1.5), "unsigned": uint64(9), "signed": int32(-7)},
		"z": []interface{}{int8(-1), uint16(2), Timestamp(3), []byte{4, 5}},
	}
	encodedFirst, err := EncodeTableStrict(first)
	if err != nil {
		t.Fatal(err)
	}
	encodedSecond, err := EncodeTableStrict(second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encodedFirst, encodedSecond) {
		t.Fatal("canonical table encodings differ")
	}
	decoded, err := NewReader(encodedFirst).ReadTable()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, first) {
		t.Fatalf("decoded = %#v; want %#v", decoded, first)
	}
}

func TestStrictTableCodecRejectsUnsupportedType(t *testing.T) {
	_, err := EncodeTableStrict(Table{"bad": make(chan int)})
	if err == nil {
		t.Fatal("expected unsupported field type error")
	}
}

func TestReadFrameEnforcesTotalFrameLimit(t *testing.T) {
	var encoded bytes.Buffer
	if err := WriteFrame(&encoded, &Frame{Type: FrameBody, Channel: 1, Payload: make([]byte, 9)}); err != nil {
		t.Fatal(err)
	}

	_, err := ReadFrame(&encoded, 16)
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}
}

func TestReadBitsMalformedInputKeepsSafeResultLength(t *testing.T) {
	bits, err := NewReader(nil).ReadBits(5)
	if err == nil {
		t.Fatal("expected truncated bit field error")
	}
	if len(bits) != 5 {
		t.Fatalf("len(bits) = %d; want 5", len(bits))
	}
}

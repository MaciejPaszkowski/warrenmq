package amqp

import (
	"bytes"
	"testing"
)

func FuzzFrameDecode(f *testing.F) {
	f.Add([]byte{FrameMethod, 0, 1, 0, 0, 0, 4, 0, 10, 0, 10, FrameEnd})
	f.Add([]byte{FrameHeader, 0, 1, 0, 0, 0, 12, 0, 60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, FrameEnd})

	f.Fuzz(func(t *testing.T, data []byte) {
		r := bytes.NewReader(data)
		_, _ = ReadFrame(r, 131072)
	})
}

func FuzzMethodDecode(f *testing.F) {
	f.Add([]byte{0, 10, 0, 10, 0, 9, 0, 0, 0, 0, 0, 5, 'P', 'L', 'A', 'I', 'N', 0, 0, 0, 5, 'e', 'n', '_', 'U', 'S'})

	f.Fuzz(func(t *testing.T, payload []byte) {
		_, _ = DecodeMethod(payload)
	})
}

func FuzzHeaderDecode(f *testing.F) {
	f.Add([]byte{0, 60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 100, 128, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		_, _, _, _ = DecodeHeader(data)
	})
}

func FuzzTableDecode(f *testing.F) {
	f.Add([]byte{0, 0, 0, 12, 4, 't', 'e', 's', 't', 't', 1})

	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(data)
		_, _ = r.ReadTable()
	})
}

func FuzzArrayDecode(f *testing.F) {
	f.Add([]byte{0, 0, 0, 3, 't', 1, 'b', 7})

	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(data)
		_, _ = r.ReadArray()
	})
}

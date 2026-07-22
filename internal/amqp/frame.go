package amqp

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
)

// Frame is a decoded AMQP frame.
type Frame struct {
	Type    uint8
	Channel uint16
	Payload []byte
}

// ErrFrameTooLarge is returned when a frame payload size exceeds the configured maximum frame size.
var ErrFrameTooLarge = errors.New("amqp: frame payload exceeds maximum frame size")

// ReadFrame reads a single AMQP frame from r. AMQP frame_max includes the
// seven-byte frame header and the trailing frame-end octet, so the maximum
// payload is frame_max minus eight bytes.
func ReadFrame(r io.Reader, maxFrame ...uint32) (*Frame, error) {
	header := make([]byte, 7)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	f := &Frame{
		Type:    header[0],
		Channel: binary.BigEndian.Uint16(header[1:3]),
	}
	size := binary.BigEndian.Uint32(header[3:7])
	limit := uint32(math.MaxUint32)
	if len(maxFrame) > 0 && maxFrame[0] > 0 {
		if maxFrame[0] <= 8 {
			limit = 0
		} else {
			limit = maxFrame[0] - 8
		}
	}
	if size > limit {
		return nil, fmt.Errorf("%w: declared %d bytes, max allowed %d", ErrFrameTooLarge, size, limit)
	}
	if size > 0 {
		f.Payload = make([]byte, size)
		if _, err := io.ReadFull(r, f.Payload); err != nil {
			return nil, err
		}
	}
	end := make([]byte, 1)
	if _, err := io.ReadFull(r, end); err != nil {
		return nil, err
	}
	if end[0] != FrameEnd {
		return nil, fmt.Errorf("invalid frame end: 0x%02x", end[0])
	}
	return f, nil
}

// WriteFrame writes a single AMQP frame to w.
func WriteFrame(w io.Writer, f *Frame) error {
	buf := make([]byte, 7+len(f.Payload)+1)
	buf[0] = f.Type
	binary.BigEndian.PutUint16(buf[1:3], f.Channel)
	binary.BigEndian.PutUint32(buf[3:7], uint32(len(f.Payload)))
	copy(buf[7:], f.Payload)
	buf[len(buf)-1] = FrameEnd
	_, err := w.Write(buf)
	return err
}

// WriteMethodFrame writes a METHOD frame with the given class/method id and
// already-encoded arguments.
func WriteMethodFrame(w io.Writer, channel uint16, classID, methodID uint16, args []byte) error {
	payload := make([]byte, 4+len(args))
	binary.BigEndian.PutUint16(payload[0:2], classID)
	binary.BigEndian.PutUint16(payload[2:4], methodID)
	copy(payload[4:], args)
	return WriteFrame(w, &Frame{
		Type:    FrameMethod,
		Channel: channel,
		Payload: payload,
	})
}

// ErrShortBuffer is returned when a buffer runs out of data unexpectedly.
var ErrShortBuffer = errors.New("amqp: short buffer")

// Reader is a helper for reading AMQP encoded fields from a byte slice.
type Reader struct {
	buf []byte
	pos int
}

func NewReader(b []byte) *Reader { return &Reader{buf: b} }

func (r *Reader) Remaining() int { return len(r.buf) - r.pos }

func (r *Reader) ReadByte() (byte, error) {
	if r.pos >= len(r.buf) {
		return 0, ErrShortBuffer
	}
	b := r.buf[r.pos]
	r.pos++
	return b, nil
}

func (r *Reader) ReadUint8() (uint8, error) { return r.ReadByte() }

func (r *Reader) ReadUint16() (uint16, error) {
	if r.pos+2 > len(r.buf) {
		return 0, ErrShortBuffer
	}
	v := binary.BigEndian.Uint16(r.buf[r.pos:])
	r.pos += 2
	return v, nil
}

func (r *Reader) ReadUint32() (uint32, error) {
	if r.pos+4 > len(r.buf) {
		return 0, ErrShortBuffer
	}
	v := binary.BigEndian.Uint32(r.buf[r.pos:])
	r.pos += 4
	return v, nil
}

func (r *Reader) ReadUint64() (uint64, error) {
	if r.pos+8 > len(r.buf) {
		return 0, ErrShortBuffer
	}
	v := binary.BigEndian.Uint64(r.buf[r.pos:])
	r.pos += 8
	return v, nil
}

func (r *Reader) ReadInt16() (int16, error) {
	v, err := r.ReadUint16()
	return int16(v), err
}

func (r *Reader) ReadInt32() (int32, error) {
	v, err := r.ReadUint32()
	return int32(v), err
}

func (r *Reader) ReadInt64() (int64, error) {
	v, err := r.ReadUint64()
	return int64(v), err
}

func (r *Reader) ReadShortStr() (string, error) {
	l, err := r.ReadByte()
	if err != nil {
		return "", err
	}
	if r.pos+int(l) > len(r.buf) {
		return "", ErrShortBuffer
	}
	s := string(r.buf[r.pos : r.pos+int(l)])
	r.pos += int(l)
	return s, nil
}

func (r *Reader) ReadLongStr() ([]byte, error) {
	l, err := r.ReadUint32()
	if err != nil {
		return nil, err
	}
	if r.pos+int(l) > len(r.buf) {
		return nil, ErrShortBuffer
	}
	s := r.buf[r.pos : r.pos+int(l)]
	r.pos += int(l)
	return s, nil
}

func (r *Reader) ReadTable() (Table, error) {
	size, err := r.ReadUint32()
	if err != nil {
		return nil, err
	}
	if r.pos+int(size) > len(r.buf) {
		return nil, ErrShortBuffer
	}
	tbl := Table{}
	sub := NewReader(r.buf[r.pos : r.pos+int(size)])
	r.pos += int(size)
	for sub.Remaining() > 0 {
		key, err := sub.ReadShortStr()
		if err != nil {
			return nil, err
		}
		v, err := sub.ReadFieldValue()
		if err != nil {
			return nil, err
		}
		tbl[key] = v
	}
	return tbl, nil
}

// ReadFieldValue reads a single typed field value (used inside tables).
func (r *Reader) ReadFieldValue() (interface{}, error) {
	t, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	switch t {
	case 't':
		b, err := r.ReadByte()
		return bool(b != 0), err
	case 'b':
		b, err := r.ReadByte()
		return int8(b), err
	case 'B':
		b, err := r.ReadByte()
		return b, err
	case 'U':
		return r.ReadInt16()
	case 'u':
		return r.ReadUint16()
	case 'I':
		return r.ReadInt32()
	case 'i':
		return r.ReadUint32()
	case 'L':
		return r.ReadInt64()
	case 'l':
		return r.ReadUint64()
	case 'f':
		if r.pos+4 > len(r.buf) {
			return 0, ErrShortBuffer
		}
		bits := binary.BigEndian.Uint32(r.buf[r.pos:])
		r.pos += 4
		return math.Float32frombits(bits), nil
	case 'd':
		if r.pos+8 > len(r.buf) {
			return 0, ErrShortBuffer
		}
		bits := binary.BigEndian.Uint64(r.buf[r.pos:])
		r.pos += 8
		return math.Float64frombits(bits), nil
	case 'S':
		b, err := r.ReadLongStr()
		return string(b), err
	case 's':
		return r.ReadShortStr()
	case 'x':
		return r.ReadLongStr()
	case 'T':
		v, err := r.ReadInt64()
		return Timestamp(v), err
	case 'V':
		return nil, nil
	case 'F':
		return r.ReadTable()
	case 'A':
		return r.ReadArray()
	default:
		return nil, fmt.Errorf("amqp: unknown field type %q", t)
	}
}

// ReadArray reads an AMQP array (uint32 size followed by values of the
// same type).
func (r *Reader) ReadArray() ([]interface{}, error) {
	size, err := r.ReadUint32()
	if err != nil {
		return nil, err
	}
	if r.pos+int(size) > len(r.buf) {
		return nil, ErrShortBuffer
	}
	sub := NewReader(r.buf[r.pos : r.pos+int(size)])
	r.pos += int(size)
	var out []interface{}
	for sub.Remaining() > 0 {
		v, err := sub.ReadFieldValue()
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// ReadBits reads a packed bit field, returning the individual booleans.
// AMQP 0.9.1 method bit fields are packed LSB-first within each octet
// (field 0 -> bit 0, field 1 -> bit 1, ...), matching RabbitMQ's official
// amqp091-go reference implementation.
func (r *Reader) ReadBits(n int) ([]bool, error) {
	out := make([]bool, n)
	for i := 0; i < n; i++ {
		if i%8 == 0 {
			b, err := r.ReadByte()
			if err != nil {
				// Preserve the requested length even on malformed input. Method
				// decoders assign named fields before returning the read error, so
				// a nil or short result would turn a protocol error into a panic.
				return out, err
			}
			// fill the next up-to-8 bits from this byte, LSB first
			for j := 0; j < 8 && i+j < n; j++ {
				out[i+j] = (b>>uint(j))&1 != 0
			}
			i += 7
		}
	}
	return out, nil
}

// Writer is a helper for writing AMQP encoded fields.
type Writer struct {
	buf []byte
}

func NewWriter() *Writer { return &Writer{} }

func (w *Writer) Bytes() []byte { return w.buf }

func (w *Writer) WriteByte(b byte) error {
	w.buf = append(w.buf, b)
	return nil
}

func (w *Writer) WriteUint8(v uint8) { w.buf = append(w.buf, v) }

func (w *Writer) WriteUint16(v uint16) {
	w.buf = append(w.buf, byte(v>>8), byte(v))
}

func (w *Writer) WriteUint32(v uint32) {
	w.buf = append(w.buf, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

func (w *Writer) WriteUint64(v uint64) {
	for i := 7; i >= 0; i-- {
		w.buf = append(w.buf, byte(v>>(8*i)))
	}
}

func (w *Writer) WriteInt16(v int16) { w.WriteUint16(uint16(v)) }
func (w *Writer) WriteInt32(v int32) { w.WriteUint32(uint32(v)) }
func (w *Writer) WriteInt64(v int64) { w.WriteUint64(uint64(v)) }

func (w *Writer) WriteShortStr(s string) {
	if len(s) > 255 {
		s = s[:255]
	}
	w.buf = append(w.buf, byte(len(s)))
	w.buf = append(w.buf, []byte(s)...)
}

func (w *Writer) WriteLongStr(b []byte) {
	w.WriteUint32(uint32(len(b)))
	w.buf = append(w.buf, b...)
}

func (w *Writer) WriteTable(tbl Table) {
	if tbl == nil {
		w.WriteUint32(0)
		return
	}
	sub := NewWriter()
	for k, v := range tbl {
		sub.WriteShortStr(k)
		sub.WriteFieldValue(v)
	}
	w.WriteUint32(uint32(len(sub.buf)))
	w.buf = append(w.buf, sub.buf...)
}

// WriteFieldValue writes a typed field value for a table entry.
func (w *Writer) WriteFieldValue(v interface{}) {
	switch t := v.(type) {
	case nil:
		w.WriteByte('V')
	case bool:
		w.WriteByte('t')
		if t {
			w.WriteByte(1)
		} else {
			w.WriteByte(0)
		}
	case int:
		w.WriteByte('I')
		w.WriteInt32(int32(t))
	case int8:
		w.WriteByte('b')
		w.WriteByte(byte(t))
	case uint8:
		w.WriteByte('B')
		w.WriteByte(t)
	case int16:
		w.WriteByte('U')
		w.WriteInt16(t)
	case uint16:
		w.WriteByte('u')
		w.WriteUint16(t)
	case int32:
		w.WriteByte('I')
		w.WriteInt32(t)
	case uint32:
		w.WriteByte('i')
		w.WriteUint32(t)
	case int64:
		w.WriteByte('L')
		w.WriteInt64(t)
	case Timestamp:
		w.WriteByte('T')
		w.WriteInt64(int64(t))
	case uint64:
		w.WriteByte('l')
		w.WriteUint64(t)
	case float32:
		w.WriteByte('f')
		w.WriteUint32(math.Float32bits(t))
	case float64:
		w.WriteByte('d')
		w.WriteUint64(math.Float64bits(t))
	case string:
		w.WriteByte('S')
		w.WriteLongStr([]byte(t))
	case []byte:
		w.WriteByte('x')
		w.WriteLongStr(t)
	case Table:
		w.WriteByte('F')
		w.WriteTable(t)
	case map[string]interface{}:
		w.WriteByte('F')
		w.WriteTable(Table(t))
	case []interface{}:
		w.WriteByte('A')
		w.WriteArray(t)
	default:
		w.WriteByte('V')
	}
}

// WriteArray writes an AMQP array field value.
func (w *Writer) WriteArray(arr []interface{}) {
	sub := NewWriter()
	for _, v := range arr {
		sub.WriteFieldValue(v)
	}
	w.WriteUint32(uint32(len(sub.buf)))
	w.buf = append(w.buf, sub.buf...)
}

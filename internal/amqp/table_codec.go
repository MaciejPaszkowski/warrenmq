package amqp

import (
	"fmt"
	"math"
	"sort"
)

// EncodeTableStrict returns a deterministic AMQP field-table encoding and
// rejects values that cannot be represented without changing their type.
func EncodeTableStrict(table Table) ([]byte, error) {
	w := NewWriter()
	if err := writeTableStrict(w, table); err != nil {
		return nil, err
	}
	return append([]byte(nil), w.Bytes()...), nil
}

func writeTableStrict(w *Writer, table Table) error {
	if table == nil {
		w.WriteUint32(0)
		return nil
	}
	keys := make([]string, 0, len(table))
	for key := range table {
		if len(key) > math.MaxUint8 {
			return fmt.Errorf("amqp: table key %q exceeds 255 bytes", key)
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	sub := NewWriter()
	for _, key := range keys {
		sub.WriteShortStr(key)
		if err := writeFieldValueStrict(sub, table[key]); err != nil {
			return fmt.Errorf("amqp: table field %q: %w", key, err)
		}
	}
	if uint64(len(sub.buf)) > math.MaxUint32 {
		return fmt.Errorf("amqp: table exceeds uint32 size")
	}
	w.WriteUint32(uint32(len(sub.buf)))
	w.buf = append(w.buf, sub.buf...)
	return nil
}

func writeFieldValueStrict(w *Writer, value interface{}) error {
	switch typed := value.(type) {
	case nil:
		_ = w.WriteByte('V')
	case bool:
		_ = w.WriteByte('t')
		if typed {
			_ = w.WriteByte(1)
		} else {
			_ = w.WriteByte(0)
		}
	case int:
		if typed < math.MinInt32 || typed > math.MaxInt32 {
			return fmt.Errorf("int %d exceeds AMQP int32", typed)
		}
		_ = w.WriteByte('I')
		w.WriteInt32(int32(typed))
	case int8:
		_ = w.WriteByte('b')
		_ = w.WriteByte(byte(typed))
	case uint8:
		_ = w.WriteByte('B')
		w.WriteUint8(typed)
	case int16:
		_ = w.WriteByte('U')
		w.WriteInt16(typed)
	case uint16:
		_ = w.WriteByte('u')
		w.WriteUint16(typed)
	case int32:
		_ = w.WriteByte('I')
		w.WriteInt32(typed)
	case uint32:
		_ = w.WriteByte('i')
		w.WriteUint32(typed)
	case int64:
		_ = w.WriteByte('L')
		w.WriteInt64(typed)
	case uint64:
		_ = w.WriteByte('l')
		w.WriteUint64(typed)
	case float32:
		_ = w.WriteByte('f')
		w.WriteUint32(math.Float32bits(typed))
	case float64:
		_ = w.WriteByte('d')
		w.WriteUint64(math.Float64bits(typed))
	case string:
		_ = w.WriteByte('S')
		w.WriteLongStr([]byte(typed))
	case []byte:
		_ = w.WriteByte('x')
		w.WriteLongStr(typed)
	case Timestamp:
		_ = w.WriteByte('T')
		w.WriteInt64(int64(typed))
	case Table:
		_ = w.WriteByte('F')
		return writeTableStrict(w, typed)
	case map[string]interface{}:
		_ = w.WriteByte('F')
		return writeTableStrict(w, Table(typed))
	case []interface{}:
		_ = w.WriteByte('A')
		sub := NewWriter()
		for _, item := range typed {
			if err := writeFieldValueStrict(sub, item); err != nil {
				return err
			}
		}
		w.WriteUint32(uint32(len(sub.buf)))
		w.buf = append(w.buf, sub.buf...)
	default:
		return fmt.Errorf("unsupported field type %T", value)
	}
	return nil
}

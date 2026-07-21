package amqp

import "testing"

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

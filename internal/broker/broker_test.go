package broker

import (
	"testing"

	"github.com/maciej/warrenmq/internal/amqp"
)

func TestTopicMatch(t *testing.T) {
	cases := []struct {
		pattern string
		key     string
		want    bool
	}{
		{"", "", true},
		{"a.b.c", "a.b.c", true},
		{"a.*.c", "a.b.c", true},
		{"a.*.c", "a.b.d", false},
		{"a.#", "a.b.c.d", true},
		{"a.#", "a", true},
		{"a.#.d", "a.b.c.d", true},
		{"#.d", "a.b.c.d", true},
		{"a.*.d", "a.b.c.d", false},
		{"#", "anything.here", true},
		{"a.#.b", "a.b", true},
		{"a.#.b", "a.c.b", true},
		{"a.#.b", "a.c.d.b", true},
		{"a.#.b", "a.c.d.e", false},
	}
	for _, c := range cases {
		got := topicMatch(c.pattern, c.key)
		if got != c.want {
			t.Errorf("topicMatch(%q,%q)=%v want %v", c.pattern, c.key, got, c.want)
		}
	}
}

func TestHeadersMatchAll(t *testing.T) {
	bind := amqp.Table{"x-match": "all", "format": "json", "type": "task"}
	if !headersMatch(bind, amqp.Table{"format": "json", "type": "task"}) {
		t.Error("expected all-match")
	}
	if headersMatch(bind, amqp.Table{"format": "json"}) {
		t.Error("expected no match (missing type)")
	}
	if !headersMatch(bind, amqp.Table{"format": "json", "type": "task", "extra": "x"}) {
		t.Error("all-match should still pass with extra headers")
	}
}

func TestHeadersMatchAny(t *testing.T) {
	bind := amqp.Table{"x-match": "any", "format": "json", "type": "task"}
	if !headersMatch(bind, amqp.Table{"format": "json"}) {
		t.Error("any-match should pass on one")
	}
	if !headersMatch(bind, amqp.Table{"type": "task"}) {
		t.Error("any-match should pass on the other")
	}
	if headersMatch(bind, amqp.Table{"format": "xml", "type": "x"}) {
		t.Error("any-match should fail when none match")
	}
}

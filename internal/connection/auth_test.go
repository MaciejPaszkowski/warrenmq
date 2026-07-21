package connection

import (
	"testing"

	"github.com/maciej/warrenmq/internal/amqp"
)

func TestAuthenticatePlain(t *testing.T) {
	conn := &Conn{auth: AuthConfig{Username: "guest", Password: "secret", Vhost: "/"}}
	valid := &amqp.ConnectionStartOk{Mechanism: "PLAIN", Response: []byte("\x00guest\x00secret")}
	if !conn.authenticate(valid) {
		t.Fatal("valid credentials rejected")
	}
	for _, invalid := range []*amqp.ConnectionStartOk{
		{Mechanism: "PLAIN", Response: []byte("\x00guest\x00wrong")},
		{Mechanism: "PLAIN", Response: []byte("malformed")},
		{Mechanism: "AMQPLAIN", Response: valid.Response},
	} {
		if conn.authenticate(invalid) {
			t.Fatalf("invalid credentials accepted: %#v", invalid)
		}
	}
}

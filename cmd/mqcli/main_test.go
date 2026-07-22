package main

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func responseClient(status int, body string) *http.Client {
	return &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: status,
			Status:     http.StatusText(status),
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	})}
}

func TestGetRejectsNonSuccessfulManagementResponse(t *testing.T) {
	c := cli{mgmtAddr: "http://management", client: responseClient(http.StatusServiceUnavailable, "not ready"), username: "user", password: "secret"}
	_, err := c.get("/readyz")
	if err == nil || !strings.Contains(err.Error(), "Service Unavailable") {
		t.Fatalf("error = %v; want readiness HTTP failure", err)
	}
}

func TestGetReturnsSuccessfulBody(t *testing.T) {
	c := cli{mgmtAddr: "http://management", client: responseClient(http.StatusOK, "ready")}
	body, err := c.get("/readyz")
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "ready" {
		t.Fatalf("body = %q; want ready", body)
	}
}

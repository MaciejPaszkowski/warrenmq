// Package server owns the TCP listener, accepts connections and runs the
// background dispatcher that pushes ready messages to consumers.
package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/connection"
	"github.com/maciej/warrenmq/internal/readiness"
)

// Server is the AMQP TCP server.
type Server struct {
	addr           string
	maxFrame       uint32
	maxMessageSize uint32
	heartbeat      time.Duration
	auth           connection.AuthConfig
	broker         *broker.Broker
	log            *slog.Logger
	readiness      *readiness.State

	ln          net.Listener
	closed      bool
	mu          sync.Mutex
	conns       sync.WaitGroup
	activeConns map[net.Conn]struct{}
}

// SetReadiness connects listener lifecycle events to the readiness state.
func (s *Server) SetReadiness(state *readiness.State) {
	s.readiness = state
}

// New creates a server bound to addr.
func New(addr string, b *broker.Broker, maxFrame, maxMessageSize uint32, heartbeat time.Duration, auth connection.AuthConfig, log *slog.Logger) *Server {
	return &Server{
		addr:           addr,
		broker:         b,
		maxFrame:       maxFrame,
		maxMessageSize: maxMessageSize,
		heartbeat:      heartbeat,
		auth:           auth,
		log:            log,
		activeConns:    make(map[net.Conn]struct{}),
	}
}

// ListenAndServe starts accepting connections. Blocks until ctx is cancelled
// or the listener fails.
func (s *Server) ListenAndServe(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.addr, err)
	}
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()
	if s.readiness != nil {
		s.readiness.MarkListener(true)
		defer s.readiness.MarkListener(false)
	}
	s.log.Info("AMQP listening", "addr", s.addr)

	// background dispatcher: tries to drain ready queues when notified
	dispatchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go s.dispatchLoop(dispatchCtx)

	go func() {
		<-ctx.Done()
		s.Close()
	}()

	for {
		c, err := ln.Accept()
		if err != nil {
			if s.isClosed() {
				return nil
			}
			if netErr, ok := err.(net.Error); ok && netErr.Temporary() {
				s.log.Warn("temporary accept failure", "err", err)
				continue
			}
			return fmt.Errorf("accept: %w", err)
		}
		s.conns.Add(1)
		s.mu.Lock()
		s.activeConns[c] = struct{}{}
		s.mu.Unlock()

		go func(conn net.Conn) {
			defer func() {
				s.mu.Lock()
				delete(s.activeConns, conn)
				s.mu.Unlock()
				s.conns.Done()
			}()
			defer func() {
				if r := recover(); r != nil {
					s.log.Error("connection panic", "err", r)
				}
			}()
			remote := conn.RemoteAddr().String()
			s.log.Info("connection accepted", "remote", remote)
			err := connection.Handle(conn, s.broker, s.maxFrame, s.maxMessageSize, s.heartbeat, s.auth, s.log)
			if err != nil {
				s.log.Debug("connection ended", "remote", remote, "err", err)
			}
		}(c)
	}
}

// dispatchLoop pumps messages to consumers whenever new messages arrive.
func (s *Server) dispatchLoop(ctx context.Context) {
	notify := s.broker.Notify()
	// also poll periodically to handle TTL/requeue edge cases
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-notify:
			s.broker.Dispatch()
		case <-ticker.C:
			s.broker.Dispatch()
		}
	}
}

// Close stops accepting connections and shuts down the listener and active sockets.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	var err error
	if s.ln != nil {
		err = s.ln.Close()
	}
	for conn := range s.activeConns {
		_ = conn.Close()
	}
	s.mu.Unlock()
	s.conns.Wait()
	return err
}

func (s *Server) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/maciej/warrenmq/internal/api"
	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/config"
	"github.com/maciej/warrenmq/internal/connection"
	"github.com/maciej/warrenmq/internal/logging"
	"github.com/maciej/warrenmq/internal/readiness"
	"github.com/maciej/warrenmq/internal/server"
	"github.com/maciej/warrenmq/internal/storage"
)

func main() {
	cfgPath := flag.String("config", "configs/mqserver.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		slog.Error("config load failed", "err", err)
		os.Exit(1)
	}
	if cfg.Server.Username == "" || cfg.Server.Password == "" || cfg.Server.Vhost == "" {
		slog.Error("server username, password, and vhost must be configured")
		os.Exit(1)
	}
	if cfg.Management.Username == "" || cfg.Management.Password == "" {
		slog.Error("management username and password must be configured")
		os.Exit(1)
	}

	log := logging.New(cfg.Logging.Level, cfg.Logging.Format)
	readyState := readiness.New()
	defer readyState.MarkShutdown()

	if err := os.MkdirAll(cfg.Storage.Path, 0o755); err != nil {
		log.Error("storage dir failed", "err", err)
		os.Exit(1)
	}
	store, err := storage.Open(cfg.Storage.Path, cfg.Storage.SyncWrites)
	if err != nil {
		log.Error("storage open failed", "err", err)
		os.Exit(1)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		log.Error("storage schema check failed", "err", err)
		os.Exit(1)
	}
	readyState.MarkSchema(true)

	b := broker.New(store, log)
	if err := b.Recover(); err != nil {
		log.Error("recover failed", "err", err)
		os.Exit(1)
	}
	readyState.MarkRecovery(true)
	// ensure default exchange exists
	_ = b.DeclareExchange("", "direct", false, false, false, false, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		s := <-sigc
		log.Info("signal received, shutting down", "signal", s)
		readyState.MarkShutdown()
		cancel()
	}()

	probeStorage := func() {
		err := store.HealthProbe()
		readyState.MarkStorage(err)
		if err != nil {
			b.RecordStorageFailure()
			log.Error("storage health probe failed", "err", err)
		}
	}
	probeStorage()
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				probeStorage()
			}
		}
	}()

	srv := server.New(cfg.Server.AMQPAddr, b, cfg.Server.MaxFrameSize, cfg.Server.MaxMessageSize, cfg.Server.Heartbeat, connection.AuthConfig{
		Username: cfg.Server.Username,
		Password: cfg.Server.Password,
		Vhost:    cfg.Server.Vhost,
	}, log)
	srv.SetReadiness(readyState)
	mgmt := api.NewWithReadiness(cfg.Management.Addr, b, store, cfg.Management.Username, cfg.Management.Password, readyState)
	managementListener, err := net.Listen("tcp", cfg.Management.Addr)
	if err != nil {
		readyState.MarkShutdown()
		log.Error("management listen failed", "err", err)
		os.Exit(1)
	}

	go func() {
		log.Info("management API listening", "addr", cfg.Management.Addr)
		if err := mgmt.Serve(managementListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			readyState.MarkShutdown()
			log.Error("management server stopped", "err", err)
			cancel()
		}
	}()

	serverErr := srv.ListenAndServe(ctx)
	cancel()
	<-probeDone
	if serverErr != nil {
		readyState.MarkShutdown()
		log.Error("server stopped", "err", serverErr)
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = mgmt.Shutdown(shutdownCtx)
	if serverErr != nil {
		_ = store.Close()
		os.Exit(1)
	}
}

package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/maciej/warrenmq/internal/api"
	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/config"
	"github.com/maciej/warrenmq/internal/logging"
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

	log := logging.New(cfg.Logging.Level, cfg.Logging.Format)

	if err := os.MkdirAll(cfg.Storage.Path, 0o755); err != nil {
		log.Error("storage dir failed", "err", err)
		os.Exit(1)
	}
	store, err := storage.Open(cfg.Storage.Path)
	if err != nil {
		log.Error("storage open failed", "err", err)
		os.Exit(1)
	}
	defer store.Close()
	if err := store.SetVersion("0.1.0"); err != nil {
		log.Error("storage version set failed", "err", err)
		os.Exit(1)
	}

	b := broker.New(store, log)
	if err := b.Recover(); err != nil {
		log.Error("recover failed", "err", err)
		os.Exit(1)
	}
	// ensure default exchange exists
	_ = b.DeclareExchange("", "direct", false, false, false, false, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		s := <-sigc
		log.Info("signal received, shutting down", "signal", s)
		cancel()
	}()

	srv := server.New(cfg.Server.AMQPAddr, b, cfg.Server.MaxFrameSize, cfg.Server.Heartbeat, log)
	mgmt := api.New(cfg.Management.Addr, b, store)

	go func() {
		log.Info("management API listening", "addr", cfg.Management.Addr)
		if err := mgmt.ListenAndServe(); err != nil {
			log.Error("management server stopped", "err", err)
		}
	}()

	if err := srv.ListenAndServe(ctx); err != nil {
		log.Error("server stopped", "err", err)
		os.Exit(1)
	}
	_ = time.Second
}

// Command server runs the CharmeGo gRPC server.
//
// Usage:
//
//	CHARMEGO_ADMIN_PASSWORD=... server [-config config/charmego.conf]
//
// CHARMEGO_ADMIN_PASSWORD sets the password of the "admin" superuser and is
// needed only on first start, when the users file does not exist yet.
// SIGINT or SIGTERM stops the server gracefully.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/fredcamps/charmego/internal/catalog"
	"github.com/fredcamps/charmego/internal/config"
	"github.com/fredcamps/charmego/internal/server"
)

// shutdownGrace bounds how long a graceful stop waits for in-flight calls.
const shutdownGrace = 30 * time.Second

func main() {
	configPath := flag.String("config", "config/charmego.conf", "settings file")
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(*configPath, log); err != nil {
		log.Error("server failed", "error", err)
		os.Exit(1)
	}
}

func run(configPath string, log *slog.Logger) error {
	settings, err := config.Load(configPath)
	if err != nil {
		return err
	}
	cat, err := catalog.Open(settings)
	if err != nil {
		return err
	}
	auth, err := server.OpenAuth(filepath.Join(settings.DataDirectory, "users.json"), os.Getenv("CHARMEGO_ADMIN_PASSWORD"))
	if err != nil {
		return errors.Join(err, cat.Close())
	}
	listener, err := net.Listen("tcp", settings.Addr())
	if err != nil {
		return errors.Join(err, cat.Close())
	}

	srv := server.New(settings, cat, auth, log)
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(listener) }()

	select {
	case err = <-served:
	case sig := <-stop:
		log.Info("shutting down", "signal", sig.String())
		done := make(chan struct{})
		go func() { srv.GracefulStop(); close(done) }()
		select {
		case <-done:
		case <-time.After(shutdownGrace):
			log.Warn("graceful stop timed out; closing connections")
			srv.Stop()
		}
		err = <-served
	}
	if closeErr := cat.Close(); closeErr != nil {
		err = errors.Join(err, fmt.Errorf("close catalog: %w", closeErr))
	}
	return err
}

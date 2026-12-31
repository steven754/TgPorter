// Command tgporter is the TG搬运工 backend. On fnOS it serves the HTTP API
// (and, in the full app, the embedded frontend) on the unified-gateway
// Unix socket; -addr enables a TCP listener for local development only.
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/steven754/TgPorter/internal/app"
)

func main() {
	dataDir := flag.String("data", envOr("TGPorter_DATA", "./data"), "data directory (SQLite, sessions, secret key)")
	socket := flag.String("socket", os.Getenv("TGPorter_SOCKET"), "unix socket path for fnOS gateway (e.g. $TRIM_APPDEST/.../gateway.sock)")
	addr := flag.String("addr", os.Getenv("TGPorter_ADDR"), "optional TCP listen address for local development (e.g. 127.0.0.1:38478)")
	flag.Parse()

	application, err := app.New(*dataDir)
	if err != nil {
		log.Fatalf("init: %v", err)
	}
	defer application.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go application.Run(ctx)

	type listenerSpec struct {
		ln  net.Listener
		srv *http.Server
	}
	var specs []listenerSpec
	if *socket != "" {
		if err := os.MkdirAll(filepath.Dir(*socket), 0755); err != nil {
			log.Fatalf("socket dir: %v", err)
		}
		_ = os.Remove(*socket)
		ln, err := net.Listen("unix", *socket)
		if err != nil {
			log.Fatalf("listen unix %s: %v", *socket, err)
		}
		_ = os.Chmod(*socket, 0666)
		specs = append(specs, listenerSpec{ln, &http.Server{
			Handler: application.GatewayHandler(), ReadHeaderTimeout: 15 * time.Second,
		}})
		log.Printf("listening on unix socket %s (fnOS gateway, admin only)", *socket)
	}
	if *addr != "" {
		ln, err := net.Listen("tcp", *addr)
		if err != nil {
			log.Fatalf("listen tcp %s: %v", *addr, err)
		}
		specs = append(specs, listenerSpec{ln, &http.Server{
			Handler: application.DevHandler(), ReadHeaderTimeout: 15 * time.Second,
		}})
		log.Printf("WARNING: dev mode http://%s has NO admin gate (local development only, never expose)", *addr)
	}
	if len(specs) == 0 {
		log.Fatalf("no listener: pass -socket (fnOS gateway) or -addr (dev)")
	}
	errCh := make(chan error, len(specs))
	for _, spec := range specs {
		go func(spec listenerSpec) { errCh <- spec.srv.Serve(spec.ln) }(spec)
	}
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, spec := range specs {
			_ = spec.srv.Shutdown(shutdownCtx)
		}
	case err := <-errCh:
		if err != nil && err != http.ErrServerClosed {
			log.Fatalf("serve: %v", err)
		}
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

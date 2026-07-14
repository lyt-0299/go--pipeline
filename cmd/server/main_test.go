package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestOneServerFailureClosesItsStartedSibling(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = occupied.Close() })

	servers := []namedServer{
		{name: "public", server: &http.Server{Addr: occupied.Addr().String(), Handler: http.NotFoundHandler()}},
		{name: "diagnostics", server: &http.Server{Addr: "127.0.0.1:0", Handler: http.NotFoundHandler()}},
	}
	results := startServers(slog.New(slog.NewTextHandler(io.Discard, nil)), servers)

	select {
	case result := <-results:
		if result.name != "public" || result.err == nil || errors.Is(result.err, http.ErrServerClosed) {
			t.Fatalf("first result=%#v", result)
		}
	case <-time.After(time.Second):
		t.Fatal("occupied public port did not fail")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := shutdownServers(shutdownCtx, servers); err != nil {
		t.Fatalf("shutdownServers: %v", err)
	}

	select {
	case result := <-results:
		if result.name != "diagnostics" || !errors.Is(result.err, http.ErrServerClosed) {
			t.Fatalf("sibling result=%#v", result)
		}
	case <-time.After(time.Second):
		t.Fatal("diagnostics server did not exit")
	}
}

package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/agentgrpc"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := agentgrpc.LoadAgentConfig()
	if err != nil {
		logger.Error("load agent configuration", "error", err)
		os.Exit(1)
	}
	listener, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		logger.Error("listen for gRPC", "addr", cfg.Addr, "error", err)
		os.Exit(1)
	}
	server, err := agentgrpc.NewServer(agentgrpc.ServerConfig{
		AgentID: cfg.AgentID, Version: cfg.Version, Token: cfg.Token, Capacity: cfg.Capacity,
	})
	if err != nil {
		logger.Error("create gRPC server", "error", err)
		os.Exit(1)
	}
	serveErr := make(chan error, 1)
	go func() {
		logger.Info("pipeline agent started", "agent_id", cfg.AgentID, "addr", cfg.Addr, "capacity", cfg.Capacity)
		serveErr <- server.Serve(listener)
	}()

	signalCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	select {
	case <-signalCtx.Done():
		logger.Info("agent shutdown signal received")
	case err := <-serveErr:
		logger.Error("agent gRPC server stopped", "error", err)
		return
	}

	// GracefulStop 没有 Context 参数，所以用 channel + timer 实现最多 10 秒收口；
	// 超时后 Stop 强制中断仍未完成的 RPC，避免进程无限期挂住。
	done := make(chan struct{})
	go func() { server.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		logger.Warn("agent graceful stop timed out")
		server.Stop()
	}
}

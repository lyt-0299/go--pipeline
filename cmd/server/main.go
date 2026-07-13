package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/app"
	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/diagnostics"
)

type serverResult struct {
	name string
	err  error
}

func main() {
	// 配置先于任何外部依赖加载。这样地址或日志级别写错时，程序会“快速失败”，
	// 而不是已经连接数据库、启动部分 goroutine 后才留下一个半启动进程。
	cfg, err := config.Load()
	if err != nil {
		slog.Error("load configuration", "error", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel()}))

	application, err := app.New(cfg, logger)
	if err != nil {
		logger.Error("initialize application", "error", err)
		os.Exit(1)
	}
	defer application.Close()

	server := &http.Server{
		Addr:              cfg.Addr,
		Handler:           application.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// pprof 只在显式配置时启动独立服务器，不挂在业务 Router 上。
	// 这样给业务端口配置公网 Ingress 时，不会顺手暴露运行时剖析数据。
	var diagnosticServer *http.Server
	if cfg.PprofAddr != "" {
		diagnosticServer = diagnostics.NewServer(cfg.PprofAddr)
	}

	// 最多两个服务器各上报一次停止结果，因此 channel 容量为 2。
	// 主 goroutine 退出时，服务器 goroutine 也不会因无人接收而泄漏。
	resultCh := make(chan serverResult, 2)
	go func() {
		logger.Info("pipeline server started", "addr", cfg.Addr, "db", cfg.DBDSN)
		resultCh <- serverResult{name: "public", err: server.ListenAndServe()}
	}()
	if diagnosticServer != nil {
		go func() {
			logger.Info("diagnostics server started", "addr", cfg.PprofAddr)
			resultCh <- serverResult{name: "diagnostics", err: diagnosticServer.ListenAndServe()}
		}()
	}

	signalCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// 主 goroutine 同时等待“操作系统要求退出”和“HTTP 服务意外失败”。
	// 只监听信号会漏掉端口占用等启动错误，只等 HTTP 又无法处理正常停机。
	select {
	case <-signalCtx.Done():
		logger.Info("shutdown signal received")
	case result := <-resultCh:
		if result.err != nil && !errors.Is(result.err, http.ErrServerClosed) {
			// 端口被占用时不直接 return：另一个服务器可能已经启动。
			// 统一进入 Shutdown，避免留下一个“只启动一半”的进程。
			logger.Error("server stopped unexpectedly", "server", result.name, "error", result.err)
		}
	}

	// Shutdown 会先停止接受新连接，再等待进行中的请求结束。这里重新创建 Background
	// Context，是因为 signalCtx 收到信号后已经 canceled，不能拿它执行优雅退出。
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
	}
	if diagnosticServer != nil {
		if err := diagnosticServer.Shutdown(shutdownCtx); err != nil {
			logger.Error("diagnostics shutdown failed", "error", err)
		}
	}
}

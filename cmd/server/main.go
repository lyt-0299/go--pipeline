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
)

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

	// ListenAndServe 会一直阻塞，所以放进 goroutine；容量为 1 的 channel 让 goroutine
	// 即使恰好在主流程退出时上报错误，也不会因为没人接收而永久阻塞。
	errCh := make(chan error, 1)
	go func() {
		logger.Info("pipeline server started", "addr", cfg.Addr, "db", cfg.DBDSN)
		errCh <- server.ListenAndServe()
	}()

	signalCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// 主 goroutine 同时等待“操作系统要求退出”和“HTTP 服务意外失败”。
	// 只监听信号会漏掉端口占用等启动错误，只等 HTTP 又无法处理正常停机。
	select {
	case <-signalCtx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server stopped unexpectedly", "error", err)
			return
		}
	}

	// Shutdown 会先停止接受新连接，再等待进行中的请求结束。这里重新创建 Background
	// Context，是因为 signalCtx 收到信号后已经 canceled，不能拿它执行优雅退出。
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
	}
}

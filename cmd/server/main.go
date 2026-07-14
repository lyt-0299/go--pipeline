package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/app"
	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/diagnostics"
)

type namedServer struct {
	name   string
	server *http.Server
}

type serverResult struct {
	name string
	err  error
}

func main() {
	// 配置先于外部依赖加载，错误地址或不成对的 pprof 配置不会留下半启动进程。
	cfg, err := config.Load()
	if err != nil {
		slog.Error("load configuration", "error", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel()}))

	var diagnosticsServer *http.Server
	if cfg.PprofEnabled() {
		diagnosticsServer, err = diagnostics.NewServer(cfg.PprofAddr, cfg.PprofToken)
		if err != nil {
			logger.Error("initialize diagnostics server", "error", err)
			os.Exit(1)
		}
	}

	application, err := app.New(cfg, logger)
	if err != nil {
		logger.Error("initialize application", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := application.Close(); err != nil {
			logger.Error("close application", "error", err)
		}
	}()

	publicServer := &http.Server{
		Addr:              cfg.Addr,
		Handler:           application.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	servers := []namedServer{{name: "public", server: publicServer}}
	if diagnosticsServer != nil {
		servers = append(servers, namedServer{name: "diagnostics", server: diagnosticsServer})
	}

	resultCh := startServers(logger, servers)
	signalCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	select {
	case <-signalCtx.Done():
		logger.Info("shutdown signal received", "reason", signalCtx.Err())
	case result := <-resultCh:
		if result.err != nil && !errors.Is(result.err, http.ErrServerClosed) {
			// 任一端口失败都统一关闭其余端口，避免只剩 pprof 或只剩业务服务。
			logger.Error("server stopped unexpectedly", "server", result.name, "error", result.err)
		}
	}

	// 两个 Server 共享同一总预算并发关闭，不让第一个耗尽全部 10 秒。
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := shutdownServers(shutdownCtx, servers); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
	}
}

func startServers(logger *slog.Logger, servers []namedServer) <-chan serverResult {
	// 每个 Server 最多上报一次；等容量缓冲保证主流程收口时发送方不会泄漏。
	results := make(chan serverResult, len(servers))
	for _, item := range servers {
		go func() {
			logger.Info("http server started", "server", item.name, "addr", item.server.Addr)
			results <- serverResult{name: item.name, err: item.server.ListenAndServe()}
		}()
	}
	return results
}

func shutdownServers(ctx context.Context, servers []namedServer) error {
	errorsByServer := make(chan error, len(servers))
	var wg sync.WaitGroup
	for _, item := range servers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := item.server.Shutdown(ctx)
			if errors.Is(err, http.ErrServerClosed) {
				err = nil
			}
			if err != nil {
				// Shutdown 超时意味着仍有活动请求；在应用关闭数据库前强制释放连接。
				closeErr := item.server.Close()
				if errors.Is(closeErr, http.ErrServerClosed) {
					closeErr = nil
				}
				err = errors.Join(err, closeErr)
			}
			if err != nil {
				err = fmt.Errorf("shutdown %s server: %w", item.name, err)
			}
			errorsByServer <- err
		}()
	}
	wg.Wait()
	close(errorsByServer)

	var joined []error
	for err := range errorsByServer {
		if err != nil {
			joined = append(joined, err)
		}
	}
	return errors.Join(joined...)
}

package app

import (
	"context"
	"fmt"
	stdlog "log"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/event"
	"gitee.com/nanchu7653072/go--pipeline/internal/httpapi"
	"gitee.com/nanchu7653072/go--pipeline/internal/job"
	"gitee.com/nanchu7653072/go--pipeline/internal/kube"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
	"gitee.com/nanchu7653072/go--pipeline/internal/telemetry"
)

type App struct {
	db             *gorm.DB
	handler        http.Handler
	worker         *job.Worker
	pipelineWorker *pipeline.Worker
}

func New(cfg config.Config, logger *slog.Logger) (*App, error) {
	// 先创建 SQLite 所在目录，再打开连接。生产数据库通常不需要这一步，
	// 但本地课程项目若缺少 data/，直接启动也应该成功。
	if err := ensureSQLiteDirectory(cfg.DBDSN); err != nil {
		return nil, err
	}
	gormLog := gormlogger.New(
		stdlog.New(os.Stdout, "gorm ", stdlog.LstdFlags),
		gormlogger.Config{
			SlowThreshold: 200 * time.Millisecond,
			LogLevel:      gormlogger.Warn,
			// Worker 正常轮询不到 queued Job 是“当前没工作”，不是数据库错误，不能每 100ms 刷屏。
			IgnoreRecordNotFoundError: true,
			Colorful:                  false,
		},
	)
	db, err := gorm.Open(sqlite.Open(cfg.DBDSN), &gorm.Config{
		TranslateError: true,
		Logger:         gormLog,
		// 所有节点统一用 UTC 写数据库，前端再按用户时区显示；避免 created_at 与
		// Worker 手工写入的 started_at/finished_at 出现两种时区表示。
		NowFunc: func() time.Time { return time.Now().UTC() },
	})
	if err != nil {
		return nil, fmt.Errorf("open sqlite database: %w", err)
	}
	// stage10 用 AutoMigrate 保持课堂启动简单；后续交付阶段会补版本化迁移，
	// 讲清生产环境为什么不能只依赖启动时自动改表。
	if err := db.AutoMigrate(
		&rbac.Role{},
		&rbac.Permission{},
		&rbac.UserRole{},
		&rbac.RolePermission{},
		&rbac.RoleScope{},
		&node.Node{},
		&event.Outbox{},
		&job.Job{},
		&pipeline.Definition{},
		&pipeline.Step{},
		&pipeline.Run{},
		&pipeline.RunStep{},
	); err != nil {
		return nil, fmt.Errorf("migrate database: %w", err)
	}

	// 依赖装配顺序是 DB -> Repository -> Service -> HTTP Adapter。
	// 上层只持有下一层抽象，Handler 不直接写 SQL，Repository 也不知道 HTTP。
	repository := rbac.NewGormRepository(db)
	if err := repository.Seed(context.Background()); err != nil {
		return nil, fmt.Errorf("seed rbac data: %w", err)
	}
	service := rbac.NewService(repository)
	nodeRepository := event.NewNodeRepository(db)
	nodeService := node.NewService(nodeRepository, service)
	jobRepository := job.NewGormRepository(db)
	jobService := job.NewService(jobRepository, nodeRepository, service)
	kubeRunner, err := kube.New(cfg.KubeMode, cfg.Kubeconfig, cfg.KubeEnvironment)
	if err != nil {
		closeDatabase(db)
		return nil, fmt.Errorf("initialize kubernetes integration: %w", err)
	}
	worker := job.NewWorker(jobRepository, job.NewNodeSnapshotExecutor(nodeRepository), logger)
	if err := worker.Start(context.Background()); err != nil {
		closeDatabase(db)
		return nil, fmt.Errorf("start job worker: %w", err)
	}
	pipelineRepository := pipeline.NewGormRepository(db)
	pipelineService := pipeline.NewService(
		pipelineRepository, nodeRepository, service, kubeRunner.Environment(),
	)
	metrics := telemetry.New()
	pipelineWorker := pipeline.NewWorker(
		pipelineRepository,
		pipeline.NewExecutor(nodeRepository, kubeRunner),
		logger,
		pipeline.WithObserver(metrics),
		pipeline.WithConcurrency(cfg.WorkerConcurrency),
	)
	if err := pipelineWorker.Start(context.Background()); err != nil {
		worker.Close()
		closeDatabase(db)
		return nil, fmt.Errorf("start pipeline worker: %w", err)
	}
	return &App{
		db: db, worker: worker, pipelineWorker: pipelineWorker,
		handler: httpapi.New(
			service, nodeService, jobService, kubeRunner, pipelineService, metrics, logger,
		).Router(),
	}, nil
}

func (a *App) Handler() http.Handler { return a.handler }

func (a *App) Close() error {
	if a.pipelineWorker != nil {
		a.pipelineWorker.Close()
	}
	// Worker 必须先停止，才能关闭它仍可能访问的数据库连接池。
	if a.worker != nil {
		a.worker.Close()
	}
	// GORM 本身是封装层，真正需要关闭的是底层 database/sql 连接池。
	sqlDB, err := a.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

func ensureSQLiteDirectory(dsn string) error {
	if dsn == ":memory:" || strings.HasPrefix(dsn, "file:") {
		return nil
	}
	directory := filepath.Dir(dsn)
	if directory == "." {
		return nil
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return fmt.Errorf("create database directory: %w", err)
	}
	return nil
}

func closeDatabase(db *gorm.DB) {
	sqlDB, err := db.DB()
	if err == nil && sqlDB != nil {
		_ = sqlDB.Close()
	}
}

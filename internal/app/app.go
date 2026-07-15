package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"gitee.com/nanchu7653072/go--pipeline/internal/agentgrpc"
	"gitee.com/nanchu7653072/go--pipeline/internal/buildinfo"
	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/coordination"
	"gitee.com/nanchu7653072/go--pipeline/internal/event"
	"gitee.com/nanchu7653072/go--pipeline/internal/health"
	"gitee.com/nanchu7653072/go--pipeline/internal/httpapi"
	"gitee.com/nanchu7653072/go--pipeline/internal/job"
	"gitee.com/nanchu7653072/go--pipeline/internal/kube"
	"gitee.com/nanchu7653072/go--pipeline/internal/migrate"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
	"gitee.com/nanchu7653072/go--pipeline/internal/telemetry"
	"google.golang.org/grpc/credentials"
)

type App struct {
	db             *gorm.DB
	handler        http.Handler
	worker         *job.Worker
	pipelineWorker *pipeline.Worker
	agentClient    *agentgrpc.Client
	eventPublisher *event.Publisher
	redisClient    *redis.Client
}

func New(cfg config.Config, logger *slog.Logger) (*App, error) {
	// 服务启动只接受已经迁移的数据库。创建目录、建库和改表属于独立 migrate 命令。
	if err := requireSQLiteDatabase(cfg.DBDSN); err != nil {
		return nil, err
	}
	db, err := openDatabase(cfg, logger)
	if err != nil {
		return nil, err
	}
	if err := migrate.Verify(context.Background(), db); err != nil {
		closeDatabase(db)
		return nil, fmt.Errorf("verify database migrations (run cmd/migrate first): %w", err)
	}
	application := &App{db: db}
	fail := func(cause error) (*App, error) {
		return nil, errors.Join(cause, application.Close())
	}

	// 依赖装配顺序是 DB -> Repository -> Service -> HTTP Adapter。
	// 上层只持有下一层抽象，Handler 不直接写 SQL，Repository 也不知道 HTTP。
	repository := rbac.NewGormRepository(db)
	service := rbac.NewService(repository)
	nodeRepository := event.NewNodeRepository(db)
	nodeService := node.NewService(nodeRepository, service)
	jobRepository := job.NewGormRepository(db)
	jobService := job.NewService(jobRepository, nodeRepository, service)
	kubeRunner, err := kube.New(cfg.KubeMode, cfg.Kubeconfig, cfg.KubeEnvironment)
	if err != nil {
		return fail(fmt.Errorf("initialize kubernetes integration: %w", err))
	}
	var agentClient *agentgrpc.Client
	if cfg.AgentToken != "" {
		var transportCredentials credentials.TransportCredentials
		if cfg.AgentCAFile != "" {
			transportCredentials, err = agentgrpc.BuildClientTLSCredentials(agentgrpc.ClientTLSFiles{
				CAFile: cfg.AgentCAFile, CertFile: cfg.AgentCertFile, KeyFile: cfg.AgentKeyFile, ServerName: cfg.AgentServerName,
			})
			if err != nil {
				closeDatabase(db)
				return nil, fmt.Errorf("initialize agent mTLS: %w", err)
			}
		}
		agentClient, err = agentgrpc.NewClient(agentgrpc.ClientConfig{
			Token: cfg.AgentToken, Timeout: 3 * time.Second, TransportCredentials: transportCredentials,
		})
		if err != nil {
			return fail(fmt.Errorf("initialize agent client: %w", err))
		}
	}
	application.agentClient = agentClient

	metrics := telemetry.New()
	workerOptions := []pipeline.WorkerOption{pipeline.WithObserver(metrics)}
	workerOptions = append(workerOptions, pipeline.WithConcurrency(cfg.WorkerConcurrency))
	if cfg.RedisAddr != "" {
		redisClient := redis.NewClient(&redis.Options{
			Addr: cfg.RedisAddr, Username: cfg.RedisUsername, Password: cfg.RedisPassword, DB: cfg.RedisDB,
			DialTimeout: 2 * time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second,
		})
		application.redisClient = redisClient
		pingCtx, cancelPing := context.WithTimeout(context.Background(), 2*time.Second)
		pingErr := redisClient.Ping(pingCtx).Err()
		cancelPing()
		if pingErr != nil {
			return fail(fmt.Errorf("ping redis coordination: %w", pingErr))
		}
		gate, err := coordination.NewManager(redisClient, "go-pipeline:", cfg.RedisLeaseTTL)
		if err != nil {
			return fail(fmt.Errorf("initialize redis coordination: %w", err))
		}
		workerOptions = append(workerOptions, pipeline.WithGate(gate))
	}

	if len(cfg.KafkaBrokers) > 0 {
		producer, err := event.NewKafkaProducer(cfg.KafkaBrokers, cfg.KafkaTopic)
		if err != nil {
			return fail(fmt.Errorf("initialize kafka producer: %w", err))
		}
		publisher, err := event.NewPublisher(event.NewGormRepository(db), producer, metrics, logger)
		if err != nil {
			_ = producer.Close()
			return fail(fmt.Errorf("initialize outbox publisher: %w", err))
		}
		application.eventPublisher = publisher
	}

	worker := job.NewWorker(jobRepository, job.NewNodeSnapshotExecutor(nodeRepository), logger)
	application.worker = worker
	pipelineRepository := pipeline.NewGormRepository(db)
	pipelineService := pipeline.NewService(
		pipelineRepository, nodeRepository, service, kubeRunner.Environment(),
	)
	executorOptions := make([]pipeline.ExecutorOption, 0, 1)
	if agentClient != nil {
		executorOptions = append(executorOptions, pipeline.WithAgentClient(agentClient))
	}
	pipelineWorker := pipeline.NewWorker(
		pipelineRepository,
		pipeline.NewExecutor(nodeRepository, kubeRunner, executorOptions...),
		logger,
		workerOptions...,
	)
	application.pipelineWorker = pipelineWorker
	sqlDB, err := db.DB()
	if err != nil {
		return fail(fmt.Errorf("get readiness database handle: %w", err))
	}
	readiness := health.New(sqlDB, func(ctx context.Context) error { return migrate.Verify(ctx, db) })
	application.handler = httpapi.New(
		service, nodeService, jobService, kubeRunner, pipelineService, metrics, readiness, buildinfo.Current(), logger,
	).Router()
	if err := worker.Start(context.Background()); err != nil {
		return fail(fmt.Errorf("start job worker: %w", err))
	}
	if err := pipelineWorker.Start(context.Background()); err != nil {
		return fail(fmt.Errorf("start pipeline worker: %w", err))
	}
	if application.eventPublisher != nil {
		if err := application.eventPublisher.Start(context.Background()); err != nil {
			return fail(fmt.Errorf("start outbox publisher: %w", err))
		}
	}
	return application, nil
}

// Migrate is the only application entry point allowed to create the SQLite
// directory and apply schema changes. It never starts HTTP servers or workers.
func Migrate(ctx context.Context, cfg config.Config, logger *slog.Logger) (err error) {
	if err := ensureSQLiteDirectory(cfg.DBDSN); err != nil {
		return err
	}
	db, err := openDatabase(cfg, logger)
	if err != nil {
		return err
	}
	defer func() {
		sqlDB, dbErr := db.DB()
		if dbErr != nil {
			err = errors.Join(err, dbErr)
			return
		}
		err = errors.Join(err, sqlDB.Close())
	}()
	return migrate.Run(ctx, db)
}

func openDatabase(cfg config.Config, logger *slog.Logger) (*gorm.DB, error) {
	if logger == nil {
		logger = slog.Default()
	}
	gormLog := gormlogger.New(
		slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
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
	return db, nil
}

func (a *App) Handler() http.Handler { return a.handler }

func (a *App) Close() error {
	var closeErrors []error
	if a.pipelineWorker != nil {
		a.pipelineWorker.Close()
	}
	if a.worker != nil {
		a.worker.Close()
	}
	// No event producer remains after the HTTP server and workers stopped.
	// Pending rows survive a bounded publisher shutdown and resume next boot.
	if a.eventPublisher != nil {
		closeErrors = append(closeErrors, a.eventPublisher.Close())
	}
	// No new Agent RPC can start after the Pipeline Worker has stopped.
	if a.agentClient != nil {
		closeErrors = append(closeErrors, a.agentClient.Close())
	}
	if a.redisClient != nil {
		closeErrors = append(closeErrors, a.redisClient.Close())
	}
	// GORM 本身是封装层，真正需要关闭的是底层 database/sql 连接池。
	if a.db == nil {
		return errors.Join(closeErrors...)
	}
	sqlDB, err := a.db.DB()
	if err != nil {
		closeErrors = append(closeErrors, err)
		return errors.Join(closeErrors...)
	}
	closeErrors = append(closeErrors, sqlDB.Close())
	return errors.Join(closeErrors...)
}

func ensureSQLiteDirectory(dsn string) error {
	path, err := sqliteFilePath(dsn)
	if err != nil {
		return err
	}
	directory := filepath.Dir(path)
	if directory == "." {
		return nil
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return fmt.Errorf("create database directory: %w", err)
	}
	return nil
}

func requireSQLiteDatabase(dsn string) error {
	path, err := sqliteFilePath(dsn)
	if err != nil {
		return err
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("sqlite database must exist before server start: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("sqlite database path is not a regular file")
	}
	return nil
}

func sqliteFilePath(dsn string) (string, error) {
	if dsn == ":memory:" || strings.Contains(dsn, "mode=memory") || strings.HasPrefix(dsn, "file::memory:") {
		return "", fmt.Errorf("delivery commands require a file-backed SQLite database")
	}
	path := dsn
	if strings.HasPrefix(path, "file:") {
		path = strings.TrimPrefix(path, "file:")
		path, _, _ = strings.Cut(path, "?")
		decoded, err := url.PathUnescape(path)
		if err != nil {
			return "", fmt.Errorf("decode sqlite database path: %w", err)
		}
		path = decoded
	}
	if strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("sqlite database path is empty")
	}
	return path, nil
}

func closeDatabase(db *gorm.DB) {
	sqlDB, err := db.DB()
	if err == nil && sqlDB != nil {
		_ = sqlDB.Close()
	}
}

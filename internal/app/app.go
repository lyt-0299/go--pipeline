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

	"github.com/redis/go-redis/v9"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"gitee.com/nanchu7653072/go--pipeline/internal/agentgrpc"
	"gitee.com/nanchu7653072/go--pipeline/internal/audit"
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
)

type App struct {
	db             *gorm.DB
	handler        http.Handler
	worker         *job.Worker
	pipelineWorker *pipeline.Worker
	agentClient    *agentgrpc.Client
	eventWorker    *event.Worker
	redisClient    *redis.Client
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
	// stage18 将无历史的启动 AutoMigrate 收口为版本化迁移。
	// 现在每一组 schema 变化都有稳定版本和已应用记录，重启不会反复执行。
	if err := migrate.Run(context.Background(), db); err != nil {
		return nil, fmt.Errorf("migrate database: %w", err)
	}

	// 依赖装配顺序是 DB -> Repository -> Service -> HTTP Adapter。
	// 上层只持有下一层抽象，Handler 不直接写 SQL，Repository 也不知道 HTTP。
	repository := rbac.NewGormRepository(db)
	if err := repository.Seed(context.Background()); err != nil {
		return nil, fmt.Errorf("seed rbac data: %w", err)
	}
	service := rbac.NewService(repository)
	nodeRepository := node.NewGormRepository(db)
	nodeService := node.NewService(nodeRepository, service)
	auditRepository := audit.NewGormRepository(db)
	auditService := audit.NewService(auditRepository)
	jobRepository := job.NewGormRepository(db)
	jobService := job.NewService(jobRepository, nodeRepository, service)
	worker := job.NewWorker(jobRepository, job.NewNodeSnapshotExecutor(nodeRepository), logger)
	worker.Start(context.Background())
	kubeService, err := kube.New(cfg.KubeMode, cfg.Kubeconfig)
	if err != nil {
		worker.Close()
		return nil, fmt.Errorf("initialize kubernetes integration: %w", err)
	}
	pipelineRepository := pipeline.NewGormRepository(db, cfg.KafkaTopic)
	pipelineService := pipeline.NewService(pipelineRepository, nodeRepository, service)
	metrics := telemetry.New()
	readiness := health.New(db)
	remoteAgent := agentgrpc.NewClient(cfg.AgentToken)
	var gate pipeline.Gate
	var redisClient *redis.Client
	if cfg.RedisAddr != "" {
		redisClient = redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword})
		pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := redisClient.Ping(pingCtx).Err()
		cancel()
		if err != nil {
			_ = redisClient.Close()
			worker.Close()
			return nil, fmt.Errorf("connect redis coordination: %w", err)
		}
		gate = coordination.NewManager(redisClient, "go-pipeline:", 10*time.Second)
	}
	pipelineWorker := pipeline.NewWorker(pipelineRepository, pipeline.NewSnapshotExecutor(nodeRepository, remoteAgent), metrics, gate, logger)
	pipelineWorker.Start(context.Background())
	var eventWorker *event.Worker
	if len(cfg.KafkaBrokers) > 0 {
		eventWorker = event.NewWorker(event.NewGormRepository(db), event.NewKafkaProducer(cfg.KafkaBrokers), logger)
		eventWorker.Start(context.Background())
	}
	return &App{
		db: db, worker: worker, pipelineWorker: pipelineWorker, agentClient: remoteAgent,
		eventWorker: eventWorker, redisClient: redisClient,
		handler: httpapi.New(service, nodeService, auditService, jobService, kubeService, pipelineService, metrics, readiness, logger).Router(),
	}, nil
}

func (a *App) Handler() http.Handler { return a.handler }

func (a *App) Close() error {
	if a.eventWorker != nil {
		a.eventWorker.Close()
	}
	if a.pipelineWorker != nil {
		a.pipelineWorker.Close()
	}
	// 先停调用 Agent 的 Worker，再关闭它复用的 gRPC ClientConn。
	if a.agentClient != nil {
		_ = a.agentClient.Close()
	}
	// Worker 必须先停止，才能关闭它仍可能访问的数据库连接池。
	if a.worker != nil {
		a.worker.Close()
	}
	if a.redisClient != nil {
		_ = a.redisClient.Close()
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

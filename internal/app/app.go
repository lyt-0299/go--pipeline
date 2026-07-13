package app

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/audit"
	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/httpapi"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

type App struct {
	db      *gorm.DB
	handler http.Handler
}

func New(cfg config.Config, logger *slog.Logger) (*App, error) {
	// 先创建 SQLite 所在目录，再打开连接。生产数据库通常不需要这一步，
	// 但本地课程项目若缺少 data/，直接启动也应该成功。
	if err := ensureSQLiteDirectory(cfg.DBDSN); err != nil {
		return nil, err
	}
	db, err := gorm.Open(sqlite.Open(cfg.DBDSN), &gorm.Config{TranslateError: true})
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
		&audit.Event{},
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
	nodeRepository := node.NewGormRepository(db)
	nodeService := node.NewService(nodeRepository, service)
	auditRepository := audit.NewGormRepository(db)
	auditService := audit.NewService(auditRepository)
	return &App{db: db, handler: httpapi.New(service, nodeService, auditService, logger).Router()}, nil
}

func (a *App) Handler() http.Handler { return a.handler }

func (a *App) Close() error {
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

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

	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/httpapi"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

type App struct {
	db      *gorm.DB
	handler http.Handler
}

func New(cfg config.Config, logger *slog.Logger) (*App, error) {
	if err := ensureSQLiteDirectory(cfg.DBDSN); err != nil {
		return nil, err
	}
	db, err := gorm.Open(sqlite.Open(cfg.DBDSN), &gorm.Config{})
	if err != nil {
		return nil, fmt.Errorf("open sqlite database: %w", err)
	}
	if err := db.AutoMigrate(
		&rbac.Role{},
		&rbac.Permission{},
		&rbac.UserRole{},
		&rbac.RolePermission{},
		&rbac.RoleScope{},
	); err != nil {
		return nil, fmt.Errorf("migrate database: %w", err)
	}

	repository := rbac.NewGormRepository(db)
	if err := repository.Seed(context.Background()); err != nil {
		return nil, fmt.Errorf("seed rbac data: %w", err)
	}
	service := rbac.NewService(repository)
	return &App{db: db, handler: httpapi.New(service, logger).Router()}, nil
}

func (a *App) Handler() http.Handler { return a.handler }

func (a *App) Close() error {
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

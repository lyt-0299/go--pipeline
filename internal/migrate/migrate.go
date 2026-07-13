package migrate

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/audit"
	"gitee.com/nanchu7653072/go--pipeline/internal/event"
	"gitee.com/nanchu7653072/go--pipeline/internal/job"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

type Applied struct {
	Version   string    `gorm:"primaryKey;size:64"`
	AppliedAt time.Time `gorm:"not null"`
}

type migration struct {
	version string
	up      func(*gorm.DB) error
}

var migrations = []migration{
	{version: "001_rbac", up: func(tx *gorm.DB) error {
		return tx.AutoMigrate(&rbac.Role{}, &rbac.Permission{}, &rbac.UserRole{}, &rbac.RolePermission{}, &rbac.RoleScope{})
	}},
	{version: "002_nodes_audit_jobs", up: func(tx *gorm.DB) error {
		return tx.AutoMigrate(&node.Node{}, &audit.Event{}, &job.Job{})
	}},
	{version: "003_pipelines", up: func(tx *gorm.DB) error {
		return tx.AutoMigrate(&pipeline.Definition{}, &pipeline.Step{}, &pipeline.Run{}, &pipeline.RunStep{})
	}},
	{version: "004_event_outbox", up: func(tx *gorm.DB) error {
		return tx.AutoMigrate(&event.Outbox{})
	}},
}

// Run 按固定顺序执行尚未记录的迁移。迁移内容和 Applied 记录
// 位于同一事务，避免改表成功但版本没记下，下次启动又重复执行。
func Run(ctx context.Context, db *gorm.DB) error {
	if err := db.WithContext(ctx).AutoMigrate(&Applied{}); err != nil {
		return fmt.Errorf("create migration history: %w", err)
	}
	for _, item := range migrations {
		if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			var count int64
			if err := tx.Model(&Applied{}).Where("version = ?", item.version).Count(&count).Error; err != nil {
				return err
			}
			if count > 0 {
				return nil
			}
			if err := item.up(tx); err != nil {
				return err
			}
			return tx.Create(&Applied{Version: item.version, AppliedAt: time.Now().UTC()}).Error
		}); err != nil {
			return fmt.Errorf("apply migration %s: %w", item.version, err)
		}
	}
	return nil
}

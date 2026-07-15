package migrate

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/event"
	"gitee.com/nanchu7653072/go--pipeline/internal/job"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

type Applied struct {
	Version   string    `gorm:"primaryKey;size:64"`
	Checksum  string    `gorm:"size:64;not null"`
	AppliedAt time.Time `gorm:"not null"`
}

func (Applied) TableName() string { return "schema_migrations" }

type migration struct {
	version    string
	descriptor string
	up         func(*gorm.DB) error
}

var migrations = []migration{
	{version: "001_rbac", descriptor: "rbac-v1:roles,permissions,user_roles,role_permissions,role_scopes,seed", up: func(tx *gorm.DB) error {
		if err := tx.AutoMigrate(&rbac.Role{}, &rbac.Permission{}, &rbac.UserRole{}, &rbac.RolePermission{}, &rbac.RoleScope{}); err != nil {
			return err
		}
		return rbac.NewGormRepository(tx).Seed(tx.Statement.Context)
	}},
	{version: "002_nodes_outbox_jobs", descriptor: "nodes-outbox-jobs-v1", up: func(tx *gorm.DB) error {
		return tx.AutoMigrate(&node.Node{}, &event.Outbox{}, &job.Job{})
	}},
	{version: "003_pipelines", descriptor: "pipelines-v1:definitions,steps,runs,run_steps", up: func(tx *gorm.DB) error {
		return tx.AutoMigrate(&pipeline.Definition{}, &pipeline.Step{}, &pipeline.Run{}, &pipeline.RunStep{})
	}},
	{version: "004_event_delivery", up: func(tx *gorm.DB) error {
		if err := tx.AutoMigrate(&event.Outbox{}); err != nil {
			return err
		}
		// stage12 rows predate delivery state. Published rows remain published;
		// every other historical row becomes immediately eligible for stage20.
		if err := tx.Model(&event.Outbox{}).Where("published_at IS NOT NULL").Update("status", event.StatusPublished).Error; err != nil {
			return err
		}
		if err := tx.Model(&event.Outbox{}).Where("published_at IS NULL AND (status IS NULL OR status = '')").
			Update("status", event.StatusPending).Error; err != nil {
			return err
		}
		return tx.Model(&event.Outbox{}).Where("next_attempt_at IS NULL").
			Update("next_attempt_at", gorm.Expr("occurred_at")).Error
	}},
}

func ExpectedVersions() []string {
	versions := make([]string, 0, len(migrations))
	for _, item := range migrations {
		versions = append(versions, item.version)
	}
	return versions
}

func migrationChecksum(item migration) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(item.version+"\x00"+item.descriptor)))
}

// Run applies each missing version in order. The migration body and its
// history row use the same SQLite transaction.
func Run(ctx context.Context, db *gorm.DB) error {
	return run(ctx, db, migrations)
}

func run(ctx context.Context, db *gorm.DB, items []migration) error {
	if err := db.WithContext(ctx).AutoMigrate(&Applied{}); err != nil {
		return fmt.Errorf("create migration history: %w", err)
	}
	for _, item := range items {
		if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			var applied Applied
			err := tx.Where("version = ?", item.version).First(&applied).Error
			switch {
			case err == nil && applied.Checksum != migrationChecksum(item):
				return fmt.Errorf("published migration %s checksum changed", item.version)
			case err == nil:
				return nil
			case !errors.Is(err, gorm.ErrRecordNotFound):
				return err
			}
			if err := item.up(tx); err != nil {
				return err
			}
			return tx.Create(&Applied{Version: item.version, Checksum: migrationChecksum(item), AppliedAt: time.Now().UTC()}).Error
		}); err != nil {
			return fmt.Errorf("apply migration %s: %w", item.version, err)
		}
	}
	return nil
}

func Verify(ctx context.Context, db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("get migration database handle: %w", err)
	}
	return VerifySQL(ctx, sqlDB)
}

func VerifySQL(ctx context.Context, db *sql.DB) error {
	var table string
	if err := db.QueryRowContext(ctx,
		"SELECT name FROM sqlite_master WHERE type='table' AND name='schema_migrations'",
	).Scan(&table); err != nil {
		return fmt.Errorf("migration history is unavailable: %w", err)
	}
	for _, version := range ExpectedVersions() {
		var checksum string
		if err := db.QueryRowContext(ctx,
			"SELECT checksum FROM schema_migrations WHERE version = ?", version,
		).Scan(&checksum); err != nil {
			return fmt.Errorf("read migration %s: %w", version, err)
		}
		for _, item := range migrations {
			if item.version == version && checksum != migrationChecksum(item) {
				return fmt.Errorf("required migration %s checksum mismatch", version)
			}
		}
	}
	return nil
}

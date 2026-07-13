package health

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"
)

type Checker struct{ db *gorm.DB }

func New(db *gorm.DB) *Checker { return &Checker{db: db} }

func (c *Checker) Ready(ctx context.Context) error {
	// readiness 必须有短超时，否则数据库卡住时，健康检查本身也会堆积。
	checkCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	sqlDB, err := c.db.DB()
	if err != nil {
		return fmt.Errorf("get database pool: %w", err)
	}
	if err := sqlDB.PingContext(checkCtx); err != nil {
		return fmt.Errorf("database ping: %w", err)
	}
	return nil
}

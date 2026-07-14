package health

import (
	"context"
	"database/sql"
	"fmt"
)

type Checker struct {
	db     *sql.DB
	verify func(context.Context) error
}

func New(db *sql.DB, verify func(context.Context) error) *Checker {
	return &Checker{db: db, verify: verify}
}

func (c *Checker) Check(ctx context.Context) error {
	if c == nil || c.db == nil || c.verify == nil {
		return fmt.Errorf("readiness checker is not configured")
	}
	if err := c.db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}
	if err := c.verify(ctx); err != nil {
		return fmt.Errorf("verify migrations: %w", err)
	}
	return nil
}

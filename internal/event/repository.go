package event

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"
)

type Appender interface {
	Append(context.Context, Outbox) error
}

type GormRepository struct{ db *gorm.DB }

var _ Appender = (*GormRepository)(nil)

func NewGormRepository(db *gorm.DB) *GormRepository { return &GormRepository{db: db} }

func (r *GormRepository) Append(ctx context.Context, item Outbox) error {
	if r == nil || r.db == nil || ctx == nil {
		return fmt.Errorf("append event outbox: repository and context are required")
	}
	if item.EventID == "" || item.EventType == "" || item.AggregateType == "" || item.AggregateID == "" || len(item.Payload) == 0 {
		return fmt.Errorf("append event outbox: event identity, aggregate and payload are required")
	}
	item.Payload = bytes.Clone(item.Payload)
	if item.OccurredAt.IsZero() {
		item.OccurredAt = time.Now().UTC()
	} else {
		item.OccurredAt = item.OccurredAt.UTC()
	}
	if item.CreatedAt.IsZero() {
		item.CreatedAt = item.OccurredAt
	}
	if item.Status == "" {
		item.Status = StatusPending
	}
	if item.NextAttemptAt.IsZero() {
		item.NextAttemptAt = item.OccurredAt
	}
	if err := r.db.WithContext(ctx).Create(&item).Error; err != nil {
		return fmt.Errorf("append event outbox: %w", err)
	}
	return nil
}

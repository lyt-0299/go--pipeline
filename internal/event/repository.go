package event

import (
	"context"
	"fmt"

	"gorm.io/gorm"
)

type Appender interface {
	Append(context.Context, Outbox) error
}

type GormRepository struct{ db *gorm.DB }

var _ Appender = (*GormRepository)(nil)

func NewGormRepository(db *gorm.DB) *GormRepository { return &GormRepository{db: db} }

func (r *GormRepository) Append(ctx context.Context, item Outbox) error {
	if err := r.db.WithContext(ctx).Create(&item).Error; err != nil {
		return fmt.Errorf("append event outbox: %w", err)
	}
	return nil
}

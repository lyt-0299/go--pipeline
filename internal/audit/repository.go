package audit

import (
	"context"
	"fmt"

	"gorm.io/gorm"
)

type Repository interface {
	Create(context.Context, *Event) error
	List(context.Context, Filter) ([]Event, int64, error)
}

type GormRepository struct{ db *gorm.DB }

func NewGormRepository(db *gorm.DB) *GormRepository { return &GormRepository{db: db} }

func (r *GormRepository) Create(ctx context.Context, event *Event) error {
	// 审计表只提供 INSERT，不在接口中暴露 Update/Delete，从代码能力上减少篡改入口。
	if err := r.db.WithContext(ctx).Create(event).Error; err != nil {
		return fmt.Errorf("create audit event: %w", err)
	}
	return nil
}

func (r *GormRepository) List(ctx context.Context, filter Filter) ([]Event, int64, error) {
	db := r.db.WithContext(ctx).Model(&Event{})
	if filter.ActorID != 0 {
		db = db.Where("actor_id = ?", filter.ActorID)
	}
	if filter.Action != "" {
		db = db.Where("action = ?", filter.Action)
	}
	if filter.Result != "" {
		db = db.Where("result = ?", filter.Result)
	}
	var total int64
	if err := db.Count(&total).Error; err != nil {
		return nil, 0, fmt.Errorf("count audit events: %w", err)
	}
	var items []Event
	if err := db.Order("id DESC").Offset((filter.Page - 1) * filter.Size).
		Limit(filter.Size).Find(&items).Error; err != nil {
		return nil, 0, fmt.Errorf("list audit events: %w", err)
	}
	return items, total, nil
}

package job

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
)

var (
	ErrNotFound = errors.New("job not found")
	ErrNoJob    = errors.New("no queued job")
)

type Repository interface {
	Create(context.Context, *Job) error
	Get(context.Context, uint) (Job, error)
	List(context.Context, Filter) ([]Job, int64, error)
	ClaimNext(context.Context, time.Time) (Job, error)
	Finish(context.Context, uint, string, string, string, time.Time) error
}

type GormRepository struct{ db *gorm.DB }

func NewGormRepository(db *gorm.DB) *GormRepository { return &GormRepository{db: db} }

func (r *GormRepository) Create(ctx context.Context, item *Job) error {
	if err := r.db.WithContext(ctx).Create(item).Error; err != nil {
		return fmt.Errorf("create job: %w", err)
	}
	return nil
}

func (r *GormRepository) Get(ctx context.Context, id uint) (Job, error) {
	var item Job
	if err := r.db.WithContext(ctx).First(&item, id).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return Job{}, ErrNotFound
		}
		return Job{}, fmt.Errorf("get job: %w", err)
	}
	return item, nil
}

func (r *GormRepository) List(ctx context.Context, filter Filter) ([]Job, int64, error) {
	if len(filter.Environments) == 0 {
		return []Job{}, 0, nil
	}
	db := r.db.WithContext(ctx).Model(&Job{})
	if !(len(filter.Environments) == 1 && filter.Environments[0] == "*") {
		db = db.Where("environment IN ?", filter.Environments)
	}
	if len(filter.Statuses) > 0 {
		db = db.Where("status IN ?", filter.Statuses)
	}
	var total int64
	if err := db.Count(&total).Error; err != nil {
		return nil, 0, fmt.Errorf("count jobs: %w", err)
	}
	var items []Job
	if err := db.Order("id DESC").Offset((filter.Page - 1) * filter.Size).
		Limit(filter.Size).Find(&items).Error; err != nil {
		return nil, 0, fmt.Errorf("list jobs: %w", err)
	}
	return items, total, nil
}

func (r *GormRepository) ClaimNext(ctx context.Context, now time.Time) (Job, error) {
	var claimed Job
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var candidate Job
		if err := tx.Where("status = ?", StatusQueued).Order("id ASC").First(&candidate).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNoJob
			}
			return err
		}
		// status 条件是轻量 CAS：只有仍为 queued 的 Worker 才能把任务改成 running。
		result := tx.Model(&Job{}).Where("id = ? AND status = ?", candidate.ID, StatusQueued).
			Updates(map[string]any{
				"status": StatusRunning, "started_at": now,
				"attempt": gorm.Expr("attempt + 1"),
			})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return ErrNoJob
		}
		if err := tx.First(&claimed, candidate.ID).Error; err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return Job{}, err
	}
	return claimed, nil
}

func (r *GormRepository) Finish(
	ctx context.Context,
	id uint,
	status, resultText, errorText string,
	finishedAt time.Time,
) error {
	result := r.db.WithContext(ctx).Model(&Job{}).
		Where("id = ? AND status = ?", id, StatusRunning).
		Updates(map[string]any{
			"status": status, "result": resultText, "error": errorText, "finished_at": finishedAt,
		})
	if result.Error != nil {
		return fmt.Errorf("finish job: %w", result.Error)
	}
	if result.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

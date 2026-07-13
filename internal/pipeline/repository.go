package pipeline

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
)

var (
	ErrNotFound = errors.New("pipeline not found")
	ErrNoStep   = errors.New("no pipeline step ready")
)

type Repository interface {
	CreateDefinition(context.Context, *Definition) error
	GetDefinition(context.Context, uint) (Definition, error)
	ListDefinitions(context.Context, DefinitionFilter) ([]Definition, int64, error)
	CreateRun(context.Context, Definition, uint, string) (Run, error)
	GetRun(context.Context, uint) (Run, error)
	ClaimNextStep(context.Context, time.Time) (Run, RunStep, error)
	FinishStep(context.Context, uint, uint, string, string, string, time.Time) error
}

type GormRepository struct{ db *gorm.DB }

func NewGormRepository(db *gorm.DB) *GormRepository { return &GormRepository{db: db} }

func (r *GormRepository) CreateDefinition(ctx context.Context, item *Definition) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// FullSaveAssociations 在这里不如显式两步清晰：先拿到主表 ID，
		// 再为每个步骤写入 DefinitionID。任何一步失败都回滚整个定义。
		steps := append([]Step(nil), item.Steps...)
		item.Steps = nil
		if err := tx.Create(item).Error; err != nil {
			return fmt.Errorf("create pipeline definition: %w", err)
		}
		for i := range steps {
			steps[i].DefinitionID = item.ID
			if err := tx.Create(&steps[i]).Error; err != nil {
				return fmt.Errorf("create pipeline step %d: %w", steps[i].Position, err)
			}
		}
		item.Steps = steps
		return nil
	})
}

func (r *GormRepository) GetDefinition(ctx context.Context, id uint) (Definition, error) {
	var item Definition
	if err := r.db.WithContext(ctx).Preload("Steps", func(db *gorm.DB) *gorm.DB {
		return db.Order("position ASC")
	}).First(&item, id).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return Definition{}, ErrNotFound
		}
		return Definition{}, fmt.Errorf("get pipeline definition: %w", err)
	}
	return item, nil
}

func (r *GormRepository) ListDefinitions(ctx context.Context, filter DefinitionFilter) ([]Definition, int64, error) {
	if len(filter.Environments) == 0 {
		return []Definition{}, 0, nil
	}
	db := r.db.WithContext(ctx).Model(&Definition{})
	if !(len(filter.Environments) == 1 && filter.Environments[0] == "*") {
		db = db.Where("environment IN ?", filter.Environments)
	}
	var total int64
	if err := db.Count(&total).Error; err != nil {
		return nil, 0, fmt.Errorf("count pipeline definitions: %w", err)
	}
	var items []Definition
	if err := db.Preload("Steps", func(child *gorm.DB) *gorm.DB { return child.Order("position ASC") }).
		Order("id DESC").Offset((filter.Page - 1) * filter.Size).Limit(filter.Size).Find(&items).Error; err != nil {
		return nil, 0, fmt.Errorf("list pipeline definitions: %w", err)
	}
	return items, total, nil
}

func (r *GormRepository) CreateRun(ctx context.Context, definition Definition, userID uint, requestID string) (Run, error) {
	item := Run{
		DefinitionID: definition.ID, DefinitionVersion: definition.Version,
		Environment: definition.Environment, Status: StatusQueued,
		TotalSteps: len(definition.Steps), CreatedBy: userID, RequestID: requestID,
	}
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(&item).Error; err != nil {
			return err
		}
		item.Steps = make([]RunStep, 0, len(definition.Steps))
		for _, source := range definition.Steps {
			step := RunStep{
				RunID: item.ID, SourceStep: source.ID, Position: source.Position,
				Name: source.Name, Kind: source.Kind, NodeID: source.NodeID, Status: StatusQueued,
			}
			if err := tx.Create(&step).Error; err != nil {
				return err
			}
			item.Steps = append(item.Steps, step)
		}
		return nil
	})
	if err != nil {
		return Run{}, fmt.Errorf("create pipeline run: %w", err)
	}
	return item, nil
}

func (r *GormRepository) GetRun(ctx context.Context, id uint) (Run, error) {
	var item Run
	if err := r.db.WithContext(ctx).Preload("Steps", func(db *gorm.DB) *gorm.DB {
		return db.Order("position ASC")
	}).First(&item, id).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return Run{}, ErrNotFound
		}
		return Run{}, fmt.Errorf("get pipeline run: %w", err)
	}
	return item, nil
}

func (r *GormRepository) ClaimNextStep(ctx context.Context, now time.Time) (Run, RunStep, error) {
	var claimedRun Run
	var claimedStep RunStep
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// stage15 只运行一个 Worker，但更新仍带旧状态条件，
		// 让状态转移是可检查的 CAS，而不是无条件覆盖。
		if err := tx.Where("status IN ?", []string{StatusQueued, StatusRunning}).
			Order("id ASC").First(&claimedRun).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNoStep
			}
			return err
		}
		if claimedRun.Status == StatusQueued {
			result := tx.Model(&Run{}).Where("id = ? AND status = ?", claimedRun.ID, StatusQueued).
				Updates(map[string]any{"status": StatusRunning, "started_at": now})
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected == 0 {
				return ErrNoStep
			}
			claimedRun.Status = StatusRunning
		}
		if err := tx.Where("run_id = ? AND status = ?", claimedRun.ID, StatusQueued).
			Order("position ASC").First(&claimedStep).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNoStep
			}
			return err
		}
		result := tx.Model(&RunStep{}).
			Where("id = ? AND status = ?", claimedStep.ID, StatusQueued).
			Updates(map[string]any{"status": StatusRunning, "started_at": now})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return ErrNoStep
		}
		if err := tx.Model(&Run{}).Where("id = ?", claimedRun.ID).
			Update("current_step", claimedStep.Position).Error; err != nil {
			return err
		}
		claimedStep.Status = StatusRunning
		return nil
	})
	if err != nil {
		return Run{}, RunStep{}, err
	}
	return claimedRun, claimedStep, nil
}

func (r *GormRepository) FinishStep(
	ctx context.Context, runID, stepID uint, status, resultText, errorText string, finishedAt time.Time,
) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&RunStep{}).
			Where("id = ? AND run_id = ? AND status = ?", stepID, runID, StatusRunning).
			Updates(map[string]any{
				"status": status, "result": resultText, "error": errorText, "finished_at": finishedAt,
			})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return ErrNotFound
		}
		if status == StatusFailed {
			return tx.Model(&Run{}).Where("id = ? AND status = ?", runID, StatusRunning).
				Updates(map[string]any{"status": StatusFailed, "error": errorText, "finished_at": finishedAt}).Error
		}
		var unfinished int64
		if err := tx.Model(&RunStep{}).Where("run_id = ? AND status IN ?", runID, []string{StatusQueued, StatusRunning}).
			Count(&unfinished).Error; err != nil {
			return err
		}
		if unfinished == 0 {
			return tx.Model(&Run{}).Where("id = ? AND status = ?", runID, StatusRunning).
				Updates(map[string]any{"status": StatusSucceeded, "finished_at": finishedAt}).Error
		}
		return nil
	})
}

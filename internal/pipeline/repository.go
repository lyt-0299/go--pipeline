package pipeline

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/event"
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
	CreateReleaseRun(context.Context, ReleaseRunSnapshot) (Run, bool, error)
	GetRun(context.Context, uint) (Run, error)
	ClaimNextStep(context.Context, time.Time) (Run, RunStep, error)
	FinishStep(context.Context, uint, uint, StepOutcome, time.Time) error
}

type GormRepository struct {
	db                 *gorm.DB
	enqueueRunFinished func(*gorm.DB, event.RunFinishedPayload) error
}

func NewGormRepository(db *gorm.DB) *GormRepository {
	return &GormRepository{db: db, enqueueRunFinished: event.EnqueueRunFinished}
}

func (r *GormRepository) CountRunStates(ctx context.Context) (queued, running int64, err error) {
	if err = r.db.WithContext(ctx).Model(&Run{}).Where("status = ?", StatusQueued).Count(&queued).Error; err != nil {
		return 0, 0, fmt.Errorf("count queued pipeline runs: %w", err)
	}
	if err = r.db.WithContext(ctx).Model(&Run{}).Where("status = ?", StatusRunning).Count(&running).Error; err != nil {
		return 0, 0, fmt.Errorf("count running pipeline runs: %w", err)
	}
	return queued, running, nil
}

func (r *GormRepository) CreateDefinition(ctx context.Context, item *Definition) error {
	steps := append([]Step(nil), item.Steps...)
	item.Steps = nil
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 先拿主表 ID，再显式写入每个 Step；任何一步失败都会回滚整个定义。
		if err := tx.Create(item).Error; err != nil {
			return err
		}
		for i := range steps {
			steps[i].DefinitionID = item.ID
			if err := tx.Create(&steps[i]).Error; err != nil {
				return fmt.Errorf("create pipeline step %d: %w", steps[i].Position, err)
			}
		}
		return nil
	})
	item.Steps = steps
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return ErrConflict
	}
	if err != nil {
		return fmt.Errorf("create pipeline definition: %w", err)
	}
	return nil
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
	if !containsWildcard(filter.Environments) {
		db = db.Where("environment IN ?", filter.Environments)
	}
	var total int64
	if err := db.Count(&total).Error; err != nil {
		return nil, 0, fmt.Errorf("count pipeline definitions: %w", err)
	}
	var items []Definition
	if err := db.Preload("Steps", func(child *gorm.DB) *gorm.DB {
		return child.Order("position ASC")
	}).Order("id DESC").Offset((filter.Page - 1) * filter.Size).Limit(filter.Size).Find(&items).Error; err != nil {
		return nil, 0, fmt.Errorf("list pipeline definitions: %w", err)
	}
	return items, total, nil
}

func (r *GormRepository) CreateRun(
	ctx context.Context,
	definition Definition,
	userID uint,
	requestID string,
) (Run, error) {
	item := Run{
		DefinitionID: definition.ID, DefinitionVersion: definition.Version,
		Environment: definition.Environment, Status: StatusQueued,
		TotalSteps: len(definition.Steps), CreatedBy: userID, RequestID: requestID,
	}
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return createRunWithSteps(tx, &item, definition.Steps)
	})
	if err != nil {
		return Run{}, fmt.Errorf("create pipeline run: %w", err)
	}
	return item, nil
}

func (r *GormRepository) CreateReleaseRun(
	ctx context.Context,
	snapshot ReleaseRunSnapshot,
) (Run, bool, error) {
	if existing, err := findRunByExternalKey(r.db.WithContext(ctx), snapshot.ExternalKey); err == nil {
		if !sameReleaseSnapshot(existing, snapshot) {
			return Run{}, false, fmt.Errorf("%w: external key belongs to a different release snapshot", ErrConflict)
		}
		return existing, false, nil
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return Run{}, false, fmt.Errorf("find release run: %w", err)
	}

	var item Run
	created := false
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 事务内再查一次，缩小并发请求同时通过外层快查的窗口。
		if existing, err := findRunByExternalKey(tx, snapshot.ExternalKey); err == nil {
			if !sameReleaseSnapshot(existing, snapshot) {
				return fmt.Errorf("%w: external key belongs to a different release snapshot", ErrConflict)
			}
			item = existing
			return nil
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}

		definition := Definition{
			Name: snapshot.DefinitionName, Environment: snapshot.Environment,
			Version: 1, Enabled: true, CreatedBy: snapshot.CreatedBy,
		}
		if err := tx.Create(&definition).Error; err != nil {
			return err
		}
		step := snapshot.Step
		step.DefinitionID = definition.ID
		step.Position = 1
		if err := tx.Create(&step).Error; err != nil {
			return err
		}

		externalKey := snapshot.ExternalKey
		item = Run{
			DefinitionID: definition.ID, DefinitionVersion: definition.Version,
			ExternalKey: &externalKey, Environment: snapshot.Environment,
			Status: StatusQueued, TotalSteps: 1, CreatedBy: snapshot.CreatedBy,
			RequestID: snapshot.RequestID,
		}
		if err := createRunWithSteps(tx, &item, []Step{step}); err != nil {
			return err
		}
		created = true
		return nil
	})
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		// 唯一索引是最终并发裁决；败者读取赢家创建的同一 Run。
		existing, findErr := findRunByExternalKey(r.db.WithContext(ctx), snapshot.ExternalKey)
		if findErr != nil {
			return Run{}, false, fmt.Errorf("load concurrent release run: %w", findErr)
		}
		if !sameReleaseSnapshot(existing, snapshot) {
			return Run{}, false, fmt.Errorf("%w: external key belongs to a different release snapshot", ErrConflict)
		}
		return existing, false, nil
	}
	if err != nil {
		return Run{}, false, fmt.Errorf("create release run: %w", err)
	}
	return item, created, nil
}

func sameReleaseSnapshot(item Run, snapshot ReleaseRunSnapshot) bool {
	if item.ExternalKey == nil || *item.ExternalKey != snapshot.ExternalKey ||
		item.Environment != snapshot.Environment || len(item.Steps) != 1 {
		return false
	}
	step := item.Steps[0]
	return step.Position == 1 && step.Kind == snapshot.Step.Kind &&
		step.NodeID == snapshot.Step.NodeID && step.Parameters == snapshot.Step.Parameters
}

func createRunWithSteps(tx *gorm.DB, item *Run, steps []Step) error {
	if err := tx.Create(item).Error; err != nil {
		return err
	}
	item.Steps = make([]RunStep, 0, len(steps))
	for _, source := range steps {
		step := RunStep{
			RunID: item.ID, SourceStep: source.ID, Position: source.Position,
			Name: source.Name, Kind: source.Kind, NodeID: source.NodeID,
			Parameters: source.Parameters, Status: StatusQueued,
		}
		if err := tx.Create(&step).Error; err != nil {
			return err
		}
		item.Steps = append(item.Steps, step)
	}
	return nil
}

func findRunByExternalKey(db *gorm.DB, externalKey string) (Run, error) {
	var item Run
	err := db.Preload("Steps", func(child *gorm.DB) *gorm.DB {
		return child.Order("position ASC")
	}).Where("external_key = ?", externalKey).First(&item).Error
	return item, err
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
		// stage15 只运行一个 Pipeline Worker；旧状态条件仍让迁移成为可检查的 CAS。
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
			if result.RowsAffected != 1 {
				return ErrNoStep
			}
			claimedRun.Status = StatusRunning
		}
		// A Redis lease loss can let another process enter while the previous
		// owner is still unwinding. Never skip over an already-running Step and
		// claim the next queued position. Recovery of stale running work is a
		// separate state transition, not implicit parallel execution.
		var runningSteps int64
		if err := tx.Model(&RunStep{}).
			Where("run_id = ? AND status = ?", claimedRun.ID, StatusRunning).
			Count(&runningSteps).Error; err != nil {
			return err
		}
		if runningSteps > 0 {
			return ErrNoStep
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
		if result.RowsAffected != 1 {
			return ErrNoStep
		}
		result = tx.Model(&Run{}).Where("id = ? AND status = ?", claimedRun.ID, StatusRunning).
			Update("current_step", claimedStep.Position)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return ErrConflict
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
	ctx context.Context,
	runID uint,
	stepID uint,
	outcome StepOutcome,
	finishedAt time.Time,
) error {
	if outcome.Status != StatusSucceeded && outcome.Status != StatusFailed {
		return fmt.Errorf("%w: invalid step outcome %q", ErrInvalidArgument, outcome.Status)
	}
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&RunStep{}).
			Where("id = ? AND run_id = ? AND status = ?", stepID, runID, StatusRunning).
			Updates(map[string]any{
				"status": outcome.Status, "result": outcome.Result,
				"error_code": outcome.ErrorCode, "error": outcome.Error,
				"finished_at": finishedAt,
			})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return ErrConflict
		}

		if outcome.Status == StatusFailed {
			if err := tx.Model(&RunStep{}).
				Where("run_id = ? AND status = ?", runID, StatusQueued).
				Updates(map[string]any{
					"status": StatusCanceled, "error_code": "UPSTREAM_FAILED",
					"error": "not executed because a previous step failed", "finished_at": finishedAt,
				}).Error; err != nil {
				return err
			}
			return r.finishRun(tx, runID, StatusFailed, outcome.ErrorCode, outcome.Error, finishedAt)
		}

		var unfinished int64
		if err := tx.Model(&RunStep{}).
			Where("run_id = ? AND status IN ?", runID, []string{StatusQueued, StatusRunning}).
			Count(&unfinished).Error; err != nil {
			return err
		}
		if unfinished > 0 {
			return nil
		}
		return r.finishRun(tx, runID, StatusSucceeded, "", "", finishedAt)
	})
}

func (r *GormRepository) finishRun(
	tx *gorm.DB,
	runID uint,
	status, errorCode, errorText string,
	finishedAt time.Time,
) error {
	result := tx.Model(&Run{}).Where("id = ? AND status = ?", runID, StatusRunning).
		Updates(map[string]any{
			"status": status, "error_code": errorCode, "error": errorText, "finished_at": finishedAt,
		})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return ErrConflict
	}
	var run Run
	if err := tx.First(&run, runID).Error; err != nil {
		return err
	}
	if r.enqueueRunFinished == nil {
		return fmt.Errorf("enqueue run finished event is not configured")
	}
	return r.enqueueRunFinished(tx, event.RunFinishedPayload{
		RunID: run.ID, DefinitionID: run.DefinitionID, DefinitionVersion: run.DefinitionVersion,
		Environment: run.Environment, Status: status, FinishedAt: finishedAt.UTC(),
	})
}

func containsWildcard(values []string) bool {
	for _, value := range values {
		if value == "*" {
			return true
		}
	}
	return false
}

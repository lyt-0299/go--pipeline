package pipeline

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/event"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

type testAuthorizer struct {
	allowed bool
	scope   []string
}

func (a testAuthorizer) Decide(context.Context, uint, string, string) (rbac.Decision, error) {
	return rbac.Decision{Allowed: a.allowed, Scope: append([]string(nil), a.scope...)}, nil
}

type testNodes map[uint]node.Node

func (n testNodes) Get(_ context.Context, id uint) (node.Node, error) {
	item, ok := n[id]
	if !ok {
		return node.Node{}, node.ErrNotFound
	}
	return item, nil
}

func newTestRepository(t *testing.T) *GormRepository {
	t.Helper()
	db, err := gorm.Open(sqlite.Open("file:"+t.Name()+"?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&Definition{}, &Step{}, &Run{}, &RunStep{}, &event.Outbox{}); err != nil {
		t.Fatal(err)
	}
	return NewGormRepository(db)
}

func TestCreateDefinitionValidatesNodeEnvironmentAndOrder(t *testing.T) {
	repo := newTestRepository(t)
	service := NewService(repo, testNodes{
		1: {ID: 1, Name: "test-a", Environment: "test"},
		2: {ID: 2, Name: "test-b", Environment: "test"},
	}, testAuthorizer{allowed: true, scope: []string{"test"}})

	item, err := service.CreateDefinition(context.Background(), 7, CreateDefinitionInput{
		Name: "verify test nodes", Environment: "TEST",
		Steps: []StepInput{
			{Name: "snapshot a", Kind: StepKindNodeSnapshot, NodeID: 1},
			{Name: "snapshot b", Kind: StepKindNodeSnapshot, NodeID: 2},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if item.Environment != "test" || len(item.Steps) != 2 || item.Steps[0].Position != 1 || item.Steps[1].Position != 2 {
		t.Fatalf("definition=%#v", item)
	}

	_, err = service.CreateDefinition(context.Background(), 7, CreateDefinitionInput{
		Name: "bad", Environment: "prod",
		Steps: []StepInput{{Name: "wrong environment", Kind: StepKindNodeSnapshot, NodeID: 1}},
	})
	if !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected scope denial before node use, got %v", err)
	}
}

func TestRunCopiesStepsAndWorkerExecutesThemInOrder(t *testing.T) {
	repo := newTestRepository(t)
	definition := Definition{
		Name: "ordered", Environment: "test", Version: 3, Enabled: true, CreatedBy: 1,
		Steps: []Step{
			{Position: 1, Name: "first", Kind: StepKindNodeSnapshot, NodeID: 1},
			{Position: 2, Name: "second", Kind: StepKindNodeSnapshot, NodeID: 2},
		},
	}
	if err := repo.CreateDefinition(context.Background(), &definition); err != nil {
		t.Fatal(err)
	}
	run, err := repo.CreateRun(context.Background(), definition, 1, "request-15")
	if err != nil {
		t.Fatal(err)
	}
	if run.DefinitionVersion != 3 || len(run.Steps) != 2 {
		t.Fatalf("run did not snapshot definition: %#v", run)
	}

	executor := &recordingExecutor{}
	worker := NewWorker(repo, executor, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}

	finished, err := repo.GetRun(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if finished.Status != StatusSucceeded || finished.CurrentStep != 2 || len(executor.positions) != 2 {
		t.Fatalf("run=%#v positions=%v", finished, executor.positions)
	}
	if executor.positions[0] != 1 || executor.positions[1] != 2 {
		t.Fatalf("steps executed out of order: %v", executor.positions)
	}
	if finished.Steps[0].Status != StatusSucceeded || finished.Steps[1].Status != StatusSucceeded {
		t.Fatalf("steps=%#v", finished.Steps)
	}
	var outboxCount int64
	if err := repo.db.Model(&event.Outbox{}).Where("aggregate_id = ?", run.ID).Count(&outboxCount).Error; err != nil || outboxCount != 1 {
		t.Fatalf("run terminal state and outbox were not committed together: count=%d error=%v", outboxCount, err)
	}
}

type recordingExecutor struct{ positions []int }

func (e *recordingExecutor) Execute(_ context.Context, step RunStep) (any, error) {
	e.positions = append(e.positions, step.Position)
	return map[string]any{"position": step.Position}, nil
}

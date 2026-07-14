package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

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
	db, err := gorm.Open(sqlite.Open("file:"+t.Name()+"?mode=memory&cache=shared"), &gorm.Config{TranslateError: true})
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

	wideService := NewService(repo, testNodes{
		1: {ID: 1, Name: "test-a", Environment: "test"},
	}, testAuthorizer{allowed: true, scope: []string{"*"}})
	_, err = wideService.CreateDefinition(context.Background(), 7, CreateDefinitionInput{
		Name: "wrong-node-environment", Environment: "prod",
		Steps: []StepInput{{Name: "snapshot", Kind: StepKindNodeSnapshot, NodeID: 1}},
	})
	if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "belongs to test") {
		t.Fatalf("expected node environment validation, got %v", err)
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
	observer := &recordingObserver{}
	worker := NewWorker(
		repo, executor, slog.New(slog.NewTextHandler(io.Discard, nil)),
		WithObserver(observer),
	)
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
	if len(observer.steps) != 2 || len(observer.runs) != 1 || observer.runs[0] != StatusSucceeded {
		t.Fatalf("observed steps=%#v runs=%#v", observer.steps, observer.runs)
	}
	var events []event.Outbox
	if err := repo.db.Find(&events).Error; err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].EventType != event.RunFinished || events[0].AggregateID != fmt.Sprint(run.ID) {
		t.Fatalf("run terminal event=%#v", events)
	}
}

func TestClaimDoesNotSkipOverRunningStepAfterLeaseLoss(t *testing.T) {
	repo := newTestRepository(t)
	definition := Definition{
		Name: "sequential", Environment: "test", Version: 1, Enabled: true, CreatedBy: 1,
		Steps: []Step{
			{Position: 1, Name: "first", Kind: StepKindNodeSnapshot, NodeID: 1},
			{Position: 2, Name: "second", Kind: StepKindNodeSnapshot, NodeID: 2},
		},
	}
	if err := repo.CreateDefinition(context.Background(), &definition); err != nil {
		t.Fatal(err)
	}
	run, err := repo.CreateRun(context.Background(), definition, 1, "request-sequential-claim")
	if err != nil {
		t.Fatal(err)
	}
	_, first, err := repo.ClaimNextStep(context.Background(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.ClaimNextStep(context.Background(), time.Now().UTC()); !errors.Is(err, ErrNoStep) {
		t.Fatalf("second claim crossed running step: %v", err)
	}
	if err := repo.FinishStep(context.Background(), run.ID, first.ID, StepOutcome{
		Status: StatusSucceeded, Result: `{}`,
	}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	_, second, err := repo.ClaimNextStep(context.Background(), time.Now().UTC())
	if err != nil || second.Position != 2 {
		t.Fatalf("second step=%#v error=%v", second, err)
	}
}

func TestRunTerminalStateRollsBackWhenOutboxAppendFails(t *testing.T) {
	repo := newTestRepository(t)
	definition := Definition{
		Name: "rollback", Environment: "test", Version: 1, Enabled: true, CreatedBy: 1,
		Steps: []Step{{Position: 1, Name: "snapshot", Kind: StepKindNodeSnapshot, NodeID: 1}},
	}
	if err := repo.CreateDefinition(context.Background(), &definition); err != nil {
		t.Fatal(err)
	}
	run, err := repo.CreateRun(context.Background(), definition, 1, "request-outbox-rollback")
	if err != nil {
		t.Fatal(err)
	}
	_, step, err := repo.ClaimNextStep(context.Background(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	repo.enqueueRunFinished = func(*gorm.DB, event.RunFinishedPayload) error {
		return errors.New("event id source unavailable")
	}
	if err := repo.FinishStep(context.Background(), run.ID, step.ID, StepOutcome{
		Status: StatusSucceeded, Result: `{}`,
	}, time.Now().UTC()); err == nil {
		t.Fatal("expected outbox append failure")
	}
	stored, err := repo.GetRun(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != StatusRunning || stored.Steps[0].Status != StatusRunning {
		t.Fatalf("terminal transaction was not rolled back: %#v", stored)
	}
	var count int64
	if err := repo.db.Model(&event.Outbox{}).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("outbox count=%d error=%v", count, err)
	}
}

type recordingExecutor struct{ positions []int }

func (e *recordingExecutor) Execute(_ context.Context, step RunStep) (any, error) {
	e.positions = append(e.positions, step.Position)
	return map[string]any{"position": step.Position}, nil
}

type observedStep struct {
	kind     string
	result   string
	duration time.Duration
}

type recordingObserver struct {
	steps []observedStep
	runs  []string
}

func (o *recordingObserver) StepFinished(kind, result string, duration time.Duration) {
	o.steps = append(o.steps, observedStep{kind: kind, result: result, duration: duration})
}

func (o *recordingObserver) RunFinished(result string) {
	o.runs = append(o.runs, result)
}

func TestStartReleaseRunIsIdempotentAndFreezesParameters(t *testing.T) {
	repo := newTestRepository(t)
	service := NewService(
		repo, testNodes{}, testAuthorizer{allowed: true, scope: []string{"test"}}, "test",
	)
	input := StartReleaseRunInput{
		ExternalKey: "vblog-release:42", Environment: "test",
		Namespace: "demo", Deployment: "vblog", Container: "app",
		Image: "registry.example/vblog@sha256:" + strings.Repeat("a", 64),
	}
	first, created, err := service.StartReleaseRun(context.Background(), 7, "request-a", input)
	if err != nil {
		t.Fatal(err)
	}
	if !created || first.ExternalKey == nil || *first.ExternalKey != input.ExternalKey || len(first.Steps) != 1 {
		t.Fatalf("first run=%#v created=%v", first, created)
	}
	second, created, err := service.StartReleaseRun(context.Background(), 7, "request-b", input)
	if err != nil {
		t.Fatal(err)
	}
	if created || second.ID != first.ID || second.RequestID != "request-a" {
		t.Fatalf("idempotent replay created=%v first=%#v second=%#v", created, first, second)
	}
	if !strings.Contains(first.Steps[0].Parameters, `"deployment":"vblog"`) ||
		!strings.Contains(first.Steps[0].Parameters, `"image":"registry.example/vblog@sha256:`) {
		t.Fatalf("step parameters were not frozen: %q", first.Steps[0].Parameters)
	}
	changed := input
	changed.Image = "registry.example/vblog@sha256:" + strings.Repeat("b", 64)
	if _, _, err := service.StartReleaseRun(context.Background(), 7, "request-c", changed); !errors.Is(err, ErrConflict) {
		t.Fatalf("same key with a different snapshot error = %v, want ErrConflict", err)
	}
}

func TestWorkerFailureCancelsRemainingSteps(t *testing.T) {
	repo := newTestRepository(t)
	definition := Definition{
		Name: "stop-on-failure", Environment: "test", Version: 1, Enabled: true, CreatedBy: 1,
		Steps: []Step{
			{Position: 1, Name: "first", Kind: StepKindNodeSnapshot, NodeID: 1},
			{Position: 2, Name: "second", Kind: StepKindNodeSnapshot, NodeID: 2},
		},
	}
	if err := repo.CreateDefinition(context.Background(), &definition); err != nil {
		t.Fatal(err)
	}
	run, err := repo.CreateRun(context.Background(), definition, 1, "failure-request")
	if err != nil {
		t.Fatal(err)
	}
	observer := &recordingObserver{}
	worker := NewWorker(
		repo, failingExecutor{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		WithObserver(observer),
	)
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	finished, err := repo.GetRun(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if finished.Status != StatusFailed || finished.ErrorCode != ErrorCodeExecutionFailed {
		t.Fatalf("run=%#v", finished)
	}
	if finished.Steps[0].Status != StatusFailed || finished.Steps[1].Status != StatusCanceled {
		t.Fatalf("steps=%#v", finished.Steps)
	}
	if _, _, err := repo.ClaimNextStep(context.Background(), finished.UpdatedAt); !errors.Is(err, ErrNoStep) {
		t.Fatalf("failed run must not expose another step: %v", err)
	}
	if len(observer.steps) != 1 || observer.steps[0].result != StatusFailed ||
		len(observer.runs) != 1 || observer.runs[0] != StatusFailed {
		t.Fatalf("observed steps=%#v runs=%#v", observer.steps, observer.runs)
	}
}

type failingExecutor struct{}

func (failingExecutor) Execute(context.Context, RunStep) (any, error) {
	return nil, errors.New("secret backend detail must stay in logs")
}

func TestWorkerCannotStartAfterClose(t *testing.T) {
	worker := NewWorker(newTestRepository(t), &recordingExecutor{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	worker.Close()
	if err := worker.Start(context.Background()); !errors.Is(err, ErrWorkerClosed) {
		t.Fatalf("start after close error=%v", err)
	}
}

func TestWorkerObservesResultEncodingFailure(t *testing.T) {
	repo := newTestRepository(t)
	run := createSingleStepRun(t, repo, "encoding-failure")
	observer := &recordingObserver{}
	worker := NewWorker(
		repo, unencodableExecutor{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		WithObserver(observer),
	)

	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	finished, err := repo.GetRun(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if finished.Status != StatusFailed || finished.ErrorCode != ErrorCodeResultEncoding {
		t.Fatalf("run=%#v", finished)
	}
	if len(observer.steps) != 1 || observer.steps[0].result != StatusFailed ||
		len(observer.runs) != 1 || observer.runs[0] != StatusFailed {
		t.Fatalf("observed steps=%#v runs=%#v", observer.steps, observer.runs)
	}
}

func TestWorkerDoesNotObserveUncommittedOutcome(t *testing.T) {
	repo := newTestRepository(t)
	createSingleStepRun(t, repo, "finish-failure")
	observer := &recordingObserver{}
	worker := NewWorker(
		finishFailingRepository{Repository: repo},
		&recordingExecutor{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		WithObserver(observer),
	)

	if err := worker.runOne(context.Background()); err == nil {
		t.Fatal("expected finish error")
	}
	if len(observer.steps) != 0 || len(observer.runs) != 0 {
		t.Fatalf("uncommitted outcome was observed: steps=%#v runs=%#v", observer.steps, observer.runs)
	}
}

func TestWorkerDurationExcludesFinishPersistence(t *testing.T) {
	repo := newTestRepository(t)
	createSingleStepRun(t, repo, "duration-boundary")
	observer := &recordingObserver{}
	delay := 100 * time.Millisecond
	worker := NewWorker(
		delayedFinishRepository{Repository: repo, delay: delay},
		&recordingExecutor{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		WithObserver(observer),
	)

	startedAt := time.Now()
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if total := time.Since(startedAt); total < delay {
		t.Fatalf("test did not exercise delayed persistence: total=%s", total)
	}
	if len(observer.steps) != 1 {
		t.Fatalf("steps=%#v", observer.steps)
	}
	if got := observer.steps[0].duration; got >= delay/2 {
		t.Fatalf("observed execution duration includes persistence: duration=%s delay=%s", got, delay)
	}
}

func TestObserverPanicDoesNotReversePersistedSuccess(t *testing.T) {
	repo := newTestRepository(t)
	run := createSingleStepRun(t, repo, "observer-panic")
	worker := NewWorker(
		repo, &recordingExecutor{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		WithObserver(panickingObserver{}),
	)

	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	finished, err := repo.GetRun(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if finished.Status != StatusSucceeded {
		t.Fatalf("run status=%q", finished.Status)
	}
}

func createSingleStepRun(t *testing.T, repo *GormRepository, name string) Run {
	t.Helper()
	definition := Definition{
		Name: name, Environment: "test", Version: 1, Enabled: true, CreatedBy: 1,
		Steps: []Step{{Position: 1, Name: "snapshot", Kind: StepKindNodeSnapshot, NodeID: 1}},
	}
	if err := repo.CreateDefinition(context.Background(), &definition); err != nil {
		t.Fatal(err)
	}
	run, err := repo.CreateRun(context.Background(), definition, 1, "request-"+name)
	if err != nil {
		t.Fatal(err)
	}
	return run
}

type unencodableExecutor struct{}

func (unencodableExecutor) Execute(context.Context, RunStep) (any, error) {
	return func() {}, nil
}

type finishFailingRepository struct {
	Repository
}

func (finishFailingRepository) FinishStep(
	context.Context, uint, uint, StepOutcome, time.Time,
) error {
	return errors.New("database unavailable")
}

type delayedFinishRepository struct {
	Repository
	delay time.Duration
}

func (r delayedFinishRepository) FinishStep(
	ctx context.Context,
	runID uint,
	stepID uint,
	outcome StepOutcome,
	finishedAt time.Time,
) error {
	time.Sleep(r.delay)
	return r.Repository.FinishStep(ctx, runID, stepID, outcome, finishedAt)
}

type panickingObserver struct{}

func (panickingObserver) StepFinished(string, string, time.Duration) { panic("step observer") }
func (panickingObserver) RunFinished(string)                         { panic("run observer") }

package job

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

type fakeAuthorizer struct{ decisions map[string]rbac.Decision }

func (f fakeAuthorizer) Decide(_ context.Context, _ uint, permission, _ string) (rbac.Decision, error) {
	return f.decisions[permission], nil
}

type fakeNodes struct{ item node.Node }

func (f fakeNodes) Get(_ context.Context, id uint) (node.Node, error) {
	if f.item.ID != id {
		return node.Node{}, node.ErrNotFound
	}
	return f.item, nil
}

type fakeRepository struct {
	created      *Job
	claim        Job
	claimErr     error
	finishedID   uint
	finishStatus string
	finishResult json.RawMessage
	finishCode   string
	finishError  string
}

func (f *fakeRepository) Create(_ context.Context, item *Job) error {
	copyOfItem := *item
	copyOfItem.ID = 8
	*item = copyOfItem
	f.created = &copyOfItem
	return nil
}
func (f *fakeRepository) Get(context.Context, uint) (Job, error) { return Job{}, ErrNotFound }
func (f *fakeRepository) List(context.Context, Filter) ([]Job, int64, error) {
	return []Job{}, 0, nil
}
func (f *fakeRepository) ClaimNext(context.Context, time.Time) (Job, error) {
	return f.claim, f.claimErr
}
func (f *fakeRepository) Finish(_ context.Context, id uint, status string, result json.RawMessage, errorCode, errorText string, _ time.Time) error {
	f.finishedID, f.finishStatus, f.finishResult, f.finishCode, f.finishError = id, status, result, errorCode, errorText
	return nil
}

func TestSubmitCreatesQueuedJobInsideNodeScope(t *testing.T) {
	repo := &fakeRepository{}
	service := NewService(repo, fakeNodes{item: node.Node{ID: 3, Environment: "test"}}, fakeAuthorizer{
		decisions: map[string]rbac.Decision{"job:submit": {Allowed: true, Scope: []string{"test"}}},
	})
	item, err := service.Submit(context.Background(), 2, "request-1", SubmitInput{
		Kind: " NODE.SNAPSHOT ", NodeID: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if item.ID != 8 || item.Status != StatusQueued || item.Environment != "test" || item.CreatedBy != 2 {
		t.Fatalf("job=%#v", item)
	}
}

func TestSubmitRejectsNodeOutsideScope(t *testing.T) {
	service := NewService(&fakeRepository{}, fakeNodes{item: node.Node{ID: 3, Environment: "prod"}}, fakeAuthorizer{
		decisions: map[string]rbac.Decision{"job:submit": {Allowed: true, Scope: []string{"test"}}},
	})
	_, err := service.Submit(context.Background(), 2, "request-1", SubmitInput{Kind: KindNodeSnapshot, NodeID: 3})
	if !errors.Is(err, node.ErrNotFound) {
		t.Fatalf("error=%v", err)
	}
}

type fakeExecutor struct {
	result any
	err    error
}

func (f fakeExecutor) Execute(context.Context, Job) (any, error) { return f.result, f.err }

func TestWorkerRunOnePersistsSucceededResult(t *testing.T) {
	repo := &fakeRepository{claim: Job{ID: 4, Status: StatusRunning}}
	worker := NewWorker(repo, fakeExecutor{result: map[string]any{"ok": true}}, discardLogger())
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if repo.finishedID != 4 || repo.finishStatus != StatusSucceeded || repo.finishError != "" {
		t.Fatalf("status=%q result=%q error=%q", repo.finishStatus, repo.finishResult, repo.finishError)
	}
	if !reflect.DeepEqual(repo.finishResult, json.RawMessage(`{"ok":true}`)) {
		t.Fatalf("result=%q", repo.finishResult)
	}
}

func TestCanTransition(t *testing.T) {
	tests := []struct {
		name     string
		from, to string
		want     bool
	}{
		{name: "claim", from: StatusQueued, to: StatusRunning, want: true},
		{name: "success", from: StatusRunning, to: StatusSucceeded, want: true},
		{name: "failure", from: StatusRunning, to: StatusFailed, want: true},
		{name: "skip claim", from: StatusQueued, to: StatusSucceeded, want: false},
		{name: "revive", from: StatusSucceeded, to: StatusRunning, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := canTransition(tt.from, tt.to); got != tt.want {
				t.Fatalf("canTransition(%q, %q)=%v, want %v", tt.from, tt.to, got, tt.want)
			}
		})
	}
}

type executorFunc func(context.Context, Job) (any, error)

func (fn executorFunc) Execute(ctx context.Context, item Job) (any, error) {
	return fn(ctx, item)
}

func TestWorkerConvertsExecutorPanicToFailure(t *testing.T) {
	repo := &fakeRepository{claim: Job{ID: 6, Status: StatusRunning}}
	worker := NewWorker(repo, executorFunc(func(context.Context, Job) (any, error) {
		panic("broken plugin")
	}), discardLogger())
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if repo.finishStatus != StatusFailed || repo.finishCode != ErrorCodeExecutorPanic ||
		repo.finishError != "job executor failed unexpectedly" || strings.Contains(repo.finishError, "broken plugin") {
		t.Fatalf("status=%q code=%q error=%q", repo.finishStatus, repo.finishCode, repo.finishError)
	}
}

func TestWorkerExecutionTimeoutCancelsCooperativeExecutor(t *testing.T) {
	repo := &fakeRepository{claim: Job{ID: 7, Status: StatusRunning}}
	worker := NewWorker(repo, executorFunc(func(ctx context.Context, _ Job) (any, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}), discardLogger())
	worker.executeTimeout = 10 * time.Millisecond
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if repo.finishStatus != StatusFailed || repo.finishCode != ErrorCodeExecutionTimeout || repo.finishError != "job execution timed out" {
		t.Fatalf("status=%q code=%q error=%q", repo.finishStatus, repo.finishCode, repo.finishError)
	}
}

func TestWorkerCannotRestartAfterClose(t *testing.T) {
	worker := NewWorker(&fakeRepository{claimErr: ErrNoJob}, fakeExecutor{}, discardLogger())
	if err := worker.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	worker.Close()
	if err := worker.Start(context.Background()); !errors.Is(err, ErrWorkerClosed) {
		t.Fatalf("start after close error=%v", err)
	}
}

func TestWorkerRunOnePersistsExecutionFailure(t *testing.T) {
	repo := &fakeRepository{claim: Job{ID: 5, Status: StatusRunning}}
	worker := NewWorker(repo, fakeExecutor{err: errors.New("agent unavailable")}, discardLogger())
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if repo.finishStatus != StatusFailed || repo.finishCode != ErrorCodeExecutionFailed ||
		repo.finishError != "job execution failed" || strings.Contains(repo.finishError, "agent unavailable") {
		t.Fatalf("status=%q code=%q error=%q", repo.finishStatus, repo.finishCode, repo.finishError)
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

package job

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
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
	finishResult string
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
func (f *fakeRepository) Finish(_ context.Context, id uint, status, result, errorText string, _ time.Time) error {
	f.finishedID, f.finishStatus, f.finishResult, f.finishError = id, status, result, errorText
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
	if !errors.Is(err, ErrForbidden) {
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
	if !reflect.DeepEqual(repo.finishResult, `{"ok":true}`) {
		t.Fatalf("result=%q", repo.finishResult)
	}
}

func TestWorkerRunOnePersistsExecutionFailure(t *testing.T) {
	repo := &fakeRepository{claim: Job{ID: 5, Status: StatusRunning}}
	worker := NewWorker(repo, fakeExecutor{err: errors.New("agent unavailable")}, discardLogger())
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if repo.finishStatus != StatusFailed || repo.finishError != "agent unavailable" {
		t.Fatalf("status=%q error=%q", repo.finishStatus, repo.finishError)
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

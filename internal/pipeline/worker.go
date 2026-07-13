package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

type Executor interface {
	Execute(context.Context, RunStep) (any, error)
}

type SnapshotExecutor struct{ nodes NodeReader }

func NewSnapshotExecutor(nodes NodeReader) *SnapshotExecutor { return &SnapshotExecutor{nodes: nodes} }

func (e *SnapshotExecutor) Execute(ctx context.Context, step RunStep) (any, error) {
	if step.Kind != StepKindNodeSnapshot {
		return nil, fmt.Errorf("unsupported pipeline step kind %q", step.Kind)
	}
	target, err := e.nodes.Get(ctx, step.NodeID)
	if err != nil {
		return nil, fmt.Errorf("load step node: %w", err)
	}
	return map[string]any{
		"node_id": target.ID, "name": target.Name, "address": target.Address,
		"environment": target.Environment, "agent_version": target.AgentVersion,
		"capacity": target.Capacity,
	}, nil
}

type Worker struct {
	repo     Repository
	executor Executor
	log      *slog.Logger
	poll     time.Duration
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	start    sync.Once
	stop     sync.Once
}

func NewWorker(repo Repository, executor Executor, logger *slog.Logger) *Worker {
	return &Worker{repo: repo, executor: executor, log: logger, poll: 100 * time.Millisecond}
}

func (w *Worker) Start(parent context.Context) {
	w.start.Do(func() {
		ctx, cancel := context.WithCancel(parent)
		w.cancel = cancel
		w.wg.Add(1)
		go w.loop(ctx)
	})
}

func (w *Worker) Close() {
	w.stop.Do(func() {
		if w.cancel != nil {
			w.cancel()
		}
		w.wg.Wait()
	})
}

func (w *Worker) loop(ctx context.Context) {
	defer w.wg.Done()
	ticker := time.NewTicker(w.poll)
	defer ticker.Stop()
	for {
		if err := w.runOne(ctx); err != nil && !errors.Is(err, ErrNoStep) && !errors.Is(err, context.Canceled) {
			w.log.Error("pipeline worker iteration failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *Worker) runOne(ctx context.Context) error {
	run, step, err := w.repo.ClaimNextStep(ctx, time.Now().UTC())
	if err != nil {
		return err
	}
	value, executeErr := w.executor.Execute(ctx, step)
	finishedAt := time.Now().UTC()
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if executeErr != nil {
		return w.repo.FinishStep(finishCtx, run.ID, step.ID, StatusFailed, "", limitText(executeErr.Error()), finishedAt)
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return w.repo.FinishStep(finishCtx, run.ID, step.ID, StatusFailed, "", limitText(err.Error()), finishedAt)
	}
	return w.repo.FinishStep(finishCtx, run.ID, step.ID, StatusSucceeded, string(encoded), "", finishedAt)
}

func limitText(value string) string {
	if len(value) > 2000 {
		return value[:2000]
	}
	return value
}

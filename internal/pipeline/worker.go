package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/agentgrpc"
)

type Executor interface {
	Execute(context.Context, RunStep) (any, error)
}

type Observer interface {
	StepFinished(kind, result string, duration time.Duration)
	RunFinished(result string)
}

type Gate interface {
	// entered=false, err=nil 表示另一个实例持有租约，当前轮询安静跳过。
	// 协调依赖故障才返回 err，便于将正常竞争与 Redis 故障分开。
	Enter(context.Context) (release func() error, entered bool, err error)
}

type noopObserver struct{}

func (noopObserver) StepFinished(string, string, time.Duration) {}
func (noopObserver) RunFinished(string)                         {}

type noopGate struct{}

func (noopGate) Enter(context.Context) (func() error, bool, error) {
	return func() error { return nil }, true, nil
}

type SnapshotExecutor struct {
	nodes  NodeReader
	remote *agentgrpc.Client
}

func NewSnapshotExecutor(nodes NodeReader, remote *agentgrpc.Client) *SnapshotExecutor {
	return &SnapshotExecutor{nodes: nodes, remote: remote}
}

func (e *SnapshotExecutor) Execute(ctx context.Context, step RunStep) (any, error) {
	target, err := e.nodes.Get(ctx, step.NodeID)
	if err != nil {
		return nil, fmt.Errorf("load step node: %w", err)
	}
	switch step.Kind {
	case StepKindNodeSnapshot:
		return map[string]any{
			"node_id": target.ID, "name": target.Name, "address": target.Address,
			"environment": target.Environment, "agent_version": target.AgentVersion,
			"capacity": target.Capacity,
		}, nil
	case StepKindAgentSnapshot:
		if e.remote == nil {
			return nil, fmt.Errorf("remote agent client is not configured")
		}
		// Node.Address 在这个 Step Kind 下表示 Agent gRPC host:port。
		// RPC 使用 RunID/RunStepID 生成稳定 task_id，便于两端日志关联。
		return e.remote.Snapshot(ctx, target.Address, step.RunID, step.ID)
	default:
		return nil, fmt.Errorf("unsupported pipeline step kind %q", step.Kind)
	}
}

type Worker struct {
	repo     Repository
	executor Executor
	log      *slog.Logger
	observer Observer
	gate     Gate
	poll     time.Duration
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	start    sync.Once
	stop     sync.Once
}

func NewWorker(repo Repository, executor Executor, observer Observer, gate Gate, logger *slog.Logger) *Worker {
	if observer == nil {
		observer = noopObserver{}
	}
	if gate == nil {
		gate = noopGate{}
	}
	return &Worker{repo: repo, executor: executor, observer: observer, gate: gate, log: logger, poll: 100 * time.Millisecond}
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
	release, entered, err := w.gate.Enter(ctx)
	if err != nil {
		return fmt.Errorf("enter pipeline worker gate: %w", err)
	}
	if !entered {
		return ErrNoStep
	}
	defer func() {
		if err := release(); err != nil {
			w.log.Warn("release pipeline worker gate failed", "error", err)
		}
	}()
	run, step, err := w.repo.ClaimNextStep(ctx, time.Now().UTC())
	if err != nil {
		return err
	}
	started := time.Now()
	value, executeErr := w.executor.Execute(ctx, step)
	finishedAt := time.Now().UTC()
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if executeErr != nil {
		if err := w.repo.FinishStep(finishCtx, run.ID, step.ID, StatusFailed, "", limitText(executeErr.Error()), finishedAt); err != nil {
			return err
		}
		w.observer.StepFinished(step.Kind, StatusFailed, time.Since(started))
		w.observer.RunFinished(StatusFailed)
		return nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return w.repo.FinishStep(finishCtx, run.ID, step.ID, StatusFailed, "", limitText(err.Error()), finishedAt)
	}
	if err := w.repo.FinishStep(finishCtx, run.ID, step.ID, StatusSucceeded, string(encoded), "", finishedAt); err != nil {
		return err
	}
	w.observer.StepFinished(step.Kind, StatusSucceeded, time.Since(started))
	// FinishStep 只有在最后一步完成时才会把 Run 改成 succeeded。
	// 重读状态用于避免每个成功 Step 都重复增加 Run 计数。
	finishedRun, err := w.repo.GetRun(finishCtx, run.ID)
	if err != nil {
		// 指标是旁路信号，不能因重读失败就把已持久化的成功步骤改判为失败。
		w.log.Warn("read pipeline run for metrics failed", "run_id", run.ID, "error", err)
		return nil
	}
	if finishedRun.Status == StatusSucceeded {
		w.observer.RunFinished(StatusSucceeded)
	}
	return nil
}

func limitText(value string) string {
	if len(value) > 2000 {
		return value[:2000]
	}
	return value
}

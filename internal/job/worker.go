package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/node"
)

type Executor interface {
	Execute(context.Context, Job) (any, error)
}

type NodeSnapshotExecutor struct{ nodes NodeReader }

func NewNodeSnapshotExecutor(nodes NodeReader) *NodeSnapshotExecutor {
	return &NodeSnapshotExecutor{nodes: nodes}
}

func (e *NodeSnapshotExecutor) Execute(ctx context.Context, item Job) (any, error) {
	target, err := e.nodes.Get(ctx, item.NodeID)
	if err != nil {
		return nil, fmt.Errorf("load target node: %w", err)
	}
	// stage13 先执行安全、可重复的节点快照任务。第十九阶段再把执行器替换为远程 Agent。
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
		if err := w.runOne(ctx); err != nil && !errors.Is(err, ErrNoJob) && !errors.Is(err, context.Canceled) {
			w.log.Error("job worker iteration failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *Worker) runOne(ctx context.Context) error {
	item, err := w.repo.ClaimNext(ctx, time.Now().UTC())
	if err != nil {
		return err
	}
	result, executeErr := w.executor.Execute(ctx, item)
	finishedAt := time.Now().UTC()
	// Worker 已认领任务，即使应用开始关闭，也要用短独立 Context 尽力写回终态，
	// 否则任务会永久停在 running。生产还需要租约回收陈旧 running 任务。
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if executeErr != nil {
		return w.repo.Finish(finishCtx, item.ID, StatusFailed, "", limitError(executeErr), finishedAt)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return w.repo.Finish(finishCtx, item.ID, StatusFailed, "", limitError(err), finishedAt)
	}
	return w.repo.Finish(finishCtx, item.ID, StatusSucceeded, string(encoded), "", finishedAt)
}

func limitError(err error) string {
	text := err.Error()
	if len(text) > 2000 {
		return text[:2000]
	}
	return text
}

var _ NodeReader = (*node.GormRepository)(nil)

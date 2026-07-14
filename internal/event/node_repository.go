package event

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/node"
)

// NodeRepository 装饰普通节点仓库，只在 Create 时把节点与领域事件放进同一事务。
// 其他读写仍委托给 node.GormRepository，node.Service 因而不需要知道 Outbox。
type NodeRepository struct {
	db    *gorm.DB
	ids   func() (string, error)
	clock func() time.Time
}

var _ node.Repository = (*NodeRepository)(nil)

func NewNodeRepository(db *gorm.DB) *NodeRepository {
	return newNodeRepository(db, newEventID, time.Now)
}

func newNodeRepository(db *gorm.DB, ids func() (string, error), clock func() time.Time) *NodeRepository {
	return &NodeRepository{db: db, ids: ids, clock: clock}
}

func (r *NodeRepository) List(ctx context.Context, query node.ListQuery, scope node.Scope) ([]node.Node, error) {
	return node.NewGormRepository(r.db).List(ctx, query, scope)
}

func (r *NodeRepository) Get(ctx context.Context, id uint) (node.Node, error) {
	return node.NewGormRepository(r.db).Get(ctx, id)
}

func (r *NodeRepository) TouchHeartbeat(ctx context.Context, id uint, version string, capacity int, at time.Time) error {
	return node.NewGormRepository(r.db).TouchHeartbeat(ctx, id, version, capacity, at)
}

func (r *NodeRepository) Create(ctx context.Context, item *node.Node) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 两个 Repository 都从 tx 构造；误用 r.db 会把写入拆成两个独立事务。
		if err := node.NewGormRepository(tx).Create(ctx, item); err != nil {
			return err
		}
		payload, err := json.Marshal(NodeCreatedPayload{
			NodeID: item.ID, CMDBAssetID: item.CMDBAssetID,
			Name: item.Name, Environment: item.Environment,
		})
		if err != nil {
			return fmt.Errorf("encode node created event: %w", err)
		}
		eventID, err := r.ids()
		if err != nil {
			return fmt.Errorf("generate event id: %w", err)
		}
		occurredAt := r.clock().UTC()
		return NewGormRepository(tx).Append(ctx, Outbox{
			EventID: eventID, EventType: NodeCreated,
			AggregateType: "node", AggregateID: strconv.FormatUint(uint64(item.ID), 10),
			Payload: payload, OccurredAt: occurredAt, CreatedAt: occurredAt,
		})
	})
}

func newEventID() (string, error) {
	var data [16]byte
	if _, err := rand.Read(data[:]); err != nil {
		return "", fmt.Errorf("read crypto random bytes: %w", err)
	}
	return hex.EncodeToString(data[:]), nil
}

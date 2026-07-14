package event

import (
	"encoding/json"
	"time"
)

const NodeCreated = "pipeline.node.created"

// Outbox 保存已经与业务变更一同提交、但尚未发布到消息系统的领域事件。
// stage12 只负责可靠产生；PublishedAt 在 stage20 Producer 发布成功后写入。
type Outbox struct {
	ID            uint            `gorm:"primaryKey" json:"id"`
	EventID       string          `gorm:"size:64;not null;uniqueIndex" json:"event_id"`
	EventType     string          `gorm:"size:128;not null;index" json:"event_type"`
	AggregateType string          `gorm:"size:64;not null;index:idx_event_aggregate" json:"aggregate_type"`
	AggregateID   string          `gorm:"size:128;not null;index:idx_event_aggregate" json:"aggregate_id"`
	Payload       json.RawMessage `gorm:"type:json;not null" json:"payload"`
	OccurredAt    time.Time       `gorm:"not null;index" json:"occurred_at"`
	PublishedAt   *time.Time      `gorm:"index" json:"published_at,omitempty"`
	CreatedAt     time.Time       `gorm:"not null" json:"created_at"`
}

func (Outbox) TableName() string { return "event_outbox" }

type NodeCreatedPayload struct {
	NodeID      uint   `json:"node_id"`
	CMDBAssetID uint   `json:"cmdb_asset_id"`
	Name        string `json:"name"`
	Environment string `json:"environment"`
}

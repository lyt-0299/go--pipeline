package event

import (
	"encoding/json"
	"time"
)

const (
	NodeCreated = "pipeline.node.created"
	RunFinished = "pipeline.run.finished.v1"

	StatusPending    = "pending"
	StatusPublishing = "publishing"
	StatusPublished  = "published"
)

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
	Status        string          `gorm:"size:16;not null;default:pending;index" json:"status"`
	Attempts      int             `gorm:"not null;default:0" json:"attempts"`
	NextAttemptAt time.Time       `gorm:"index" json:"next_attempt_at"`
	LockToken     string          `gorm:"size:32;not null;default:''" json:"-"`
	LockedUntil   *time.Time      `gorm:"index" json:"-"`
	LastError     string          `gorm:"size:2000;not null;default:''" json:"last_error,omitempty"`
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

// Envelope is the Kafka wire contract. It deliberately omits every GORM-only
// delivery field so consumers can define an independent persistence model.
type Envelope struct {
	EventID       string          `json:"event_id"`
	EventType     string          `json:"event_type"`
	SchemaVersion int             `json:"schema_version"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Payload       json.RawMessage `json:"payload"`
}

package job

import (
	"encoding/json"
	"time"
)

const (
	StatusQueued    = "queued"
	StatusRunning   = "running"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"

	KindNodeSnapshot = "node.snapshot"
)

// Job 是用户提交意图的持久化状态机。HTTP 请求只负责创建 queued 记录，
// 后台 Worker 再把它推进到 running 和终态，客户端不必保持长连接等待。
type Job struct {
	ID          uint            `gorm:"primaryKey" json:"id"`
	Kind        string          `gorm:"size:64;not null;index" json:"kind"`
	NodeID      uint            `gorm:"not null;index" json:"node_id"`
	Environment string          `gorm:"size:64;not null;index" json:"environment"`
	Status      string          `gorm:"size:16;not null;index" json:"status"`
	Attempt     int             `gorm:"not null;default:0" json:"attempt"`
	CreatedBy   uint            `gorm:"not null;index" json:"created_by"`
	RequestID   string          `gorm:"size:64;not null;index" json:"request_id"`
	Result      json.RawMessage `gorm:"type:text" json:"result,omitempty"`
	ErrorCode   string          `gorm:"size:64;not null;default:''" json:"error_code,omitempty"`
	// Error 只保存适合返回给调用方的稳定文案；完整执行错误写结构化日志。
	Error      string     `gorm:"type:text;not null;default:''" json:"error,omitempty"`
	CreatedAt  time.Time  `gorm:"index" json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

var validStatuses = map[string]struct{}{
	StatusQueued: {}, StatusRunning: {}, StatusSucceeded: {}, StatusFailed: {},
}

func canTransition(from, to string) bool {
	switch from {
	case StatusQueued:
		return to == StatusRunning
	case StatusRunning:
		return to == StatusSucceeded || to == StatusFailed
	default:
		return false
	}
}

type Filter struct {
	Statuses     []string
	Environments []string
	Page         int
	Size         int
}

type Page struct {
	Items    []Job `json:"items"`
	Total    int64 `json:"total"`
	Page     int   `json:"page"`
	PageSize int   `json:"page_size"`
}

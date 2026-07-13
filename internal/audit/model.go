package audit

import "time"

const (
	ResultSuccess = "success"
	ResultFailed  = "failed"
)

// Event 是“谁在什么时候对什么资源做了什么，结果怎样”的不可变事实。
// 它不保存请求体和响应体，避免 Token、密码、脚本变量等敏感数据进入审计库。
type Event struct {
	ID           uint      `gorm:"primaryKey" json:"id"`
	RequestID    string    `gorm:"size:128;not null;index" json:"request_id"`
	ActorID      uint      `gorm:"not null;index" json:"actor_id"`
	Action       string    `gorm:"size:64;not null;index" json:"action"`
	ResourceType string    `gorm:"size:64;not null;index" json:"resource_type"`
	ResourceID   string    `gorm:"size:128;not null;default:'';index" json:"resource_id"`
	Method       string    `gorm:"size:16;not null" json:"method"`
	Path         string    `gorm:"size:255;not null" json:"path"`
	Result       string    `gorm:"size:16;not null;index" json:"result"`
	StatusCode   int       `gorm:"not null" json:"status_code"`
	DurationMS   int64     `gorm:"not null" json:"duration_ms"`
	ClientIP     string    `gorm:"size:64;not null;default:''" json:"client_ip"`
	UserAgent    string    `gorm:"size:255;not null;default:''" json:"user_agent"`
	CreatedAt    time.Time `gorm:"index" json:"created_at"`
}

type Filter struct {
	ActorID uint
	Action  string
	Result  string
	Page    int
	Size    int
}

type Page struct {
	Items    []Event `json:"items"`
	Total    int64   `json:"total"`
	Page     int     `json:"page"`
	PageSize int     `json:"page_size"`
}

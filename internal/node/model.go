package node

import "time"

const (
	DesiredActive   = "active"
	DesiredDraining = "draining"
	DesiredDisabled = "disabled"
)

// Node 表示一台可以承接流水线任务的执行节点。
// DesiredState 是控制端“希望它怎样”，LastSeenAt 是 Agent “实际上最后何时在线”。
// 两者分开后，节点失联不会把管理员设置的 draining/disabled 意图覆盖掉。
type Node struct {
	ID uint `gorm:"primaryKey" json:"id"`
	// CMDBAssetID 是 Vblog CMDB Host 的稳定主键。跨服务只保存标识，不导入或共享 Vblog 的 GORM Model。
	CMDBAssetID  uint              `gorm:"not null;index" json:"cmdb_asset_id"`
	Name         string            `gorm:"size:64;not null;uniqueIndex" json:"name"`
	Address      string            `gorm:"size:255;not null" json:"address"`
	Environment  string            `gorm:"size:64;not null;index" json:"environment"`
	DesiredState string            `gorm:"size:16;not null;default:'active';index" json:"desired_state"`
	Labels       map[string]string `gorm:"serializer:json" json:"labels"`
	AgentVersion string            `gorm:"size:64;not null;default:''" json:"agent_version"`
	Capacity     int               `gorm:"not null;default:1" json:"capacity"`
	LastSeenAt   *time.Time        `json:"last_seen_at,omitempty"`
	CreatedAt    time.Time         `json:"created_at"`
	UpdatedAt    time.Time         `json:"updated_at"`
}

// View 是对外响应，不直接把数据库模型当成 API 合同。
// ObservedStatus 由当前时间和心跳计算，同一条数据库记录稍后可能自然变为 offline。
type View struct {
	Node
	ObservedStatus string `json:"observed_status"`
}

type Scope struct {
	Environments []string
}

type ListQuery struct {
	Environment string
	Keyword     string
}

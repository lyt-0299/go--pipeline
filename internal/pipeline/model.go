package pipeline

import "time"

const (
	StatusQueued    = "queued"
	StatusRunning   = "running"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusCanceled  = "canceled"

	// stage15 只允许可控、可重复的节点快照步骤。不接受任意 shell，
	// 避免课堂演示在没有命令白名单、隔离和秘钥脱敏时就变成远程命令执行器。
	StepKindNodeSnapshot  = "node.snapshot"
	StepKindAgentSnapshot = "agent.snapshot"
)

// Definition 保存“应该怎样执行”。Run 则是某一次执行的历史事实。
// 两者必须分开：修改定义不能偷偷改写已经发生的运行记录。
type Definition struct {
	ID          uint      `gorm:"primaryKey" json:"id"`
	Name        string    `gorm:"size:128;not null;uniqueIndex" json:"name"`
	Environment string    `gorm:"size:64;not null;index" json:"environment"`
	Version     int       `gorm:"not null;default:1" json:"version"`
	Enabled     bool      `gorm:"not null;default:true" json:"enabled"`
	CreatedBy   uint      `gorm:"not null;index" json:"created_by"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
	Steps       []Step    `gorm:"foreignKey:DefinitionID" json:"steps"`
}

type Step struct {
	ID           uint      `gorm:"primaryKey" json:"id"`
	DefinitionID uint      `gorm:"not null;uniqueIndex:idx_definition_position" json:"definition_id"`
	Position     int       `gorm:"not null;uniqueIndex:idx_definition_position" json:"position"`
	Name         string    `gorm:"size:128;not null" json:"name"`
	Kind         string    `gorm:"size:64;not null" json:"kind"`
	NodeID       uint      `gorm:"not null;index" json:"node_id"`
	CreatedAt    time.Time `json:"created_at"`
}

// Run 在创建时记住 DefinitionVersion，并复制当时的步骤快照。
// 因此后面即使流水线升级到 v2，v1 的运行记录仍然能准确解释。
type Run struct {
	ID                uint       `gorm:"primaryKey" json:"id"`
	DefinitionID      uint       `gorm:"not null;index" json:"definition_id"`
	DefinitionVersion int        `gorm:"not null" json:"definition_version"`
	Environment       string     `gorm:"size:64;not null;index" json:"environment"`
	Status            string     `gorm:"size:16;not null;index" json:"status"`
	CurrentStep       int        `gorm:"not null;default:0" json:"current_step"`
	TotalSteps        int        `gorm:"not null" json:"total_steps"`
	CreatedBy         uint       `gorm:"not null;index" json:"created_by"`
	RequestID         string     `gorm:"size:128;not null;index" json:"request_id"`
	Error             string     `gorm:"type:text;not null;default:''" json:"error,omitempty"`
	CreatedAt         time.Time  `gorm:"index" json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
	StartedAt         *time.Time `json:"started_at,omitempty"`
	FinishedAt        *time.Time `json:"finished_at,omitempty"`
	Steps             []RunStep  `gorm:"foreignKey:RunID" json:"steps"`
}

// RunStep 不只保存 StepID，还复制名称、类型和参数。
// 这是执行快照；否则 Definition 被改名或删步骤后，旧 Run 会无法审计。
type RunStep struct {
	ID         uint       `gorm:"primaryKey" json:"id"`
	RunID      uint       `gorm:"not null;uniqueIndex:idx_run_position" json:"run_id"`
	SourceStep uint       `gorm:"not null" json:"source_step_id"`
	Position   int        `gorm:"not null;uniqueIndex:idx_run_position" json:"position"`
	Name       string     `gorm:"size:128;not null" json:"name"`
	Kind       string     `gorm:"size:64;not null" json:"kind"`
	NodeID     uint       `gorm:"not null;index" json:"node_id"`
	Status     string     `gorm:"size:16;not null;index" json:"status"`
	Result     string     `gorm:"type:text;not null;default:''" json:"result,omitempty"`
	Error      string     `gorm:"type:text;not null;default:''" json:"error,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

type DefinitionFilter struct {
	Environments []string
	Page         int
	Size         int
}

type DefinitionPage struct {
	Items    []Definition `json:"items"`
	Total    int64        `json:"total"`
	Page     int          `json:"page"`
	PageSize int          `json:"page_size"`
}

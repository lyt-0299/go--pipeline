package pipeline

import "time"

const (
	StatusQueued    = "queued"
	StatusRunning   = "running"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	// stage15 用 canceled 表示前序步骤失败后没有执行的步骤；尚未提供用户主动取消入口。
	StatusCanceled = "canceled"

	StepKindNodeSnapshot    = "node.snapshot"
	StepKindDeploymentImage = "kube.deployment.image"
	StepKindAgentSnapshot   = "agent.snapshot"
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
	ID           uint   `gorm:"primaryKey" json:"id"`
	DefinitionID uint   `gorm:"not null;uniqueIndex:idx_definition_position" json:"definition_id"`
	Position     int    `gorm:"not null;uniqueIndex:idx_definition_position" json:"position"`
	Name         string `gorm:"size:128;not null" json:"name"`
	Kind         string `gorm:"size:64;not null" json:"kind"`
	NodeID       uint   `gorm:"not null;default:0;index" json:"node_id,omitempty"`
	// Parameters 是已经校验的执行快照，不直接通过 API 回显，避免以后泄露敏感引用。
	Parameters string    `gorm:"type:text;not null;default:''" json:"-"`
	CreatedAt  time.Time `json:"created_at"`
}

// Run 在创建时记住 DefinitionVersion，并复制当时的步骤快照。
type Run struct {
	ID                uint `gorm:"primaryKey" json:"id"`
	DefinitionID      uint `gorm:"not null;index" json:"definition_id"`
	DefinitionVersion int  `gorm:"not null" json:"definition_version"`
	// 普通手工 Run 没有 ExternalKey；管理面发起的发布 Run 使用非空唯一键完成幂等。
	ExternalKey *string    `gorm:"size:128;uniqueIndex" json:"external_key,omitempty"`
	Environment string     `gorm:"size:64;not null;index" json:"environment"`
	Status      string     `gorm:"size:16;not null;index" json:"status"`
	CurrentStep int        `gorm:"not null;default:0" json:"current_step"`
	TotalSteps  int        `gorm:"not null" json:"total_steps"`
	CreatedBy   uint       `gorm:"not null;index" json:"created_by"`
	RequestID   string     `gorm:"size:128;not null;index" json:"request_id"`
	ErrorCode   string     `gorm:"size:64;not null;default:''" json:"error_code,omitempty"`
	Error       string     `gorm:"type:text;not null;default:''" json:"error,omitempty"`
	CreatedAt   time.Time  `gorm:"index" json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
	FinishedAt  *time.Time `json:"finished_at,omitempty"`
	Steps       []RunStep  `gorm:"foreignKey:RunID" json:"steps"`
}

// RunStep 复制名称、类型、位置和参数。Definition 后续变化不会污染历史 Run。
type RunStep struct {
	ID         uint       `gorm:"primaryKey" json:"id"`
	RunID      uint       `gorm:"not null;uniqueIndex:idx_run_position" json:"run_id"`
	SourceStep uint       `gorm:"not null" json:"source_step_id"`
	Position   int        `gorm:"not null;uniqueIndex:idx_run_position" json:"position"`
	Name       string     `gorm:"size:128;not null" json:"name"`
	Kind       string     `gorm:"size:64;not null" json:"kind"`
	NodeID     uint       `gorm:"not null;default:0;index" json:"node_id,omitempty"`
	Parameters string     `gorm:"type:text;not null;default:''" json:"-"`
	Status     string     `gorm:"size:16;not null;index" json:"status"`
	Result     string     `gorm:"type:text;not null;default:''" json:"result,omitempty"`
	ErrorCode  string     `gorm:"size:64;not null;default:''" json:"error_code,omitempty"`
	Error      string     `gorm:"type:text;not null;default:''" json:"error,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

type DeploymentStepParameters struct {
	Namespace  string `json:"namespace"`
	Deployment string `json:"deployment"`
	Container  string `json:"container"`
	Image      string `json:"image"`
}

type ReleaseRunSnapshot struct {
	ExternalKey    string
	DefinitionName string
	Environment    string
	CreatedBy      uint
	RequestID      string
	Step           Step
}

type StepOutcome struct {
	Status    string
	Result    string
	ErrorCode string
	Error     string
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

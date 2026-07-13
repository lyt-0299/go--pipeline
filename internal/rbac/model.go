package rbac

import "time"

type Role struct {
	ID          uint         `gorm:"primaryKey" json:"id"`
	Code        string       `gorm:"size:64;not null;uniqueIndex" json:"code"`
	Name        string       `gorm:"size:64;not null" json:"name"`
	Description string       `gorm:"size:255;not null;default:''" json:"description"`
	Permissions []Permission `gorm:"many2many:role_permissions" json:"permissions,omitempty"`
	CreatedAt   time.Time    `json:"created_at"`
	UpdatedAt   time.Time    `json:"updated_at"`
}

type Permission struct {
	ID          uint      `gorm:"primaryKey" json:"id"`
	Code        string    `gorm:"size:128;not null;uniqueIndex" json:"code"`
	Name        string    `gorm:"size:128;not null" json:"name"`
	Description string    `gorm:"size:255;not null;default:''" json:"description"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type UserRole struct {
	UserID    uint      `gorm:"primaryKey" json:"user_id"`
	RoleID    uint      `gorm:"primaryKey" json:"role_id"`
	CreatedAt time.Time `json:"created_at"`
}

type RolePermission struct {
	RoleID       uint      `gorm:"primaryKey" json:"role_id"`
	PermissionID uint      `gorm:"primaryKey" json:"permission_id"`
	CreatedAt    time.Time `json:"created_at"`
}

// UserRole 和 RolePermission 都使用复合主键。复合主键既阻止重复绑定，
// 也让一行数据准确表达“某用户拥有某角色”“某角色拥有某权限”这类关系事实。

// RoleScope 将动作权限和数据边界分开，例如 environment=test。
// 只有显式的 "*" 才表示全部范围，空集合始终表示没有范围。
type RoleScope struct {
	RoleID    uint      `gorm:"primaryKey" json:"role_id"`
	Resource  string    `gorm:"size:64;primaryKey" json:"resource"`
	Value     string    `gorm:"size:128;primaryKey" json:"value"`
	CreatedAt time.Time `json:"created_at"`
}

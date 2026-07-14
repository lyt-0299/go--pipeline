package rbac

import (
	"context"
	"errors"
	"fmt"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrRoleNotFound = errors.New("role not found")

type Repository interface {
	// Repository 只暴露 RBAC 用到的数据能力。Service 面向这个小接口编程，
	// 单元测试可以换成 fake，未来也可以换成远程权限客户端而不改业务规则。
	PermissionCodes(context.Context, uint) ([]string, error)
	ScopeValues(context.Context, uint, string) ([]string, error)
	ReplaceRoleScopes(context.Context, uint, string, []string) error
	Seed(context.Context) error
}

type GormRepository struct{ db *gorm.DB }

func NewGormRepository(db *gorm.DB) *GormRepository { return &GormRepository{db: db} }

func (r *GormRepository) PermissionCodes(ctx context.Context, userID uint) ([]string, error) {
	var codes []string
	// 查询从“用户拥有哪些角色”出发，经过角色权限关系，最后取稳定的权限码。
	// 一个用户的多个角色可能授予同一权限，因此必须 Distinct。
	err := r.db.WithContext(ctx).
		Table("permissions AS p").
		Distinct("p.code").
		Joins("JOIN role_permissions rp ON rp.permission_id = p.id").
		Joins("JOIN user_roles ur ON ur.role_id = rp.role_id").
		Where("ur.user_id = ?", userID).
		Order("p.code ASC").
		Pluck("p.code", &codes).Error
	return codes, err
}

func (r *GormRepository) ScopeValues(ctx context.Context, userID uint, resource string) ([]string, error) {
	var values []string
	// Scope 与 Permission 分开查询是有意设计：动作允许并不自动代表可以查看所有环境。
	// Order 不影响授权含义，但能让 API 输出和自动化测试保持稳定。
	err := r.db.WithContext(ctx).
		Table("role_scopes AS rs").
		Distinct("rs.value").
		Joins("JOIN user_roles ur ON ur.role_id = rs.role_id").
		Where("ur.user_id = ? AND rs.resource = ?", userID, resource).
		Order("rs.value ASC").
		Pluck("rs.value", &values).Error
	return values, err
}

func (r *GormRepository) ReplaceRoleScopes(
	ctx context.Context,
	roleID uint,
	resource string,
	values []string,
) error {
	// “替换”不是先在外面 Delete 再逐条 Create。两步放进同一事务后，任意一条
	// 新范围插入失败都会恢复旧数据，避免角色暂时或永久丢失授权范围。
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var count int64
		if err := tx.Model(&Role{}).Where("id = ?", roleID).Count(&count).Error; err != nil {
			return err
		}
		if count == 0 {
			return ErrRoleNotFound
		}
		if err := tx.Where("role_id = ? AND resource = ?", roleID, resource).
			Delete(&RoleScope{}).Error; err != nil {
			return err
		}
		for _, value := range values {
			if err := tx.Create(&RoleScope{RoleID: roleID, Resource: resource, Value: value}).Error; err != nil {
				return fmt.Errorf("create role scope %s=%s: %w", resource, value, err)
			}
		}
		return nil
	})
}

func (r *GormRepository) Seed(ctx context.Context) error {
	// Seed 允许每次启动重复执行。OnConflict DoNothing 保证已有记录不会重复，
	// 这叫幂等：执行一次和执行多次得到相同的最终授权关系。
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// stage14 用与 Vblog 相同的细粒度权限码替换旧 kube:read。先删关系再删权限，
		// 避免升级已有课堂数据库后旧授权仍悄悄生效。
		var deprecated []Permission
		if err := tx.Where("code IN ?", []string{"kube:read"}).Find(&deprecated).Error; err != nil {
			return err
		}
		if len(deprecated) > 0 {
			ids := make([]uint, 0, len(deprecated))
			for _, permission := range deprecated {
				ids = append(ids, permission.ID)
			}
			if err := tx.Where("permission_id IN ?", ids).Delete(&RolePermission{}).Error; err != nil {
				return err
			}
			if err := tx.Where("id IN ?", ids).Delete(&Permission{}).Error; err != nil {
				return err
			}
		}

		permissions := []Permission{
			{Code: "pipeline:read", Name: "查看流水线"},
			{Code: "pipeline:run", Name: "执行流水线"},
			{Code: "pipeline:write", Name: "维护流水线定义"},
			{Code: "node:read", Name: "查看执行节点"},
			{Code: "node:write", Name: "维护执行节点"},
			{Code: "job:read", Name: "查看异步任务"},
			{Code: "job:submit", Name: "提交异步任务"},
			{Code: "k8s:deployment:list", Name: "查看 Kubernetes Deployment"},
			{Code: "k8s:deployment:patch", Name: "更新 Kubernetes Deployment 镜像"},
			{Code: "rbac:grant", Name: "配置角色权限"},
		}
		for i := range permissions {
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&permissions[i]).Error; err != nil {
				return err
			}
		}

		roles := []Role{
			{Code: "admin", Name: "平台管理员", Description: "拥有全部课堂权限"},
			{Code: "viewer", Name: "测试环境观察员", Description: "只能查看测试环境"},
		}
		for i := range roles {
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&roles[i]).Error; err != nil {
				return err
			}
			if err := tx.Where("code = ?", roles[i].Code).First(&roles[i]).Error; err != nil {
				return err
			}
		}
		if err := tx.Find(&permissions).Error; err != nil {
			return err
		}

		// admin 拥有本阶段全部动作权限；viewer 只获得读权限。
		for _, permission := range permissions {
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&RolePermission{
				RoleID: roles[0].ID, PermissionID: permission.ID,
			}).Error; err != nil {
				return err
			}
		}
		var viewerPermissions []Permission
		if err := tx.Where("code IN ?", []string{
			"pipeline:read", "node:read", "job:read", "job:submit", "k8s:deployment:list",
		}).Find(&viewerPermissions).Error; err != nil {
			return err
		}
		for _, permission := range viewerPermissions {
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&RolePermission{
				RoleID: roles[1].ID, PermissionID: permission.ID,
			}).Error; err != nil {
				return err
			}
		}

		// 用户 1、2 是课堂用的身份编号。这里只建立授权关系，不把它误装成完整用户中心。
		seeds := []any{
			&UserRole{UserID: 1, RoleID: roles[0].ID},
			&UserRole{UserID: 2, RoleID: roles[1].ID},
			&RoleScope{RoleID: roles[0].ID, Resource: "environment", Value: "*"},
			&RoleScope{RoleID: roles[1].ID, Resource: "environment", Value: "test"},
		}
		for _, seed := range seeds {
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(seed).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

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
	PermissionCodes(context.Context, uint) ([]string, error)
	ScopeValues(context.Context, uint, string) ([]string, error)
	ReplaceRoleScopes(context.Context, uint, string, []string) error
	Seed(context.Context) error
}

type GormRepository struct{ db *gorm.DB }

func NewGormRepository(db *gorm.DB) *GormRepository { return &GormRepository{db: db} }

func (r *GormRepository) PermissionCodes(ctx context.Context, userID uint) ([]string, error) {
	var codes []string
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
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		permissions := []Permission{
			{Code: "pipeline:read", Name: "查看流水线"},
			{Code: "pipeline:run", Name: "执行流水线"},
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

		for _, permission := range permissions {
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&RolePermission{
				RoleID: roles[0].ID, PermissionID: permission.ID,
			}).Error; err != nil {
				return err
			}
		}
		var readPermission Permission
		if err := tx.Where("code = ?", "pipeline:read").First(&readPermission).Error; err != nil {
			return err
		}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&RolePermission{
			RoleID: roles[1].ID, PermissionID: readPermission.ID,
		}).Error; err != nil {
			return err
		}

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

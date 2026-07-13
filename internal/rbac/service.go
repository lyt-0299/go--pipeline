package rbac

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

var (
	ErrInvalidArgument = errors.New("invalid argument")
	ErrDependency      = errors.New("authorization dependency failed")
	resourcePattern    = regexp.MustCompile(`^[a-z][a-z0-9_.-]{1,63}$`)
)

type Decision struct {
	Allowed    bool     `json:"allowed"`
	Permission string   `json:"permission"`
	Resource   string   `json:"resource,omitempty"`
	Scope      []string `json:"scope"`
}

type ReplaceRoleScopesInput struct {
	Resource string   `json:"resource" binding:"required,max=64"`
	Values   []string `json:"values" binding:"required,max=100"`
}

type Service struct{ repo Repository }

func NewService(repo Repository) *Service { return &Service{repo: repo} }

func (s *Service) PermissionCodes(ctx context.Context, userID uint) ([]string, error) {
	if userID == 0 {
		return nil, fmt.Errorf("%w: user id is required", ErrInvalidArgument)
	}
	// Repository 错误在这里翻译成稳定的领域错误。HTTP 层不需要识别 SQLite/GORM
	// 的具体错误文本，也不会把数据库内部信息暴露给客户端。
	codes, err := s.repo.PermissionCodes(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("%w: load permission codes", ErrDependency)
	}
	if codes == nil {
		codes = []string{}
	}
	return codes, nil
}

func (s *Service) HasPermission(ctx context.Context, userID uint, required string) (bool, error) {
	codes, err := s.PermissionCodes(ctx, userID)
	if err != nil {
		return false, err
	}
	for _, code := range codes {
		if code == required {
			return true, nil
		}
	}
	return false, nil
}

func (s *Service) Decide(ctx context.Context, userID uint, permission, resource string) (Decision, error) {
	// 输入先清洗再校验，避免 "Environment" 和 "environment" 被当成两类资源。
	permission = strings.TrimSpace(permission)
	resource = strings.ToLower(strings.TrimSpace(resource))
	if permission == "" {
		return Decision{}, fmt.Errorf("%w: permission is required", ErrInvalidArgument)
	}
	if resource != "" && !resourcePattern.MatchString(resource) {
		return Decision{}, fmt.Errorf("%w: invalid resource", ErrInvalidArgument)
	}

	allowed, err := s.HasPermission(ctx, userID, permission)
	if err != nil {
		return Decision{}, err
	}
	decision := Decision{
		Allowed: allowed, Permission: permission, Resource: resource, Scope: []string{},
	}
	// 动作已拒绝时不再查范围：既少一次数据库访问，也避免把范围信息泄露给无权用户。
	// 调用者只查询动作权限时可以省略 resource，此时 Scope 保持稳定的空数组。
	if !allowed || resource == "" {
		return decision, nil
	}
	values, err := s.repo.ScopeValues(ctx, userID, resource)
	if err != nil {
		// 数据库故障不能伪装成“空范围”。前者需要告警和重试，后者是正常授权结果。
		return Decision{}, fmt.Errorf("%w: load scope values", ErrDependency)
	}
	decision.Scope = normalizeValues(values)
	return decision, nil
}

func (s *Service) ReplaceRoleScopes(
	ctx context.Context,
	roleID uint,
	input ReplaceRoleScopesInput,
) error {
	if roleID == 0 {
		return fmt.Errorf("%w: role id is required", ErrInvalidArgument)
	}
	resource := strings.ToLower(strings.TrimSpace(input.Resource))
	if !resourcePattern.MatchString(resource) {
		return fmt.Errorf("%w: invalid resource", ErrInvalidArgument)
	}
	// 在 Service 层规范化以后，所有 Repository 实现都会收到相同格式的数据。
	values := normalizeValues(input.Values)
	if len(values) == 0 {
		return fmt.Errorf("%w: at least one scope value is required", ErrInvalidArgument)
	}
	if err := s.repo.ReplaceRoleScopes(ctx, roleID, resource, values); err != nil {
		return fmt.Errorf("replace role scopes: %w", err)
	}
	return nil
}

func normalizeValues(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	items := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.ToLower(strings.TrimSpace(value))
		if value == "" || len(value) > 128 {
			continue
		}
		if value == "*" {
			// 通配符覆盖所有具体值，返回单一元素能让下游查询只判断一种全量形式。
			return []string{"*"}
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		items = append(items, value)
	}
	sort.Strings(items)
	return items
}

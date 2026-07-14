package job

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

var (
	ErrInvalidArgument = errors.New("invalid job argument")
	ErrForbidden       = errors.New("job access forbidden")
)

const maxListPage = 1_000_000

type Authorizer interface {
	Decide(context.Context, uint, string, string) (rbac.Decision, error)
}

type NodeReader interface {
	Get(context.Context, uint) (node.Node, error)
}

type SubmitInput struct {
	Kind   string `json:"kind" binding:"required,max=64"`
	NodeID uint   `json:"node_id" binding:"required"`
}

type Service struct {
	repo       Repository
	nodes      NodeReader
	authorizer Authorizer
}

func NewService(repo Repository, nodes NodeReader, authorizer Authorizer) *Service {
	return &Service{repo: repo, nodes: nodes, authorizer: authorizer}
}

func (s *Service) Submit(ctx context.Context, userID uint, requestID string, input SubmitInput) (Job, error) {
	input.Kind = strings.ToLower(strings.TrimSpace(input.Kind))
	if input.Kind != KindNodeSnapshot || input.NodeID == 0 {
		return Job{}, fmt.Errorf("%w: supported kind is %s and node_id is required", ErrInvalidArgument, KindNodeSnapshot)
	}
	target, err := s.nodes.Get(ctx, input.NodeID)
	if err != nil {
		return Job{}, err
	}
	decision, err := s.authorizer.Decide(ctx, userID, "job:submit", "environment")
	if err != nil {
		return Job{}, err
	}
	if !decision.Allowed || !scopeAllows(decision.Scope, target.Environment) {
		// 范围外目标与不存在使用同一外部语义，避免按节点 ID 枚举资源。
		return Job{}, node.ErrNotFound
	}
	requestID = strings.TrimSpace(requestID)
	if requestID == "" || len(requestID) > 64 {
		return Job{}, fmt.Errorf("%w: request id must contain 1-64 bytes", ErrInvalidArgument)
	}
	item := Job{
		Kind: input.Kind, NodeID: target.ID, Environment: target.Environment,
		Status: StatusQueued, CreatedBy: userID, RequestID: requestID,
	}
	if err := s.repo.Create(ctx, &item); err != nil {
		return Job{}, err
	}
	return item, nil
}

func (s *Service) Get(ctx context.Context, userID, id uint) (Job, error) {
	item, err := s.repo.Get(ctx, id)
	if err != nil {
		return Job{}, err
	}
	decision, err := s.authorizer.Decide(ctx, userID, "job:read", "environment")
	if err != nil {
		return Job{}, err
	}
	if !decision.Allowed || !scopeAllows(decision.Scope, item.Environment) {
		// 与 CMDB 一样，范围外资源表现为不存在，减少 ID 枚举。
		return Job{}, ErrNotFound
	}
	return item, nil
}

func (s *Service) List(ctx context.Context, userID uint, status string, page, size int) (Page, error) {
	decision, err := s.authorizer.Decide(ctx, userID, "job:read", "environment")
	if err != nil {
		return Page{}, err
	}
	if !decision.Allowed {
		return Page{}, ErrForbidden
	}
	filter := Filter{Environments: decision.Scope, Page: page, Size: size}
	status = strings.ToLower(strings.TrimSpace(status))
	if status != "" {
		if !validStatus(status) {
			return Page{}, fmt.Errorf("%w: invalid status", ErrInvalidArgument)
		}
		filter.Statuses = []string{status}
	}
	if filter.Page < 1 {
		filter.Page = 1
	}
	if filter.Page > maxListPage {
		return Page{}, fmt.Errorf("%w: page is too large", ErrInvalidArgument)
	}
	if filter.Size < 1 {
		filter.Size = 20
	}
	if filter.Size > 100 {
		filter.Size = 100
	}
	items, total, err := s.repo.List(ctx, filter)
	if err != nil {
		return Page{}, err
	}
	return Page{Items: items, Total: total, Page: filter.Page, PageSize: filter.Size}, nil
}

func validStatus(status string) bool {
	_, ok := validStatuses[status]
	return ok
}

func scopeAllows(scope []string, environment string) bool {
	for _, value := range scope {
		if value == "*" || value == environment {
			return true
		}
	}
	return false
}

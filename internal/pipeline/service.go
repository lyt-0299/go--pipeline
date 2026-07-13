package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

var (
	ErrInvalidArgument = errors.New("invalid pipeline argument")
	ErrForbidden       = errors.New("pipeline access forbidden")
	ErrConflict        = errors.New("pipeline already exists")
)

type Authorizer interface {
	Decide(context.Context, uint, string, string) (rbac.Decision, error)
}

type NodeReader interface {
	Get(context.Context, uint) (node.Node, error)
}

type StepInput struct {
	Name   string `json:"name" binding:"required,max=128"`
	Kind   string `json:"kind" binding:"required,max=64"`
	NodeID uint   `json:"node_id" binding:"required"`
}

type CreateDefinitionInput struct {
	Name        string      `json:"name" binding:"required,max=128"`
	Environment string      `json:"environment" binding:"required,max=64"`
	Steps       []StepInput `json:"steps" binding:"required,min=1,max=20"`
}

type Service struct {
	repo       Repository
	nodes      NodeReader
	authorizer Authorizer
}

func NewService(repo Repository, nodes NodeReader, authorizer Authorizer) *Service {
	return &Service{repo: repo, nodes: nodes, authorizer: authorizer}
}

func (s *Service) CreateDefinition(ctx context.Context, userID uint, input CreateDefinitionInput) (Definition, error) {
	input.Name = strings.TrimSpace(input.Name)
	input.Environment = strings.ToLower(strings.TrimSpace(input.Environment))
	if input.Name == "" || input.Environment == "" || len(input.Steps) == 0 || len(input.Steps) > 20 {
		return Definition{}, fmt.Errorf("%w: name, environment and 1-20 steps are required", ErrInvalidArgument)
	}
	decision, err := s.authorizer.Decide(ctx, userID, "pipeline:write", "environment")
	if err != nil {
		return Definition{}, err
	}
	if !decision.Allowed || !scopeAllows(decision.Scope, input.Environment) {
		return Definition{}, ErrForbidden
	}
	item := Definition{Name: input.Name, Environment: input.Environment, Version: 1, Enabled: true, CreatedBy: userID}
	seenNames := make(map[string]struct{}, len(input.Steps))
	for index, raw := range input.Steps {
		name := strings.TrimSpace(raw.Name)
		kind := strings.ToLower(strings.TrimSpace(raw.Kind))
		if name == "" || !supportedStepKind(kind) || raw.NodeID == 0 {
			return Definition{}, fmt.Errorf("%w: step %d requires name, supported kind and node_id", ErrInvalidArgument, index+1)
		}
		if _, exists := seenNames[name]; exists {
			return Definition{}, fmt.Errorf("%w: duplicate step name %q", ErrInvalidArgument, name)
		}
		seenNames[name] = struct{}{}
		target, err := s.nodes.Get(ctx, raw.NodeID)
		if errors.Is(err, node.ErrNotFound) {
			return Definition{}, fmt.Errorf("%w: step %d node does not exist", ErrInvalidArgument, index+1)
		}
		if err != nil {
			return Definition{}, err
		}
		if target.Environment != input.Environment {
			return Definition{}, fmt.Errorf("%w: step %d node belongs to %s, not %s", ErrInvalidArgument, index+1, target.Environment, input.Environment)
		}
		item.Steps = append(item.Steps, Step{Position: index + 1, Name: name, Kind: kind, NodeID: raw.NodeID})
	}
	if err := s.repo.CreateDefinition(ctx, &item); err != nil {
		return Definition{}, err
	}
	return item, nil
}

func supportedStepKind(kind string) bool {
	return kind == StepKindNodeSnapshot || kind == StepKindAgentSnapshot
}

func (s *Service) ListDefinitions(ctx context.Context, userID uint, page, size int) (DefinitionPage, error) {
	decision, err := s.authorizer.Decide(ctx, userID, "pipeline:read", "environment")
	if err != nil {
		return DefinitionPage{}, err
	}
	if !decision.Allowed {
		return DefinitionPage{}, ErrForbidden
	}
	page, size = normalizePage(page, size)
	items, total, err := s.repo.ListDefinitions(ctx, DefinitionFilter{Environments: decision.Scope, Page: page, Size: size})
	if err != nil {
		return DefinitionPage{}, err
	}
	return DefinitionPage{Items: items, Total: total, Page: page, PageSize: size}, nil
}

func (s *Service) StartRun(ctx context.Context, userID, definitionID uint, requestID string) (Run, error) {
	definition, err := s.repo.GetDefinition(ctx, definitionID)
	if err != nil {
		return Run{}, err
	}
	if !definition.Enabled {
		return Run{}, fmt.Errorf("%w: pipeline is disabled", ErrInvalidArgument)
	}
	decision, err := s.authorizer.Decide(ctx, userID, "pipeline:run", "environment")
	if err != nil {
		return Run{}, err
	}
	if !decision.Allowed || !scopeAllows(decision.Scope, definition.Environment) {
		return Run{}, ErrForbidden
	}
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		return Run{}, fmt.Errorf("%w: request id is required", ErrInvalidArgument)
	}
	return s.repo.CreateRun(ctx, definition, userID, requestID)
}

func (s *Service) GetRun(ctx context.Context, userID, id uint) (Run, error) {
	item, err := s.repo.GetRun(ctx, id)
	if err != nil {
		return Run{}, err
	}
	decision, err := s.authorizer.Decide(ctx, userID, "pipeline:read", "environment")
	if err != nil {
		return Run{}, err
	}
	if !decision.Allowed || !scopeAllows(decision.Scope, item.Environment) {
		// 对范围外 Run 返回 NotFound，避免通过连续 ID 猜测生产发布是否存在。
		return Run{}, ErrNotFound
	}
	return item, nil
}

func normalizePage(page, size int) (int, int) {
	if page < 1 {
		page = 1
	}
	if size < 1 {
		size = 20
	}
	if size > 100 {
		size = 100
	}
	return page, size
}

func scopeAllows(scope []string, environment string) bool {
	for _, value := range scope {
		if value == "*" || value == environment {
			return true
		}
	}
	return false
}

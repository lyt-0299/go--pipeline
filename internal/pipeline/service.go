package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

var (
	ErrInvalidArgument = errors.New("invalid pipeline argument")
	ErrForbidden       = errors.New("pipeline access forbidden")
	ErrConflict        = errors.New("pipeline state conflict")

	externalKeyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9:._-]{0,99}$`)
	immutableImage     = regexp.MustCompile(`^[^\s@]+@sha256:[0-9a-fA-F]{64}$`)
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

type StartReleaseRunInput struct {
	ExternalKey string `json:"external_key" binding:"required,max=100"`
	Environment string `json:"environment" binding:"required,max=64"`
	Namespace   string `json:"namespace" binding:"required,max=63"`
	Deployment  string `json:"deployment" binding:"required,max=253"`
	Container   string `json:"container" binding:"required,max=63"`
	Image       string `json:"image" binding:"required,max=512"`
}

type Service struct {
	repo            Repository
	nodes           NodeReader
	authorizer      Authorizer
	kubeEnvironment string
}

func NewService(
	repo Repository,
	nodes NodeReader,
	authorizer Authorizer,
	kubeEnvironment ...string,
) *Service {
	environment := "test"
	if len(kubeEnvironment) > 0 && strings.TrimSpace(kubeEnvironment[0]) != "" {
		environment = strings.ToLower(strings.TrimSpace(kubeEnvironment[0]))
	}
	return &Service{
		repo: repo, nodes: nodes, authorizer: authorizer, kubeEnvironment: environment,
	}
}

func (s *Service) CreateDefinition(
	ctx context.Context,
	userID uint,
	input CreateDefinitionInput,
) (Definition, error) {
	input.Name = strings.TrimSpace(input.Name)
	input.Environment = strings.ToLower(strings.TrimSpace(input.Environment))
	if input.Name == "" || len(input.Name) > 128 ||
		len(validation.IsDNS1123Label(input.Environment)) > 0 ||
		len(input.Steps) == 0 || len(input.Steps) > 20 {
		return Definition{}, fmt.Errorf("%w: name, environment and 1-20 steps are required", ErrInvalidArgument)
	}
	decision, err := s.authorizer.Decide(ctx, userID, "pipeline:write", "environment")
	if err != nil {
		return Definition{}, err
	}
	if !decision.Allowed || !scopeAllows(decision.Scope, input.Environment) {
		return Definition{}, ErrForbidden
	}

	item := Definition{
		Name: input.Name, Environment: input.Environment,
		Version: 1, Enabled: true, CreatedBy: userID,
	}
	seenNames := make(map[string]struct{}, len(input.Steps))
	for index, raw := range input.Steps {
		name := strings.TrimSpace(raw.Name)
		kind := strings.ToLower(strings.TrimSpace(raw.Kind))
		if name == "" || len(name) > 128 || !definitionStepKind(kind) || raw.NodeID == 0 {
			return Definition{}, fmt.Errorf(
				"%w: step %d requires name, kind=%s or %s and node_id",
				ErrInvalidArgument, index+1, StepKindNodeSnapshot, StepKindAgentSnapshot,
			)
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
			return Definition{}, fmt.Errorf(
				"%w: step %d node belongs to %s, not %s",
				ErrInvalidArgument, index+1, target.Environment, input.Environment,
			)
		}
		item.Steps = append(item.Steps, Step{
			Position: index + 1, Name: name, Kind: kind, NodeID: raw.NodeID,
		})
	}
	if err := s.repo.CreateDefinition(ctx, &item); err != nil {
		return Definition{}, err
	}
	return item, nil
}

func definitionStepKind(kind string) bool {
	return kind == StepKindNodeSnapshot || kind == StepKindAgentSnapshot
}

func (s *Service) ListDefinitions(
	ctx context.Context,
	userID uint,
	page int,
	size int,
) (DefinitionPage, error) {
	decision, err := s.authorizer.Decide(ctx, userID, "pipeline:read", "environment")
	if err != nil {
		return DefinitionPage{}, err
	}
	if !decision.Allowed {
		return DefinitionPage{}, ErrForbidden
	}
	page, size = normalizePage(page, size)
	items, total, err := s.repo.ListDefinitions(ctx, DefinitionFilter{
		Environments: decision.Scope, Page: page, Size: size,
	})
	if err != nil {
		return DefinitionPage{}, err
	}
	return DefinitionPage{Items: items, Total: total, Page: page, PageSize: size}, nil
}

func (s *Service) StartRun(
	ctx context.Context,
	userID uint,
	definitionID uint,
	requestID string,
) (Run, error) {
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
	if requestID == "" || len(requestID) > 64 {
		return Run{}, fmt.Errorf("%w: request id is required", ErrInvalidArgument)
	}
	return s.repo.CreateRun(ctx, definition, userID, requestID)
}

func (s *Service) StartReleaseRun(
	ctx context.Context,
	userID uint,
	requestID string,
	input StartReleaseRunInput,
) (Run, bool, error) {
	input.ExternalKey = strings.TrimSpace(input.ExternalKey)
	input.Environment = strings.ToLower(strings.TrimSpace(input.Environment))
	input.Namespace = strings.ToLower(strings.TrimSpace(input.Namespace))
	input.Deployment = strings.ToLower(strings.TrimSpace(input.Deployment))
	input.Container = strings.ToLower(strings.TrimSpace(input.Container))
	input.Image = strings.TrimSpace(input.Image)
	requestID = strings.TrimSpace(requestID)

	if !externalKeyPattern.MatchString(input.ExternalKey) || requestID == "" || len(requestID) > 64 ||
		len(validation.IsDNS1123Label(input.Environment)) > 0 ||
		len(validation.IsDNS1123Label(input.Namespace)) > 0 ||
		len(validation.IsDNS1123Subdomain(input.Deployment)) > 0 ||
		len(validation.IsDNS1123Label(input.Container)) > 0 ||
		!immutableImage.MatchString(input.Image) {
		return Run{}, false, fmt.Errorf("%w: invalid release run payload", ErrInvalidArgument)
	}
	if input.Environment != s.kubeEnvironment {
		return Run{}, false, fmt.Errorf(
			"%w: environment %s is not configured on this control plane",
			ErrInvalidArgument, input.Environment,
		)
	}
	decision, err := s.authorizer.Decide(ctx, userID, "pipeline:run", "environment")
	if err != nil {
		return Run{}, false, err
	}
	if !decision.Allowed || !scopeAllows(decision.Scope, input.Environment) {
		return Run{}, false, ErrForbidden
	}

	parameters, err := json.Marshal(DeploymentStepParameters{
		Namespace: input.Namespace, Deployment: input.Deployment,
		Container: input.Container, Image: input.Image,
	})
	if err != nil {
		return Run{}, false, fmt.Errorf("encode deployment step: %w", err)
	}
	return s.repo.CreateReleaseRun(ctx, ReleaseRunSnapshot{
		ExternalKey: input.ExternalKey, DefinitionName: "release-" + input.ExternalKey,
		Environment: input.Environment, CreatedBy: userID, RequestID: requestID,
		Step: Step{
			Name: "update deployment image", Kind: StepKindDeploymentImage,
			Parameters: string(parameters),
		},
	})
}

func (s *Service) GetRun(ctx context.Context, userID uint, id uint) (Run, error) {
	item, err := s.repo.GetRun(ctx, id)
	if err != nil {
		return Run{}, err
	}
	decision, err := s.authorizer.Decide(ctx, userID, "pipeline:read", "environment")
	if err != nil {
		return Run{}, err
	}
	if !decision.Allowed || !scopeAllows(decision.Scope, item.Environment) {
		// 范围外返回 NotFound，避免通过连续 ID 猜测生产发布是否存在。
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

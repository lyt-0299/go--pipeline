package node

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

var (
	ErrInvalidArgument = errors.New("invalid node argument")
	ErrForbidden       = errors.New("node access forbidden")
	namePattern        = regexp.MustCompile(`^[a-z][a-z0-9-]{1,62}[a-z0-9]$`)
	environmentPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{1,31}$`)
)

const offlineAfter = 2 * time.Minute

type Authorizer interface {
	Decide(context.Context, uint, string, string) (rbac.Decision, error)
}

type Clock interface{ Now() time.Time }

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

type Service struct {
	repo       Repository
	authorizer Authorizer
	clock      Clock
}

type CreateInput struct {
	CMDBAssetID uint              `json:"cmdb_asset_id" binding:"required"`
	Name        string            `json:"name" binding:"required,max=64"`
	Address     string            `json:"address" binding:"required,max=255"`
	Environment string            `json:"environment" binding:"required,max=64"`
	Labels      map[string]string `json:"labels"`
	Capacity    int               `json:"capacity" binding:"omitempty,min=1,max=1000"`
}

type HeartbeatInput struct {
	AgentVersion string `json:"agent_version" binding:"required,max=64"`
	Capacity     int    `json:"capacity" binding:"required,min=1,max=1000"`
}

func NewService(repo Repository, authorizer Authorizer) *Service {
	return &Service{repo: repo, authorizer: authorizer, clock: realClock{}}
}

func (s *Service) List(ctx context.Context, userID uint, query ListQuery) ([]View, error) {
	query.Environment = strings.ToLower(strings.TrimSpace(query.Environment))
	query.Keyword = strings.TrimSpace(query.Keyword)
	if query.Environment != "" && !environmentPattern.MatchString(query.Environment) {
		return nil, fmt.Errorf("%w: invalid environment", ErrInvalidArgument)
	}
	decision, err := s.authorizer.Decide(ctx, userID, "node:read", "environment")
	if err != nil {
		return nil, err
	}
	if !decision.Allowed {
		return nil, ErrForbidden
	}

	// 即使调用者传 environment=prod，Repository 仍同时应用授权 Scope。
	// 普通查询条件只能缩小结果，不能突破授权条件扩大结果。
	items, err := s.repo.List(ctx, query, Scope{Environments: decision.Scope})
	if err != nil {
		return nil, err
	}
	views := make([]View, 0, len(items))
	now := s.clock.Now()
	for _, item := range items {
		views = append(views, View{Node: item, ObservedStatus: observedStatus(item, now)})
	}
	return views, nil
}

func (s *Service) Create(ctx context.Context, userID uint, input CreateInput) (Node, error) {
	input.Name = strings.ToLower(strings.TrimSpace(input.Name))
	input.Address = strings.TrimSpace(input.Address)
	input.Environment = strings.ToLower(strings.TrimSpace(input.Environment))
	if input.CMDBAssetID == 0 {
		return Node{}, fmt.Errorf("%w: cmdb_asset_id must be a positive integer", ErrInvalidArgument)
	}
	if !namePattern.MatchString(input.Name) {
		return Node{}, fmt.Errorf("%w: node name must be 3-64 lowercase letters, digits or hyphens", ErrInvalidArgument)
	}
	if !validAddress(input.Address) {
		return Node{}, fmt.Errorf("%w: address must be host:port", ErrInvalidArgument)
	}
	if !environmentPattern.MatchString(input.Environment) {
		return Node{}, fmt.Errorf("%w: invalid environment", ErrInvalidArgument)
	}
	if input.Capacity == 0 {
		input.Capacity = 1
	}
	if input.Capacity < 1 || input.Capacity > 1000 {
		return Node{}, fmt.Errorf("%w: capacity must be between 1 and 1000", ErrInvalidArgument)
	}

	decision, err := s.authorizer.Decide(ctx, userID, "node:write", "environment")
	if err != nil {
		return Node{}, err
	}
	if !decision.Allowed || !scopeAllows(decision.Scope, input.Environment) {
		return Node{}, ErrForbidden
	}
	item := Node{
		CMDBAssetID: input.CMDBAssetID,
		Name:        input.Name, Address: input.Address, Environment: input.Environment,
		DesiredState: DesiredActive, Labels: copyLabels(input.Labels), Capacity: input.Capacity,
	}
	if err := s.repo.Create(ctx, &item); err != nil {
		return Node{}, err
	}
	return item, nil
}

func (s *Service) Heartbeat(ctx context.Context, userID, nodeID uint, input HeartbeatInput) error {
	if nodeID == 0 || strings.TrimSpace(input.AgentVersion) == "" || input.Capacity < 1 || input.Capacity > 1000 {
		return fmt.Errorf("%w: invalid heartbeat", ErrInvalidArgument)
	}
	item, err := s.repo.Get(ctx, nodeID)
	if err != nil {
		return err
	}
	decision, err := s.authorizer.Decide(ctx, userID, "node:write", "environment")
	if err != nil {
		return err
	}
	if !decision.Allowed || !scopeAllows(decision.Scope, item.Environment) {
		// 对没有范围的调用者不透露节点是否真实存在。当前实现已先 Get，
		// 第十九阶段 Agent 凭据接入时会改成带身份条件的单条更新。
		return ErrForbidden
	}
	return s.repo.TouchHeartbeat(
		ctx, nodeID, strings.TrimSpace(input.AgentVersion), input.Capacity, s.clock.Now(),
	)
}

func observedStatus(item Node, now time.Time) string {
	if item.LastSeenAt == nil {
		return "never_seen"
	}
	if now.Sub(*item.LastSeenAt) > offlineAfter {
		return "offline"
	}
	return "online"
}

func scopeAllows(scope []string, environment string) bool {
	for _, value := range scope {
		if value == "*" || value == environment {
			return true
		}
	}
	return false
}

func validAddress(value string) bool {
	host, port, err := net.SplitHostPort(value)
	return err == nil && strings.TrimSpace(host) != "" && strings.TrimSpace(port) != ""
}

func copyLabels(labels map[string]string) map[string]string {
	if len(labels) == 0 {
		return map[string]string{}
	}
	copyOfLabels := make(map[string]string, len(labels))
	for key, value := range labels {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key != "" && value != "" {
			copyOfLabels[key] = value
		}
	}
	return copyOfLabels
}

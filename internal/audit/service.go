package audit

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

var ErrInvalidArgument = errors.New("invalid audit argument")

type RecordInput struct {
	RequestID    string
	ActorID      uint
	Action       string
	ResourceType string
	ResourceID   string
	Method       string
	Path         string
	Result       string
	StatusCode   int
	DurationMS   int64
	ClientIP     string
	UserAgent    string
}

type Service struct{ repo Repository }

func NewService(repo Repository) *Service { return &Service{repo: repo} }

func (s *Service) Record(ctx context.Context, input RecordInput) error {
	// 审计发生在 HTTP 响应已经形成之后。使用 WithoutCancel 保留 request_id 等值，
	// 但不继承客户端断开造成的取消；再用短超时防止审计数据库拖住请求收尾。
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()

	event := Event{
		RequestID:    limit(strings.TrimSpace(input.RequestID), 128),
		ActorID:      input.ActorID,
		Action:       limit(strings.TrimSpace(input.Action), 64),
		ResourceType: limit(strings.TrimSpace(input.ResourceType), 64),
		ResourceID:   limit(strings.TrimSpace(input.ResourceID), 128),
		Method:       limit(strings.ToUpper(strings.TrimSpace(input.Method)), 16),
		Path:         limit(strings.TrimSpace(input.Path), 255),
		Result:       strings.ToLower(strings.TrimSpace(input.Result)),
		StatusCode:   input.StatusCode,
		DurationMS:   input.DurationMS,
		ClientIP:     limit(strings.TrimSpace(input.ClientIP), 64),
		UserAgent:    limit(strings.TrimSpace(input.UserAgent), 255),
	}
	if event.RequestID == "" || event.ActorID == 0 || event.Action == "" || event.ResourceType == "" {
		return fmt.Errorf("%w: request_id, actor_id, action and resource_type are required", ErrInvalidArgument)
	}
	if event.Result != ResultSuccess && event.Result != ResultFailed {
		return fmt.Errorf("%w: unsupported result", ErrInvalidArgument)
	}
	if err := s.repo.Create(writeCtx, &event); err != nil {
		return err
	}
	return nil
}

func (s *Service) List(ctx context.Context, filter Filter) (Page, error) {
	filter.Action = strings.TrimSpace(filter.Action)
	filter.Result = strings.ToLower(strings.TrimSpace(filter.Result))
	if filter.Result != "" && filter.Result != ResultSuccess && filter.Result != ResultFailed {
		return Page{}, fmt.Errorf("%w: unsupported result", ErrInvalidArgument)
	}
	if filter.Page < 1 {
		filter.Page = 1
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
	if items == nil {
		items = []Event{}
	}
	return Page{Items: items, Total: total, Page: filter.Page, PageSize: filter.Size}, nil
}

func limit(value string, max int) string {
	if len(value) <= max {
		return value
	}
	// 当前字段只允许 ASCII 风格标识和 HTTP 元数据；按字节截断与 VARCHAR 上限一致。
	return value[:max]
}

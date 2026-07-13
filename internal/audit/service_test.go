package audit

import (
	"context"
	"strings"
	"testing"
)

type fakeRepository struct{ event Event }

func (f *fakeRepository) Create(_ context.Context, event *Event) error {
	f.event = *event
	return nil
}
func (*fakeRepository) List(context.Context, Filter) ([]Event, int64, error) {
	return nil, 0, nil
}

func TestRecordNormalizesAndLimitsHTTPMetadata(t *testing.T) {
	repo := &fakeRepository{}
	service := NewService(repo)
	err := service.Record(context.Background(), RecordInput{
		RequestID: " request-1 ", ActorID: 7, Action: " node.create ", ResourceType: " node ",
		Method: "post", Path: "/api/v1/nodes", Result: "SUCCESS", StatusCode: 201,
		UserAgent: strings.Repeat("a", 300),
	})
	if err != nil {
		t.Fatal(err)
	}
	if repo.event.RequestID != "request-1" || repo.event.Method != "POST" || len(repo.event.UserAgent) != 255 {
		t.Fatalf("event=%#v", repo.event)
	}
}

func TestRecordRejectsMissingActor(t *testing.T) {
	service := NewService(&fakeRepository{})
	if err := service.Record(context.Background(), RecordInput{
		RequestID: "request-1", Action: "node.create", ResourceType: "node", Result: ResultSuccess,
	}); err == nil {
		t.Fatal("expected validation error")
	}
}

func TestListReturnsEmptyArrayInsteadOfNil(t *testing.T) {
	page, err := NewService(&fakeRepository{}).List(context.Background(), Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if page.Items == nil || page.Page != 1 || page.PageSize != 20 {
		t.Fatalf("page=%#v", page)
	}
}

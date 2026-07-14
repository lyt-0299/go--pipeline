package node

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

type fakeAuthorizer struct{ decisions map[string]rbac.Decision }

func (f fakeAuthorizer) Decide(_ context.Context, _ uint, permission, _ string) (rbac.Decision, error) {
	return f.decisions[permission], nil
}

type fakeClock struct{ now time.Time }

func (f fakeClock) Now() time.Time { return f.now }

type fakeRepository struct {
	items       []Node
	query       ListQuery
	scope       Scope
	created     *Node
	heartbeat   time.Time
	heartbeatID uint
}

func (f *fakeRepository) List(_ context.Context, query ListQuery, scope Scope) ([]Node, error) {
	f.query, f.scope = query, scope
	return append([]Node(nil), f.items...), nil
}
func (f *fakeRepository) Get(_ context.Context, id uint) (Node, error) {
	for _, item := range f.items {
		if item.ID == id {
			return item, nil
		}
	}
	return Node{}, ErrNotFound
}
func (f *fakeRepository) Create(_ context.Context, item *Node) error {
	copyOfItem := *item
	copyOfItem.ID = 9
	*item = copyOfItem
	f.created = &copyOfItem
	return nil
}
func (f *fakeRepository) TouchHeartbeat(_ context.Context, id uint, _ string, _ int, at time.Time) error {
	f.heartbeatID, f.heartbeat = id, at
	return nil
}

func TestListPassesAuthorizationScopeToRepository(t *testing.T) {
	now := time.Date(2026, 7, 13, 10, 0, 0, 0, time.UTC)
	seen := now.Add(-time.Minute)
	repo := &fakeRepository{items: []Node{{ID: 1, Environment: "test", LastSeenAt: &seen}}}
	service := NewService(repo, fakeAuthorizer{decisions: map[string]rbac.Decision{
		"node:read": {Allowed: true, Scope: []string{"test"}},
	}})
	service.clock = fakeClock{now: now}

	items, err := service.List(context.Background(), 2, ListQuery{Environment: " test "})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(repo.scope.Environments, []string{"test"}) || repo.query.Environment != "test" {
		t.Fatalf("query=%#v scope=%#v", repo.query, repo.scope)
	}
	if len(items) != 1 || items[0].ObservedStatus != "online" {
		t.Fatalf("items=%#v", items)
	}
}

func TestCreateRejectsEnvironmentOutsideScope(t *testing.T) {
	service := NewService(&fakeRepository{}, fakeAuthorizer{decisions: map[string]rbac.Decision{
		"node:write": {Allowed: true, Scope: []string{"test"}},
	}})
	_, err := service.Create(context.Background(), 2, CreateInput{
		CMDBAssetID: 101, Name: "prod-node-01", Address: "10.0.0.8:9000", Environment: "prod", Capacity: 2,
	})
	if err != ErrForbidden {
		t.Fatalf("expected forbidden, got %v", err)
	}
}

func TestCreateNormalizesAndCopiesInput(t *testing.T) {
	labels := map[string]string{" region ": " cn-east ", "empty": ""}
	repo := &fakeRepository{}
	service := NewService(repo, fakeAuthorizer{decisions: map[string]rbac.Decision{
		"node:write": {Allowed: true, Scope: []string{"*"}},
	}})
	item, err := service.Create(context.Background(), 1, CreateInput{
		CMDBAssetID: 101, Name: " Test-Node-01 ", Address: "127.0.0.1:9000", Environment: " TEST ", Labels: labels,
	})
	if err != nil {
		t.Fatal(err)
	}
	labels["region"] = "mutated"
	if item.CMDBAssetID != 101 || item.Name != "test-node-01" || item.Environment != "test" || item.Labels["region"] != "cn-east" {
		t.Fatalf("item=%#v", item)
	}
}

func TestCreateRejectsMissingCMDBAssetID(t *testing.T) {
	service := NewService(&fakeRepository{}, fakeAuthorizer{decisions: map[string]rbac.Decision{
		"node:write": {Allowed: true, Scope: []string{"*"}},
	}})
	_, err := service.Create(context.Background(), 1, CreateInput{
		Name: "test-node-01", Address: "127.0.0.1:9000", Environment: "test",
	})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected invalid argument, got %v", err)
	}
}

func TestObservedStatusTurnsOfflineWithoutDatabaseWrite(t *testing.T) {
	now := time.Date(2026, 7, 13, 10, 0, 0, 0, time.UTC)
	lastSeen := now.Add(-offlineAfter - time.Second)
	if status := observedStatus(Node{LastSeenAt: &lastSeen}, now); status != "offline" {
		t.Fatalf("status=%q", status)
	}
}

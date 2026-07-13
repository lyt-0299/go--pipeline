package rbac

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type fakeRepository struct {
	codes      []string
	scopes     []string
	scopeErr   error
	resource   string
	newValues  []string
	replaceErr error
}

func (f *fakeRepository) PermissionCodes(context.Context, uint) ([]string, error) {
	return append([]string(nil), f.codes...), nil
}
func (f *fakeRepository) ScopeValues(context.Context, uint, string) ([]string, error) {
	return append([]string(nil), f.scopes...), f.scopeErr
}
func (f *fakeRepository) ReplaceRoleScopes(_ context.Context, _ uint, resource string, values []string) error {
	f.resource = resource
	f.newValues = append([]string(nil), values...)
	return f.replaceErr
}
func (f *fakeRepository) Seed(context.Context) error { return nil }

func TestDecideReturnsNormalizedScope(t *testing.T) {
	service := NewService(&fakeRepository{
		codes: []string{"pipeline:read"}, scopes: []string{"test", "Prod", "test"},
	})

	decision, err := service.Decide(context.Background(), 2, "pipeline:read", " Environment ")
	if err != nil {
		t.Fatal(err)
	}
	if !decision.Allowed || !reflect.DeepEqual(decision.Scope, []string{"prod", "test"}) {
		t.Fatalf("unexpected decision: %#v", decision)
	}
}

func TestDecideDeniedDoesNotExposeScope(t *testing.T) {
	service := NewService(&fakeRepository{scopes: []string{"*"}})
	decision, err := service.Decide(context.Background(), 2, "pipeline:run", "environment")
	if err != nil {
		t.Fatal(err)
	}
	if decision.Allowed || len(decision.Scope) != 0 {
		t.Fatalf("unexpected decision: %#v", decision)
	}
}

func TestDecideDoesNotHideScopeFailure(t *testing.T) {
	service := NewService(&fakeRepository{
		codes: []string{"pipeline:read"}, scopeErr: errors.New("database unavailable"),
	})
	_, err := service.Decide(context.Background(), 2, "pipeline:read", "environment")
	if !errors.Is(err, ErrDependency) {
		t.Fatalf("expected dependency error, got %v", err)
	}
}

func TestReplaceRoleScopesNormalizesInput(t *testing.T) {
	repo := &fakeRepository{}
	service := NewService(repo)
	err := service.ReplaceRoleScopes(context.Background(), 2, ReplaceRoleScopesInput{
		Resource: " Environment ", Values: []string{" Test ", "prod", "test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if repo.resource != "environment" || !reflect.DeepEqual(repo.newValues, []string{"prod", "test"}) {
		t.Fatalf("resource=%q values=%v", repo.resource, repo.newValues)
	}
}

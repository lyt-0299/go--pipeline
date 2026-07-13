package httpapi

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/audit"
	"gitee.com/nanchu7653072/go--pipeline/internal/job"
	"gitee.com/nanchu7653072/go--pipeline/internal/kube"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
	"gitee.com/nanchu7653072/go--pipeline/internal/telemetry"
)

type apiRepository struct {
	codes  map[uint][]string
	scopes map[uint][]string
}

func (r *apiRepository) PermissionCodes(_ context.Context, userID uint) ([]string, error) {
	return append([]string(nil), r.codes[userID]...), nil
}
func (r *apiRepository) ScopeValues(_ context.Context, userID uint, _ string) ([]string, error) {
	return append([]string(nil), r.scopes[userID]...), nil
}
func (r *apiRepository) ReplaceRoleScopes(context.Context, uint, string, []string) error { return nil }
func (r *apiRepository) Seed(context.Context) error                                      { return nil }

func TestDecisionRequiresIdentity(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/me/decision?permission=pipeline:read", nil)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if response.Header().Get("X-Request-ID") == "" {
		t.Fatal("expected generated request id")
	}
}

func TestRequestIDKeepsGatewayValue(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	request.Header.Set("X-Request-ID", "gateway-42")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Header().Get("X-Request-ID") != "gateway-42" {
		t.Fatalf("request id=%q", response.Header().Get("X-Request-ID"))
	}
}

func TestReadinessAndVersionAreOperationalEndpoints(t *testing.T) {
	router := testRouter()
	for _, item := range []struct {
		path string
		want string
	}{
		{path: "/readyz", want: `"status":"ready"`},
		{path: "/version", want: `"version":"dev"`},
	} {
		request := httptest.NewRequest(http.MethodGet, item.path, nil)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), item.want) {
			t.Fatalf("path=%s status=%d body=%s", item.path, response.Code, response.Body.String())
		}
	}
}

func TestDecisionReturnsViewerScope(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/me/decision?permission=pipeline:read&resource=environment", nil)
	request.Header.Set("X-User-ID", "2")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"scope":["test"]`) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestViewerCannotReplaceScopes(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(http.MethodPut, "/api/v1/roles/2/scopes", bytes.NewBufferString(
		`{"resource":"environment","values":["prod"]}`,
	))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-User-ID", "2")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func testRouter() http.Handler {
	repo := &apiRepository{
		codes: map[uint][]string{
			1: {"pipeline:read", "pipeline:run", "rbac:grant", "kube:read"},
			2: {"pipeline:read"},
		},
		scopes: map[uint][]string{1: {"*"}, 2: {"test"}},
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rbacService := rbac.NewService(repo)
	nodeService := node.NewService(&apiNodeRepository{}, rbacService)
	auditService := audit.NewService(&apiAuditRepository{})
	jobService := job.NewService(&apiJobRepository{}, &apiNodeRepository{}, rbacService)
	pipelineService := pipeline.NewService(&apiPipelineRepository{}, &apiNodeRepository{}, rbacService)
	kubeService, _ := kube.New("disabled", "")
	return New(rbacService, nodeService, auditService, jobService, kubeService, pipelineService, telemetry.New(), readyOK{}, logger).Router()
}

type readyOK struct{}

func (readyOK) Ready(context.Context) error { return nil }

func TestDisabledKubernetesIntegrationReturns503(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/kube/namespaces/default/deployments", nil)
	request.Header.Set("X-User-ID", "1")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestMetricsEndpointDoesNotRequireDevelopmentIdentity(t *testing.T) {
	router := testRouter()
	// 先访问一个路由，再抓取指标，证明 HTTP 中间件和 /metrics 真正连通。
	healthRequest := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	router.ServeHTTP(httptest.NewRecorder(), healthRequest)

	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), `go_pipeline_http_requests_total{method="GET",route="/healthz",status_class="2xx"} 1`) {
		t.Fatalf("health metric missing: %s", response.Body.String())
	}
}

type apiJobRepository struct{}

func (*apiJobRepository) Create(context.Context, *job.Job) error { return nil }
func (*apiJobRepository) Get(context.Context, uint) (job.Job, error) {
	return job.Job{}, job.ErrNotFound
}
func (*apiJobRepository) List(context.Context, job.Filter) ([]job.Job, int64, error) {
	return []job.Job{}, 0, nil
}
func (*apiJobRepository) ClaimNext(context.Context, time.Time) (job.Job, error) {
	return job.Job{}, job.ErrNoJob
}
func (*apiJobRepository) Finish(context.Context, uint, string, string, string, time.Time) error {
	return nil
}

type apiAuditRepository struct{}

func (*apiAuditRepository) Create(context.Context, *audit.Event) error { return nil }
func (*apiAuditRepository) List(context.Context, audit.Filter) ([]audit.Event, int64, error) {
	return []audit.Event{}, 0, nil
}

type apiNodeRepository struct{}

func (*apiNodeRepository) List(context.Context, node.ListQuery, node.Scope) ([]node.Node, error) {
	return []node.Node{}, nil
}
func (*apiNodeRepository) Get(context.Context, uint) (node.Node, error) {
	return node.Node{}, node.ErrNotFound
}
func (*apiNodeRepository) Create(context.Context, *node.Node) error { return nil }
func (*apiNodeRepository) TouchHeartbeat(context.Context, uint, string, int, time.Time) error {
	return nil
}

type apiPipelineRepository struct{}

func (*apiPipelineRepository) CreateDefinition(context.Context, *pipeline.Definition) error {
	return nil
}
func (*apiPipelineRepository) GetDefinition(context.Context, uint) (pipeline.Definition, error) {
	return pipeline.Definition{}, pipeline.ErrNotFound
}
func (*apiPipelineRepository) ListDefinitions(context.Context, pipeline.DefinitionFilter) ([]pipeline.Definition, int64, error) {
	return []pipeline.Definition{}, 0, nil
}
func (*apiPipelineRepository) CreateRun(context.Context, pipeline.Definition, uint, string) (pipeline.Run, error) {
	return pipeline.Run{}, nil
}
func (*apiPipelineRepository) GetRun(context.Context, uint) (pipeline.Run, error) {
	return pipeline.Run{}, pipeline.ErrNotFound
}
func (*apiPipelineRepository) ClaimNextStep(context.Context, time.Time) (pipeline.Run, pipeline.RunStep, error) {
	return pipeline.Run{}, pipeline.RunStep{}, pipeline.ErrNoStep
}
func (*apiPipelineRepository) FinishStep(context.Context, uint, uint, string, string, string, time.Time) error {
	return nil
}

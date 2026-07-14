package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"gitee.com/nanchu7653072/go--pipeline/internal/buildinfo"
	"gitee.com/nanchu7653072/go--pipeline/internal/job"
	"gitee.com/nanchu7653072/go--pipeline/internal/kube"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
	"gitee.com/nanchu7653072/go--pipeline/internal/telemetry"
	"k8s.io/client-go/kubernetes/fake"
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

func TestListJobsRejectsMalformedPagination(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/jobs?page=abc", nil)
	request.Header.Set("X-User-ID", "1")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "INVALID_ARGUMENT") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestSubmitJobRejectsOversizedBody(t *testing.T) {
	router := testRouter()
	body := `{"kind":"node.snapshot","node_id":1,"padding":"` + strings.Repeat("x", int(maxSubmitJobBodyBytes)) + `"}`
	request := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-User-ID", "1")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusRequestEntityTooLarge || !strings.Contains(response.Body.String(), "PAYLOAD_TOO_LARGE") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestRequestIDReplacesOversizedGatewayValue(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	request.Header.Set("X-Request-ID", strings.Repeat("x", 65))
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	got := response.Header().Get("X-Request-ID")
	if got == "" || len(got) > 64 || got == request.Header.Get("X-Request-ID") {
		t.Fatalf("request id=%q", got)
	}
}

func testRouter() http.Handler {
	kubeRunner, _ := kube.New("disabled", "", "test")
	return testRouterWithKube(kubeRunner)
}

func testRouterWithKube(kubeRunner *kube.Runner) http.Handler {
	repo := &apiRepository{
		codes: map[uint][]string{
			1: {"pipeline:read", "pipeline:run", "rbac:grant", "job:read", "job:submit", "k8s:deployment:list", "k8s:deployment:patch"},
			2: {"pipeline:read", "job:read", "job:submit", "k8s:deployment:list"},
		},
		scopes: map[uint][]string{1: {"*"}, 2: {"test"}},
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rbacService := rbac.NewService(repo)
	nodeService := node.NewService(&apiNodeRepository{}, rbacService)
	jobService := job.NewService(&apiJobRepository{}, &apiNodeRepository{}, rbacService)
	pipelineService := pipeline.NewService(&apiPipelineRepository{}, &apiNodeRepository{}, rbacService)
	return New(
		rbacService, nodeService, jobService, kubeRunner, pipelineService, telemetry.New(),
		readinessFunc(func(context.Context) error { return nil }),
		buildinfo.Info{Version: "test", Commit: "abc", BuildTime: "now", GoVersion: "go-test"}, logger,
	).Router()
}

type readinessFunc func(context.Context) error

func (f readinessFunc) Check(ctx context.Context) error { return f(ctx) }

func TestReadinessAndVersionContracts(t *testing.T) {
	server := &Server{
		metrics: telemetry.New(), readiness: readinessFunc(func(context.Context) error { return errors.New("database down") }),
		version: buildinfo.Info{Version: "v0.18.0", Commit: "abc123", BuildTime: "now", GoVersion: "go1.26"},
		logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	router := server.Router()

	ready := httptest.NewRecorder()
	router.ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if ready.Code != http.StatusServiceUnavailable || strings.Contains(ready.Body.String(), "database down") {
		t.Fatalf("status=%d body=%s", ready.Code, ready.Body.String())
	}
	version := httptest.NewRecorder()
	router.ServeHTTP(version, httptest.NewRequest(http.MethodGet, "/version", nil))
	if version.Code != http.StatusOK || !strings.Contains(version.Body.String(), `"commit":"abc123"`) {
		t.Fatalf("status=%d body=%s", version.Code, version.Body.String())
	}
}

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
	if strings.Contains(response.Body.String(), `route="/metrics"`) {
		t.Fatalf("metrics scrape must not count itself: %s", response.Body.String())
	}
}

func TestMetricsMiddlewareReadsStatusAfterRecovery(t *testing.T) {
	metrics := telemetry.New()
	server := &Server{metrics: metrics}
	router := gin.New()
	router.Use(server.metricsMiddleware(), gin.Recovery())
	router.GET("/panic", func(*gin.Context) { panic("boom") })

	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/panic", nil))
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}

	metricsResponse := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(
		metricsResponse, httptest.NewRequest(http.MethodGet, "/metrics", nil),
	)
	if !strings.Contains(
		metricsResponse.Body.String(),
		`go_pipeline_http_requests_total{method="GET",route="/panic",status_class="5xx"} 1`,
	) {
		t.Fatalf("recovered panic metric missing: %s", metricsResponse.Body.String())
	}
}

func TestListDeploymentsRejectsMalformedLimit(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/kube/namespaces/test/deployments?limit=all", nil)
	request.Header.Set("X-User-ID", "1")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "INVALID_ARGUMENT") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestViewerCannotPatchDeployment(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(
		http.MethodPatch,
		"/api/v1/kube/namespaces/test/deployments/api/image",
		strings.NewReader(`{"container":"api","image":"example/api:v2"}`),
	)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-User-ID", "2")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestViewerCannotListDeploymentOutsideEnvironmentScope(t *testing.T) {
	client := fake.NewSimpleClientset()
	router := testRouterWithKube(kube.NewWithApps(client.AppsV1(), "prod"))
	request := httptest.NewRequest(http.MethodGet, "/api/v1/kube/namespaces/test/deployments", nil)
	request.Header.Set("X-User-ID", "2")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden || len(client.Actions()) != 0 {
		t.Fatalf("status=%d actions=%#v body=%s", response.Code, client.Actions(), response.Body.String())
	}
}

func TestPatchDeploymentRejectsOversizedBody(t *testing.T) {
	router := testRouter()
	body := `{"container":"api","image":"` + strings.Repeat("x", int(maxKubeUpdateBodyBytes)) + `"}`
	request := httptest.NewRequest(
		http.MethodPatch, "/api/v1/kube/namespaces/test/deployments/api/image", strings.NewReader(body),
	)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-User-ID", "1")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusRequestEntityTooLarge || !strings.Contains(response.Body.String(), "PAYLOAD_TOO_LARGE") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestReleaseRunRejectsUnknownJSONField(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/release-runs", strings.NewReader(
		`{"external_key":"vblog-release:1","environment":"test","namespace":"demo",`+
			`"deployment":"api","container":"app","image":"registry/api@sha256:`+
			strings.Repeat("a", 64)+`","unexpected":true}`,
	))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-User-ID", "1")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "INVALID_ARGUMENT") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestPatchDeploymentRejectsUnknownFields(t *testing.T) {
	router := testRouter()
	request := httptest.NewRequest(
		http.MethodPatch,
		"/api/v1/kube/namespaces/test/deployments/api/image",
		strings.NewReader(`{"container":"api","image":"example/api:v2","replicas":9}`),
	)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-User-ID", "1")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "INVALID_ARGUMENT") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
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
func (*apiJobRepository) Finish(context.Context, uint, string, json.RawMessage, string, string, time.Time) error {
	return nil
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
func (*apiPipelineRepository) CreateReleaseRun(context.Context, pipeline.ReleaseRunSnapshot) (pipeline.Run, bool, error) {
	return pipeline.Run{}, true, nil
}
func (*apiPipelineRepository) GetRun(context.Context, uint) (pipeline.Run, error) {
	return pipeline.Run{}, pipeline.ErrNotFound
}
func (*apiPipelineRepository) ClaimNextStep(context.Context, time.Time) (pipeline.Run, pipeline.RunStep, error) {
	return pipeline.Run{}, pipeline.RunStep{}, pipeline.ErrNoStep
}
func (*apiPipelineRepository) FinishStep(context.Context, uint, uint, pipeline.StepOutcome, time.Time) error {
	return nil
}

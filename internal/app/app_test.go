package app

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/event"
)

func TestAppBootstrapsAndServesHealth(t *testing.T) {
	application := newTestApp(t)
	defer application.Close()

	request := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	response := httptest.NewRecorder()
	application.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestViewerOnlySeesNodesInsideEnvironmentScope(t *testing.T) {
	application := newTestApp(t)
	defer application.Close()

	createNode := func(payload string) {
		t.Helper()
		request := httptest.NewRequest(http.MethodPost, "/api/v1/nodes", bytes.NewBufferString(payload))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-User-ID", "1")
		response := httptest.NewRecorder()
		application.Handler().ServeHTTP(response, request)
		if response.Code != http.StatusCreated {
			t.Fatalf("create status=%d body=%s", response.Code, response.Body.String())
		}
	}
	createNode(`{"cmdb_asset_id":101,"name":"test-node-01","address":"10.0.0.1:9000","environment":"test"}`)
	createNode(`{"cmdb_asset_id":202,"name":"prod-node-01","address":"10.0.0.2:9000","environment":"prod"}`)

	request := httptest.NewRequest(http.MethodGet, "/api/v1/nodes", nil)
	request.Header.Set("X-User-ID", "2")
	response := httptest.NewRecorder()
	application.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("list status=%d body=%s", response.Code, response.Body.String())
	}
	body := response.Body.String()
	if !strings.Contains(body, "test-node-01") || strings.Contains(body, "prod-node-01") {
		t.Fatalf("scope was not applied: %s", body)
	}

	deniedRequest := httptest.NewRequest(http.MethodPost, "/api/v1/nodes", bytes.NewBufferString(
		`{"name":"forbidden-node","address":"10.0.0.3:9000","environment":"prod"}`,
	))
	deniedRequest.Header.Set("Content-Type", "application/json")
	deniedRequest.Header.Set("X-User-ID", "2")
	deniedResponse := httptest.NewRecorder()
	application.Handler().ServeHTTP(deniedResponse, deniedRequest)
	if deniedResponse.Code != http.StatusForbidden {
		t.Fatalf("denied status=%d body=%s", deniedResponse.Code, deniedResponse.Body.String())
	}

	// 只有两次成功创建产生领域事实；被权限中间件拒绝的尝试不是 node.created。
	var outboxes []event.Outbox
	if err := application.db.Order("id ASC").Find(&outboxes).Error; err != nil {
		t.Fatal(err)
	}
	if len(outboxes) != 2 {
		t.Fatalf("outbox count=%d", len(outboxes))
	}
	for _, item := range outboxes {
		if item.EventType != event.NodeCreated || item.PublishedAt != nil {
			t.Fatalf("outbox=%#v", item)
		}
	}

	jobRequest := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", bytes.NewBufferString(
		`{"kind":"node.snapshot","node_id":1}`,
	))
	jobRequest.Header.Set("Content-Type", "application/json")
	jobRequest.Header.Set("X-User-ID", "2")
	jobResponse := httptest.NewRecorder()
	application.Handler().ServeHTTP(jobResponse, jobRequest)
	if jobResponse.Code != http.StatusAccepted {
		t.Fatalf("submit job status=%d body=%s", jobResponse.Code, jobResponse.Body.String())
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		getRequest := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/1", nil)
		getRequest.Header.Set("X-User-ID", "2")
		getResponse := httptest.NewRecorder()
		application.Handler().ServeHTTP(getResponse, getRequest)
		if getResponse.Code == http.StatusOK && strings.Contains(getResponse.Body.String(), `"status":"succeeded"`) {
			if !strings.Contains(getResponse.Body.String(), `"result":{`) ||
				!strings.Contains(getResponse.Body.String(), `"name":"test-node-01"`) {
				t.Fatalf("job result=%s", getResponse.Body.String())
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job did not finish: status=%d body=%s", getResponse.Code, getResponse.Body.String())
		}
		time.Sleep(20 * time.Millisecond)
	}

	// stage15 不只测 Repository：这里从 HTTP 创建两步流水线，
	// 启动 Run，再等待后台 Worker 按顺序将两个步骤都推进到 succeeded。
	createPipelineRequest := httptest.NewRequest(http.MethodPost, "/api/v1/pipelines", bytes.NewBufferString(
		`{"name":"test-snapshot-pipeline","environment":"test","steps":[`+
			`{"name":"before","kind":"node.snapshot","node_id":1},`+
			`{"name":"after","kind":"node.snapshot","node_id":1}]}`,
	))
	createPipelineRequest.Header.Set("Content-Type", "application/json")
	createPipelineRequest.Header.Set("X-User-ID", "1")
	createPipelineResponse := httptest.NewRecorder()
	application.Handler().ServeHTTP(createPipelineResponse, createPipelineRequest)
	if createPipelineResponse.Code != http.StatusCreated {
		t.Fatalf("create pipeline status=%d body=%s", createPipelineResponse.Code, createPipelineResponse.Body.String())
	}

	startRunRequest := httptest.NewRequest(http.MethodPost, "/api/v1/pipelines/1/runs", nil)
	startRunRequest.Header.Set("X-User-ID", "1")
	startRunResponse := httptest.NewRecorder()
	application.Handler().ServeHTTP(startRunResponse, startRunRequest)
	if startRunResponse.Code != http.StatusAccepted {
		t.Fatalf("start run status=%d body=%s", startRunResponse.Code, startRunResponse.Body.String())
	}

	deadline = time.Now().Add(2 * time.Second)
	for {
		getRunRequest := httptest.NewRequest(http.MethodGet, "/api/v1/pipeline-runs/1", nil)
		getRunRequest.Header.Set("X-User-ID", "1")
		getRunResponse := httptest.NewRecorder()
		application.Handler().ServeHTTP(getRunResponse, getRunRequest)
		body := getRunResponse.Body.String()
		// 步骤也有 status 字段，不能因为“第一步 succeeded”就误判整个 Run 完成。
		// 这里匹配 Run 层 environment 后紧邻的 status，再检查三个终态字段。
		if getRunResponse.Code == http.StatusOK && strings.Contains(body, `"environment":"test","status":"succeeded"`) {
			if strings.Count(body, `"status":"succeeded"`) != 3 || !strings.Contains(body, `"current_step":2`) {
				t.Fatalf("pipeline steps did not finish: %s", body)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pipeline run did not finish: status=%d body=%s", getRunResponse.Code, body)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func newTestApp(t *testing.T) *App {
	t.Helper()
	cfg := config.Config{DBDSN: filepath.Join(t.TempDir(), "pipeline.db")}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := Migrate(context.Background(), cfg, log); err != nil {
		t.Fatal(err)
	}
	application, err := New(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	return application
}

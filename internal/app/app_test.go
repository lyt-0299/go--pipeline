package app

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/event"
)

func TestAppBootstrapsAndServesHealth(t *testing.T) {
	application, err := New(config.Config{DBDSN: "file::memory:?cache=shared"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer application.Close()

	request := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	response := httptest.NewRecorder()
	application.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestViewerOnlySeesNodesInsideEnvironmentScope(t *testing.T) {
	application, err := New(
		config.Config{DBDSN: "file:stage11_scope?mode=memory&cache=shared"},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatal(err)
	}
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
}

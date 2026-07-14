package app

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gitee.com/nanchu7653072/go--pipeline/internal/config"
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
}

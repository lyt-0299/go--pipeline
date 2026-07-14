package diagnostics

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

const testToken = "stage17-diagnostics-token"

func TestNewHandlerRejectsUnsafeTokens(t *testing.T) {
	for _, token := range []string{"", "short", "stage17 token with spaces"} {
		if _, err := NewHandler(token); err == nil {
			t.Fatalf("NewHandler(%q) expected error", token)
		}
	}
}

func TestHandlerAuthenticationAndPrivateMux(t *testing.T) {
	handler, err := NewHandler(testToken)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name       string
		path       string
		auth       string
		wantStatus int
	}{
		{name: "missing header", path: "/debug/pprof/", wantStatus: http.StatusUnauthorized},
		{name: "wrong scheme", path: "/debug/pprof/", auth: testToken, wantStatus: http.StatusUnauthorized},
		{name: "wrong token", path: "/debug/pprof/", auth: "Bearer stage17-diagnostics-wrong", wantStatus: http.StatusUnauthorized},
		{name: "index", path: "/debug/pprof/", auth: "Bearer " + testToken, wantStatus: http.StatusOK},
		{name: "goroutine", path: "/debug/pprof/goroutine?debug=1", auth: "Bearer " + testToken, wantStatus: http.StatusOK},
		{name: "business route absent", path: "/healthz", auth: "Bearer " + testToken, wantStatus: http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, tt.path, http.NoBody)
			if tt.auth != "" {
				request.Header.Set("Authorization", tt.auth)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tt.wantStatus {
				t.Fatalf("status=%d body=%q want=%d", response.Code, response.Body.String(), tt.wantStatus)
			}
			if response.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("response is missing Cache-Control: no-store")
			}
			if tt.wantStatus == http.StatusUnauthorized && response.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatal("401 response is missing WWW-Authenticate: Bearer")
			}
		})
	}
}

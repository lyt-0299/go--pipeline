package diagnostics

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPrivateMuxOnlyExposesExplicitPprofRoutes(t *testing.T) {
	handler := NewHandler()
	for _, item := range []struct {
		path string
		want int
	}{
		{path: "/debug/pprof/", want: http.StatusOK},
		{path: "/debug/pprof/goroutine?debug=1", want: http.StatusOK},
		// 诊断端口不复制业务路由，避免两个端口的边界逐渐混乱。
		{path: "/healthz", want: http.StatusNotFound},
	} {
		request := httptest.NewRequest(http.MethodGet, item.path, nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != item.want {
			t.Fatalf("path=%s status=%d body=%s", item.path, response.Code, response.Body.String())
		}
	}
}

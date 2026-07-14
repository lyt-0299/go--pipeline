package telemetry

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsExposeBoundedHTTPAndPipelineLabels(t *testing.T) {
	metrics := New()
	metrics.HTTPStarted()
	metrics.HTTPFinished(http.MethodGet, "/api/v1/pipeline-runs/:id", http.StatusOK, 25*time.Millisecond)
	metrics.StepFinished("node.snapshot", "succeeded", 12*time.Millisecond)
	metrics.RunFinished("succeeded")
	metrics.OutboxFinished("published", 15*time.Millisecond)

	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	response := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	body := response.Body.String()
	checks := []string{
		`go_pipeline_http_requests_total{method="GET",route="/api/v1/pipeline-runs/:id",status_class="2xx"} 1`,
		`go_pipeline_pipeline_runs_finished_total{result="succeeded"} 1`,
		`go_pipeline_pipeline_step_duration_seconds_count{kind="node.snapshot",result="succeeded"} 1`,
		`go_pipeline_outbox_publish_duration_seconds_count{result="published"} 1`,
		`go_pipeline_http_in_flight_requests 0`,
	}
	for _, expected := range checks {
		if !strings.Contains(body, expected) {
			t.Fatalf("missing %q in metrics:\n%s", expected, body)
		}
	}
}

func TestUnknownRouteDoesNotUseRawURLAsLabel(t *testing.T) {
	metrics := New()
	metrics.HTTPStarted()
	metrics.HTTPFinished(http.MethodGet, "", http.StatusNotFound, time.Millisecond)
	families, err := metrics.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "go_pipeline_http_requests_total" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "route" && label.GetValue() != "unknown" {
					t.Fatalf("route label=%q", label.GetValue())
				}
			}
		}
		return
	}
	t.Fatal("http request metric not found")
}

func TestPipelineDurationBucketsCoverWorkerTimeout(t *testing.T) {
	metrics := New()
	metrics.StepFinished("node.snapshot", "succeeded", 2*time.Minute)
	families, err := metrics.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "go_pipeline_pipeline_step_duration_seconds" {
			continue
		}
		for _, metric := range family.Metric {
			buckets := metric.GetHistogram().GetBucket()
			if len(buckets) == 0 {
				t.Fatal("histogram has no finite buckets")
			}
			if upper := buckets[len(buckets)-1].GetUpperBound(); upper < (2 * time.Minute).Seconds() {
				t.Fatalf("largest finite bucket=%v, want >=120 seconds", upper)
			}
			return
		}
	}
	t.Fatal("pipeline step duration metric not found")
}

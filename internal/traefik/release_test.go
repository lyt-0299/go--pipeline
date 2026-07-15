package traefik

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testPolicy() Policy {
	return Policy{
		AllowedMiddlewares:  map[string]struct{}{"secure-headers": {}, "rate-limit": {}},
		AllowedEnvironments: map[string]struct{}{"staging": {}, "prod": {}},
	}
}

func testRoute(version int64) RouteInput {
	return RouteInput{Host: "api.example.com", PathPrefix: "/v1", BackendService: "api-stable", Port: 8080,
		Middlewares: []string{"secure-headers"}, TLS: true, StableWeight: 90, CanaryService: "api-canary", CanaryWeight: 10,
		Environment: "prod", Owner: "release-platform", Version: version, ApplicationDigest: "sha256:abc"}
}

func TestRenderDynamicConfigUsesControlledDTO(t *testing.T) {
	rendered, err := RenderDynamicConfig(testPolicy(), testRoute(1))
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(rendered, &document); err != nil {
		t.Fatalf("rendered config is not valid JSON: %v", err)
	}
	if !strings.Contains(string(rendered), "Host(`api.example.com`)") || !strings.Contains(string(rendered), `"weight": 10`) {
		t.Fatalf("missing rule or weighted service: %s", rendered)
	}
	bad := testRoute(1)
	bad.PathPrefix = "/`) || Host(`attacker.example.com"
	if _, err := RenderDynamicConfig(testPolicy(), bad); err == nil {
		t.Fatal("rule injection must be rejected")
	}
	bad = testRoute(1)
	bad.Middlewares = []string{"arbitrary-plugin"}
	if _, err := RenderDynamicConfig(testPolicy(), bad); err == nil {
		t.Fatal("middleware outside the allowlist must be rejected")
	}
}

type fakeApplier struct{ applied [][]byte }

func (f *fakeApplier) Apply(_ context.Context, _ string, body []byte) error {
	f.applied = append(f.applied, append([]byte(nil), body...))
	return nil
}

type fakeChecker struct{ err error }

func (f fakeChecker) WaitApplied(context.Context, RouteInput) error { return f.err }

type fakeAudit struct{ events []AuditEvent }

func (f *fakeAudit) Record(_ context.Context, event AuditEvent) error {
	f.events = append(f.events, event)
	return nil
}

func TestPublisherCASAppliedBoundaryAndRollback(t *testing.T) {
	store := NewMemoryRevisionStore()
	applier := &fakeApplier{}
	audit := &fakeAudit{}
	publisher, _ := NewPublisher(testPolicy(), store, applier, fakeChecker{}, audit)
	if err := publisher.Publish(context.Background(), "api-prod", 0, testRoute(1)); err != nil {
		t.Fatal(err)
	}
	previous, ok, _ := store.Current(context.Background(), "api-prod")
	if !ok || len(audit.events) != 1 {
		t.Fatal("desired version and audit must both be recorded")
	}
	if err := publisher.Publish(context.Background(), "api-prod", 0, testRoute(2)); err == nil {
		t.Fatal("stale version must not overwrite the current route")
	}
	second := testRoute(2)
	second.CanaryWeight, second.StableWeight = 20, 80
	if err := publisher.Publish(context.Background(), "api-prod", 1, second); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Rollback(context.Background(), "api-prod", 2, previous); err != nil {
		t.Fatal(err)
	}
	current, _, _ := store.Current(context.Background(), "api-prod")
	if current.Input.Version != 3 || audit.events[len(audit.events)-1].Action != "rollback" {
		t.Fatalf("rollback must create a new audited version: %+v", current.Input)
	}
}

func TestPublisherReportsUnknownApplyResult(t *testing.T) {
	publisher, _ := NewPublisher(testPolicy(), NewMemoryRevisionStore(), &fakeApplier{}, fakeChecker{err: context.DeadlineExceeded}, &fakeAudit{})
	err := publisher.Publish(context.Background(), "api-prod", 0, testRoute(1))
	if err == nil || !strings.Contains(err.Error(), "result is unknown") {
		t.Fatalf("expected explicit unknown result, got %v", err)
	}
}

func TestAtomicFileApplierNeverExposesTemporaryFile(t *testing.T) {
	directory := t.TempDir()
	applier := AtomicFileApplier{Directory: directory}
	if err := applier.Apply(context.Background(), "api-prod", []byte(`{"http":{}}`)); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(directory, "api-prod.json"))
	if err != nil || string(body) != `{"http":{}}` {
		t.Fatalf("body=%q err=%v", body, err)
	}
	matches, _ := filepath.Glob(filepath.Join(directory, "*.tmp"))
	if len(matches) != 0 {
		t.Fatalf("temporary files leaked: %v", matches)
	}
}

func TestProbeClassifiesGatewayEvidence(t *testing.T) {
	for status, want := range map[int]ProbeResult{200: ProbeHealthy, 404: ProbeRouterMissing, 502: ProbeBackendFailed, 503: ProbeNoEndpoint} {
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) { response.WriteHeader(status) }))
		if got := Probe(context.Background(), server.Client(), server.URL); got != want {
			t.Fatalf("status=%d got=%s want=%s", status, got, want)
		}
		server.Close()
	}
	tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer tlsServer.Close()
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}, Timeout: time.Second}
	if got := Probe(context.Background(), client, tlsServer.URL); got != ProbeTLSFailed {
		t.Fatalf("wrong CA should be classified as TLS failure, got %s", got)
	}
}

func TestCanaryStepFailsClosedWhenMetricsMissingOrBad(t *testing.T) {
	if err := AllowCanaryStep(nil, 100, .99, .01, 200*time.Millisecond); err == nil {
		t.Fatal("missing metrics must not increase traffic")
	}
	bad := &CanaryMetrics{Samples: 100, SuccessRate: .98, ErrorRate: .02, P95: 100 * time.Millisecond}
	if err := AllowCanaryStep(bad, 100, .99, .01, 200*time.Millisecond); err == nil {
		t.Fatal("bad observation window must not increase traffic")
	}
	good := &CanaryMetrics{Samples: 1000, SuccessRate: .999, ErrorRate: .001, P95: 100 * time.Millisecond}
	if err := AllowCanaryStep(good, 100, .99, .01, 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
}

func TestRollbackCASDoesNotHideConflict(t *testing.T) {
	publisher, _ := NewPublisher(testPolicy(), NewMemoryRevisionStore(), &fakeApplier{}, fakeChecker{}, &fakeAudit{})
	err := publisher.Rollback(context.Background(), "missing", 7, Revision{})
	if err == nil || !errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), "CAS failed") {
		t.Fatalf("expected rollback conflict, got %v", err)
	}
}

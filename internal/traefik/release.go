package traefik

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

var dnsLabel = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?$`)

// RouteInput is the only shape accepted from the platform API. It deliberately
// excludes arbitrary Traefik YAML and plugin configuration.
type RouteInput struct {
	Host              string
	PathPrefix        string
	BackendService    string
	Port              int
	Middlewares       []string
	TLS               bool
	StableWeight      int
	CanaryService     string
	CanaryWeight      int
	Environment       string
	Owner             string
	Version           int64
	ApplicationDigest string
}

type Policy struct {
	AllowedMiddlewares  map[string]struct{}
	AllowedEnvironments map[string]struct{}
}

func (p Policy) Validate(input RouteInput) error {
	if !dnsLabel.MatchString(input.Host) || strings.Contains(input.Host, "..") {
		return errors.New("host must be a normalized DNS name")
	}
	if !strings.HasPrefix(input.PathPrefix, "/") || strings.ContainsAny(input.PathPrefix, "`\n\r") {
		return errors.New("path prefix must start with / and contain no rule delimiters")
	}
	if !dnsLabel.MatchString(input.BackendService) || input.Port < 1 || input.Port > 65535 {
		return errors.New("backend service and port are required")
	}
	if _, ok := p.AllowedEnvironments[input.Environment]; !ok {
		return fmt.Errorf("environment %q is not allowed", input.Environment)
	}
	if strings.TrimSpace(input.Owner) == "" || input.Version <= 0 || strings.TrimSpace(input.ApplicationDigest) == "" {
		return errors.New("owner, positive version and application digest are required")
	}
	for _, middleware := range input.Middlewares {
		if _, ok := p.AllowedMiddlewares[middleware]; !ok {
			return fmt.Errorf("middleware %q is not allowed", middleware)
		}
	}
	if input.CanaryWeight < 0 || input.StableWeight < 0 || input.CanaryWeight+input.StableWeight != 100 {
		return errors.New("stable and canary weights must be non-negative and add up to 100")
	}
	if input.CanaryWeight > 0 && !dnsLabel.MatchString(input.CanaryService) {
		return errors.New("canary service is required when canary weight is positive")
	}
	return nil
}

type dynamicConfig struct {
	HTTP dynamicHTTP `json:"http"`
}

type dynamicHTTP struct {
	Routers  map[string]routerConfig  `json:"routers"`
	Services map[string]serviceConfig `json:"services"`
}

type routerConfig struct {
	Rule        string    `json:"rule"`
	EntryPoints []string  `json:"entryPoints"`
	Middlewares []string  `json:"middlewares,omitempty"`
	Service     string    `json:"service"`
	TLS         *struct{} `json:"tls,omitempty"`
}

type serviceConfig struct {
	LoadBalancer *loadBalancer     `json:"loadBalancer,omitempty"`
	Weighted     *weightedServices `json:"weighted,omitempty"`
}

type loadBalancer struct {
	Servers []server `json:"servers"`
}
type server struct {
	URL string `json:"url"`
}
type weightedServices struct {
	Services []weightedService `json:"services"`
}
type weightedService struct {
	Name   string `json:"name"`
	Weight int    `json:"weight"`
}

func RenderDynamicConfig(policy Policy, input RouteInput) ([]byte, error) {
	if err := policy.Validate(input); err != nil {
		return nil, err
	}
	key := input.Environment + "-" + strings.ReplaceAll(input.Host, ".", "-")
	services := map[string]serviceConfig{
		key + "-stable": {LoadBalancer: &loadBalancer{Servers: []server{{URL: fmt.Sprintf("http://%s:%d", input.BackendService, input.Port)}}}},
	}
	serviceName := key + "-stable"
	if input.CanaryWeight > 0 {
		services[key+"-canary"] = serviceConfig{LoadBalancer: &loadBalancer{Servers: []server{{URL: fmt.Sprintf("http://%s:%d", input.CanaryService, input.Port)}}}}
		serviceName = key + "-weighted"
		services[serviceName] = serviceConfig{Weighted: &weightedServices{Services: []weightedService{
			{Name: key + "-stable", Weight: input.StableWeight},
			{Name: key + "-canary", Weight: input.CanaryWeight},
		}}}
	}
	router := routerConfig{
		Rule:        fmt.Sprintf("Host(`%s`) && PathPrefix(`%s`)", input.Host, input.PathPrefix),
		EntryPoints: []string{"websecure"}, Middlewares: append([]string(nil), input.Middlewares...), Service: serviceName,
	}
	if input.TLS {
		router.TLS = &struct{}{}
	}
	sort.Strings(router.Middlewares)
	return json.MarshalIndent(dynamicConfig{HTTP: dynamicHTTP{Routers: map[string]routerConfig{key: router}, Services: services}}, "", "  ")
}

type Revision struct {
	Input     RouteInput
	Rendered  []byte
	AppliedAt time.Time
}

type RevisionStore interface {
	Current(context.Context, string) (Revision, bool, error)
	CompareAndSwap(context.Context, string, int64, Revision) (bool, error)
}

type ConfigApplier interface {
	Apply(context.Context, string, []byte) error
}

type AppliedChecker interface {
	WaitApplied(context.Context, RouteInput) error
}

type AuditSink interface {
	Record(context.Context, AuditEvent) error
}

type AuditEvent struct {
	Action            string
	RouteKey          string
	RouteVersion      int64
	ApplicationDigest string
	Owner             string
	OccurredAt        time.Time
}

type Publisher struct {
	policy  Policy
	store   RevisionStore
	applier ConfigApplier
	checker AppliedChecker
	audit   AuditSink
	now     func() time.Time
}

func NewPublisher(policy Policy, store RevisionStore, applier ConfigApplier, checker AppliedChecker, audit AuditSink) (*Publisher, error) {
	if store == nil || applier == nil || checker == nil || audit == nil {
		return nil, errors.New("store, applier, checker and audit are required")
	}
	return &Publisher{policy: policy, store: store, applier: applier, checker: checker, audit: audit, now: time.Now}, nil
}

// Publish has two separate success boundaries: CAS records the desired version,
// then WaitApplied proves that Traefik has observed it. A timeout after Apply is
// reported as unknown; callers must inspect provider state before retrying.
func (p *Publisher) Publish(ctx context.Context, routeKey string, expectedVersion int64, input RouteInput) error {
	rendered, err := RenderDynamicConfig(p.policy, input)
	if err != nil {
		return err
	}
	revision := Revision{Input: input, Rendered: rendered, AppliedAt: p.now()}
	swapped, err := p.store.CompareAndSwap(ctx, routeKey, expectedVersion, revision)
	if err != nil {
		return fmt.Errorf("save desired route: %w", err)
	}
	if !swapped {
		return errors.New("route version conflict")
	}
	if err := p.applier.Apply(ctx, routeKey, rendered); err != nil {
		return fmt.Errorf("desired route saved but provider write failed: %w", err)
	}
	if err := p.checker.WaitApplied(ctx, input); err != nil {
		return fmt.Errorf("provider write completed but apply result is unknown: %w", err)
	}
	return p.audit.Record(ctx, AuditEvent{Action: "publish", RouteKey: routeKey, RouteVersion: input.Version, ApplicationDigest: input.ApplicationDigest, Owner: input.Owner, OccurredAt: p.now()})
}

func (p *Publisher) Rollback(ctx context.Context, routeKey string, expectedVersion int64, previous Revision) error {
	rollback := previous
	rollback.Input.Version = expectedVersion + 1
	rollback.AppliedAt = p.now()
	swapped, err := p.store.CompareAndSwap(ctx, routeKey, expectedVersion, rollback)
	if err != nil || !swapped {
		return fmt.Errorf("rollback CAS failed: %w", err)
	}
	if err := p.applier.Apply(ctx, routeKey, previous.Rendered); err != nil {
		return fmt.Errorf("rollback desired state saved but provider write failed: %w", err)
	}
	if err := p.checker.WaitApplied(ctx, rollback.Input); err != nil {
		return fmt.Errorf("rollback apply result is unknown: %w", err)
	}
	return p.audit.Record(ctx, AuditEvent{Action: "rollback", RouteKey: routeKey, RouteVersion: rollback.Input.Version, ApplicationDigest: rollback.Input.ApplicationDigest, Owner: rollback.Input.Owner, OccurredAt: p.now()})
}

// AtomicFileApplier owns the file Provider artifact. Rename prevents Traefik
// from observing a half-written JSON document.
type AtomicFileApplier struct{ Directory string }

func (a AtomicFileApplier) Apply(ctx context.Context, routeKey string, rendered []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if filepath.Base(routeKey) != routeKey {
		return errors.New("route key must be a file-safe base name")
	}
	if err := os.MkdirAll(a.Directory, 0o750); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(a.Directory, routeKey+"-*.tmp")
	if err != nil {
		return err
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if err := temporary.Chmod(0o640); err != nil {
		temporary.Close()
		return err
	}
	if _, err := temporary.Write(rendered); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	return os.Rename(temporaryName, filepath.Join(a.Directory, routeKey+".json"))
}

type ProbeResult string

const (
	ProbeHealthy       ProbeResult = "healthy"
	ProbeRouterMissing ProbeResult = "router_missing"
	ProbeBackendFailed ProbeResult = "backend_connect_failed"
	ProbeNoEndpoint    ProbeResult = "no_available_endpoint"
	ProbeTLSFailed     ProbeResult = "tls_failed"
	ProbeUnknown       ProbeResult = "unknown"
)

func Probe(ctx context.Context, client *http.Client, target string) ProbeResult {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return ProbeUnknown
	}
	response, err := client.Do(request)
	if err != nil {
		var urlError *url.Error
		if errors.As(err, &urlError) {
			var operationError *net.OpError
			if errors.As(urlError.Err, &operationError) || strings.Contains(strings.ToLower(urlError.Err.Error()), "certificate") {
				return ProbeTLSFailed
			}
		}
		return ProbeUnknown
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusNotFound:
		return ProbeRouterMissing
	case http.StatusBadGateway:
		return ProbeBackendFailed
	case http.StatusServiceUnavailable:
		return ProbeNoEndpoint
	default:
		if response.StatusCode >= 200 && response.StatusCode < 400 {
			return ProbeHealthy
		}
		return ProbeUnknown
	}
}

type CanaryMetrics struct {
	Samples     int64
	SuccessRate float64
	ErrorRate   float64
	P95         time.Duration
}

func AllowCanaryStep(metrics *CanaryMetrics, minSamples int64, minSuccess, maxError float64, maxP95 time.Duration) error {
	if metrics == nil {
		return errors.New("canary metrics are missing; automatic traffic increase is forbidden")
	}
	if metrics.Samples < minSamples || metrics.SuccessRate < minSuccess || metrics.ErrorRate > maxError || metrics.P95 > maxP95 {
		return errors.New("canary observation window did not meet release thresholds")
	}
	return nil
}

// MemoryRevisionStore is useful for the classroom API and tests. A production
// adapter should map CompareAndSwap to etcd ModRevision or a database condition.
type MemoryRevisionStore struct {
	mu    sync.Mutex
	items map[string]Revision
}

func NewMemoryRevisionStore() *MemoryRevisionStore {
	return &MemoryRevisionStore{items: make(map[string]Revision)}
}

func (s *MemoryRevisionStore) Current(_ context.Context, key string) (Revision, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[key]
	return item, ok, nil
}

func (s *MemoryRevisionStore) CompareAndSwap(_ context.Context, key string, expectedVersion int64, next Revision) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists := s.items[key]
	if (!exists && expectedVersion != 0) || (exists && current.Input.Version != expectedVersion) {
		return false, nil
	}
	s.items[key] = next
	return true, nil
}

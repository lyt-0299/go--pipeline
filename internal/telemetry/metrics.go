package telemetry

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"

	"gitee.com/nanchu7653072/go--pipeline/internal/event"
	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
)

var _ pipeline.Observer = (*Metrics)(nil)
var _ event.PublisherObserver = (*Metrics)(nil)

// Metrics 拥有本进程的独立 Registry。不直接使用全局 DefaultRegisterer，
// 是为了让每个测试 App 都能创建自己的指标集，不会因重复注册而 panic。
type Metrics struct {
	registry *prometheus.Registry

	httpRequests *prometheus.CounterVec
	httpDuration *prometheus.HistogramVec
	httpInFlight prometheus.Gauge

	pipelineRuns         *prometheus.CounterVec
	pipelineStepDuration *prometheus.HistogramVec
	outboxDuration       *prometheus.HistogramVec
	pipelineQueueWait    *prometheus.HistogramVec
	pipelineQueued       prometheus.Gauge
	pipelineRunning      prometheus.Gauge
}

func New() *Metrics {
	registry := prometheus.NewRegistry()
	m := &Metrics{
		registry: registry,
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "go_pipeline", Subsystem: "http", Name: "requests_total",
			Help: "Total HTTP requests grouped by method, route template and status class.",
		}, []string{"method", "route", "status_class"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "go_pipeline", Subsystem: "http", Name: "request_duration_seconds",
			Help: "HTTP request duration in seconds grouped by method and route template.",
			// 运维 API 通常应在数十毫秒到数秒内完成，显式桶比默认值更贴合课堂 SLO。
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"method", "route"}),
		httpInFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "go_pipeline", Subsystem: "http", Name: "in_flight_requests",
			Help: "Current number of HTTP requests being processed.",
		}),
		pipelineRuns: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "go_pipeline", Subsystem: "pipeline", Name: "runs_finished_total",
			Help: "Finished pipeline runs grouped by terminal result.",
		}, []string{"result"}),
		pipelineStepDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "go_pipeline", Subsystem: "pipeline", Name: "step_duration_seconds",
			Help: "Pipeline step execution duration grouped by stable kind and result.",
			// Worker 的单步预算是 2 分钟；最后一个普通桶必须覆盖这一量级，
			// 否则慢步骤几乎都会只落入 +Inf，无法估算高分位延迟。
			Buckets: prometheus.ExponentialBuckets(0.01, 2, 15),
		}, []string{"kind", "result"}),
		outboxDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "go_pipeline", Subsystem: "outbox", Name: "publish_duration_seconds",
			Help:    "Outbox publish duration grouped by the bounded delivery result.",
			Buckets: prometheus.ExponentialBuckets(0.01, 2, 11),
		}, []string{"result"}),
		pipelineQueueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "go_pipeline", Subsystem: "pipeline", Name: "queue_wait_seconds",
			Help:    "Time from persisted queued state until a worker claims the step.",
			Buckets: prometheus.ExponentialBuckets(0.01, 2, 14),
		}, []string{"kind"}),
		pipelineQueued:  prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "go_pipeline", Subsystem: "pipeline", Name: "queued_runs", Help: "Current queued pipeline runs."}),
		pipelineRunning: prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "go_pipeline", Subsystem: "pipeline", Name: "running_runs", Help: "Current running pipeline runs."}),
	}
	registry.MustRegister(
		m.httpRequests, m.httpDuration, m.httpInFlight,
		m.pipelineRuns, m.pipelineStepDuration, m.pipelineQueueWait, m.pipelineQueued, m.pipelineRunning, m.outboxDuration,
		// Go 运行时和进程指标帮助分辨业务变慢是否与 GC、goroutine、CPU 有关。
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		// 指标收集失败时返回 500，让 Prometheus 的 up 指标能够显示抓取异常。
		ErrorHandling: promhttp.HTTPErrorOnError,
	})
}

func (m *Metrics) HTTPStarted() { m.httpInFlight.Inc() }
func (m *Metrics) HTTPFinished(method, route string, status int, duration time.Duration) {
	m.httpInFlight.Dec()
	if route == "" {
		// 未匹配路由统一叫做 unknown，不使用用户输入的原始 URL，
		// 否则 /unknown/1、/unknown/2 会生成无穷多时序。
		route = "unknown"
	}
	class := strconv.Itoa(status/100) + "xx"
	m.httpRequests.WithLabelValues(method, route, class).Inc()
	m.httpDuration.WithLabelValues(method, route).Observe(duration.Seconds())
}

// StepFinished 和 RunFinished 满足 pipeline.Observer。观测代码不返回 error，
// 因为指标记录失败不应改变已经完成的流水线业务结果。
func (m *Metrics) StepFinished(kind, result string, duration time.Duration) {
	m.pipelineStepDuration.WithLabelValues(kind, result).Observe(duration.Seconds())
}

func (m *Metrics) RunFinished(result string) {
	m.pipelineRuns.WithLabelValues(result).Inc()
}

func (m *Metrics) OutboxFinished(result string, duration time.Duration) {
	m.outboxDuration.WithLabelValues(result).Observe(duration.Seconds())
}

func (m *Metrics) QueueObserved(kind string, queueWait time.Duration, queued, running int64) {
	m.pipelineQueueWait.WithLabelValues(kind).Observe(queueWait.Seconds())
	m.pipelineQueued.Set(float64(queued))
	m.pipelineRunning.Set(float64(running))
}

// Gather 只用于单元测试精确检查指标，生产抓取走 Handler。
func (m *Metrics) Gather() ([]*dto.MetricFamily, error) { return m.registry.Gather() }

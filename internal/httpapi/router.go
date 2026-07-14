package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"gitee.com/nanchu7653072/go--pipeline/internal/buildinfo"
	"gitee.com/nanchu7653072/go--pipeline/internal/job"
	"gitee.com/nanchu7653072/go--pipeline/internal/kube"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
	"gitee.com/nanchu7653072/go--pipeline/internal/telemetry"
)

const (
	userIDKey    = "identity.user_id"
	requestIDKey = "request.id"
)

type Server struct {
	rbac      *rbac.Service
	nodes     *node.Service
	jobs      *job.Service
	kube      *kube.Runner
	pipelines *pipeline.Service
	metrics   *telemetry.Metrics
	readiness Readiness
	version   buildinfo.Info
	logger    *slog.Logger
}

type Readiness interface {
	Check(context.Context) error
}

func New(
	rbacService *rbac.Service,
	nodeService *node.Service,
	jobService *job.Service,
	kubeRunner *kube.Runner,
	pipelineService *pipeline.Service,
	metrics *telemetry.Metrics,
	readiness Readiness,
	version buildinfo.Info,
	logger *slog.Logger,
) *Server {
	return &Server{
		rbac: rbacService, nodes: nodeService, jobs: jobService,
		kube: kubeRunner, pipelines: pipelineService, metrics: metrics,
		readiness: readiness, version: version, logger: logger,
	}
}

func (s *Server) Router() http.Handler {
	router := gin.New()
	// 中间件按注册顺序进入、反向退出：requestID 先准备关联编号，日志才能在请求
	// 完成后带上同一个编号；Recovery 则兜住后续 Handler 的意外 panic。
	// metrics 最先进入、最后退出；内层 Recovery 把 panic 转成 500 后，
	// metrics 才读取最终状态，避免把已失败请求误记为 200。
	router.Use(s.metricsMiddleware(), s.requestID(), s.requestLog(), gin.Recovery())
	router.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "service": "go-pipeline"})
	})
	router.GET("/readyz", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), time.Second)
		defer cancel()
		if s.readiness == nil {
			s.logger.Error("readiness checker is not configured")
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not_ready"})
			return
		}
		if err := s.readiness.Check(ctx); err != nil {
			s.logger.Warn("readiness check failed", "error", err)
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not_ready"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ready"})
	})
	router.GET("/version", func(c *gin.Context) { c.JSON(http.StatusOK, s.version) })
	// /metrics 是 Prometheus 拉取端点，不使用课堂 X-User-ID。
	// 生产应通过独立管理端口、NetworkPolicy 或网关限制访问。
	router.GET("/metrics", gin.WrapH(s.metrics.Handler()))

	api := router.Group("/api/v1")
	api.Use(s.devIdentity())
	api.GET("/me/permissions", s.myPermissions)
	api.GET("/me/decision", s.myDecision)
	api.PUT("/roles/:id/scopes", s.require("rbac:grant"), s.replaceRoleScopes)
	api.GET("/nodes", s.require("node:read"), s.listNodes)
	api.POST("/nodes", s.require("node:write"), s.createNode)
	api.POST("/nodes/:id/heartbeat", s.require("node:write"), s.heartbeatNode)
	api.GET("/jobs", s.require("job:read"), s.listJobs)
	api.GET("/jobs/:id", s.require("job:read"), s.getJob)
	api.POST("/jobs", s.require("job:submit"), s.submitJob)
	api.GET("/kube/namespaces/:namespace/deployments",
		s.require("k8s:deployment:list"), s.listDeployments)
	api.PATCH("/kube/namespaces/:namespace/deployments/:name/image",
		s.require("k8s:deployment:patch"), s.updateDeploymentImage)
	api.GET("/pipelines", s.require("pipeline:read"), s.listPipelines)
	api.POST("/pipelines", s.require("pipeline:write"), s.createPipeline)
	api.POST("/pipelines/:id/runs", s.require("pipeline:run"), s.startPipelineRun)
	api.POST("/release-runs", s.require("pipeline:run"), s.startReleaseRun)
	api.GET("/pipeline-runs/:id", s.require("pipeline:read"), s.getPipelineRun)
	return router
}

func (s *Server) metricsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		// 抓取请求本身不进入业务 HTTP 指标，否则每次 scrape 都会让
		// in-flight 至少为 1，并制造自反馈时序。
		if c.Request.URL.Path == "/metrics" {
			c.Next()
			return
		}
		started := time.Now()
		s.metrics.HTTPStarted()
		defer func() {
			// FullPath 和 Status 必须在 c.Next 返回后读取；defer 的普通函数参数
			// 会在注册 defer 时求值，那样会把最终状态和路由模板读早。
			s.metrics.HTTPFinished(
				c.Request.Method, c.FullPath(), c.Writer.Status(), time.Since(started),
			)
		}()
		c.Next()
	}
}

func (s *Server) myPermissions(c *gin.Context) {
	codes, err := s.rbac.PermissionCodes(c.Request.Context(), currentUserID(c))
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": gin.H{"codes": codes}})
}

func (s *Server) myDecision(c *gin.Context) {
	// HTTP 层只负责“取参数、调用用例、写响应”。权限规则留在 Service，
	// 这样将来增加 gRPC 接口时不必复制一份授权逻辑。
	decision, err := s.rbac.Decide(
		c.Request.Context(),
		currentUserID(c),
		c.Query("permission"),
		c.Query("resource"),
	)
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": decision})
}

func (s *Server) replaceRoleScopes(c *gin.Context) {
	roleID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || roleID == 0 {
		s.writeError(c, fmt.Errorf("%w: invalid role id", rbac.ErrInvalidArgument))
		return
	}
	var input rbac.ReplaceRoleScopesInput
	if err := c.ShouldBindJSON(&input); err != nil {
		s.writeError(c, fmt.Errorf("%w: invalid json payload", rbac.ErrInvalidArgument))
		return
	}
	if err := s.rbac.ReplaceRoleScopes(c.Request.Context(), uint(roleID), input); err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": gin.H{"updated": true}})
}

func (s *Server) require(permission string) gin.HandlerFunc {
	return func(c *gin.Context) {
		// 认证在前一个中间件确认“是谁”，这里才判断“能否执行动作”。
		// 依赖故障返回 500；只有查询成功且确实没有权限时才返回 403。
		allowed, err := s.rbac.HasPermission(c.Request.Context(), currentUserID(c), permission)
		if err != nil {
			s.writeError(c, err)
			c.Abort()
			return
		}
		if !allowed {
			c.JSON(http.StatusForbidden, gin.H{"error": gin.H{
				"code": "FORBIDDEN", "message": "permission denied", "request_id": requestID(c),
			}})
			c.Abort()
			return
		}
		c.Next()
	}
}

func (s *Server) devIdentity() gin.HandlerFunc {
	return func(c *gin.Context) {
		// 这是阶段化教学替身，不是生产认证：它模拟上游 Token 中间件已经验证签名，
		// 并把可信 user_id 放入 Context。客户端自报身份在生产环境是不安全的。
		raw := strings.TrimSpace(c.GetHeader("X-User-ID"))
		userID, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || userID == 0 {
			c.JSON(http.StatusUnauthorized, gin.H{"error": gin.H{
				"code":       "UNAUTHENTICATED",
				"message":    "development identity requires a positive X-User-ID header",
				"request_id": requestID(c),
			}})
			c.Abort()
			return
		}
		c.Set(userIDKey, uint(userID))
		c.Next()
	}
}

func currentUserID(c *gin.Context) uint {
	value, _ := c.Get(userIDKey)
	userID, _ := value.(uint)
	return userID
}

func (s *Server) requestID() gin.HandlerFunc {
	return func(c *gin.Context) {
		// 允许网关传入关联编号，便于跨服务查日志；没有时由当前服务生成。
		// 限制长度可以避免恶意请求把超长 Header 写进日志。
		requestID := strings.TrimSpace(c.GetHeader("X-Request-ID"))
		if requestID == "" || len(requestID) > 64 {
			requestID = newRequestID()
		}
		c.Set(requestIDKey, requestID)
		c.Header("X-Request-ID", requestID)
		c.Next()
	}
}

func newRequestID() string {
	var data [16]byte
	if _, err := rand.Read(data[:]); err == nil {
		return hex.EncodeToString(data[:])
	}
	// crypto/rand 极少失败；降级值仍保证有可搜索编号，且不让一次普通请求崩溃。
	return fmt.Sprintf("fallback-%d", time.Now().UnixNano())
}

func (s *Server) requestLog() gin.HandlerFunc {
	return func(c *gin.Context) {
		started := time.Now()
		c.Next()
		s.logger.Info("http request",
			"request_id", requestID(c),
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"duration_ms", time.Since(started).Milliseconds(),
		)
	}
}

func (s *Server) writeError(c *gin.Context, err error) {
	// 对客户端只暴露稳定错误码和安全信息，完整底层错误留在服务端日志中。
	status := http.StatusInternalServerError
	code := "INTERNAL"
	message := "internal server error"
	switch {
	case errors.Is(err, context.Canceled):
		status, code, message = 499, "CANCELED", "request canceled"
	case errors.Is(err, errJobPayloadTooLarge):
		status, code, message = http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "job payload is too large"
	case errors.Is(err, errKubePayloadTooLarge):
		status, code, message = http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "kubernetes payload is too large"
	case errors.Is(err, errPipelinePayloadTooLarge):
		status, code, message = http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "pipeline payload is too large"
	case errors.Is(err, rbac.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()
	case errors.Is(err, node.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()
	case errors.Is(err, job.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()
	case errors.Is(err, kube.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", "invalid kubernetes request"
		var apiError *kube.APIError
		if !errors.As(err, &apiError) {
			// Runner 的本地校验文案来自受控字符串；API Server cause 只写日志。
			message = err.Error()
		}
	case errors.Is(err, kube.ErrContainerNotFound):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", "deployment container not found"
	case errors.Is(err, pipeline.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()
	case errors.Is(err, rbac.ErrRoleNotFound):
		status, code, message = http.StatusNotFound, "NOT_FOUND", "role not found"
	case errors.Is(err, node.ErrNotFound):
		status, code, message = http.StatusNotFound, "NOT_FOUND", "node not found"
	case errors.Is(err, job.ErrNotFound):
		status, code, message = http.StatusNotFound, "NOT_FOUND", "job not found"
	case errors.Is(err, pipeline.ErrNotFound):
		status, code, message = http.StatusNotFound, "NOT_FOUND", "pipeline resource not found"
	case errors.Is(err, kube.ErrNotFound):
		status, code, message = http.StatusNotFound, "NOT_FOUND", "kubernetes resource not found"
	case errors.Is(err, kube.ErrResourceExpired):
		status, code, message = http.StatusGone, "KUBERNETES_RESOURCE_EXPIRED", "kubernetes list snapshot expired; refresh the list"
	case errors.Is(err, node.ErrConflict):
		status, code, message = http.StatusConflict, "CONFLICT", "node already exists"
	case errors.Is(err, node.ErrForbidden):
		status, code, message = http.StatusForbidden, "FORBIDDEN", "node access forbidden"
	case errors.Is(err, job.ErrForbidden):
		status, code, message = http.StatusForbidden, "FORBIDDEN", "job access forbidden"
	case errors.Is(err, pipeline.ErrForbidden):
		status, code, message = http.StatusForbidden, "FORBIDDEN", "pipeline access forbidden"
	case errors.Is(err, kube.ErrConflict):
		status, code, message = http.StatusConflict, "CONFLICT", "kubernetes resource changed concurrently"
	case errors.Is(err, pipeline.ErrConflict):
		status, code, message = http.StatusConflict, "CONFLICT", "pipeline state conflict"
	case errors.Is(err, kube.ErrUnavailable):
		status, code, message = http.StatusServiceUnavailable, "KUBERNETES_UNAVAILABLE", "kubernetes integration is disabled"
	case errors.Is(err, kube.ErrRateLimited):
		status, code, message = http.StatusServiceUnavailable, "KUBERNETES_RATE_LIMITED", "kubernetes api is busy"
	case errors.Is(err, kube.ErrTimeout):
		status, code, message = http.StatusGatewayTimeout, "KUBERNETES_TIMEOUT", "kubernetes api request timed out"
	case errors.Is(err, kube.ErrUnauthorized), errors.Is(err, kube.ErrForbidden), errors.Is(err, kube.ErrDependency):
		status, code, message = http.StatusBadGateway, "KUBERNETES_API_ERROR", "kubernetes api request failed"
	}
	var kubeAPIError *kube.APIError
	if status >= 500 || errors.As(err, &kubeAPIError) {
		s.logger.Error("request failed", "error", err)
	}
	c.JSON(status, gin.H{"error": gin.H{
		"code": code, "message": message, "request_id": requestID(c),
	}})
}

func requestID(c *gin.Context) string {
	value, _ := c.Get(requestIDKey)
	id, _ := value.(string)
	return id
}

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

	"gitee.com/nanchu7653072/go--pipeline/internal/audit"
	"gitee.com/nanchu7653072/go--pipeline/internal/buildinfo"
	"gitee.com/nanchu7653072/go--pipeline/internal/job"
	"gitee.com/nanchu7653072/go--pipeline/internal/kube"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
	"gitee.com/nanchu7653072/go--pipeline/internal/telemetry"
)

type ReadinessChecker interface {
	Ready(context.Context) error
}

const (
	userIDKey            = "identity.user_id"
	requestIDKey         = "request.id"
	auditActionKey       = "audit.action"
	auditResourceTypeKey = "audit.resource_type"
	auditResourceIDKey   = "audit.resource_id"
)

type Server struct {
	rbac      *rbac.Service
	nodes     *node.Service
	audit     *audit.Service
	jobs      *job.Service
	kube      *kube.Service
	pipelines *pipeline.Service
	metrics   *telemetry.Metrics
	readiness ReadinessChecker
	logger    *slog.Logger
}

func New(rbacService *rbac.Service, nodeService *node.Service, auditService *audit.Service, jobService *job.Service, kubeService *kube.Service, pipelineService *pipeline.Service, metrics *telemetry.Metrics, readiness ReadinessChecker, logger *slog.Logger) *Server {
	return &Server{rbac: rbacService, nodes: nodeService, audit: auditService, jobs: jobService, kube: kubeService, pipelines: pipelineService, metrics: metrics, readiness: readiness, logger: logger}
}

func (s *Server) Router() http.Handler {
	router := gin.New()
	// 中间件按注册顺序进入、反向退出：requestID 先准备关联编号，日志才能在请求
	// 完成后带上同一个编号；Recovery 则兜住后续 Handler 的意外 panic。
	// auditRequest 放在 Recovery 之前：内部 Handler 即使 panic，Recovery 写完 500 后，
	// auditRequest 仍能看到最终状态并记录失败结果。
	router.Use(s.metricsMiddleware(), s.requestID(), s.requestLog(), s.auditRequest(), gin.Recovery())
	router.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "service": "go-pipeline"})
	})
	router.GET("/readyz", func(c *gin.Context) {
		if err := s.readiness.Ready(c.Request.Context()); err != nil {
			s.logger.Warn("readiness check failed", "error", err)
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not_ready", "database": "unavailable"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ready", "database": "ok"})
	})
	router.GET("/version", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"data": buildinfo.Current()})
	})
	// /metrics 是 Prometheus 拉取端点，不使用课堂 X-User-ID。
	// 生产应通过独立管理端口、NetworkPolicy 或网关限制访问。
	router.GET("/metrics", gin.WrapH(s.metrics.Handler()))

	api := router.Group("/api/v1")
	api.Use(s.devIdentity())
	api.GET("/me/permissions", s.myPermissions)
	api.GET("/me/decision", s.myDecision)
	api.PUT("/roles/:id/scopes", s.withAudit("rbac.scope.replace", "role"), s.require("rbac:grant"), s.replaceRoleScopes)
	api.GET("/nodes", s.require("node:read"), s.listNodes)
	api.POST("/nodes", s.withAudit("node.create", "node"), s.require("node:write"), s.createNode)
	api.POST("/nodes/:id/heartbeat", s.require("node:write"), s.heartbeatNode)
	api.GET("/audit/events", s.require("audit:read"), s.listAuditEvents)
	api.GET("/jobs", s.require("job:read"), s.listJobs)
	api.GET("/jobs/:id", s.require("job:read"), s.getJob)
	api.POST("/jobs", s.withAudit("job.submit", "job"), s.require("job:submit"), s.submitJob)
	api.GET("/kube/namespaces/:namespace/deployments", s.require("kube:read"), s.listDeployments)
	api.GET("/pipelines", s.require("pipeline:read"), s.listPipelines)
	api.POST("/pipelines", s.withAudit("pipeline.create", "pipeline"), s.require("pipeline:write"), s.createPipeline)
	api.POST("/pipelines/:id/runs", s.withAudit("pipeline.run", "pipeline_run"), s.require("pipeline:run"), s.startPipelineRun)
	api.GET("/pipeline-runs/:id", s.require("pipeline:read"), s.getPipelineRun)
	return router
}

func (s *Server) metricsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		started := time.Now()
		s.metrics.HTTPStarted()
		c.Next()
		// FullPath 返回 /jobs/:id 这样的路由模板，而不是带真实 ID 的 URL。
		// 这是防止 Prometheus 高基数时序的最重要边界之一。
		s.metrics.HTTPFinished(c.Request.Method, c.FullPath(), c.Writer.Status(), time.Since(started))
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
		if requestID == "" || len(requestID) > 128 {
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
	case errors.Is(err, rbac.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()
	case errors.Is(err, node.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()
	case errors.Is(err, audit.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()
	case errors.Is(err, job.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()
	case errors.Is(err, kube.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()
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
	case errors.Is(err, node.ErrConflict):
		status, code, message = http.StatusConflict, "CONFLICT", "node already exists"
	case errors.Is(err, node.ErrForbidden):
		status, code, message = http.StatusForbidden, "FORBIDDEN", "node access forbidden"
	case errors.Is(err, job.ErrForbidden):
		status, code, message = http.StatusForbidden, "FORBIDDEN", "job access forbidden"
	case errors.Is(err, pipeline.ErrForbidden):
		status, code, message = http.StatusForbidden, "FORBIDDEN", "pipeline access forbidden"
	case errors.Is(err, kube.ErrUnavailable):
		status, code, message = http.StatusServiceUnavailable, "KUBERNETES_UNAVAILABLE", "kubernetes integration is disabled"
	case errors.Is(err, kube.ErrDependency):
		status, code, message = http.StatusBadGateway, "KUBERNETES_API_ERROR", "kubernetes api request failed"
	}
	if status >= 500 {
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

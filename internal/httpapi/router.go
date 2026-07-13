package httpapi

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"gitee.com/nanchu7653072/go--pipeline/internal/rbac"
)

const userIDKey = "identity.user_id"

type Server struct {
	rbac   *rbac.Service
	logger *slog.Logger
}

func New(rbacService *rbac.Service, logger *slog.Logger) *Server {
	return &Server{rbac: rbacService, logger: logger}
}

func (s *Server) Router() http.Handler {
	router := gin.New()
	router.Use(gin.Recovery(), s.requestLog())
	router.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "service": "go-pipeline"})
	})

	api := router.Group("/api/v1")
	api.Use(s.devIdentity())
	api.GET("/me/permissions", s.myPermissions)
	api.GET("/me/decision", s.myDecision)
	api.PUT("/roles/:id/scopes", s.require("rbac:grant"), s.replaceRoleScopes)
	return router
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
		allowed, err := s.rbac.HasPermission(c.Request.Context(), currentUserID(c), permission)
		if err != nil {
			s.writeError(c, err)
			c.Abort()
			return
		}
		if !allowed {
			c.JSON(http.StatusForbidden, gin.H{"error": gin.H{
				"code": "FORBIDDEN", "message": "permission denied",
			}})
			c.Abort()
			return
		}
		c.Next()
	}
}

func (s *Server) devIdentity() gin.HandlerFunc {
	return func(c *gin.Context) {
		raw := strings.TrimSpace(c.GetHeader("X-User-ID"))
		userID, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || userID == 0 {
			c.JSON(http.StatusUnauthorized, gin.H{"error": gin.H{
				"code":    "UNAUTHENTICATED",
				"message": "development identity requires a positive X-User-ID header",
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

func (s *Server) requestLog() gin.HandlerFunc {
	return func(c *gin.Context) {
		started := time.Now()
		c.Next()
		s.logger.Info("http request",
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"duration_ms", time.Since(started).Milliseconds(),
		)
	}
}

func (s *Server) writeError(c *gin.Context, err error) {
	status := http.StatusInternalServerError
	code := "INTERNAL"
	message := "internal server error"
	switch {
	case errors.Is(err, rbac.ErrInvalidArgument):
		status, code, message = http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()
	case errors.Is(err, rbac.ErrRoleNotFound):
		status, code, message = http.StatusNotFound, "NOT_FOUND", "role not found"
	}
	if status >= 500 {
		s.logger.Error("request failed", "error", err)
	}
	c.JSON(status, gin.H{"error": gin.H{"code": code, "message": message}})
}

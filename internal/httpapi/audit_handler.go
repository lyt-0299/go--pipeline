package httpapi

import (
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"gitee.com/nanchu7653072/go--pipeline/internal/audit"
)

func (s *Server) withAudit(action, resourceType string) gin.HandlerFunc {
	return func(c *gin.Context) {
		// 这里只声明当前路由的审计语义；真正记录由最外层 auditRequest 统一完成。
		// 它排在 require 前面，因此动作权限拒绝也会形成 failed 审计事件。
		c.Set(auditActionKey, action)
		c.Set(auditResourceTypeKey, resourceType)
		c.Next()
	}
}

func (s *Server) auditRequest() gin.HandlerFunc {
	return func(c *gin.Context) {
		started := time.Now()
		c.Next()

		action := c.GetString(auditActionKey)
		if action == "" {
			return
		}
		result := audit.ResultSuccess
		if c.Writer.Status() >= http.StatusBadRequest {
			result = audit.ResultFailed
		}
		resourceID := c.GetString(auditResourceIDKey)
		if resourceID == "" {
			resourceID = c.Param("id")
		}
		if err := s.audit.Record(c.Request.Context(), audit.RecordInput{
			RequestID: requestID(c), ActorID: currentUserID(c), Action: action,
			ResourceType: c.GetString(auditResourceTypeKey), ResourceID: resourceID,
			Method: c.Request.Method, Path: c.FullPath(), Result: result,
			StatusCode: c.Writer.Status(), DurationMS: time.Since(started).Milliseconds(),
			ClientIP: c.ClientIP(), UserAgent: c.Request.UserAgent(),
		}); err != nil {
			// 响应已经代表业务结果，审计写失败不能把 201 改成 500；必须打错误日志并告警。
			s.logger.Error("record audit event", "request_id", requestID(c), "action", action, "error", err)
		}
	}
}

func (s *Server) listAuditEvents(c *gin.Context) {
	actorID, _ := strconv.ParseUint(c.Query("actor_id"), 10, 64)
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	size, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))
	result, err := s.audit.List(c.Request.Context(), audit.Filter{
		ActorID: uint(actorID), Action: c.Query("action"), Result: c.Query("result"),
		Page: page, Size: size,
	})
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": result})
}

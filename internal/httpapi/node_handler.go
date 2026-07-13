package httpapi

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"gitee.com/nanchu7653072/go--pipeline/internal/node"
)

func (s *Server) listNodes(c *gin.Context) {
	items, err := s.nodes.List(c.Request.Context(), currentUserID(c), node.ListQuery{
		Environment: c.Query("environment"),
		Keyword:     c.Query("keyword"),
	})
	if err != nil {
		s.writeError(c, err)
		return
	}
	// 即使没有可见节点也返回 []，而不是 null。前端可以稳定地直接遍历。
	c.JSON(http.StatusOK, gin.H{"data": gin.H{"items": items, "total": len(items)}})
}

func (s *Server) createNode(c *gin.Context) {
	var input node.CreateInput
	if err := c.ShouldBindJSON(&input); err != nil {
		s.writeError(c, fmt.Errorf("%w: invalid node payload", node.ErrInvalidArgument))
		return
	}
	item, err := s.nodes.Create(c.Request.Context(), currentUserID(c), input)
	if err != nil {
		s.writeError(c, err)
		return
	}
	// 创建路由的 URL 中还没有新 ID，显式交给外层审计中间件，避免审计事实缺少资源定位。
	c.Set(auditResourceIDKey, strconv.FormatUint(uint64(item.ID), 10))
	c.JSON(http.StatusCreated, gin.H{"data": item})
}

func (s *Server) heartbeatNode(c *gin.Context) {
	nodeID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || nodeID == 0 {
		s.writeError(c, fmt.Errorf("%w: invalid node id", node.ErrInvalidArgument))
		return
	}
	var input node.HeartbeatInput
	if err := c.ShouldBindJSON(&input); err != nil {
		s.writeError(c, fmt.Errorf("%w: invalid heartbeat payload", node.ErrInvalidArgument))
		return
	}
	if err := s.nodes.Heartbeat(c.Request.Context(), currentUserID(c), uint(nodeID), input); err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": gin.H{"updated": true}})
}

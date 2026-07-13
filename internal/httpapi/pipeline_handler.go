package httpapi

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
)

func (s *Server) createPipeline(c *gin.Context) {
	var input pipeline.CreateDefinitionInput
	if err := c.ShouldBindJSON(&input); err != nil {
		s.writeError(c, fmt.Errorf("%w: invalid pipeline payload", pipeline.ErrInvalidArgument))
		return
	}
	item, err := s.pipelines.CreateDefinition(c.Request.Context(), currentUserID(c), input)
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.Set(auditResourceIDKey, strconv.FormatUint(uint64(item.ID), 10))
	c.JSON(http.StatusCreated, gin.H{"data": item})
}

func (s *Server) listPipelines(c *gin.Context) {
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	size, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))
	result, err := s.pipelines.ListDefinitions(c.Request.Context(), currentUserID(c), page, size)
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": result})
}

func (s *Server) startPipelineRun(c *gin.Context) {
	definitionID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || definitionID == 0 {
		s.writeError(c, fmt.Errorf("%w: invalid pipeline id", pipeline.ErrInvalidArgument))
		return
	}
	item, err := s.pipelines.StartRun(c.Request.Context(), currentUserID(c), uint(definitionID), requestID(c))
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.Set(auditResourceIDKey, strconv.FormatUint(uint64(item.ID), 10))
	// 和异步 Job 一样，202 只表示 Run 已持久化为 queued，不代表步骤成功。
	c.JSON(http.StatusAccepted, gin.H{"data": item})
}

func (s *Server) getPipelineRun(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		s.writeError(c, fmt.Errorf("%w: invalid pipeline run id", pipeline.ErrInvalidArgument))
		return
	}
	item, err := s.pipelines.GetRun(c.Request.Context(), currentUserID(c), uint(id))
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": item})
}

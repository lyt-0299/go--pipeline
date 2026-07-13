package httpapi

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"gitee.com/nanchu7653072/go--pipeline/internal/job"
)

func (s *Server) submitJob(c *gin.Context) {
	var input job.SubmitInput
	if err := c.ShouldBindJSON(&input); err != nil {
		s.writeError(c, fmt.Errorf("%w: invalid job payload", job.ErrInvalidArgument))
		return
	}
	item, err := s.jobs.Submit(c.Request.Context(), currentUserID(c), requestID(c), input)
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.Set(auditResourceIDKey, strconv.FormatUint(uint64(item.ID), 10))
	// 202 表示任务已被接受但尚未完成；客户端随后轮询详情或未来订阅事件。
	c.JSON(http.StatusAccepted, gin.H{"data": item})
}

func (s *Server) getJob(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		s.writeError(c, fmt.Errorf("%w: invalid job id", job.ErrInvalidArgument))
		return
	}
	item, err := s.jobs.Get(c.Request.Context(), currentUserID(c), uint(id))
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": item})
}

func (s *Server) listJobs(c *gin.Context) {
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	size, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))
	result, err := s.jobs.List(c.Request.Context(), currentUserID(c), c.Query("status"), page, size)
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": result})
}

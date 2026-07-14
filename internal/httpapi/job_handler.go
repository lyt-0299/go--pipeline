package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"gitee.com/nanchu7653072/go--pipeline/internal/job"
)

const maxSubmitJobBodyBytes int64 = 16 << 10

var errJobPayloadTooLarge = errors.New("job payload is too large")

func (s *Server) submitJob(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxSubmitJobBodyBytes)
	var input job.SubmitInput
	if err := c.ShouldBindJSON(&input); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.writeError(c, errJobPayloadTooLarge)
			return
		}
		s.writeError(c, fmt.Errorf("%w: invalid job payload", job.ErrInvalidArgument))
		return
	}
	item, err := s.jobs.Submit(c.Request.Context(), currentUserID(c), requestID(c), input)
	if err != nil {
		s.writeError(c, err)
		return
	}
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
	page, err := positiveInt(c.Query("page"), 1, 1_000_000)
	if err != nil {
		s.writeError(c, fmt.Errorf("%w: page %v", job.ErrInvalidArgument, err))
		return
	}
	size, err := positiveInt(c.Query("page_size"), 20, 100)
	if err != nil {
		s.writeError(c, fmt.Errorf("%w: page_size %v", job.ErrInvalidArgument, err))
		return
	}
	result, err := s.jobs.List(c.Request.Context(), currentUserID(c), c.Query("status"), page, size)
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": result})
}

func positiveInt(raw string, fallback, maximum int) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 || maximum > 0 && value > maximum {
		return 0, fmt.Errorf("must be a positive integer")
	}
	return value, nil
}

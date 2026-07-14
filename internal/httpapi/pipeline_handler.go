package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"gitee.com/nanchu7653072/go--pipeline/internal/pipeline"
)

const maxPipelineBodyBytes int64 = 16 << 10

var errPipelinePayloadTooLarge = errors.New("pipeline payload is too large")

func (s *Server) createPipeline(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxPipelineBodyBytes)
	var input pipeline.CreateDefinitionInput
	if err := decodePipelineJSON(c.Request.Body, &input); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.writeError(c, errPipelinePayloadTooLarge)
			return
		}
		s.writeError(c, fmt.Errorf("%w: invalid pipeline payload", pipeline.ErrInvalidArgument))
		return
	}
	item, err := s.pipelines.CreateDefinition(c.Request.Context(), currentUserID(c), input)
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, gin.H{"data": item})
}

func (s *Server) listPipelines(c *gin.Context) {
	page, err := positiveInt(c.Query("page"), 1, 1_000_000)
	if err != nil {
		s.writeError(c, fmt.Errorf("%w: invalid page", pipeline.ErrInvalidArgument))
		return
	}
	size, err := positiveInt(c.Query("page_size"), 20, 100)
	if err != nil {
		s.writeError(c, fmt.Errorf("%w: invalid page_size", pipeline.ErrInvalidArgument))
		return
	}
	result, err := s.pipelines.ListDefinitions(c.Request.Context(), currentUserID(c), page, size)
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": result})
}

func (s *Server) startReleaseRun(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxPipelineBodyBytes)
	var input pipeline.StartReleaseRunInput
	if err := decodePipelineJSON(c.Request.Body, &input); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.writeError(c, errPipelinePayloadTooLarge)
			return
		}
		s.writeError(c, fmt.Errorf("%w: invalid release run payload", pipeline.ErrInvalidArgument))
		return
	}
	item, _, err := s.pipelines.StartReleaseRun(
		c.Request.Context(), currentUserID(c), requestID(c), input,
	)
	if err != nil {
		s.writeError(c, err)
		return
	}
	// 重放同一 external_key 也返回 202 和同一 Run；调用方不需要猜本次是否创建。
	c.JSON(http.StatusAccepted, gin.H{"data": item})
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

func decodePipelineJSON(body io.Reader, target any) error {
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("multiple json values")
		}
		return err
	}
	return nil
}

package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"gitee.com/nanchu7653072/go--pipeline/internal/kube"
)

const maxKubeUpdateBodyBytes int64 = 16 << 10

var errKubePayloadTooLarge = errors.New("kubernetes payload is too large")

func (s *Server) listDeployments(c *gin.Context) {
	if !s.authorizeKubeEnvironment(c, "k8s:deployment:list") {
		return
	}
	limit, err := parseKubeLimit(c.Query("limit"))
	if err != nil {
		s.writeError(c, err)
		return
	}
	page, err := s.kube.ListDeployments(c.Request.Context(), kube.ListDeploymentsInput{
		Namespace: c.Param("namespace"), LabelSelector: c.Query("label_selector"),
		Limit: limit, Continue: c.Query("continue"),
	})
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": page})
}

func (s *Server) updateDeploymentImage(c *gin.Context) {
	if !s.authorizeKubeEnvironment(c, "k8s:deployment:patch") {
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxKubeUpdateBodyBytes)
	input := kube.UpdateDeploymentImageInput{Namespace: c.Param("namespace"), Name: c.Param("name")}
	if err := decodeKubeJSON(c.Request.Body, &input); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.writeError(c, errKubePayloadTooLarge)
			return
		}
		s.writeError(c, fmt.Errorf("%w: invalid json payload", kube.ErrInvalidArgument))
		return
	}
	result, err := s.kube.UpdateDeploymentImage(c.Request.Context(), input)
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": result})
}

func decodeKubeJSON(body io.Reader, target any) error {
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

func (s *Server) authorizeKubeEnvironment(c *gin.Context, permission string) bool {
	if s.kube == nil {
		s.writeError(c, kube.ErrUnavailable)
		return false
	}
	decision, err := s.rbac.Decide(c.Request.Context(), currentUserID(c), permission, "environment")
	if err != nil {
		s.writeError(c, err)
		return false
	}
	for _, scope := range decision.Scope {
		if scope == "*" || scope == s.kube.Environment() {
			return true
		}
	}
	c.JSON(http.StatusForbidden, gin.H{"error": gin.H{
		"code": "FORBIDDEN", "message": "environment access forbidden", "request_id": requestID(c),
	}})
	return false
}

func parseKubeLimit(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	limit, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || limit < 1 || limit > 200 {
		return 0, fmt.Errorf("%w: limit must be between 1 and 200", kube.ErrInvalidArgument)
	}
	return limit, nil
}

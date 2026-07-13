package httpapi

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

func (s *Server) listDeployments(c *gin.Context) {
	items, err := s.kube.ListDeployments(
		c.Request.Context(), c.Param("namespace"), c.Query("label_selector"),
	)
	if err != nil {
		s.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": gin.H{"items": items, "total": len(items)}})
}

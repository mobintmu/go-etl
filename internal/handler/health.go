package handler

import (
	"net/http"

	"go_etl/internal/db"

	"github.com/gin-gonic/gin"
)

// Health godoc
// @Summary Health check
// @Description Returns 200 if service is healthy
// @Tags health
// @Success 200 {object} HealthResponse
// @Failure 503 {object} HealthResponse
// @Router /health [get]
// @Router /ready [get]
// @Router /live [get]
func Health(c *gin.Context, dbs db.DBGroup) {
	if err := dbs.WriteAggregateDB.PingContext(c.Request.Context()); err != nil {
		c.JSON(http.StatusServiceUnavailable, HealthResponse{Status: "write postgres db unreachable"})
		return
	}
	c.JSON(http.StatusOK, HealthResponse{Status: "OK"})
}

type HealthResponse struct {
	Status string `json:"status"`
}

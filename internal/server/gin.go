package server

import (
	// Swagger docs
	"net"
	"net/http"
	"strconv"

	"go_etl/internal/config"

	"go_etl/docs"
	"go_etl/internal/db"
	"go_etl/internal/handler"

	"github.com/gin-gonic/gin"
	swaggerFiles "github.com/swaggo/files"
	ginSwagger "github.com/swaggo/gin-swagger"
)

func RegisterRoutes(r *gin.Engine, cfg *config.Config, dbs db.DBGroup) {
	// Swagger
	docs.SwaggerInfo.Title = cfg.Name + " API"
	docs.SwaggerInfo.Version = "1.0"
	docs.SwaggerInfo.Description = "Health endpoints for go_etl."
	docs.SwaggerInfo.Host = net.JoinHostPort(cfg.HTTPAddress, strconv.Itoa(cfg.HTTPPort))
	docs.SwaggerInfo.BasePath = "/"
	docs.SwaggerInfo.Schemes = []string{"http"} // or {"https"} in production
	r.GET("/swagger/*any", ginSwagger.WrapHandler(swaggerFiles.Handler))

	// Health endpoint
	r.GET("/health", func(c *gin.Context) {
		handler.Health(c, dbs)
	})
	r.GET("/ready", func(c *gin.Context) {
		handler.Health(c, dbs)
	})
	r.GET("/live", func(c *gin.Context) {
		handler.Health(c, dbs)
	})

	// Handle 404 for unknown routes
	r.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusNotFound, gin.H{
			"error":   "Not Found",
			"message": "The requested endpoint does not exist",
			"path":    c.Request.URL.Path,
		})
	})
}

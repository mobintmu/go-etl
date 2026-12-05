package server

import (
	"context"
	"log"
	"net"
	"net/http"
	"strconv"
	"time"

	"go_etl/internal/config"

	"github.com/gin-gonic/gin"
	"go.uber.org/fx"
)

func NewGinEngine() *gin.Engine {
	if gin.Mode() != gin.ReleaseMode {
		gin.SetMode(gin.DebugMode)
	} else {
		gin.SetMode(gin.ReleaseMode)
	}

	r := gin.New()
	r.Use(gin.Logger(),
		gin.Recovery())

	return r
}

func CreateHTTPServer(engine *gin.Engine, cfg *config.Config) *http.Server {
	return &http.Server{
		Addr:    net.JoinHostPort(cfg.HTTPAddress, strconv.Itoa(cfg.HTTPPort)),
		Handler: engine,
	}
}

// NewHTTPServer is an Fx provider that sets up the HTTP server in the Fx lifecycle
func StartHTTPServer(lc fx.Lifecycle, srv *http.Server) {
	lc.Append(fx.Hook{
		OnStart: func(startCtx context.Context) error {
			listener, err := net.Listen("tcp", srv.Addr)
			if err != nil {
				return err
			}
			log.Printf("HTTP server listening on %s", listener.Addr())
			go func() {
				if err := srv.Serve(listener); err != nil && err != http.ErrServerClosed {
					log.Printf("server error: %v", err)
				}
			}()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			log.Println("🛑 Shutting down HTTP server...")
			shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := srv.Shutdown(shutdownCtx); err != nil {
				log.Printf("Shutdown error: %v", err)
				return err
			}
			log.Println("✅ Server shutdown complete.")
			return nil
		},
	})
}

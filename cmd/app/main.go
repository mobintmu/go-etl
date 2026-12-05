package main

import "go_etl/internal/app"

// @title go_etl API
// @version 1.0
// @description Health endpoints for go_etl.
// @host localhost:8080
// @BasePath /
func main() {
	app.NewApp().Run()
}

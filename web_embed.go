package apiary

import (
	"embed"
	"io/fs"
)

//go:embed all:web/dist
var webDistFS embed.FS

// WebAssets returns the embedded web/dist filesystem for apiary-server.
func WebAssets() (fs.FS, error) {
	return fs.Sub(webDistFS, "web/dist")
}

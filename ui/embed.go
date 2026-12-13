package ui

import (
	"embed"
	"io/fs"
)

//go:embed all:dist/browser
var distFS embed.FS

// BrowserFS returns the embedded Angular production bundle rooted at dist/browser.
func BrowserFS() (fs.FS, error) {
	return fs.Sub(distFS, "dist/browser")
}

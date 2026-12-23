// Package web holds the page.
package web

import "embed"

// Files contains the page. It needs no build step.
//
//go:embed index.html style.css app.js draw.js
var Files embed.FS

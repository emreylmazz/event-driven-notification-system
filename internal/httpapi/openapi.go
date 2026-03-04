package httpapi

import (
	_ "embed"
	"net/http"
)

//go:embed spec/openapi.yaml
var openapiYAML []byte

//go:embed spec/redoc.html
var redocHTML []byte

func serveOpenAPIYAML(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(openapiYAML)
}

func serveDocs(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(redocHTML)
}

package server

import (
	_ "embed"
	"net/http"
)

//go:embed openapi.yaml
var openAPISpec []byte

const docsHTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Tomato Live API Docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5.17.14/swagger-ui.css" />
  <style>
    body { margin: 0; font-family: system-ui, -apple-system, sans-serif; }
    .fallback-bar { padding: 8px 16px; background: #1f2937; color: #f9fafb; font-size: 13px; }
    .fallback-bar a { color: #93c5fd; }
  </style>
</head>
<body>
  <div class="fallback-bar">
    Tomato Live OpenAPI 3.0.3 — Raw spec (works offline): <a href="/docs/openapi.yaml">/docs/openapi.yaml</a>
  </div>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5.17.14/swagger-ui-bundle.js"></script>
  <script>
    window.addEventListener('load', function () {
      if (window.SwaggerUIBundle) {
        window.SwaggerUIBundle({
          url: '/docs/openapi.yaml',
          dom_id: '#swagger-ui',
          deepLinking: true,
          presets: [window.SwaggerUIBundle.presets.apis]
        });
      }
    });
  </script>
</body>
</html>
`

// HandleOpenAPISpec serves the embedded OpenAPI 3.0.3 YAML spec at GET /docs/openapi.yaml.
func (s *Server) HandleOpenAPISpec(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(openAPISpec)
}

// HandleDocsUI serves the embedded Swagger UI HTML viewer at GET /docs with an offline YAML fallback link.
func (s *Server) HandleDocsUI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(docsHTML))
}

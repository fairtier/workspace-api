package server

import (
	"log/slog"
	"net/http"
	"strings"

	"github.com/fairtier/workspace-api/workspace"
)

// definitionSchemaRoute serves the published JSON Schemas of the definition
// files: /schemas/pipeline.schema.json and its two siblings.
const definitionSchemaRoute = "GET /schemas/{file}"

// DefinitionSchemaHandler serves a definition file kind's JSON Schema, the
// one the workspace checks the file against. Unauthenticated, like the
// discovery document: the schema is the same for every workspace of a
// release, holds nothing about this one, and an editor fetches it without a
// token.
func DefinitionSchemaHandler(logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		kind, ok := workspace.ParseDefinitionKind(strings.TrimSuffix(r.PathValue("file"), ".schema.json"))
		if !ok || r.PathValue("file") != kind.SchemaFileName() {
			http.NotFound(w, r)
			return
		}
		doc, err := workspace.DefinitionSchemaJSON(kind)
		if err != nil {
			if logger != nil {
				logger.ErrorContext(r.Context(), "build definition schema", "kind", kind, "err", err)
			}
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/schema+json")
		// It changes only with a release.
		w.Header().Set("Cache-Control", "public, max-age=300")
		_, _ = w.Write(doc)
	}
}

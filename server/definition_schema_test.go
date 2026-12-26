package server_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

func TestDefinitionSchemaHandler(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /schemas/{file}", server.DefinitionSchemaHandler(nil))
	for _, k := range workspace.DefinitionKinds {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/schemas/"+k.SchemaFileName(), nil))
		if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/schema+json" {
			t.Fatalf("%s: %d %q", k, rec.Code, rec.Header().Get("Content-Type"))
		}
		want, err := workspace.DefinitionSchemaJSON(k)
		if err != nil {
			t.Fatal(err)
		}
		if rec.Body.String() != string(want) || !json.Valid(rec.Body.Bytes()) {
			t.Errorf("%s: body is not the published schema", k)
		}
	}
	for _, path := range []string{"/schemas/pipeline", "/schemas/pipeline.json", "/schemas/secrets.schema.json", "/schemas/..%2fpipeline.schema.json"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("%s: %d, want 404", path, rec.Code)
		}
	}
}

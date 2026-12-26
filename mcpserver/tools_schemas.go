package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/fairtier/workspace-api/workspace"
)

const getFileSchemaDesc = `Get the JSON Schema (draft 2020-12) of one kind of the workspace's definition files: "pipeline" (pipelines/<name>.yaml, and the source_config create_pipeline and update_pipeline take, per source_type), "transformation" (transformations/<name>.yaml) or "workflow" (workflows/<name>.yaml), the last two in the "transformations" repository. Read it before writing one of those files with write_repo_file: the workspace refuses a file the schema refuses, and an unknown key is an error, not ignored. A file the schema accepts can still be refused for what a schema cannot check — a step or trigger naming a pipeline or transformation the workspace does not have, a reserved dataset name — and the refusal shows up as a notification. The same document is in each repository at .fairtier/schemas/<kind>.schema.json and served at /schemas/<kind>.schema.json.`

type getFileSchemaIn struct {
	Kind string `json:"kind" jsonschema:"which definition file: pipeline, transformation or workflow"`
}

type getFileSchemaOut struct {
	Kind string `json:"kind"`
	// Path is where the files of this kind are, relative to their repository.
	Path string `json:"path"`
	// Schema is the JSON Schema document.
	Schema map[string]any `json:"schema"`
}

var definitionFilePaths = map[workspace.DefinitionKind]string{
	workspace.DefinitionPipeline:       "pipelines/<name>.yaml",
	workspace.DefinitionTransformation: "transformations/<name>.yaml",
	workspace.DefinitionWorkflow:       "workflows/<name>.yaml",
}

func getFileSchema(_ context.Context, _ Backends, in getFileSchemaIn) (getFileSchemaOut, error) {
	kind, ok := workspace.ParseDefinitionKind(in.Kind)
	if !ok {
		return getFileSchemaOut{}, fmt.Errorf("kind %q is not one of pipeline, transformation, workflow", in.Kind)
	}
	raw, err := workspace.DefinitionSchemaJSON(kind)
	if err != nil {
		return getFileSchemaOut{}, err
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return getFileSchemaOut{}, err
	}
	return getFileSchemaOut{Kind: string(kind), Path: definitionFilePaths[kind], Schema: doc}, nil
}

package workspace

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"
	"gopkg.in/yaml.v3"
)

// The validators' side of definition_schema.go: each definition file, and
// each source_config, is checked against its schema before anything else
// reads it, so a key the schema does not name is an error rather than a
// value nobody reads.

// definitionLocators validate against the schemas the validators run: a
// file kind's (a pipeline's with any source_config, which
// validateSourceConfig checks), and every source type's but rest_api, whose
// vendored schema validateRestAPISchema runs.
var definitionLocators = sync.OnceValues(func() (map[string]*schemaLocator, error) {
	schemas := map[string]*jsonschema.Schema{
		string(DefinitionPipeline):       pipelineFileSchema(),
		string(DefinitionTransformation): transformationFileSchema(),
		string(DefinitionWorkflow):       workflowFileSchema(),
	}
	for _, st := range pipelineSourceTypes {
		if s := sourceConfigSchema(st); s != nil {
			schemas["source_config."+st] = s
		}
	}
	out := make(map[string]*schemaLocator, len(schemas))
	for key, s := range schemas {
		s.Schema = "https://json-schema.org/draft/2020-12/schema"
		raw, err := json.Marshal(s)
		if err != nil {
			return nil, fmt.Errorf("encode the %s schema: %w", key, err)
		}
		loc, err := newSchemaLocator(raw)
		if err != nil {
			return nil, fmt.Errorf("the %s schema: %w", key, err)
		}
		out[key] = loc
	}
	return out, nil
})

// checkSchema validates doc against the schema under key and returns the
// failing field and why, or ("", "").
func checkSchema(key string, doc any) (field, msg string, err error) {
	locs, err := definitionLocators()
	if err != nil {
		return "", "", err
	}
	loc, ok := locs[key]
	if !ok {
		return "", "", fmt.Errorf("no schema %q", key)
	}
	if loc.resolved.Validate(doc) == nil {
		return "", "", nil
	}
	field, msg = loc.locate(loc.root, doc, "")
	return field, msg, nil
}

// decodeDefinition reads a definition file into the JSON value its schema
// checks: YAML, then through JSON, as the stored row will hold it. reason
// says why it cannot be read.
func decodeDefinition(content string) (doc any, reason string) {
	var node yaml.Node
	if err := yaml.NewDecoder(strings.NewReader(content)).Decode(&node); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, "the file is empty"
		}
		return nil, "the file is not valid YAML"
	}
	if reason := checkMappingKeys(&node); reason != "" {
		return nil, reason
	}
	var v any
	if err := node.Decode(&v); err != nil {
		return nil, "the file is not valid YAML"
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, "the file is not valid YAML: every key must be a string"
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, "the file is not valid YAML"
	}
	if _, ok := doc.(map[string]any); !ok {
		return nil, "the file is not a mapping of keys to values"
	}
	return doc, ""
}

// checkMappingKeys is why n is not plain YAML the worker reads the same way,
// or "". Go's YAML decoder and the worker's PyYAML disagree on some forms:
// a key such as `!!binary ZW5hYmxlZA==` is the string "enabled" here and
// bytes there, and of two merged mappings (`<<: [*a, *b]`) that both set a
// key, yaml.v3 takes the first and PyYAML the last. Either would let a file
// this service reads as disabled run as enabled on the worker. So every key
// is a plain string, and anchors, aliases and merge keys are refused; the
// workspace renders none of them. This holds for every definition file,
// pushed or written through the API.
func checkMappingKeys(n *yaml.Node) string {
	if n.Anchor != "" || n.Kind == yaml.AliasNode {
		return fmt.Sprintf("line %d uses a YAML anchor or alias (&, *), which definition files do not take: write the values out", n.Line)
	}
	if n.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(n.Content); i += 2 {
			k := n.Content[i]
			if k.Kind != yaml.ScalarNode || k.ShortTag() != "!!str" {
				return fmt.Sprintf("line %d has a key that is not a plain string (a tag such as !!binary, or a merge key <<): write the key out as text", k.Line)
			}
		}
	}
	for _, c := range n.Content {
		if reason := checkMappingKeys(c); reason != "" {
			return reason
		}
	}
	return ""
}

// retiredKeys are the keys files before release B of workspace as code
// carried, refused with what to do instead (published schemas, step 8). A
// converge rewrites a file the workspace rendered, so only a file written or
// restored by hand still has them.
var retiredKeys = []struct{ key, msg string }{
	{"id", "the file has an id: line, which definition files no longer carry: remove it (the file's path names the %s)"},
	{"name", "the file has a name: line, which definition files no longer carry: rename it to display_name: (the file's path is the %s's name)"},
}

// checkDefinitionFile is why a file of kind is not valid, or "": it is
// readable, carries no retired key, and its schema holds.
func checkDefinitionFile(kind DefinitionKind, content string) (string, error) {
	doc, reason := decodeDefinition(content)
	if reason != "" {
		return reason, nil
	}
	if reason := retiredKeyReason(kind, doc); reason != "" {
		return reason, nil
	}
	return schemaReason(kind, doc)
}

// retiredKeyReason is why doc, a file of kind, carries a retired key, or "".
func retiredKeyReason(kind DefinitionKind, doc any) string {
	top, _ := doc.(map[string]any)
	for _, r := range retiredKeys {
		if _, ok := top[r.key]; ok {
			return fmt.Sprintf(r.msg, kind)
		}
	}
	return ""
}

// schemaReason is why doc, a file of kind, fails its schema, or "".
func schemaReason(kind DefinitionKind, doc any) (string, error) {
	field, msg, err := checkSchema(string(kind), doc)
	if err != nil || msg == "" {
		return "", err
	}
	if hint := scheduleProblem(field, doc); hint != "" {
		msg = hint
	}
	return fmt.Sprintf("it is not a valid %s file (schema %s): %s", kind, kind.SchemaFileName(), msg), nil
}

// scheduleProblem is ValidateCronSchedule's reason for the schedule of doc
// when the schema refused it there (field "schedule"), or "". The schema's
// pattern was built from the validator's rule (cronPattern) but can only say
// that the value does not have the expected form; the validator says what is
// wrong, and for an @shortcut gives the five-field expression to write
// instead. A schedule is no secret, so naming it is fine.
func scheduleProblem(field string, doc any) string {
	if field != "schedule" {
		return ""
	}
	top, _ := doc.(map[string]any)
	s, ok := top["schedule"].(string)
	if !ok {
		return ""
	}
	err := ValidateCronSchedule(trimSchedule(s))
	if err == nil {
		return ""
	}
	if msg := err.Error(); strings.HasPrefix(msg, "schedule ") {
		return msg
	}
	return "schedule: " + err.Error()
}

// parseDefinitionFile checks content (checkDefinitionFile) and decodes it
// into out. A non-empty reason says why it was refused; err is an internal
// failure (a schema that does not build).
func parseDefinitionFile(kind DefinitionKind, content string, out any) (string, error) {
	reason, err := checkDefinitionFile(kind, content)
	if err != nil || reason != "" {
		return reason, err
	}
	if err := yaml.Unmarshal([]byte(content), out); err != nil {
		// The schema holds, so the types fit; nothing should reach here.
		return "it is not a valid " + string(kind) + " file", nil
	}
	return "", nil
}

// checkSourceConfigSchema checks a non-rest_api source_config against its
// source type's schema: above all, a key the worker does not read is an
// error rather than a setting that silently does nothing.
func checkSourceConfigSchema(sourceType string, raw json.RawMessage) error {
	var doc any = map[string]any{}
	if !isEmptyJSON(raw) {
		if err := json.Unmarshal(raw, &doc); err != nil {
			return &ErrInvalidSourceConfig{Field: "source_config", Msg: fmt.Sprintf("%s: invalid sourceConfig JSON: %v", sourceType, err)}
		}
	}
	field, msg, err := checkSchema("source_config."+sourceType, doc)
	if err != nil {
		return err
	}
	if msg == "" {
		return nil
	}
	if f, ok := strings.CutSuffix(msg, " is not allowed here"); ok {
		msg = fmt.Sprintf("%s is not a %s setting, and the worker never reads it: remove it (the settings are in the published pipeline schema, %s)", f, sourceType, DefinitionPipeline.SchemaFileName())
	}
	if field == "" {
		field = "source_config"
	}
	return &ErrInvalidSourceConfig{Field: field, Msg: sourceType + ": " + msg}
}

// checkPipelineDocument checks the file a pipeline renders to against the
// pipeline file schema, so a save through the API holds the same rules as a
// file committed to git, and every stored pipeline renders a valid file.
// The source_config is validateSourceConfig's; the connection, Postgres'.
func checkPipelineDocument(p *Pipeline) error {
	content, err := renderPipelineFile(p, "")
	if err != nil {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: err.Error()}
	}
	doc, reason := decodeDefinition(content)
	if reason != "" {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: reason}
	}
	field, msg, err := checkSchema(string(DefinitionPipeline), doc)
	if err != nil {
		return err
	}
	if msg == "" {
		return nil
	}
	return &ErrInvalidSourceConfig{Field: cmpOr(field, "source_config"), Msg: msg}
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// schemaRefusal reports whether reason, why a new file of kind was not
// imported, is the file's schema (or a retired key) refusing it: a file
// someone wrote as a definition, whom the import tells, rather than one it
// passes over (another resource's path, a path that is no name).
func schemaRefusal(kind DefinitionKind, content, reason string) bool {
	if reason == "" {
		return false
	}
	got, err := checkDefinitionFile(kind, content)
	return err == nil && got == reason
}

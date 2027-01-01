package workspace

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode"

	"github.com/google/jsonschema-go/jsonschema"

	"github.com/fairtier/workspace-api/workspace/restapischema"
)

// The published JSON Schemas of the definition files (workspace as code,
// step 8): pipelines/<name>.yaml, transformations/<name>.yaml and
// workflows/<name>.yaml.
//
// They are generated here, from the structs the files decode into and the
// rules the validators already apply, and the validators then run them: a
// file is checked against its kind's schema before anything else reads it,
// and a pipeline's source_config against its source type's, also on every
// API save. So the schema is the structure of the file, by construction, and
// the Go code after it only adds what a schema cannot say (whether a named
// pipeline exists, whether a host is public; definitionSchemaGaps in the
// tests lists every such rule). `make schemas` (the test
// TestDefinitionSchemas_CommittedCopiesAreCurrent run with
// UPDATE_DEFINITION_SCHEMAS=1) rewrites the copies committed under schemas/,
// which the test otherwise compares.

// DefinitionKind is one kind of definition file.
type DefinitionKind string

// The definition file kinds.
const (
	DefinitionPipeline       DefinitionKind = "pipeline"
	DefinitionTransformation DefinitionKind = "transformation"
	DefinitionWorkflow       DefinitionKind = "workflow"
)

// DefinitionKinds lists every kind, in a fixed order.
var DefinitionKinds = []DefinitionKind{DefinitionPipeline, DefinitionTransformation, DefinitionWorkflow}

// ParseDefinitionKind maps a kind's name to the kind.
func ParseDefinitionKind(s string) (DefinitionKind, bool) {
	for _, k := range DefinitionKinds {
		if string(k) == s {
			return k, true
		}
	}
	return "", false
}

// SchemaFileName is the file the kind's schema is published as.
func (k DefinitionKind) SchemaFileName() string { return string(k) + ".schema.json" }

// definitionSchemaDir is where the mirrors keep the schemas in the box repos,
// beside the files they describe: pipelines/ and the other two kinds' dirs
// are one level down, so a file names its schema as ../<dir><file>.
const definitionSchemaDir = ".fairtier/schemas/"

// definitionSchemaPath is the repo path of kind's schema.
func definitionSchemaPath(k DefinitionKind) string { return definitionSchemaDir + k.SchemaFileName() }

// definitionFileHeader is the comment every rendered definition file starts
// with: who wrote it, and the schema an editor checks it against
// (yaml-language-server's modeline, relative to the file). The first line is
// pipelineFileHeader, which older files carry alone, so a prefix test for it
// matches both.
func definitionFileHeader(k DefinitionKind) string {
	return pipelineFileHeader + "# yaml-language-server: $schema=../" + definitionSchemaPath(k) + "\n"
}

// DefinitionSchemaJSON is kind's published schema document.
func DefinitionSchemaJSON(k DefinitionKind) ([]byte, error) {
	docs, err := definitionSchemaDocs()
	if err != nil {
		return nil, err
	}
	doc, ok := docs[k]
	if !ok {
		return nil, fmt.Errorf("no definition schema for %q", k)
	}
	return doc, nil
}

var definitionSchemaTitles = map[DefinitionKind]string{
	DefinitionPipeline:       "FairTier pipeline definition",
	DefinitionTransformation: "FairTier transformation definition",
	DefinitionWorkflow:       "FairTier workflow definition",
}

var definitionSchemaDocs = sync.OnceValues(func() (map[DefinitionKind][]byte, error) {
	builders := map[DefinitionKind]func() (*jsonschema.Schema, error){
		DefinitionPipeline:       publishedPipelineSchema,
		DefinitionTransformation: func() (*jsonschema.Schema, error) { return transformationFileSchema(), nil },
		DefinitionWorkflow:       func() (*jsonschema.Schema, error) { return workflowFileSchema(), nil },
	}
	out := make(map[DefinitionKind][]byte, len(builders))
	for k, build := range builders {
		s, err := build()
		if err != nil {
			return nil, fmt.Errorf("%s schema: %w", k, err)
		}
		s.Schema = "https://json-schema.org/draft/2020-12/schema"
		s.Title = definitionSchemaTitles[k]
		s.Description = "A FairTier workspace's " + string(k) + "s/<name>.yaml file. The file's path is its name " +
			"(lower-case letters, digits and -), and the workspace refuses a file this schema accepts only for what a " +
			"schema cannot check: names of things the workspace must have, reserved names, and the checks listed in " +
			"the workspace-api README."
		// No $id: an editor resolves the document where it fetched it from
		// (the box, a checkout, the repository on GitHub), and nothing in it
		// refers outside itself.
		raw, err := json.Marshal(s)
		if err != nil {
			return nil, fmt.Errorf("%s schema: %w", k, err)
		}
		var buf bytes.Buffer
		if err := json.Indent(&buf, raw, "", "  "); err != nil {
			return nil, err
		}
		buf.WriteByte('\n')
		out[k] = escapeInvisibleSpace(buf.Bytes())
	}
	return out, nil
})

// escapeInvisibleSpace writes the non-ASCII whitespace in a schema document
// (displayNamePattern's character class) as \uXXXX escapes, which a JSON
// reader decodes to the same runes, so the published file shows what it
// holds. Such runes only occur inside JSON strings, where the escape means the
// same.
func escapeInvisibleSpace(doc []byte) []byte {
	var out bytes.Buffer
	for _, r := range string(doc) {
		if r > unicode.MaxASCII && unicode.IsSpace(r) {
			fmt.Fprintf(&out, `\u%04x`, r)
			continue
		}
		out.WriteRune(r)
	}
	return out.Bytes()
}

// --- From the Go types ---

// objectSchema is the schema of a struct as tag ("yaml" or "json") names its
// fields: every field a property, of the JSON type its Go type decodes from,
// and no other key. Rules the types cannot carry are set on the result.
func objectSchema(t reflect.Type, tag string) *jsonschema.Schema {
	s := &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{}, AdditionalProperties: falseSchema()}
	for i := range t.NumField() {
		f := t.Field(i)
		if f.Anonymous && f.Type.Kind() == reflect.Struct {
			embedded := objectSchema(f.Type, tag)
			for _, name := range embedded.PropertyOrder {
				s.Properties[name] = embedded.Properties[name]
				s.PropertyOrder = append(s.PropertyOrder, name)
			}
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get(tag), ",")
		if !f.IsExported() || name == "-" || name == "" {
			continue
		}
		s.Properties[name] = typeSchema(f.Type, tag)
		s.PropertyOrder = append(s.PropertyOrder, name)
	}
	return s
}

var rawMessageType = reflect.TypeFor[json.RawMessage]()

func typeSchema(t reflect.Type, tag string) *jsonschema.Schema {
	if t == rawMessageType {
		return &jsonschema.Schema{} // any JSON value
	}
	switch t.Kind() {
	case reflect.Pointer:
		return nullable(typeSchema(t.Elem(), tag))
	case reflect.String:
		return &jsonschema.Schema{Type: "string"}
	case reflect.Bool:
		return &jsonschema.Schema{Type: "boolean"}
	case reflect.Int, reflect.Int32, reflect.Int64:
		return &jsonschema.Schema{Type: "integer"}
	case reflect.Float64:
		return &jsonschema.Schema{Type: "number"}
	case reflect.Slice:
		return nullable(&jsonschema.Schema{Type: "array", Items: typeSchema(t.Elem(), tag)})
	case reflect.Map:
		return nullable(&jsonschema.Schema{Type: "object"})
	case reflect.Struct:
		return objectSchema(t, tag)
	}
	return &jsonschema.Schema{}
}

// nullable lets s be null too: a pointer, a slice or a map decodes null as
// absent, in Go and in the worker alike. A rule set on top that must not
// take null (a required list) sets Type back.
func nullable(s *jsonschema.Schema) *jsonschema.Schema {
	if s.Type != "" && s.Type != "null" {
		s.Types, s.Type = []string{s.Type, "null"}, ""
	}
	return s
}

func falseSchema() *jsonschema.Schema { return &jsonschema.Schema{Not: &jsonschema.Schema{}} }

// prop is the property schema at a dotted path of object and array schemas
// ("tables.file_glob" is a property of tables' items).
func prop(s *jsonschema.Schema, path string) *jsonschema.Schema {
	for name := range strings.SplitSeq(path, ".") {
		if s.Items != nil {
			s = s.Items
		}
		next, ok := s.Properties[name]
		if !ok {
			panic("definition schema: no property " + path)
		}
		s = next
	}
	return s
}

func describe(s *jsonschema.Schema, d string) *jsonschema.Schema {
	s.Description = d
	return s
}

// displayNameSchema is a display_name property: displayNamePattern, the
// rule every write path holds a display name to (display_name.go).
func displayNameSchema(s *jsonschema.Schema) {
	s.Description = "What the Console shows; the one name a rename changes. " + displayNameRule
	s.Pattern = displayNamePattern
}

func ptr[T any](v T) *T { return &v }

func enumOf[T ~string](vals ...T) []any {
	out := make([]any, len(vals))
	for i, v := range vals {
		out[i] = string(v)
	}
	return out
}

// sortedEnum is a set's keys as an enum, in order.
func sortedEnum(set map[string]bool) []any {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return enumOf(keys...)
}

// The patterns below are written in the dialect both Go's regexp and the
// ECMA-262 one JSON Schema names share: no (?i), no lookaround, no \z.

// labelPattern is a lowercase DNS label: a resource's name (pipelineNameRE).
const labelPattern = `^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`

func labelSchema(d string) *jsonschema.Schema {
	return &jsonschema.Schema{Type: "string", Pattern: labelPattern, Description: d}
}

// caseless spells s so a pattern matches it in any ASCII case.
func caseless(s string) string {
	var b strings.Builder
	for _, r := range s {
		lo, up := strings.ToLower(string(r)), strings.ToUpper(string(r))
		if lo != up {
			b.WriteString("[" + up + lo + "]")
		} else {
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	return b.String()
}

// dltNameSchema is ValidDltPipelineName as a schema.
func dltNameSchema() *jsonschema.Schema {
	const bad = `\x00-\x1f\x7f"%*./:<>?\\{|}`
	names := make([]string, 0, len(dltReservedNames))
	for n := range dltReservedNames {
		names = append(names, caseless(n))
	}
	sort.Strings(names)
	return &jsonschema.Schema{
		Type:    "string",
		Pattern: `^[^ ` + bad + `]([^` + bad + `]*[^ ` + bad + `])?$`,
		Not:     &jsonschema.Schema{Pattern: `^(` + strings.Join(names, "|") + `)$`},
		Description: "The name dlt keeps the pipeline's load state under, incremental cursors included. " +
			"The workspace writes it when the pipeline is created or taken from a file and it never changes: " +
			"changing it is refused, and a file without it runs under its display name, as a file written before it did.",
	}
}

// cronPattern is ValidateCronSchedule as a pattern, from the same field
// table: five fields, each a bare "*" or a list of "*/step", values and
// ranges with an optional step, values as digits (leading zeros pass, a sign
// does not) or a field's names in any case. That a range's start is not after
// its end is checked by the validator alone.
func cronPattern() string {
	fields := make([]string, len(cronFields))
	for i, f := range cronFields {
		vals := make([]string, 0, f.max-f.min+1+len(f.names))
		for n := f.min; n <= f.max; n++ {
			vals = append(vals, strconv.Itoa(n))
		}
		value := `(0*(` + strings.Join(vals, "|") + `)`
		for _, n := range f.names {
			value += "|" + caseless(n)
		}
		value += ")"
		step := `/0*[1-9][0-9]*`
		item := `(\*` + step + `|` + value + `(-` + value + `(` + step + `)?)?)`
		fields[i] = `(\*|` + item + `(,` + item + `)*)`
	}
	// [ \t], not \s: RE2's \s is ASCII and ECMA's is Unicode, and the
	// validator takes spaces and tabs only (isOddCronSpace).
	return `^[ \t]*$|^[ \t]*` + strings.Join(fields, `[ \t]+`) + `[ \t]*$`
}

func cronSchema(d string) *jsonschema.Schema {
	return &jsonschema.Schema{Type: "string", Pattern: cronPattern(), Description: d}
}

// --- Pipelines ---

// pipelineSourceTypes are the source types a pipeline file may name.
var pipelineSourceTypes = []string{"rest_api", "sql_database", "filesystem", "google_sheets", SourceTypeDuckDB, SourceTypeFileUpload}

// pipelineFileSchema is the schema of a pipeline file with its source_config
// an object of any shape; validateSourceConfig checks that half, against
// sourceConfigSchema.
func pipelineFileSchema() *jsonschema.Schema {
	s := objectSchema(reflect.TypeFor[pipelineFile](), "yaml")
	s.Title = "FairTier pipeline file (pipelines/<name>.yaml)"
	s.Description = "One pipeline of a FairTier workspace. The file's path names it: pipelines/<name>.yaml, " +
		"where <name> is a lowercase DNS label, fixed when the pipeline is created; credentials are never in it " +
		"(they are in pipelines/<name>.credentials.age, or the connection it names)."
	s.Required = []string{"source_type", "dataset_name", "enabled"}
	displayNameSchema(prop(s, "display_name"))
	s.Properties["dlt_name"] = dltNameSchema()
	s.Properties["connection"] = labelSchema("The name of the workspace connection whose Google sign-in the pipeline uses.")
	s.Properties["source_type"] = &jsonschema.Schema{
		Type: "string", Enum: enumOf(pipelineSourceTypes...),
		Description: "What the pipeline reads; it decides the shape of source_config, and cannot change from a file.",
	}
	describe(prop(s, "source_config"), "The source's settings, in the shape of source_type. Never a secret.")
	s.Properties["dataset_name"] = &jsonschema.Schema{
		Type: "string", MinLength: ptr(1),
		Description: "The namespace the tables are written to.",
	}
	s.Properties["schedule"] = cronSchema("A five-field cron expression (UTC): a bare * or a list of */N, values and ranges with an optional /N, no @shortcuts (both day fields restricted: a day matching either runs); the spaces and tabs around it are dropped. Empty or absent: manual only.")
	s.Properties["write_disposition"] = &jsonschema.Schema{
		Type: "string", Enum: enumOf("append", "replace", "merge"),
		Description: "How a run writes its rows; absent means append, and is stored and read as append.",
	}
	s.Properties["merge_strategy"] = &jsonschema.Schema{
		Type: "string", Enum: enumOf("delete-insert", "upsert", "insert-only", "scd2"),
		Description: "dlt's merge strategy, for write_disposition: merge.",
	}
	describe(prop(s, "enabled"), "Whether the schedule runs.")
	return s
}

// publishedPipelineSchema is pipelineFileSchema with each source type's
// source_config schema applied: what an editor checks a whole file against.
func publishedPipelineSchema() (*jsonschema.Schema, error) {
	s := pipelineFileSchema()
	restAPI, defs, err := inlinedRestAPISchema()
	if err != nil {
		return nil, err
	}
	s.Defs = defs
	for _, st := range pipelineSourceTypes {
		var cfg *jsonschema.Schema
		if st == "rest_api" {
			cfg = restAPI
		} else {
			cfg = sourceConfigSchema(st)
		}
		s.Defs["source_config."+st] = cfg
		then := &jsonschema.Schema{Properties: map[string]*jsonschema.Schema{
			"source_config": {Ref: "#/$defs/source_config." + st},
		}}
		if sourceConfigRequired[st] {
			then.Required = []string{"source_config"}
		}
		if st == "rest_api" {
			// What the worker injects as resource_defaults decides which
			// resources merge (checkRestAPIPipelineDisposition).
			then.Properties["merge_strategy"] = &jsonschema.Schema{Enum: sortedEnum(restAPIMergeStrategies)}
		}
		s.AllOf = append(s.AllOf, &jsonschema.Schema{
			If:   &jsonschema.Schema{Required: []string{"source_type"}, Properties: map[string]*jsonschema.Schema{"source_type": {Const: ptr[any](st)}}},
			Then: then,
		})
	}
	return s, nil
}

// sourceConfigRequired are the source types whose validator refuses an
// empty source_config.
var sourceConfigRequired = map[string]bool{"rest_api": true, "filesystem": true, "google_sheets": true, SourceTypeDuckDB: true}

// inlinedRestAPISchema is the vendored rest_api schema (restapischema) as
// one $defs entry plus its own $defs, renamed "rest_api.<name>" so they sit
// beside the pipeline file's.
func inlinedRestAPISchema() (*jsonschema.Schema, map[string]*jsonschema.Schema, error) {
	raw := bytes.ReplaceAll(restapischema.JSON, []byte(`"#/$defs/`), []byte(`"#/$defs/rest_api.`))
	var root jsonschema.Schema
	if err := json.Unmarshal(raw, &root); err != nil {
		return nil, nil, fmt.Errorf("parse the rest_api schema: %w", err)
	}
	defs := make(map[string]*jsonschema.Schema, len(root.Defs)+8)
	for name, d := range root.Defs {
		defs["rest_api."+name] = d
	}
	root.Defs, root.Schema, root.ID, root.Comment = nil, "", "", ""
	root.Description = "A dlt RESTAPIConfig, with FairTier's restrictions (workspace-api docs/pipeline-sources.md)."
	return &root, defs, nil
}

// sourceConfigSchema is the source_config schema of a source type other than
// rest_api (whose schema is vendored), from the config struct its validator
// decodes into.
func sourceConfigSchema(sourceType string) *jsonschema.Schema {
	switch sourceType {
	case "sql_database":
		return sqlDatabaseConfigSchema()
	case "filesystem":
		return filesystemConfigSchema()
	case "google_sheets":
		return googleSheetsConfigSchema()
	case SourceTypeFileUpload:
		return fileUploadConfigSchema()
	case SourceTypeDuckDB:
		return duckdbConfigSchema()
	}
	return nil
}

func sqlDatabaseConfigSchema() *jsonschema.Schema {
	s := objectSchema(reflect.TypeFor[sqlDatabaseConfig](), "json")
	s.Description = "A PostgreSQL database (dlt's sql_database source). The connection is host, port, database, username and sslmode here " +
		"with the password as the credential, or, without host, a whole connection_string credential."
	describe(prop(s, "tables"), "The tables to load in full on every run; every table when absent. Ignored when tables_config is set.")
	describe(prop(s, "tables_config"), "The tables to load, each optionally incremental.")
	tc := prop(s, "tables_config").Items
	tc.Required = []string{"name"}
	prop(tc, "name").MinLength = ptr(1)
	inc := prop(tc, "incremental")
	// Not null: the worker reads a present incremental as a mapping.
	inc.Types, inc.Type = nil, "object"
	inc.Required = []string{"cursor_path"}
	describe(prop(inc, "cursor_path"), "The column whose highest loaded value the next run starts after.").MinLength = ptr(1)
	describe(prop(inc, "initial_value"), "Where the first run starts.")
	s.Properties["backend"] = &jsonschema.Schema{
		Enum:        []any{SQLDatabaseBackendSQLAlchemy, SQLDatabaseBackendPyArrow, nil},
		Description: "How rows are read. Absent or null means sqlalchemy, for good; a new pipeline is created with pyarrow.",
	}
	describe(prop(s, "chunk_size"), "At most this many rows per chunk; dlt's default when absent.").Minimum = ptr(1.0)
	// The connection without its password (sqlDatabaseConnection): with
	// host, the credentials are the password alone.
	s.Properties["host"] = &jsonschema.Schema{
		Type: "string", Pattern: sqlDatabaseHostPattern,
		Description: "The database server's host name or address. Set it, and the credentials are the password alone; leave it out, and they are a whole connection_string.",
	}
	s.Properties["port"] = &jsonschema.Schema{Type: "integer", Minimum: ptr(1.0), Maximum: ptr(65535.0), Description: "The server's port; 5432 when absent."}
	describe(prop(s, "database"), "The database to read; the server's default for the user when absent.").Pattern = sqlDatabaseNamePattern
	describe(prop(s, "username"), "The user to sign in as; required with host.").Pattern = sqlDatabaseNamePattern
	s.Properties["sslmode"] = &jsonschema.Schema{
		Type: "string", Enum: enumOf(sqlDatabaseSSLModes...),
		Description: "libpq's sslmode; the driver's default (prefer) when absent.",
	}
	s.DependentRequired = map[string][]string{}
	for _, k := range sqlDatabaseConnectionKeys {
		s.DependentRequired[k] = []string{"host"}
	}
	s.DependentRequired["host"] = []string{"username"}
	return s
}

// relativeGlob refuses what validateFileGlob refuses: a glob leaving the
// bucket.
func relativeGlob(d string) *jsonschema.Schema {
	return &jsonschema.Schema{Type: "string", Not: &jsonschema.Schema{Pattern: `^/|://|(^|/)\.\.(/|$)`}, Description: d}
}

func filesystemConfigSchema() *jsonschema.Schema {
	s := objectSchema(reflect.TypeFor[filesystemConfigFile](), "json")
	s.Description = "Files in an object store or on a public web host (dlt's filesystem source)."
	s.Required = []string{"bucket_url"}
	schemes := make([]string, 0, len(bucketURLSchemes))
	for scheme := range bucketURLSchemes {
		schemes = append(schemes, caseless(scheme))
	}
	sort.Strings(schemes)
	s.Properties["bucket_url"] = &jsonschema.Schema{
		Type: "string", Pattern: `^(` + strings.Join(schemes, "|") + `)://.`,
		Description: "The bucket and prefix the files are under (s3://, gs://, az://, r2://, …), or a public http(s) URL.",
	}
	s.Properties["file_glob"] = relativeGlob("Without tables: the files to list, relative to bucket_url.")
	t := prop(s, "tables").Items
	t.Description = "One table, read from the files its glob matches (or, over http(s), the files it names)."
	t.Properties["file_glob"] = relativeGlob("The files of this table, relative to bucket_url; the extension picks the reader.")
	describe(prop(t, "files"), "The objects to read, by key: required when bucket_url is http(s), which cannot be listed.")
	return s
}

// filesystemConfigFile is the whole filesystem source_config, as the worker
// reads it.
type filesystemConfigFile struct {
	filesystemConfig
	Tables []filesystemTable `json:"tables"`
}

func googleSheetsConfigSchema() *jsonschema.Schema {
	s := objectSchema(reflect.TypeFor[googleSheetsConfig](), "json")
	s.Description = "A Google spreadsheet; the sign-in is the pipeline's connection or its credentials."
	s.Required = []string{"spreadsheet_url_or_id"}
	describe(prop(s, "spreadsheet_url_or_id"), "The spreadsheet's URL or id.").MinLength = ptr(1)
	r := describe(prop(s, "range_names"), "Tabs, A1 ranges or named ranges, one table each; every tab when absent.")
	r.Items.Pattern = `\S`
	return s
}

func fileUploadConfigSchema() *jsonschema.Schema {
	s := objectSchema(reflect.TypeFor[fileUploadConfig](), "json")
	s.Description = "Files uploaded through the Console. Its file is rendered as the filesystem source the worker reads, " +
		"over the pipeline's own uploads prefix; the list is the Console's to keep."
	f := prop(s, "files").Items
	f.Required = []string{"name", "file"}
	prop(f, "name").MinLength = ptr(1)
	exts := make([]string, 0, len(uploadExtensions))
	for e := range uploadExtensions {
		exts = append(exts, caseless(e))
	}
	sort.Strings(exts)
	prop(f, "file").Pattern = uploadFilenamePattern.String()
	prop(f, "file").AllOf = []*jsonschema.Schema{{Pattern: `.(` + strings.Join(exts, "|") + `)$`}}
	return s
}

func duckdbConfigSchema() *jsonschema.Schema {
	s := objectSchema(reflect.TypeFor[duckdbConfig](), "json")
	s.Description = "A source DuckDB reads through one of its extensions: a MySQL or SQL Server database, PDFs, web pages, Google Drive."
	s.Required = []string{"tables"}
	names := sortedEnum(duckdbExtensionAllowlist)
	// Empty or null is unset, as loadList reads it; exactly one of the two
	// is set.
	s.Properties["extension"] = describe(&jsonschema.Schema{Enum: append(slices.Clone(names), "", nil)}, "The extension to load.")
	s.Properties["extensions"] = &jsonschema.Schema{
		Types: []string{"array", "null"}, Items: &jsonschema.Schema{Type: "string", Enum: names},
		Description: "The extensions to load, in order, when one reads another's filesystem (a PDF in Drive: [gdrive, pdf]). Not with extension.",
	}
	s.OneOf = []*jsonschema.Schema{
		{Required: []string{"extension"}, Properties: map[string]*jsonschema.Schema{"extension": {Type: "string", MinLength: ptr(1)}}},
		{Required: []string{"extensions"}, Properties: map[string]*jsonschema.Schema{"extensions": {Type: "array", MinItems: ptr(1)}}},
	}
	describe(prop(s, "attach"), "An ATTACH template; its {placeholders} are filled from the credentials' attach_params.")
	s.Properties["tables"].Types, s.Properties["tables"].Type = nil, "array" // required: null is no tables
	s.Properties["tables"].MinItems = ptr(1)
	t := prop(s, "tables").Items
	t.Required = []string{"name"}
	prop(t, "name").MinLength = ptr(1)
	describe(prop(t, "query"), "The read the table is loaded from; required without attach.")
	describe(prop(t, "cursor_column"), "A plain column whose highest loaded value the next run starts after.").Pattern = `^[A-Za-z0-9_]+$`
	return s
}

// --- Transformations ---

func transformationFileSchema() *jsonschema.Schema {
	s := objectSchema(reflect.TypeFor[transformationFile](), "yaml")
	s.Title = "FairTier transformation file (transformations/<name>.yaml)"
	s.Description = "How one dbt transformation of a FairTier workspace runs. The file's path names it: " +
		"transformations/<name>.yaml, where <name> is a lowercase DNS label fixed when it is created; git credentials are never in it."
	s.Required = []string{"enabled"}
	displayNameSchema(prop(s, "display_name"))
	s.Properties["repo_url"] = &jsonschema.Schema{
		Type: "string", Pattern: `^$|^` + caseless("https") + `://([^/?#@]*@)?[^/?#@]+([/?#]|$)`,
		Description: "The dbt project's https:// git URL; empty or absent: the workspace's own transformations repository.",
	}
	describe(prop(s, "repo_ref"), "The branch, tag or commit to run; main when empty.")
	s.Properties["schedule"] = cronSchema("A five-field cron expression (UTC): a bare * or a list of */N, values and ranges with an optional /N, no @shortcuts (both day fields restricted: a day matching either runs); the spaces and tabs around it are dropped. Empty or absent: on its trigger or manually.")
	s.Properties["trigger_after_pipeline"] = &jsonschema.Schema{
		Type: "string", Pattern: `^$|` + labelPattern,
		Description: "The name of the pipeline whose successful run starts this transformation.",
	}
	describe(prop(s, "dbt_selector"), "dbt's --select; every model when absent.")
	describe(prop(s, "enabled"), "Whether the schedule and the trigger run.")
	sch := describe(prop(s, "schemas"), "The catalog namespaces the models are written to, which no pipeline may write to.")
	sch.MaxItems = ptr(maxSchemas)
	// NormalizeSchemas' rules, which trim and lower-case each entry first:
	// schemaNamePattern in any case, at most maxSchemaName characters, not
	// main. The workspace writes the file back in lower case.
	sch.Items.Pattern = `^\s*[A-Za-z_][A-Za-z0-9_]{0,` + strconv.Itoa(maxSchemaName-1) + `}\s*$`
	sch.Items.Not = &jsonschema.Schema{Pattern: `^\s*` + caseless("main") + `\s*$`}
	sch.Items.Description = "A schema name: letters, digits and underscores, not starting with a digit, at most " +
		strconv.Itoa(maxSchemaName) + " characters, and not main (DuckDB's default schema)"
	return s
}

// --- Workflows ---

func workflowFileSchema() *jsonschema.Schema {
	s := objectSchema(reflect.TypeFor[workflowFile](), "yaml")
	s.Title = "FairTier workflow file (workflows/<name>.yaml)"
	s.Description = "A linear run of a FairTier workspace's pipelines and transformations, stopping at the first failed step unless that step says on_failure: continue. " +
		"The file's path names it: workflows/<name>.yaml, where <name> is a lowercase DNS label fixed when it is created."
	s.Required = []string{"steps"}
	displayNameSchema(prop(s, "display_name"))
	prop(s, "description").MaxLength = ptr(maxWorkflowDescription)
	s.Properties["schedule"] = cronSchema("A five-field cron expression (UTC): a bare * or a list of */N, values and ranges with an optional /N, no @shortcuts (both day fields restricted: a day matching either runs); the spaces and tabs around it are dropped. Empty or absent: manual only.")
	describe(prop(s, "enabled"), "Whether the schedule runs; true when absent.")
	steps := describe(prop(s, "steps"), "The steps, in order; each runs one pipeline or one transformation, at most once.")
	steps.Types, steps.Type = nil, "array" // required: null is no steps
	steps.MinItems, steps.MaxItems, steps.UniqueItems = ptr(1), ptr(MaxWorkflowSteps), true
	step := steps.Items
	step.Properties["pipeline"] = labelSchema("The pipeline's name (the file name of pipelines/<name>.yaml, without .yaml).")
	step.Properties["transformation"] = labelSchema("The transformation's name (the file name of transformations/<name>.yaml, without .yaml).")
	step.OneOf = []*jsonschema.Schema{{Required: []string{"pipeline"}}, {Required: []string{"transformation"}}}
	retries := describe(prop(step, "retries"), "How many times the step runs again after a failed attempt before it counts as failed. Absent: 0.")
	retries.Minimum, retries.Maximum = ptr(0.0), ptr(float64(MaxStepRetries))
	delay := describe(prop(step, "retry_delay_seconds"), "Seconds to wait before the first retry, doubled before each further one. Absent: 0.")
	delay.Minimum, delay.Maximum = ptr(0.0), ptr(float64(MaxStepRetryDelaySeconds))
	onFailure := describe(prop(step, "on_failure"), `What a step that still fails does: "stop" skips the later steps, "continue" runs them anyway (the run still ends failed). Absent: stop.`)
	onFailure.Enum = []any{OnFailureStop, OnFailureContinue}
	return s
}

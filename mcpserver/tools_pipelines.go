package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"connectrpc.com/connect"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// Authoring pipelines (agentic-workspace plan, v2). The tools call the same
// CreatePipeline / UpdatePipeline handlers the Console calls, so a definition
// an agent drafts passes exactly the checks a person's does — the rest_api
// schema, forced {"$secret": …} references, the credential-key refusal of the
// other types, the SQL dialect allowlist, the dataset rules — and is refused
// with the same field.
//
// What differs is credentials. The tools have no credentials argument at
// all: a secret is a person's to type, in the Console, never an agent's. An
// update sends none, which the API reads as "keep what is stored", so the
// API's own rules decide whether the stored ones still fit: a rest_api secret
// stays bound to the origins it was entered for. A save the API refuses for
// want of credentials comes back as an error that says what the person has
// to enter, for which pipeline and which host.
//
// A pipeline is never saved half-configured, not even disabled: a disabled
// pipeline can still be run with trigger_pipeline (or "Run now"), so
// "disabled until someone enters the secret" would not keep the worker from
// running it without one.

const pipelineSourceNote = `source_type is one of rest_api, sql_database, filesystem, google_sheets, duckdb, file_upload. source_config is that type's non-secret configuration as a JSON object; for rest_api it is a dlt RESTAPIConfig with exactly client (base_url, auth, paginator, headers), resources and optionally resource_defaults; for sql_database it may set tables, tables_config, chunk_size and backend ("pyarrow" or "sqlalchemy"; a new pipeline that names none is created with "pyarrow", and an update that names none keeps the stored one, so pass backend only to switch it), and the connection without its password: host, port, database, username, sslmode (then the person enters only the password; without host they enter a whole connection_string). Call get_pipeline on an existing pipeline of the same type to see the shape in use.

Credentials are never passed to this tool, and you must never ask the person for one. In a rest_api config, put a reference {"$secret": "<name>"} wherever a credential goes, e.g. "auth": {"type": "bearer", "token": {"$secret": "api_token"}} or a header "X-API-Key": {"$secret": "api_key"}; the value behind the name is entered by a person in the Console. A plain token, password or key in the config, or a credential-named key in any other type's config, is refused. Other types keep their credentials (connection string, access keys, Google sign-in) entirely outside source_config.`

const pipelineCredentialsNote = `A pipeline is only ever saved complete. When the save would need a credential nobody has entered yet — a {"$secret"} name with no stored value, stored secrets that would go to a new host, or a sql_database / filesystem / google_sheets source's own credentials — nothing is saved and the call fails with failed_precondition, naming the pipeline, the secret names and the host they will be sent to. Everything else in the definition has passed the server's checks by then. Pass that on to the person: they enter those values in the Console. The same goes for an update of a pipeline that has no credentials stored (a person cleared them): it is refused until they are entered, except a call that only sets enabled to false. On success, credentials.missing is empty.`

const createPipelineDesc = `Create a pipeline: a dlt ingestion job that loads one source into Iceberg tables in the namespace named by dataset_name. The definition goes through exactly the checks the Console's save does; a refusal names the offending field (invalid_argument), so fix that field and call again.

` + pipelineSourceNote + `

` + pipelineCredentialsNote + `

The pipeline is created disabled: an agent starts no data flow (an explicit enabled: true is refused with permission_denied). A person enables it in the Console, and only then does a schedule run it or trigger_pipeline start a run; tell the person what you created and that it waits for them. schedule is a cron expression; it runs once a person has enabled the pipeline. Returns the saved pipeline as get_pipeline shows it (secrets redacted).`

const updatePipelineDesc = `Change one pipeline. Only the fields you pass change; the rest are kept. source_config, when passed, replaces the whole configuration (one exception: a sql_database config without backend keeps the stored backend): start from get_pipeline's, but values get_pipeline shows as "[redacted]" are hidden, not real — a config containing "[redacted]" is refused, so leave such a value as a {"$secret"} reference or omit source_config to keep the stored one. The source type cannot change; create a new pipeline instead. Pass expected_version (the version you read) to have the change refused if someone else changed the pipeline since; a refusal means: read it again, then redo the change.

The stored credentials are kept as they are: this tool cannot set, change or clear them. Kept rest_api secrets only ever go to the hosts they were entered for, so moving client.base_url (or an OAuth access_token_url) to another host, or referencing a new {"$secret"} name, needs a person to enter the secrets in the Console, and the call says which.

` + pipelineSourceNote + `

` + pipelineCredentialsNote + `

Set enabled to false to stop the schedule without losing the definition; set schedule to "" for manual runs only. Turning a disabled pipeline on is refused (permission_denied): a person enables it in the Console. There is deliberately no delete tool — a person deletes pipelines in the Console.`

// jsonObject is a JSON object argument passed through byte for byte: decoding
// it into map[string]any would round every number through float64 and change
// a large integer (an incremental cursor's initial_value) on the way.
type jsonObject struct{ raw json.RawMessage }

func (o *jsonObject) UnmarshalJSON(b []byte) error {
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("source_config must be a JSON object")
	}
	o.raw = append(json.RawMessage(nil), trimmed...)
	return nil
}

// set reports whether the argument was passed.
func (o jsonObject) set() bool { return len(o.raw) > 0 }

func (o jsonObject) MarshalJSON() ([]byte, error) {
	if len(o.raw) == 0 {
		return []byte("{}"), nil
	}
	return o.raw, nil
}

type createPipelineIn struct {
	Name             string     `json:"name" jsonschema:"a short name, unique within the workspace, no spaces at its start or end"`
	SourceType       string     `json:"source_type" jsonschema:"rest_api, sql_database, filesystem, google_sheets, duckdb or file_upload"`
	SourceConfig     jsonObject `json:"source_config,omitempty" jsonschema:"the source's non-secret configuration as a JSON object, its shape set by source_type; credentials only as {\"$secret\": \"<name>\"} references (rest_api)"`
	DatasetName      string     `json:"dataset_name" jsonschema:"the namespace the tables are loaded into, e.g. stripe; a new one unless you mean to load into an existing pipeline's tables"`
	Schedule         string     `json:"schedule,omitempty" jsonschema:"five-field cron expression, UTC (e.g. 0 2 * * *; no @daily shortcuts, no seconds); omit for manual runs only"`
	WriteDisposition string     `json:"write_disposition,omitempty" jsonschema:"append (the default), replace (each run replaces the tables' contents) or merge (needs a primary key)"`
	MergeStrategy    string     `json:"merge_strategy,omitempty" jsonschema:"with merge only: upsert or insert-only; omit for the default"`
	Enabled          *bool      `json:"enabled,omitempty" jsonschema:"omit, or false: a pipeline an agent creates starts disabled, and true is refused"`
}

type updatePipelineIn struct {
	ID               string     `json:"id" jsonschema:"the pipeline's id, as list_pipelines reports it"`
	Name             *string    `json:"name,omitempty" jsonschema:"new name, no spaces at its start or end; omit to keep"`
	SourceConfig     jsonObject `json:"source_config,omitempty" jsonschema:"the complete new configuration as a JSON object (no [redacted] values); omit to keep"`
	DatasetName      *string    `json:"dataset_name,omitempty" jsonschema:"new namespace; omit to keep"`
	Schedule         *string    `json:"schedule,omitempty" jsonschema:"new five-field cron expression, UTC (no @daily shortcuts, no seconds); \"\" for manual runs only; omit to keep"`
	WriteDisposition *string    `json:"write_disposition,omitempty" jsonschema:"append, replace or merge; omit to keep"`
	MergeStrategy    *string    `json:"merge_strategy,omitempty" jsonschema:"upsert, insert-only or \"\" for the default; omit to keep"`
	Enabled          *bool      `json:"enabled,omitempty" jsonschema:"false stops scheduled runs; true (or omitted, on an enabled one) is refused on a pipeline that counts as disabled: its row, or a disable pushed to its file and not yet taken in (a person enables it); omit to keep"`
	ExpectedVersion  *string    `json:"expected_version,omitempty" jsonschema:"the version get_pipeline or list_pipelines returned; the change is refused if the pipeline changed since. Omit to change whatever is there now"`
}

func (in updatePipelineIn) changesNothing() bool {
	return in.Name == nil && !in.SourceConfig.set() && in.DatasetName == nil && in.Schedule == nil &&
		in.WriteDisposition == nil && in.MergeStrategy == nil && in.Enabled == nil
}

// pipelineCredentials is what a saved pipeline's credentials look like from
// outside: never a value.
type pipelineCredentials struct {
	// SecretNames are the {"$secret"} names a rest_api config references.
	SecretNames []string `json:"secret_names,omitempty"`
	// Missing is what a person still has to enter in the Console before the
	// pipeline can run: secret names, or the credential field of another type.
	Missing []string `json:"missing"`
}

type pipelineSaveOut struct {
	Pipeline    pipelineDetail      `json:"pipeline"`
	Credentials pipelineCredentials `json:"credentials"`
}

func createPipeline(ctx context.Context, b Backends, in createPipelineIn) (pipelineSaveOut, error) {
	if in.Enabled != nil && *in.Enabled {
		return pipelineSaveOut{}, connect.NewError(connect.CodePermissionDenied, &workspace.ErrAgentMayNotStart{Msg: workspace.AgentCreatesDisabledMsg})
	}
	cfg, err := agentSourceConfig(in.SourceConfig)
	if err != nil {
		return pipelineSaveOut{}, err
	}
	resp, err := b.Pipelines.CreatePipeline(ctx, connect.NewRequest(&pipelinev1.CreatePipelineRequest{
		Name: in.Name, SourceType: in.SourceType, SourceConfig: cfg, DatasetName: in.DatasetName,
		Schedule: in.Schedule, WriteDisposition: in.WriteDisposition, MergeStrategy: in.MergeStrategy,
	}))
	if err != nil {
		return pipelineSaveOut{}, credentialsNeeded(err, fmt.Sprintf("Pipeline %q was not created", in.Name),
			"create the pipeline in the Console with the definition you drafted and enter", true)
	}
	return savedPipeline(ctx, b, resp.Msg.Pipeline.GetId())
}

func updatePipeline(ctx context.Context, b Backends, in updatePipelineIn) (pipelineSaveOut, error) {
	if in.changesNothing() {
		return pipelineSaveOut{}, errors.New("nothing to change: pass at least one field besides id")
	}
	cfg, err := agentSourceConfig(in.SourceConfig)
	if err != nil {
		return pipelineSaveOut{}, err
	}
	cur, err := b.Pipelines.GetPipeline(ctx, connect.NewRequest(&pipelinev1.GetPipelineRequest{Id: in.ID}))
	if err != nil {
		return pipelineSaveOut{}, err
	}
	p := cur.Msg.Pipeline
	if !in.SourceConfig.set() {
		cfg = p.SourceConfig
	}
	what := fmt.Sprintf("Pipeline %q (id %s) was not changed", p.Name, in.ID)
	ask := fmt.Sprintf("open pipeline %q in the Console, make this change there and enter", p.Name)
	// The API keeps whatever is stored without checking it against the new
	// definition when nothing is entered, so a pipeline with nothing stored
	// (a person cleared it, or the change now needs a credential) would be
	// saved unable to run. Refuse that here, except for switching it off.
	if missing := missingCredentials(p.SourceType, cfg, cur.Msg); len(missing) > 0 && !in.onlyDisables() {
		return pipelineSaveOut{}, credentialsNeeded(&workspace.ErrInvalidSourceCredentials{
			Field: "source_credentials", Msg: "no credentials are stored for what this definition needs: " + strings.Join(missing, ", "),
			EnterSecrets: restAPIOnly(p.SourceType, missing),
			SendsTo:      restAPIOnly(p.SourceType, workspace.RestAPIConfigOrigins(json.RawMessage(cfg))),
		}, what, ask, false)
	}
	// The flag alone is written by itself: the whole-state update would
	// resend a stored display name a rule added since refuses.
	if in.onlyEnabled() {
		_, err = b.Pipelines.SetPipelineEnabled(ctx, connect.NewRequest(&pipelinev1.SetPipelineEnabledRequest{
			Id: in.ID, Enabled: *in.Enabled, ExpectedVersion: valueOr(in.ExpectedVersion, p.Version),
		}))
		if err != nil {
			return pipelineSaveOut{}, credentialsNeeded(err, what, ask, true)
		}
		return savedPipeline(ctx, b, in.ID)
	}
	// No source_credentials and no clear_credentials: the API keeps what is
	// stored and checks that it still fits the changed definition.
	_, err = b.Pipelines.UpdatePipeline(ctx, connect.NewRequest(&pipelinev1.UpdatePipelineRequest{
		Id:               in.ID,
		Name:             valueOr(in.Name, p.Name),
		SourceType:       p.SourceType,
		SourceConfig:     cfg,
		DatasetName:      valueOr(in.DatasetName, p.DatasetName),
		Schedule:         valueOr(in.Schedule, p.Schedule),
		WriteDisposition: valueOr(in.WriteDisposition, p.WriteDisposition),
		MergeStrategy:    valueOr(in.MergeStrategy, p.MergeStrategy),
		Enabled:          valueOr(in.Enabled, p.Enabled),
		// The merge is made against p: a change since it was read is refused.
		ExpectedVersion: valueOr(in.ExpectedVersion, p.Version),
	}))
	if err != nil {
		return pipelineSaveOut{}, credentialsNeeded(err, what, ask, true)
	}
	return savedPipeline(ctx, b, in.ID)
}

// onlyEnabled reports whether the call changes nothing but the flag.
func (in updatePipelineIn) onlyEnabled() bool {
	return in.Enabled != nil && in.Name == nil && !in.SourceConfig.set() && in.DatasetName == nil &&
		in.Schedule == nil && in.WriteDisposition == nil && in.MergeStrategy == nil
}

// onlyDisables reports whether the call does nothing but switch the
// pipeline off, which is allowed even while it lacks credentials.
func (in updatePipelineIn) onlyDisables() bool {
	return in.onlyEnabled() && !*in.Enabled
}

func restAPIOnly(sourceType string, names []string) []string {
	if sourceType != "rest_api" {
		return nil
	}
	return names
}

// savedPipeline reads the pipeline back as get_pipeline shows it, with what
// it still lacks. The save has happened by then, so a failed read says so:
// an agent told "error" would create the pipeline a second time.
func savedPipeline(ctx context.Context, b Backends, id string) (pipelineSaveOut, error) {
	resp, err := b.Pipelines.GetPipeline(ctx, connect.NewRequest(&pipelinev1.GetPipelineRequest{Id: id}))
	if err != nil {
		return pipelineSaveOut{}, fmt.Errorf("the pipeline was saved (id %s) but could not be read back (%w); call get_pipeline with that id, do not save it again", id, err)
	}
	return pipelineSaveOut{
		Pipeline:    getPipelineOutOf(resp.Msg).Pipeline,
		Credentials: credentialsOf(resp.Msg),
	}, nil
}

// credentialsOf says what a saved pipeline still needs.
func credentialsOf(resp *pipelinev1.GetPipelineResponse) pipelineCredentials {
	p := resp.GetPipeline()
	out := pipelineCredentials{Missing: missingCredentials(p.GetSourceType(), p.GetSourceConfig(), resp)}
	if p.GetSourceType() == "rest_api" {
		out.SecretNames = workspace.RestAPISecretNames(json.RawMessage(p.GetSourceConfig()))
	}
	return out
}

// missingCredentials is what a definition of sourceType with config would
// still need a person to enter, given what the pipeline in stored holds.
// Stored credentials count as enough: the API checks them on every save
// that changes where they go. With none stored, a rest_api config needs a
// value for every secret it references, and any other type whatever its
// own validator asks for.
func missingCredentials(sourceType, config string, stored *pipelinev1.GetPipelineResponse) []string {
	missing := []string{}
	if stored.GetHasCredentials() || stored.GetConnectionId() != "" {
		return missing
	}
	cfg := json.RawMessage(config)
	if sourceType == "rest_api" {
		return append(missing, workspace.RestAPISecretNames(cfg)...)
	}
	var ce *workspace.ErrInvalidSourceCredentials
	if err := workspace.ValidateSourceCredentials(sourceType, cfg, nil); errors.As(err, &ce) {
		missing = append(missing, ce.Field)
	}
	return missing
}

// maxSourceConfigBytes caps an agent's source_config.
const maxSourceConfigBytes = 256 << 10

// agentSourceConfig checks what only an agent's config can get wrong: a value
// copied from get_pipeline's redacted view would otherwise be stored as the
// literal text "[redacted]".
func agentSourceConfig(o jsonObject) (string, error) {
	if !o.set() {
		return "", nil
	}
	if len(o.raw) > maxSourceConfigBytes {
		return "", fmt.Errorf("source_config is larger than %d KB", maxSourceConfigBytes>>10)
	}
	var v any
	if err := json.Unmarshal(o.raw, &v); err != nil {
		return "", fmt.Errorf("source_config is not valid JSON: %v", err)
	}
	if at, ok := findRedacted(v, ""); ok {
		return "", fmt.Errorf(`source_config%s is %q, which get_pipeline shows in place of a hidden value; it is not the value. Keep a credential as a {"$secret": "<name>"} reference, write the real non-secret value, or omit source_config to keep the stored configuration`, at, redacted)
	}
	return string(o.raw), nil
}

// findRedacted returns the path of the first string holding the redaction
// marker.
func findRedacted(v any, at string) (string, bool) {
	switch t := v.(type) {
	case map[string]any:
		for _, k := range slices.Sorted(maps.Keys(t)) {
			if p, ok := findRedacted(t[k], at+"."+k); ok {
				return p, true
			}
		}
	case []any:
		for i, e := range t {
			if p, ok := findRedacted(e, fmt.Sprintf("%s[%d]", at, i)); ok {
				return p, true
			}
		}
	case string:
		return at, strings.Contains(t, redacted)
	}
	return "", false
}

// credentialsNeeded turns a save the API refused for want of credentials into
// what the agent must tell the person. Any other error passes through as the
// API answered it. what says what did not happen; ask what the person does in
// the Console, completed with the values to enter. checked says the API
// refused it, so the rest of the definition has passed its validation.
func credentialsNeeded(err error, what, ask string, checked bool) error {
	var ce *workspace.ErrInvalidSourceCredentials
	if !errors.As(err, &ce) || ce.Field == "source_type" {
		return err
	}
	var enter string
	switch {
	case len(ce.EnterSecrets) > 0:
		enter = "the secret " + plural(len(ce.EnterSecrets), "value") + " for " + quoteList(ce.EnterSecrets)
		if len(ce.SendsTo) > 0 {
			enter += ", which will be sent to " + strings.Join(ce.SendsTo, ", ")
		}
	default:
		enter = "the source's credentials (" + ce.Field + ")"
	}
	passed := ""
	if checked {
		passed = " The rest of the definition passed the server's checks."
	}
	return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
		"%s: it needs credentials, which only a person can enter, in the Console.%s "+
			"Ask the person to %s %s. Do not ask for the values in this conversation, and do not put them in source_config. (The server said: %s)",
		what, passed, ask, enter, ce.Msg))
}

func plural(n int, word string) string {
	if n == 1 {
		return word
	}
	return word + "s"
}

func quoteList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = fmt.Sprintf("%q", n)
	}
	return strings.Join(q, ", ")
}

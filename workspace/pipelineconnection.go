package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// A pipeline file names the workspace connection its credentials use with a
// top-level, non-secret `connection: <name>` (workspace as code, "Identity in
// files"): the connection's name, its immutable slug (migration 000022). A
// file written before it named the connection by its display name, which
// readers still take, the name first (resolve), until the file format is
// published (plan step 8); the converge renders the name.
//
// The reference is pipelines.connection_id (Pipeline.ConnectionID, migration
// 000021), which the file's line is rendered from; the store writes it from
// oauth.connection_id in the stored credentials, which the poll and the
// .credentials.age render resolve into the connection's refresh token, and
// which a file's line is applied to:
//
//   - a name the workspace has attaches that connection (the oauth member of
//     the credentials becomes {connection_id}; a google_sheets pipeline whose
//     .age file the box owned is handed back to this service, which renders
//     it from the connection);
//   - a name it does not have is refused on an edit of a live pipeline, and
//     accepted on an import or a restore as "needs connection": the name is
//     kept in Pipeline.UnresolvedConnection, so the rendered file keeps the
//     line, and the pipeline runs from its .credentials.age file; the adopt
//     pass attaches the connection once one of that name exists;
//   - no line on an edit of a pipeline that uses a connection is refused: a
//     file cannot say which other credentials to use. Detach in the Console.

// connectionIndex is a workspace's connections by id, by name and by display
// name.
type connectionIndex struct {
	names     map[string]string     // connection id → name
	byName    map[string]Connection // name → connection
	byDisplay map[string]Connection // display name → connection
}

// loadConnectionIndex lists the workspace's connections; none without a
// connection store.
func (m *PipelineMirror) loadConnectionIndex(ctx context.Context, customerSlug string) (connectionIndex, error) {
	ix := connectionIndex{names: map[string]string{}, byName: map[string]Connection{}, byDisplay: map[string]Connection{}}
	if m.Connections == nil {
		return ix, nil
	}
	conns, err := m.Connections.ListConnections(ctx, customerSlug)
	if err != nil {
		return ix, fmt.Errorf("list connections: %w", err)
	}
	for _, c := range conns {
		ix.names[c.ID] = c.Name
		ix.byName[c.Name] = c
		ix.byDisplay[c.DisplayName] = c
	}
	return ix, nil
}

// resolve is the connection a file's connection: line names: by its name,
// else (a file in the form before names) by its display name.
func (ix connectionIndex) resolve(ref string) (Connection, bool) {
	if c, ok := ix.byName[ref]; ok {
		return c, true
	}
	c, ok := ix.byDisplay[ref]
	return c, ok
}

// fileConnection is the connection: line of p's file: the name of the
// connection creds (p's stored credentials) reference, else the name its
// file gave it that the workspace does not have (also beside a reference to
// a connection deleted since), else "".
func (ix connectionIndex) fileConnection(p *Pipeline, creds json.RawMessage) string {
	if name := ix.attachedName(p, creds); name != "" {
		return name
	}
	return p.UnresolvedConnection
}

// namesAttached reports whether ref names the existing connection p's
// credentials use.
func (ix connectionIndex) namesAttached(p *Pipeline, ref string) bool {
	id, ok := googleConnectionRef(p.SourceType, p.SourceCredentials)
	if !ok || ix.names[id] == "" {
		return false
	}
	conn, found := ix.resolve(ref)
	return found && conn.ID == id
}

// attachedName is the name of the existing connection creds reference, or "".
func (ix connectionIndex) attachedName(p *Pipeline, creds json.RawMessage) string {
	if id, ok := googleConnectionRef(p.SourceType, creds); ok {
		return ix.names[id]
	}
	return ""
}

// listedFileConnection is fileConnection for a listed row, which carries
// its connection_id and no credentials.
func (ix connectionIndex) listedFileConnection(p *Pipeline) string {
	if name := ix.names[p.ConnectionID]; p.ConnectionID != "" && name != "" {
		return name
	}
	return p.UnresolvedConnection
}

// renderDefinitions renders every pipeline's definition file.
func (m *PipelineMirror) renderDefinitions(ctx context.Context, customerSlug string, pipelines []Pipeline, slugs map[PipelineID]string) (map[string]definitionFile, error) {
	connections, err := m.fileConnections(ctx, customerSlug, pipelines)
	if err != nil {
		return nil, err
	}
	return renderPipelineFiles(pipelines, slugs, connections)
}

// fileConnections is the connection: line of every pipeline that has one.
func (m *PipelineMirror) fileConnections(ctx context.Context, customerSlug string, pipelines []Pipeline) (map[PipelineID]string, error) {
	ix, err := m.loadConnectionIndex(ctx, customerSlug)
	if err != nil {
		return nil, err
	}
	out := make(map[PipelineID]string)
	for i := range pipelines {
		p := &pipelines[i]
		if name := ix.listedFileConnection(p); name != "" {
			out[p.ID] = name
		}
	}
	return out, nil
}

// connectionChange is what applying a file's connection: line did to a
// pipeline, beyond its credentials.
type connectionChange struct {
	// reclaim: the box's .credentials.age file is replaced by this
	// service's render from the attached connection.
	reclaim bool
	// attached: the credentials now reference another connection, which
	// the box's .credentials.age file has only after a converge.
	attached bool
}

// applyFileConnection gives p the connection its file names (name, "" for no
// line). p carries the credentials the row is about to store and the row's
// UnresolvedConnection and CredentialsExternal. live is an edit of a live
// pipeline: a name the workspace does not have is refused there, and kept as
// needs connection otherwise (an import, a restore). reason is why the file
// can't be taken, "" when it can.
func applyFileConnection(p *Pipeline, name string, ix connectionIndex, live bool) (change connectionChange, reason string) {
	current := ix.fileConnection(p, p.SourceCredentials)
	if name == current {
		return change, ""
	}
	if ix.namesAttached(p, name) {
		// The connection it uses, by its display name (a file from before
		// names): the converge writes its name.
		return change, ""
	}
	attached := ix.attachedName(p, p.SourceCredentials) != ""
	if name == "" {
		if attached && live {
			return change, "the file drops the line connection: " + current + "; a pipeline that uses a connection keeps naming it, so put the line back, or detach the connection in the Console"
		}
		p.UnresolvedConnection = ""
		return change, ""
	}
	if !isGoogleOAuthSourceType(p.SourceType) {
		return change, "connection: names a Google connection, which a " + p.SourceType + " pipeline does not use; remove the line"
	}
	conn, ok := ix.resolve(name)
	if !ok {
		if live {
			return change, "it names the connection " + name + ", which this workspace does not have; connect it first" + keepLine(current)
		}
		p.UnresolvedConnection = name
		return change, ""
	}
	return attachConnection(p, conn)
}

// attachConnection makes p's credentials reference conn, with the checks a
// Console save of the reference makes (PipelineService.checkGoogleConnection).
func attachConnection(p *Pipeline, conn Connection) (change connectionChange, reason string) {
	if conn.Type != ConnectionTypeGoogle {
		return change, "the connection " + conn.Name + " is not a Google connection"
	}
	if scope := googleScopeRequired(p.SourceType); scope != "" && !conn.HasGoogleScope(scope) {
		return change, "the connection " + conn.Name + " is not authorized for Google Drive; reconnect it and allow Drive access"
	}
	creds, err := storeGoogleOAuth(p.SourceType, p.SourceCredentials, &googleOAuthCredential{ConnectionID: conn.ID})
	if err != nil {
		return change, "its credentials cannot take the connection " + conn.Name
	}
	// What the box owns is not this service's to check: a google_sheets
	// credential is the oauth member alone and is replaced whole; any other
	// keeps the box's file, which the worker prefers. The oauth member is
	// this service's either way, so a duckdb one is checked against the
	// file's extensions all the same.
	change.reclaim = p.CredentialsExternal && p.SourceType == "google_sheets"
	if err := validateAttachedCredentials(p, creds, change.reclaim); err != nil {
		return connectionChange{}, "its credentials do not fit the connection " + conn.Name + ": " + refusalReason(p.SourceType, err)
	}
	p.SourceCredentials = creds
	p.UnresolvedConnection = ""
	if change.reclaim {
		p.CredentialsExternal = false
	}
	change.attached = true
	return change, ""
}

// validateAttachedCredentials validates the credentials attachConnection
// stores: whole when this service owns them, else the oauth member a duckdb
// pipeline uses only with its gdrive extension.
func validateAttachedCredentials(p *Pipeline, creds json.RawMessage, reclaim bool) error {
	if !p.CredentialsExternal || reclaim {
		return ValidateSourceCredentials(p.SourceType, p.SourceConfig, creds)
	}
	if p.SourceType != "duckdb" {
		return nil
	}
	var cfg duckdbConfig
	if err := json.Unmarshal(p.SourceConfig, &cfg); err != nil {
		return &ErrInvalidSourceCredentials{Field: "oauth", Msg: "duckdb: source_config does not parse"}
	}
	return validateDuckDBOAuth(cfg, &googleOAuthCredential{ConnectionID: "attached"})
}

func keepLine(current string) string {
	if current == "" {
		return ", or remove the line"
	}
	return ", or put back connection: " + current
}

// storeConnectionChange writes what applyFileConnection changed beside the
// row's definition: the needs-connection name, and the reclaim of a box-owned
// credential file. Best-effort like the ownership flips it mirrors; a failure
// is logged and the next pass or save retries.
func (m *PipelineMirror) storeConnectionChange(ctx context.Context, st *pipelineAdoptState, p *Pipeline, before string, change connectionChange) {
	if change.attached {
		st.reRender = true
	}
	if m.Ownership == nil {
		return
	}
	if p.UnresolvedConnection != before {
		if err := m.Ownership.SetPipelineUnresolvedConnection(ctx, p.ID, p.UnresolvedConnection); err != nil && m.Logger != nil {
			m.Logger.WarnContext(ctx, "set unresolved connection", "pipeline", p.ID, "err", err)
		}
	}
	if change.reclaim {
		m.reclaimForConnection(ctx, p.ID)
	}
}

// reclaimForConnection returns a box-owned credential file to this
// service's render, for a connection attached from a file.
func (m *PipelineMirror) reclaimForConnection(ctx context.Context, id PipelineID) {
	if err := m.Ownership.SetPipelineCredentialsExternal(ctx, id, false, ""); err != nil {
		if m.Logger != nil {
			m.Logger.WarnContext(ctx, "reclaim credentials for a connection: clear external flag", "pipeline", id, "err", err)
		}
		return
	}
	if err := m.Ownership.DeletePipelineCredentialRender(ctx, id); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "reclaim credentials for a connection: drop render row", "pipeline", id, "err", err)
	}
}

// adoptConnections is the workspace's connection index for one adopt pass,
// listed once and only when a file needs it.
func (m *PipelineMirror) adoptConnections(ctx context.Context, customerSlug string, st *pipelineAdoptState) (connectionIndex, error) {
	if st.connections == nil {
		ix, err := m.loadConnectionIndex(ctx, customerSlug)
		if err != nil {
			return ix, err
		}
		st.connections = &ix
	}
	return *st.connections, nil
}

// attachPendingConnections attaches the connection each needs-connection
// pipeline's file names once the workspace has one of that name: the file is
// unchanged, so no edit would ever be adopted for it. The caller holds
// HoldSaves.
func (m *PipelineMirror) attachPendingConnections(ctx context.Context, st *pipelineAdoptState) error {
	for i := range st.pipelines {
		listed := &st.pipelines[i]
		if listed.UnresolvedConnection == "" || st.isSaved(listed.ID) {
			continue
		}
		ix, err := m.adoptConnections(ctx, listed.CustomerSlug, st)
		if err != nil {
			return err
		}
		conn, ok := ix.resolve(listed.UnresolvedConnection)
		if !ok {
			continue
		}
		if err := m.attachPendingConnection(ctx, st, ix, listed, conn); err != nil {
			return err
		}
	}
	return nil
}

// attachPendingConnection attaches conn to the listed needs-connection
// pipeline.
func (m *PipelineMirror) attachPendingConnection(ctx context.Context, st *pipelineAdoptState, ix connectionIndex, listed *Pipeline, conn Connection) error {
	// The full row: the list carries no credentials.
	p, err := m.Pipelines.GetPipeline(ctx, listed.ID)
	if errors.Is(err, ErrPipelineNotFound) {
		return nil // archived since the list
	}
	if err != nil {
		return fmt.Errorf("get pipeline %s: %w", listed.ID, err)
	}
	// The list is the pass's snapshot: an edit this pass adopted may have
	// named another connection or dropped the line, and a Console save may
	// have entered credentials. Only a row still waiting for conn, and using
	// no connection that exists, is attached.
	if p.UnresolvedConnection != listed.UnresolvedConnection || ix.attachedName(p, p.SourceCredentials) != "" {
		listed.UnresolvedConnection = p.UnresolvedConnection
		return nil
	}
	change, reason := attachConnection(p, conn)
	if reason != "" {
		m.refuseAttach(ctx, p, conn, reason)
		return nil
	}
	p.UpdatedAt = time.Now()
	m.markRenderPending(ctx, p.ID)
	if err := m.Pipelines.UpdatePipeline(ctx, p); err != nil {
		return fmt.Errorf("attach connection %s to %s: %w", conn.Name, p.Name, err)
	}
	m.storeConnectionChange(ctx, st, p, listed.UnresolvedConnection, change)
	listed.UnresolvedConnection = ""
	if m.Logger != nil {
		m.Logger.InfoContext(ctx, "pipeline connection attached", "pipeline", p.ID, "connection", conn.Name)
	}
	return nil
}

// refuseAttach reports that a needs-connection pipeline cannot take the
// connection of the name its file gives (not a Google connection, or one
// without the Drive access a duckdb source needs): logged and notified once
// per pipeline, connection and reason while this process runs; the pipeline
// keeps waiting, and the next pass tries again (a reconnect with Drive access
// is then attached).
func (m *PipelineMirror) refuseAttach(ctx context.Context, p *Pipeline, conn Connection, reason string) {
	filePath := pipelineFilePath(p)
	if !m.importSkips.firstReport(filePath, "connection:"+conn.ID+":"+reason) {
		return
	}
	if m.Logger != nil {
		m.Logger.WarnContext(ctx, "pipeline connection not attached", "path", filePath, "pipeline", p.ID, "connection", conn.Name, "reason", reason)
	}
	m.notify(ctx, Notification{
		CustomerSlug: p.CustomerSlug,
		Type:         "info",
		Title:        "Pipeline connection could not be used",
		Body: fmt.Sprintf("%s names the connection %s, which this workspace now has, but %s. The pipeline still runs from its credentials file and still needs a connection.",
			filePath, conn.Name, reason),
		Link: "/pipelines?pipeline=" + string(p.ID),
	})
}

// notifyNeedsConnection tells the user an imported pipeline names a
// connection the workspace does not have.
func (m *PipelineMirror) notifyNeedsConnection(ctx context.Context, p *Pipeline, filePath string) {
	if p.UnresolvedConnection == "" {
		return
	}
	if m.Logger != nil {
		m.Logger.InfoContext(ctx, "imported pipeline needs a connection", "path", filePath, "pipeline", p.ID, "connection", p.UnresolvedConnection)
	}
	m.notify(ctx, Notification{
		CustomerSlug: p.CustomerSlug,
		Type:         "info",
		Title:        "Pipeline needs a connection",
		Body: fmt.Sprintf("%s names the connection %s, which this workspace does not have. The pipeline runs from its credentials file until you connect %s; it is then used without a change to the file.",
			filePath, p.UnresolvedConnection, p.UnresolvedConnection),
		Link: "/pipelines?pipeline=" + string(p.ID),
	})
}

// attachConnectionByName turns a save's AttachConnection (the API's
// connection_slug) into the credentials that name the connection by id, the
// one form the rest of a save knows, so it is checked as every other
// connection reference is (checkGoogleConnection). It comes alone: with
// credentials typed in the same request, or a clear, it is refused.
func (s *PipelineService) attachConnectionByName(ctx context.Context, customerSlug string, p *Pipeline, clearing bool) error {
	name := strings.TrimSpace(p.AttachConnection)
	if name == "" {
		return nil
	}
	const field = "connection_slug"
	if !isEmptyJSON(p.SourceCredentials) || clearing {
		return &ErrInvalidSourceCredentials{Field: field, Msg: "connection_slug cannot be given with source_credentials or clear_credentials"}
	}
	if s.Connections == nil {
		return &ErrInvalidSourceCredentials{Field: field, Msg: "connections are not enabled on this server"}
	}
	conn, err := s.Connections.GetConnectionByName(ctx, customerSlug, name)
	if errors.Is(err, ErrConnectionNotFound) {
		return &ErrInvalidSourceCredentials{Field: field, Msg: fmt.Sprintf("this workspace has no connection named %q", name)}
	}
	if err != nil {
		return fmt.Errorf("resolve connection: %w", err)
	}
	creds, err := json.Marshal(map[string]map[string]string{"oauth": {"connection_id": conn.ID}})
	if err != nil {
		return fmt.Errorf("build connection reference: %w", err)
	}
	if _, ok := googleConnectionRef(p.SourceType, creds); !ok {
		return &ErrInvalidSourceCredentials{Field: field, Msg: p.SourceType + ": this source type does not take its credentials from a connection"}
	}
	p.SourceCredentials = creds
	return nil
}

// CredentialsFingerprint is a read's fingerprint of the pipeline's stored
// credentials (secret_fingerprint.go): of the box-managed .credentials.age
// file's blob SHA while the credentials live only there, else of the stored
// credentials. "" when there are none, or for a row read without them (a
// list).
func (p *Pipeline) CredentialsFingerprint(f *SecretFingerprints) string {
	if p.CredentialsExternal && p.CredentialsExternalSHA != "" {
		return f.Of("pipeline", "credentials_file", []byte(p.CredentialsExternalSHA))
	}
	return f.Of("pipeline", "source_credentials", p.SourceCredentials)
}

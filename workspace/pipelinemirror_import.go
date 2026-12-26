package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Hydration (control-plane/workspace-split Phase 3B): a box's workspace
// database starts empty, and the adopt pass only ever looks at files it holds
// a render row for — so a fresh box serves zero pipelines even though its
// Gitea repo carries the full set. The import pass closes that gap: every
// pipelines/<slug>.yaml the database does not track yet is read back into a
// row, keeping the id the file carries, so the box, the dlt-worker's run rows
// and the central cache all keep addressing the same pipeline.
//
// It is strictly read-only toward the repo, and it never deletes: a row whose
// file disappeared is adoptDeletions' (pipelinemirror_delete.go), which
// archives it and keeps its run history.
//
// Turned on by wiring Importer, which the box binary does and central does
// not: centrally the Console remains the only create path (git-centric gaps
// #4), and importing there would resurrect a pipeline in the window between
// its row being deleted and its file being removed.

// PipelineImporter creates a pipeline row with a caller-supplied id. Separate
// from PipelineRepository.CreatePipeline, which lets Postgres mint the id:
// hydration must preserve the id the repo file already carries.
type PipelineImporter interface {
	ImportPipeline(ctx context.Context, p *Pipeline) error
}

// importUnrendered creates a row for every definition file the database does
// not track. A file it cannot take is left in place and reported once; only a
// repo read or an unexpected write failure aborts the pass. No importer wired
// (central) means no hydration at all.
func (m *PipelineMirror) importUnrendered(ctx context.Context, client RepoFileClient, customerSlug string, st *pipelineAdoptState) error {
	if m.Importer == nil {
		return nil
	}
	tracked := trackedPaths(st.renders, func(r PipelineDefinitionRender) string { return r.Path })
	// The file of the pipeline being saved: a deleted one's is still in the
	// tree, and taking it would bring the pipeline straight back.
	tracked[st.savedPath()] = true
	taken := liveImportedSet(st.pipelines)

	// Moves and returning files first (pipelinemirror_restore.go): they
	// carry a dlt_name a row already holds, which an import would refuse.
	restored, err := m.restoreUnrendered(ctx, client, customerSlug, st, tracked, taken)
	if err != nil {
		return err
	}

	imported := 0
	for _, filePath := range sortedPaths(st.yamlTree) {
		if tracked[filePath] || restored[filePath] {
			continue // this database rendered it; drift is the adopt pass's job
		}
		ok, err := m.importFile(ctx, client, customerSlug, filePath, st, taken)
		if err != nil {
			return err
		}
		if ok {
			imported++
		}
	}

	if imported > 0 && m.Logger != nil {
		m.Logger.InfoContext(ctx, "pipelines imported from repo", "customer", customerSlug, "count", imported)
	}
	return nil
}

// liveImportedSet is what the live pipelines hold, which an import may not
// reuse.
func liveImportedSet(pipelines []Pipeline) importedSet[PipelineID] {
	taken := newImportedSet[PipelineID]()
	for _, p := range pipelines {
		taken.add(p.ID, p.Name)
		taken.dltNames[p.DltName] = true
		taken.displayNames[p.DisplayName] = true
	}
	return taken
}

// importFile reads one untracked definition file and creates its row,
// reporting whether it did.
func (m *PipelineMirror) importFile(ctx context.Context, client RepoFileClient, customerSlug, filePath string, st *pipelineAdoptState, taken importedSet[PipelineID]) (bool, error) {
	blobSHA := st.yamlTree[filePath]
	content, _, err := client.GetContents(ctx, pipelinesRepo, filePath)
	if err != nil {
		return false, fmt.Errorf("get %s: %w", filePath, err)
	}
	p, reason := parseImportablePipeline(content, customerSlug, filePath, taken)
	if p == nil {
		m.reportUnparsed(ctx, client, customerSlug, filePath, blobSHA, content, reason)
		return false, nil
	}
	reason, err = m.importRefusal(ctx, customerSlug, filePath, content, st, p, taken)
	if err != nil {
		return false, err
	}
	if reason != "" {
		m.refuseImport(ctx, client, customerSlug, filePath, blobSHA, reason)
		return false, nil
	}

	ev, err := beginGitChange(ctx, client, customerSlug, gitImport, pipelinesRepo, filePath, "", blobSHA)
	if err != nil {
		return false, fmt.Errorf("import %s: %w", filePath, err)
	}
	if err := m.Importer.ImportPipeline(ctx, p); err != nil {
		if errors.Is(err, ErrPipelineAlreadyExists) {
			ev.Finish(ctx, AuditInvalid, "already_exists", nil)
			m.reportImportSkip(ctx, nil, customerSlug, filePath, blobSHA, "a pipeline with that id, name or display name already exists")
			return false, nil
		}
		finishGitChange(ctx, ev, "", err)
		return false, fmt.Errorf("import %s: %w", filePath, err)
	}
	finishGitChange(ctx, ev, string(p.ID), nil)
	recordAdoption(ctx, planePipelines, outcomeImported,
		attrRepoPath.String(filePath), attrPipelineID.String(string(p.ID)),
		attrSourceType.String(p.SourceType))
	m.recordDefinitionRender(ctx, p.ID, filePath, blobSHA)
	if p.ConnectionID != "" && !p.CredentialsExternal {
		// Its credential file is this service's to render from the
		// connection, and none exists yet: the sweep renders it now. Marked
		// after the insert, which mints the id; a restart in between renders
		// it anyway (the startup converge).
		m.markRenderPending(ctx, p.ID)
		st.reRender = true
	}
	m.notifyNeedsConnection(ctx, p, filePath)
	taken.add(p.ID, p.Name)
	taken.dltNames[p.DltName] = true
	taken.displayNames[p.DisplayName] = true
	return true, nil
}

// importRefusal is why a parsed file can't be imported, or "": it gives p its
// credentials and connection on the way.
func (m *PipelineMirror) importRefusal(ctx context.Context, customerSlug, filePath, content string, st *pipelineAdoptState, p *Pipeline, taken importedSet[PipelineID]) (string, error) {
	// Under one dlt name two pipelines share one load state: the worker
	// would already be running this file on the other pipeline's cursors.
	if taken.dltNames[p.DltName] {
		return "another pipeline already keeps its load state under dlt_name " + p.DltName + "; give this file a dlt_name of its own, or remove the line and give it a name no other pipeline has had", nil
	}
	if err := checkImportedDataset(content, p); err != nil {
		return err.Error(), nil
	}
	// A file someone wrote by hand may not take a schema a transformation
	// lists. A rendered one is imported (refusing it would lose it, see
	// checkImportedDataset); the catalog grants nothing to a clash either way.
	// No file may load into a schema made for transformations: the header is
	// only text, and no pipeline ever had such a dataset.
	reason, err := m.importDatasetTaken(ctx, content, customerSlug, p.DatasetName)
	if err != nil || reason != "" {
		return reason, err
	}
	return m.importCredentials(ctx, customerSlug, filePath, st, p)
}

// importCredentials gives an imported pipeline its credentials and the
// connection its file names, or why it can't be taken.
func (m *PipelineMirror) importCredentials(ctx context.Context, customerSlug, filePath string, st *pipelineAdoptState, p *Pipeline) (string, error) {
	// This process holds only the box's age PUBLIC key, so a credential file
	// it finds beside the definition is one it can never re-render. Marking
	// it external keeps the converge from deleting it as stale; a Console
	// credential edit reclaims ownership the usual way.
	_, hasCredentials := st.ageTree[credentialPathFor(filePath)]
	p.CredentialsExternal = hasCredentials
	// Its destination is the file's: the poll vouches for it only once
	// credentials are entered for it in the Console (credential_destination).
	p.DestinationUnverified = true
	// Through the one credential path all the same: with nothing entered and
	// nothing readable it keeps the (absent) row value, and the worker checks
	// a rest_api pipeline's references and origins before every run. Refusing
	// here instead would lose a rendered file (checkImportedDataset).
	creds, err := resolveSourceCredentials(credentialRequest{
		sourceType: p.SourceType, config: p.SourceConfig,
		existing: true, storedUnknown: true,
	})
	if err != nil {
		return refusalReason(p.SourceType, err), nil
	}
	p.SourceCredentials = creds
	// The connection the file names: attached when the workspace has it,
	// else kept as needs connection, and the pipeline runs from its .age
	// file. No render row exists yet, so nothing is reclaimed but the flag.
	ix, err := m.adoptConnections(ctx, customerSlug, st)
	if err != nil {
		return "", err
	}
	_, reason := applyFileConnection(p, p.fileConnection, ix, false)
	return reason, nil
}

// importDatasetTaken is datasetTaken for a hand-written file and only the
// reserved check for a rendered one.
func (m *PipelineMirror) importDatasetTaken(ctx context.Context, content, customerSlug, dataset string) (string, error) {
	if !strings.HasPrefix(content, pipelineFileHeader) {
		return m.datasetTaken(ctx, customerSlug, dataset)
	}
	return m.Schemas.DatasetReserved(ctx, customerSlug, dataset)
}

// checkImportedDataset refuses a reserved dataset name in a file someone wrote
// by hand. A file the Console rendered is a pipeline that already existed, read
// back into a fresh database: it is imported, and notifyReservedDataset asks
// the user to rename it. Refusing that one would also lose it, because the next
// converge deletes rendered files that have no row (deleteStaleRendered).
func checkImportedDataset(content string, p *Pipeline) error {
	if strings.HasPrefix(content, pipelineFileHeader) {
		return nil
	}
	return validateNewDatasetName(p.DatasetName, "")
}

// reportUnparsed reports a new file the import could not read. One its schema
// refuses is a file someone wrote as a pipeline, so the user is told why:
// the stricter reading since step 8 would otherwise drop, without a word, a
// file that used to be taken.
func (m *PipelineMirror) reportUnparsed(ctx context.Context, client RepoFileClient, customerSlug, filePath, blobSHA, content, reason string) {
	if schemaRefusal(DefinitionPipeline, content, reason) {
		m.refuseImport(ctx, client, customerSlug, filePath, blobSHA, reason)
		return
	}
	m.reportImportSkip(ctx, client, customerSlug, filePath, blobSHA, reason)
}

// refuseImport is reportImportSkip for a reason the user has to act on: it also
// raises a notification, once per (path, blob sha) for the life of the process.
func (m *PipelineMirror) refuseImport(ctx context.Context, client RepoFileClient, customerSlug, filePath, blobSHA, reason string) {
	if !m.importSkips.firstReport(filePath, blobSHA) {
		return
	}
	recordGitRefusal(ctx, client, customerSlug, gitImportRefused, pipelinesRepo, filePath, "", blobSHA, "invalid_argument")
	if m.Logger != nil {
		m.Logger.WarnContext(ctx, "pipeline file not imported", "path", filePath, "reason", reason)
	}
	if m.Notifications == nil {
		return
	}
	n := Notification{
		CustomerSlug: customerSlug,
		Type:         "info",
		Title:        "Pipeline file could not be added",
		Body:         fmt.Sprintf("%s in your workspace repo was not added to the Console: %s. Fix the file and commit it again.", filePath, reason),
		Link:         "/pipelines",
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify refused import", "path", filePath, "err", err)
	}
}

// parseImportablePipeline strictly parses a repo file into a new pipeline row.
// It returns nil with a user-facing reason the file cannot be imported, or nil
// with an empty reason when there is simply nothing to do (the id already has
// a row, only without render bookkeeping).
//
// The path names the pipeline: pipelines/<name>.yaml, a lowercase DNS label;
// the file carries no id: (a new row's is minted on insert, or kept from its
// uploads prefix), and the display name is display_name:, else the name.
func parseImportablePipeline(content, customerSlug, filePath string, taken importedSet[PipelineID]) (*Pipeline, string) {
	name := strings.TrimSuffix(path.Base(filePath), ".yaml")
	if skip, reason := importIdentity(name, taken); skip {
		return nil, reason
	}
	f, reason, err := parsePipelineFile(content)
	if err != nil || reason != "" {
		return nil, cmpOr(reason, "its schema could not be checked")
	}
	p, err := pipelineFromFile(importedUploadID(f, content, taken), f)
	if err != nil {
		return nil, "the file's source_config cannot be read"
	}
	p.Name = name
	restoreFileUpload(p)
	// Before the display name may fall back below: the worker runs a file
	// without dlt_name under the display name the file has.
	dltName, ok := importedDltName(f.DltName, p)
	if !ok {
		return nil, "the file's dlt_name is not a name dlt can use for a pipeline"
	}
	p.DltName = dltName
	// Display names are unique (as names were before migration 000015): one
	// already taken, or none, shows the name instead.
	if p.DisplayName == "" || taken.displayNames[p.DisplayName] {
		p.DisplayName = name
	}
	p.Schedule = trimSchedule(p.Schedule)
	if err := validatePipelineSchedule(p.Schedule); err != nil {
		return nil, "the file's schedule is not valid: " + refusalReason(p.SourceType, err)
	}
	if err := validatePipelineSourceConfig(p); err != nil {
		return nil, "the file's source_config is not valid: " + refusalReason(p.SourceType, err)
	}
	p.CustomerSlug = customerSlug
	// The repo carries no creation time, and reconstructing one from git
	// history would cost a call per file for a display-only field.
	p.CreatedAt = time.Now()
	p.UpdatedAt = p.CreatedAt
	return p, ""
}

// importIdentity checks the file's name against the rows there are. skip
// says not to import it: with a reason, a refusal; without one, the file of a
// pipeline that already has its row.
func importIdentity(name string, taken importedSet[PipelineID]) (skip bool, reason string) {
	if !ValidPipelineName(name) {
		return true, "the file name is not a valid pipeline name: rename it to 1 to 63 lowercase letters, digits and '-', starting and ending with a letter or digit"
	}
	if taken.names[name] {
		return true, "" // that pipeline's own file, without render bookkeeping
	}
	return false, ""
}

// importedUploadID is the uid a rendered file_upload pipeline's file without
// id: keeps, from its uploads prefix (fileUploadID), or "". Not one a live
// pipeline has: that file reads another pipeline's uploads. Not a file
// someone wrote by hand either.
func importedUploadID(f pipelineFile, content string, taken importedSet[PipelineID]) PipelineID {
	id := fileUploadID(f)
	if id == "" || taken.ids[id] || !strings.HasPrefix(content, pipelineFileHeader) {
		return ""
	}
	return id
}

// fileUploadID is the uid a file_upload pipeline's rendered file carries in
// its uploads prefix (…/uploads/<uid>/, resolveFileUploadPipeline), or "".
// The import of a file without id: takes it as the pipeline's id, so the
// uploads stay attached and restoreFileUpload recognises the rewrite.
func fileUploadID(f pipelineFile) PipelineID {
	if f.SourceType != "filesystem" {
		return ""
	}
	bucketURL, _ := f.SourceConfig["bucket_url"].(string)
	rest, ok := strings.CutSuffix(bucketURL, "/")
	if !ok {
		return ""
	}
	i := strings.LastIndex(rest, "/uploads/")
	if i < 0 {
		return ""
	}
	id := rest[i+len("/uploads/"):]
	if uuid.Validate(id) != nil || strings.Contains(id, "/") {
		return ""
	}
	return PipelineID(id)
}

// restoreFileUpload reverses the file_upload → filesystem rewrite the render
// applies (resolveFileUploadPipeline). A file_upload pipeline is rendered in
// the plain "filesystem" form the pipeline worker can load, so importing the
// file as written would silently change the pipeline's type and lose its
// file-drop identity — the upload surface disappears, and the next save would
// make that permanent.
//
// The marker is exact rather than heuristic: only that rewrite points a bucket
// URL at the pipeline's OWN file-drop prefix (…/uploads/<id>/). size_bytes and
// uploaded_at are not in the rendered file; they are display-only and
// FileDropService reads them back from the bucket.
func restoreFileUpload(p *Pipeline) {
	if p.SourceType != "filesystem" {
		return
	}
	var cfg struct {
		filesystemConfig
		Tables []filesystemTable `json:"tables"`
	}
	if err := json.Unmarshal(p.SourceConfig, &cfg); err != nil {
		return
	}
	if !strings.HasSuffix(cfg.BucketURL, "/uploads/"+string(p.ID)+"/") {
		return
	}
	files := make([]UploadedFile, 0, len(cfg.Tables))
	for _, t := range cfg.Tables {
		files = append(files, UploadedFile{Name: t.Name, File: t.FileGlob})
	}
	raw, err := json.Marshal(fileUploadConfig{Files: files})
	if err != nil {
		return
	}
	p.SourceType = SourceTypeFileUpload
	p.SourceConfig = raw
}

// credentialPathFor maps a rendered definition path to the .age credential
// path beside it — the pair shares a slug so a rename moves both.
func credentialPathFor(definitionPath string) string {
	return strings.TrimSuffix(definitionPath, ".yaml") + ".credentials.age"
}

// trackedPaths collects the repo paths a render-bookkeeping table already
// accounts for, whatever the row type.
func trackedPaths[K comparable, V any](rows map[K]V, path func(V) string) map[string]bool {
	tracked := make(map[string]bool, len(rows))
	for _, row := range rows {
		tracked[path(row)] = true
	}
	return tracked
}

// importedSet holds the ids and display names an import batch must not reuse:
// the id is the primary key and (customer_slug, name) is unique, so a file
// colliding with either is refused before the insert rather than after. A
// pipeline's dlt name is unique too (dltNames; transformations have none).
type importedSet[ID comparable] struct {
	ids          map[ID]bool
	names        map[string]bool
	dltNames     map[string]bool
	displayNames map[string]bool
}

func newImportedSet[ID comparable]() importedSet[ID] {
	return importedSet[ID]{ids: make(map[ID]bool), names: make(map[string]bool), dltNames: make(map[string]bool), displayNames: make(map[string]bool)}
}

func (s importedSet[ID]) add(id ID, name string) {
	s.ids[id] = true
	s.names[name] = true
}

func (m *PipelineMirror) reportImportSkip(ctx context.Context, client RepoFileClient, customerSlug, filePath, blobSHA, reason string) {
	if reason == "" || !m.importSkips.firstReport(filePath, blobSHA) {
		return
	}
	if client != nil {
		// A file that does not parse: refused, like any other.
		recordGitRefusal(ctx, client, customerSlug, gitImportRefused, pipelinesRepo, filePath, "", blobSHA, "invalid_argument")
	}
	if m.Logger != nil {
		m.Logger.WarnContext(ctx, "pipeline file not imported", "path", filePath, "reason", reason)
	}
}

// importSkips suppresses repeat logs for a repo file the import pass cannot
// take. The sweep re-reads the same tree every interval, so an unfixable file
// would otherwise warn forever; keying on the blob sha means a new commit on
// the same path is reported again.
type importSkips struct {
	mu   sync.Mutex
	seen map[string]string // path → blob sha last reported
}

// firstReport records (path, blobSHA) and reports whether it is new.
func (s *importSkips) firstReport(path, blobSHA string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen[path] == blobSHA {
		return false
	}
	if s.seen == nil {
		s.seen = make(map[string]string)
	}
	s.seen[path] = blobSHA
	return true
}

// forget drops what was reported for path, so the next report is new.
func (s *importSkips) forget(path string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.seen, path)
}

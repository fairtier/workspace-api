package workspace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"gopkg.in/yaml.v3"
)

// transformationsDir holds the transformations' execution configs in the
// transformations repository.
const transformationsDir = "transformations/"

// transformationsRepo is the box Gitea repo holding the customer's dbt
// project (seeded by the box's deploy-time seed job). The mirror manages only
// the transformations/ directory inside it — the dbt code itself (models/,
// macros/, dbt_project.yml, …) is customer-owned and never touched.
const transformationsRepo = "transformations"

// TransformationDefinitionRender is the transformation mirror's bookkeeping
// for one rendered transformations/<slug>.yaml: the path and Gitea blob sha
// of the mirror's last write. Same cache semantics as
// PipelineDefinitionRender: a lost row costs one missed drift signal, never
// correctness.
type TransformationDefinitionRender struct {
	TransformationID TransformationID
	Path             string
	BlobSHA          string
	// RefusedBlobSHA is the last repo blob the adopt pass refused to take
	// into the central cache (unparseable, foreign id, foreign trigger
	// pipeline). It suppresses repeat notifications for the same refused
	// commit; a successful render or adoption clears it.
	RefusedBlobSHA string
	// DeletionHeld and DeletionRefused are PipelineDefinitionRender's: a
	// file deleted in git whose transformation is kept, held by the
	// mass-deletion guard or refused because a workflow step uses it.
	DeletionHeld    bool
	DeletionRefused bool
	// PendingDisplayName is the display name the file asks for while
	// another transformation holds it (pendingDisplayNames), or "".
	PendingDisplayName string
}

// DeletionPending is whether the file is gone from the repo while its
// transformation stays, held or refused.
func (r TransformationDefinitionRender) DeletionPending() bool {
	return r.DeletionHeld || r.DeletionRefused
}

// TransformationDefinitionRenderStore persists transformation
// definition-render bookkeeping. Rows are removed by the
// transformation-delete FK cascade; the mirror only ever upserts.
type TransformationDefinitionRenderStore interface {
	UpsertTransformationDefinitionRender(ctx context.Context, r *TransformationDefinitionRender) error
	// GetTransformationDefinitionRenders returns all rows for a customer's
	// transformations, keyed by transformation id (one batch read per
	// converge).
	GetTransformationDefinitionRenders(ctx context.Context, customerSlug string) (map[TransformationID]TransformationDefinitionRender, error)
	// MarkTransformationDefinitionRefused stamps the refused blob sha
	// without touching the last-render bookkeeping (adopt pass).
	MarkTransformationDefinitionRefused(ctx context.Context, id TransformationID, refusedSHA string) error
	// MarkTransformationDefinitionDeletion sets the held and refused flags
	// of a deletion from git (adopt pass).
	MarkTransformationDefinitionDeletion(ctx context.Context, id TransformationID, held, refused bool) error
	// SetTransformationPendingDisplayName records (or, with "", clears) the
	// display name the file asks for while another transformation has it.
	// A render keeps it.
	SetTransformationPendingDisplayName(ctx context.Context, id TransformationID, display string) error
}

// TransformationMirror renders a customer's transformation execution configs
// (which repo/ref to run, schedule, selector — never the dbt code) into the
// box's transformations repo as transformations/<slug>.yaml
// (control-plane/workspace-split Phase 2F, the transformations twin of
// PipelineMirror). Git credentials for connected external repos are NOT
// rendered — they stay central-only and keep flowing to the worker via the
// poll.
type TransformationMirror struct {
	Workspaces      Resolver
	Credentials     BoxGitCredentialStore
	Transformations TransformationRepository
	// Pipelines validates trigger_after_pipeline references on adoption, so
	// a repo edit can't chain a transformation onto another tenant's
	// pipeline. Required for the adopt pass; the rendering converge never
	// uses it.
	Pipelines TransformationPipelines
	// DefinitionRenders keeps per-file blob-sha bookkeeping — the drift
	// signal behind overwrite-and-notify and the adopt pass. Optional: nil
	// disables drift detection and adoption, never the converge itself.
	DefinitionRenders TransformationDefinitionRenderStore
	// Notifications, when set, raises the in-app notifications for
	// overwritten, adopted, and refused out-of-band edits. Optional.
	Notifications Notifier
	// Importer, when set, lets the adopt pass CREATE rows for definition
	// files this database does not track yet — hydration for a box whose
	// workspace database starts empty (Phase 3B, see
	// transformationmirror_import.go). Optional, and deliberately left nil
	// centrally, where the Console is the only create path.
	Importer TransformationImporter
	// NewClient builds a Gitea client for a box (same factory shape as
	// PipelineMirror.NewClient).
	NewClient func(baseURL, username, token string) RepoFileClient
	// OnSchemasChanged, when set, is called after an adopt or import pass
	// took a transformation from the repo, so the catalog's grants follow
	// the repo's schemas without waiting for the next periodic pass.
	OnSchemasChanged func(ctx context.Context, customerSlug string)
	// Schemas serialises the adopt pass with the API's saves (HoldSaves).
	// Nil: no lock.
	Schemas *TransformationSchemas
	// WorkflowRenders lets the mass-deletion guard count the workflow files
	// missing from the same repo. Optional: nil counts transformations only.
	WorkflowRenders WorkflowDefinitionRenderReader
	Logger          *slog.Logger

	// importSkips dedupes the import pass's "could not import" warnings
	// across sweeps.
	importSkips importSkips
	// deletionSkips dedupes the held and refused deletion notifications:
	// transformationsDir → the held set, a file path → its dependants.
	deletionSkips importSkips
}

// transformationFile is the rendered YAML shape of one transformation
// execution config; git credentials are deliberately absent. The file names
// its transformation by its path (transformations/<name>.yaml), carries its
// display name as display_name: and trigger_after_pipeline as the pipeline's
// name, and no id: (release B of workspace as code). Its schema is the
// published one (definition_schema.go), checked before a file is read
// (parseTransformationFile).
type transformationFile struct {
	DisplayName string `yaml:"display_name,omitempty"`
	RepoURL     string `yaml:"repo_url,omitempty"`
	RepoRef     string `yaml:"repo_ref"`
	// Schedule is a cron expression; empty means trigger-only.
	Schedule string `yaml:"schedule,omitempty"`
	// TriggerAfterPipeline names the pipeline by name.
	TriggerAfterPipeline string `yaml:"trigger_after_pipeline,omitempty"`
	DBTSelector          string `yaml:"dbt_selector,omitempty"`
	Enabled              bool   `yaml:"enabled"`
	// Schemas are the catalog namespaces the models are written to
	// (transformation_schemas.go).
	Schemas []string `yaml:"schemas,omitempty"`
}

// parseTransformationFile checks a transformation file against its schema
// and decodes it, or says why it is refused.
func parseTransformationFile(content string) (transformationFile, string, error) {
	var f transformationFile
	reason, err := parseDefinitionFile(DefinitionTransformation, content, &f)
	return f, reason, err
}

// SyncCustomer converges the box's transformations repo to the customer's
// current transformation set. Customers outside the mirror's scope (shared
// substrate, box not provisioned, no deposited credential yet) are skipped
// silently. A concurrent commit (stale sha) is retried once with a fresh
// tree; conflicting writes are never forced.
//
// author is the acting Console user when the sync was triggered by a save,
// nil for platform-initiated syncs; it becomes the git author of every
// commit this converge makes.
func (m *TransformationMirror) SyncCustomer(ctx context.Context, customerSlug string, author *CommitAuthor) (err error) {
	ctx, span := tracer.Start(ctx, "TransformationMirror.SyncCustomer", trace.WithAttributes(
		attrSlug.String(customerSlug),
		attrRepoPlane.String(planeTransformations),
	))
	started, inScope := time.Now(), false
	defer func() { recordSync(ctx, span, planeTransformations, started, err, inScope) }()

	client, _, ok, err := boxMirrorClientFor(ctx, m.Workspaces, m.Credentials, m.NewClient, customerSlug, m.Logger)
	if err != nil || !ok {
		return err
	}
	inScope = true

	// Adopt before converging, deletions included, so the converge can't
	// write back what git just changed or removed (PipelineMirror.SyncCustomer).
	// The catalog follows on the save's own reconcile.
	ctx, unlock := m.Schemas.HoldSaves(ctx)
	defer unlock()
	if err := m.adoptFirst(ctx, customerSlug); err != nil {
		return err
	}

	transformations, err := m.Transformations.ListTransformationsByCustomer(ctx, customerSlug)
	if err != nil {
		return fmt.Errorf("list transformations: %w", err)
	}
	defRenders, err := m.convergeRenderRows(ctx, client, customerSlug, transformations)
	if err != nil {
		return err
	}
	desired, err := renderTransformationFiles(withPendingDisplayNames(transformations, defRenders))
	if err != nil {
		return err
	}
	span.SetAttributes(attribute.Int("workspace.repo.definition_files", len(desired)))

	if err := m.converge(ctx, client, customerSlug, desired, defRenders, author); errors.Is(err, ErrRepoFileChanged) {
		// Something else committed between our tree read and write. One
		// fresh-tree retry; a second conflict is surfaced, never overridden.
		// defRenders is deliberately NOT re-read: files the first attempt
		// already converged compare content-equal on the retry and adopt the
		// new sha silently, so no double drift notification.
		span.AddEvent("workspace.repo.converge_retry")
		return m.converge(ctx, client, customerSlug, desired, defRenders, author)
	} else if err != nil {
		return err
	}
	return nil
}

// adoptFirst is the adopt pass a converge runs before it renders.
func (m *TransformationMirror) adoptFirst(ctx context.Context, customerSlug string) error {
	if _, err := m.adoptChanges(ctx, customerSlug); err != nil {
		return fmt.Errorf("adopt repo changes before converging: %w", err)
	}
	if _, err := m.adoptDeletions(ctx, customerSlug); err != nil {
		return fmt.Errorf("adopt repo deletions before converging: %w", err)
	}
	return nil
}

// converge diffs the repo's transformations/ directory against desired and
// applies the minimum set of put/delete commits. Files outside
// transformations/*.yaml (the dbt project itself) are never touched.
func (m *TransformationMirror) converge(ctx context.Context, client RepoFileClient, customerSlug string, desired map[string]transformationDefinitionFile, defRenders map[TransformationID]TransformationDefinitionRender, author *CommitAuthor) error {
	tree, err := client.ListTree(ctx, transformationsRepo)
	if err != nil {
		return fmt.Errorf("list %s tree: %w", transformationsRepo, err)
	}
	existing := transformationTreeYAML(tree)
	if err := convergeDefinitionSchema(ctx, client, transformationsRepo, tree, DefinitionTransformation); err != nil {
		return err
	}

	for _, filePath := range sortedPaths(desired) {
		if err := m.upsertFile(ctx, client, customerSlug, filePath, desired[filePath], existing, defRenders, author); err != nil {
			return err
		}
	}
	// Rendered-only: the same hydration hazard applies here, and the dbt
	// project around these files is the customer's.
	return deleteStaleRendered(ctx, client, transformationsRepo, existing, desired, author)
}

// transformationTreeYAML returns the managed transformations/*.yaml paths
// (path → blob sha). Everything else in the repo is the customer's dbt
// project and stays unmanaged.
func transformationTreeYAML(tree []RepoFileEntry) map[string]string {
	files := make(map[string]string)
	for _, e := range tree {
		if strings.HasPrefix(e.Path, transformationsDir) && strings.HasSuffix(e.Path, ".yaml") {
			files[e.Path] = e.SHA
		}
	}
	return files
}

// upsertFile creates filePath when absent, or updates it when its content
// differs from the desired render — overwriting drift with a notification,
// exactly like the pipeline mirror's save-path converge (an explicit Console
// save is newer intent than an out-of-band edit).
func (m *TransformationMirror) upsertFile(ctx context.Context, client RepoFileClient, customerSlug, filePath string, df transformationDefinitionFile, existing map[string]string, defRenders map[TransformationID]TransformationDefinitionRender, author *CommitAuthor) error {
	msg := fmt.Sprintf("Render %s", filePath)
	treeSHA, inTree := existing[filePath]
	if !inTree {
		if waitsOnReference(ctx, m.Importer != nil, planeTransformations, string(df.transformationID), defRenders[df.transformationID].DeletionRefused) {
			return nil // deleted in git: writing it back would undo that
		}
		newSHA, err := client.PutContents(ctx, transformationsRepo, filePath, df.content, "", msg, author)
		if err != nil {
			return fmt.Errorf("put %s: %w", filePath, err)
		}
		recordCommit(ctx, planeTransformations, "upsert", filePath)
		m.recordDefinitionRender(ctx, df.transformationID, filePath, newSHA)
		return nil
	}
	current, sha, err := client.GetContents(ctx, transformationsRepo, filePath)
	if err != nil {
		return fmt.Errorf("get %s: %w", filePath, err)
	}
	row, tracked := defRenders[df.transformationID]
	if current == df.content {
		m.adoptInSyncRender(ctx, df.transformationID, filePath, treeSHA, row, tracked)
		return nil
	}
	drifted := tracked && row.Path == filePath && row.BlobSHA != treeSHA
	newSHA, err := client.PutContents(ctx, transformationsRepo, filePath, df.content, sha, msg, author)
	if err != nil {
		return fmt.Errorf("put %s: %w", filePath, err)
	}
	recordCommit(ctx, planeTransformations, "upsert", filePath)
	m.recordDefinitionRender(ctx, df.transformationID, filePath, newSHA)
	if drifted {
		m.notifyDefinitionDrift(ctx, customerSlug, filePath)
	}
	return nil
}

// adoptInSyncRender stamps the drift row when the repo file already equals
// the rendered content but the bookkeeping does not yet reflect it (same
// contract as the pipeline mirror's twin: nothing was overwritten, so there
// is nothing to report).
func (m *TransformationMirror) adoptInSyncRender(ctx context.Context, id TransformationID, filePath, treeSHA string, row TransformationDefinitionRender, tracked bool) {
	if !tracked || row.BlobSHA != treeSHA || row.Path != filePath {
		m.recordDefinitionRender(ctx, id, filePath, treeSHA)
	}
}

// definitionRenderRows loads the drift bookkeeping for a customer; nil when
// the store is not wired (drift detection off).
func (m *TransformationMirror) definitionRenderRows(ctx context.Context, customerSlug string) (map[TransformationID]TransformationDefinitionRender, error) {
	if m.DefinitionRenders == nil {
		return nil, nil
	}
	rows, err := m.DefinitionRenders.GetTransformationDefinitionRenders(ctx, customerSlug)
	if err != nil {
		return nil, fmt.Errorf("get definition renders: %w", err)
	}
	return rows, nil
}

// recordDefinitionRender best-effort stamps the row after a write (a lost
// write costs one missed drift signal, never correctness).
func (m *TransformationMirror) recordDefinitionRender(ctx context.Context, id TransformationID, filePath, blobSHA string) {
	if m.DefinitionRenders == nil {
		return
	}
	err := m.DefinitionRenders.UpsertTransformationDefinitionRender(ctx, &TransformationDefinitionRender{
		TransformationID: id,
		Path:             filePath,
		BlobSHA:          blobSHA,
	})
	if err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "record transformation render", "transformation", id, "err", err)
	}
}

// notifyDefinitionDrift raises the in-app notification for an out-of-band
// repo edit the converge just overwrote. Best-effort.
func (m *TransformationMirror) notifyDefinitionDrift(ctx context.Context, customerSlug, filePath string) {
	trace.SpanFromContext(ctx).AddEvent("workspace.repo.drift_overwritten", trace.WithAttributes(
		attrRepoPath.String(filePath),
	))
	if m.Notifications == nil {
		return
	}
	n := Notification{
		CustomerSlug: customerSlug,
		Type:         "info",
		Title:        "Transformation file changed outside the Console",
		Body:         fmt.Sprintf("%s in your workspace repo was edited outside the Console; the Console version has been reapplied. The overwritten change remains in the file's git history.", filePath),
		Link:         "/transformations",
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify transformation drift", "customer", customerSlug, "err", err)
	}
}

// transformationDefinitionFile is one desired transformations/<slug>.yaml:
// the rendered content plus the owning transformation (for render
// bookkeeping and drift attribution).
type transformationDefinitionFile struct {
	transformationID TransformationID
	content          string
}

// withPendingDisplayNames is transformations as their files render them: one
// still waiting for its file's display name (pendingDisplayNames) keeps the
// file saying it, rather than its name for as long as the wait lasts.
func withPendingDisplayNames(transformations []Transformation, rows map[TransformationID]TransformationDefinitionRender) []Transformation {
	out := slices.Clone(transformations)
	for i := range out {
		if row := rows[out[i].ID]; row.PendingDisplayName != "" && out[i].DisplayName == out[i].Name {
			out[i].DisplayName = row.PendingDisplayName
		}
	}
	return out
}

// renderTransformationFiles maps transformations to path → desired file.
func renderTransformationFiles(transformations []Transformation) (map[string]transformationDefinitionFile, error) {
	slugs := transformationFileSlugs(transformations)
	files := make(map[string]transformationDefinitionFile, len(transformations))
	for _, t := range transformations {
		content, err := renderTransformationFile(&t)
		if err != nil {
			return nil, fmt.Errorf("render transformation %s: %w", t.ID, err)
		}
		files[transformationsDir+slugs[t.ID]+".yaml"] = transformationDefinitionFile{transformationID: t.ID, content: content}
	}
	return files, nil
}

func renderTransformationFile(t *Transformation) (string, error) {
	// Release B of workspace as code: no id: (the path is the name), the
	// display name as display_name:, and the trigger by the pipeline's name.
	// Readers since release A (workspace-api 0.55.0) take this shape.
	f := transformationFile{
		DisplayName:          t.DisplayName,
		RepoURL:              t.RepoURL,
		RepoRef:              t.RepoRef,
		Schedule:             t.Schedule,
		TriggerAfterPipeline: triggerKey(t),
		DBTSelector:          t.DBTSelector,
		Enabled:              t.Enabled,
		Schemas:              t.Schemas,
	}
	out, err := yaml.Marshal(f)
	if err != nil {
		return "", fmt.Errorf("marshal: %w", err)
	}
	return definitionFileHeader(DefinitionTransformation) + string(out), nil
}

// triggerKey is how a file names the pipeline a transformation runs after:
// its name, which every read fills in. The id is only a fallback for a row
// read without it; the readers no longer take one (step 8), so such a render
// would be refused if a person edited it before the next converge renders
// the name.
func triggerKey(t *Transformation) string {
	if t.TriggerAfterPipelineID == "" {
		return ""
	}
	return cmp.Or(t.TriggerAfterPipelineName, string(t.TriggerAfterPipelineID))
}

// transformationFileSlugs assigns each transformation its file slug: its
// name, which is unique and never changes, so no file moves.
func transformationFileSlugs(transformations []Transformation) map[TransformationID]string {
	slugs := make(map[TransformationID]string, len(transformations))
	for _, t := range transformations {
		slugs[t.ID] = t.Name
	}
	return slugs
}

// displayName is the display name a file carries: display_name:, or
// name: as files written before names were the identity have it.
func (f transformationFile) displayName() string { return f.DisplayName }

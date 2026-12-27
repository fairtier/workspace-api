package workspace

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Adopt-on-drift (control-plane/workspace-split Phase 2B): the box's
// pipelines repo is the source of truth, so out-of-band commits are pulled
// INTO the database instead of being overwritten. The pass is strictly
// read-only toward the repo — it writes only rows — which keeps it safe to
// run without the age or OAuth material the rendering converge needs.
//
// Semantics per foreign definition commit (blob sha differs from the last
// recorded render):
//   - parses cleanly, same id, same source type → the row adopts the repo
//     state; the user is notified "updated from your repo".
//   - anything else → the file is left alone, the user is notified once (the
//     refused sha is recorded), and the row keeps its state. The next Console
//     save still overwrites — an explicit save is newer intent.
//
// Foreign .age commits flip the pipeline to externally-managed credentials
// (see upsertCredentialFile — same flag, shared with the save-path converge).
//
// On the box (Importer wired) the pass also takes in what git adds and
// removes: a new file is imported (importUnrendered), a moved or returning
// file moves or un-archives its pipeline by dlt_name
// (pipelinemirror_restore.go), and a rendered file that is gone archives its
// pipeline (adoptDeletions, after the mass-deletion guard and the reference
// check, mirror_deletions.go).

// AdoptCustomer runs one adopt pass for a customer, deletions included.
// Out-of-scope customers (shared substrate, no deposited credential) are
// skipped silently.
func (m *PipelineMirror) AdoptCustomer(ctx context.Context, customerSlug string) (err error) {
	ctx, span := tracer.Start(ctx, "PipelineMirror.AdoptCustomer", trace.WithAttributes(
		attrSlug.String(customerSlug),
		attrRepoPlane.String(planePipelines),
	))
	defer func() { endSpan(span, err) }()

	// Under the lock of the API's saves, from reading the rows on: a dataset
	// and a schema of the same name can't both pass their checks, and a
	// save's converge can't fall between the reads and the writes.
	ctx, unlock := m.Schemas.HoldSaves(ctx)
	defer unlock()
	reRender, err := m.adoptChanges(ctx, customerSlug)
	if err != nil {
		return err
	}
	if err := m.adoptDeletions(ctx, customerSlug); err != nil {
		return err
	}
	if reRender || m.renderPending(ctx, customerSlug) {
		return m.SyncCustomer(ctx, customerSlug, nil)
	}
	return nil
}

// adoptChanges is the pass without deletions: imports, moves, restores and
// edits. The caller holds HoldSaves. reRender is true when the pass attached
// a connection, which reaches the box's .credentials.age file only with a
// converge (a caller that converges anyway may ignore it).
func (m *PipelineMirror) adoptChanges(ctx context.Context, customerSlug string) (reRender bool, err error) {
	client, _, ok, err := m.clientFor(ctx, customerSlug)
	if err != nil || !ok || m.DefinitionRenders == nil {
		return false, err // no bookkeeping — cannot tell foreign commits apart
	}
	st, err := m.loadAdoptState(ctx, client, customerSlug)
	if err != nil {
		return false, err
	}
	// Hydration first (Phase 3B): rows created here match the tree exactly,
	// so the adopt loop below has nothing left to do for them — and working
	// off the same snapshot keeps the pass at one tree listing.
	if err := m.importUnrendered(ctx, client, customerSlug, st); err != nil {
		return st.reRender, err
	}

	trace.SpanFromContext(ctx).SetAttributes(
		attribute.Int("workspace.repo.definition_files", len(st.yamlTree)),
		attribute.Int("workspace.pipelines", len(st.pipelines)),
	)
	for i := range st.pipelines {
		p := &st.pipelines[i]
		if st.isSaved(p.ID) {
			continue // the save's converge writes it
		}
		if err := m.adoptDefinition(ctx, client, p, st); err != nil {
			return st.reRender, err
		}
		m.notifyReservedDataset(ctx, p)
	}
	if err := m.attachPendingConnections(ctx, st); err != nil {
		return st.reRender, err
	}
	m.flagForeignCredentialFiles(ctx, client, customerSlug, st.pipelines, st.ageTree)
	return st.reRender, nil
}

// pipelineAdoptState is the snapshot one adopt pass works from: the two
// managed file sets in the repo tree, and the rows they map onto.
type pipelineAdoptState struct {
	// client is the repo the pass reads, for the audit trail's commit list.
	client    RepoFileClient
	pipelines []Pipeline
	renders   map[PipelineID]PipelineDefinitionRender
	yamlTree  map[string]string
	ageTree   map[string]string
	// repoEmpty is a listing with no files at all: a reset or unreadable
	// repo, never a reason to delete anything.
	repoEmpty bool
	// saved is the pipeline whose save runs this pass, if any.
	saved savedResource
	// savedMissing is 1 when the saved pipeline's own file is gone: it is
	// not deleted, but it still counts toward the mass-deletion guard.
	savedMissing int
	// refusedMoves counts the files gone by a refused move
	// (holdRefusedMoves): never deleted nor held, but they count toward the
	// guard, as a reset that drops two files is no single removal for
	// carrying an old copy of one of them.
	refusedMoves int
	// connections is the workspace's connections, listed once a file needs
	// them (adoptConnections).
	connections *connectionIndex
	// reRender: the pass attached a connection to a pipeline, which the
	// box's .credentials.age file carries only after a converge.
	reRender bool
}

// isSaved reports whether id is the pipeline being saved.
func (st *pipelineAdoptState) isSaved(id PipelineID) bool {
	return st.saved.id != "" && st.saved.id == string(id)
}

// savedPath is the definition path of the pipeline being saved, or "".
func (st *pipelineAdoptState) savedPath() string {
	if st.saved.name == "" {
		return ""
	}
	return "pipelines/" + st.saved.name + ".yaml"
}

func (m *PipelineMirror) loadAdoptState(ctx context.Context, client RepoFileClient, customerSlug string) (*pipelineAdoptState, error) {
	tree, err := client.ListTree(ctx, pipelinesRepo)
	if err != nil {
		return nil, fmt.Errorf("list %s tree: %w", pipelinesRepo, err)
	}
	st := &pipelineAdoptState{client: client, repoEmpty: len(tree) == 0}
	st.saved, _ = savedOf(ctx, planePipelines)
	st.yamlTree, st.ageTree = partitionPipelineTree(tree)

	if st.pipelines, err = m.Pipelines.ListPipelinesByCustomer(ctx, customerSlug); err != nil {
		return nil, fmt.Errorf("list pipelines: %w", err)
	}
	if st.renders, err = m.DefinitionRenders.GetPipelineDefinitionRenders(ctx, customerSlug); err != nil {
		return nil, fmt.Errorf("get definition renders: %w", err)
	}
	return st, nil
}

// adoptDefinition inspects one pipeline's rendered definition for a foreign
// commit and adopts or refuses it. A file that is gone is adoptDeletions'.
func (m *PipelineMirror) adoptDefinition(ctx context.Context, client RepoFileClient, p *Pipeline, st *pipelineAdoptState) error {
	row, tracked := st.renders[p.ID]
	if !tracked {
		return nil // never rendered — the next save-converge bootstraps it
	}
	treeSHA, inTree := st.yamlTree[row.Path]
	if !inTree || treeSHA == row.BlobSHA {
		return nil
	}
	if treeSHA == row.RefusedBlobSHA {
		return nil // already refused and reported this exact commit
	}

	content, current, err := m.readForeignEdit(ctx, client, row.Path, p.ID)
	if err != nil || current == nil {
		return err
	}
	adopted, change, refuseReason, err := m.adoptableWithConnection(ctx, st, content, current)
	if err != nil {
		return err
	}
	if adopted == nil {
		m.refuseAdoption(ctx, client, p, row.Path, treeSHA, refuseReason)
		return nil
	}

	if err := m.storeAdoptedEdit(ctx, client, st, adopted, current, change, row.Path, treeSHA); err != nil {
		return fmt.Errorf("adopt %s: %w", row.Path, err)
	}
	recordAdoption(ctx, planePipelines, outcomeAdopted,
		attrRepoPath.String(row.Path), attrPipelineID.String(string(p.ID)))
	m.recordDefinitionRender(ctx, p.ID, row.Path, treeSHA)
	m.notifyAdopted(ctx, p.CustomerSlug, row.Path, p.ID)
	return nil
}

// storeAdoptedEdit is storeAdopted as a git change in the audit trail: not
// written when it cannot be recorded.
func (m *PipelineMirror) storeAdoptedEdit(ctx context.Context, client RepoFileClient, st *pipelineAdoptState, adopted, current *Pipeline, change connectionChange, filePath, treeSHA string) error {
	ev, err := beginGitChange(ctx, client, current.CustomerSlug, gitAdopt, pipelinesRepo, filePath, string(current.ID), treeSHA)
	if err != nil {
		return err
	}
	err = m.storeAdopted(ctx, st, adopted, current.UnresolvedConnection, change)
	finishGitChange(ctx, ev, "", err)
	return err
}

// storeAdopted writes an adopted edit and what it did to the connection; an
// attach is marked first (markRenderPending).
func (m *PipelineMirror) storeAdopted(ctx context.Context, st *pipelineAdoptState, adopted *Pipeline, before string, change connectionChange) error {
	adopted.UpdatedAt = time.Now()
	if change.attached {
		m.markRenderPending(ctx, adopted.ID)
	}
	if err := m.Pipelines.UpdatePipeline(ctx, adopted); err != nil {
		return err
	}
	m.storeConnectionChange(ctx, st, adopted, before, change)
	return nil
}

// readForeignEdit reads the edited file and the whole row it edits. The pass
// lists rows without their credentials (the list never selects them), and
// the adopted row keeps the stored ones: built from a listed row it would
// store none, and the next converge would delete the .age file. A nil row
// means it was archived since the list, and there is nothing to adopt into.
func (m *PipelineMirror) readForeignEdit(ctx context.Context, client RepoFileClient, filePath string, id PipelineID) (string, *Pipeline, error) {
	content, _, err := client.GetContents(ctx, pipelinesRepo, filePath)
	if err != nil {
		return "", nil, fmt.Errorf("get %s: %w", filePath, err)
	}
	current, err := m.Pipelines.GetPipeline(ctx, id)
	if errors.Is(err, ErrPipelineNotFound) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, fmt.Errorf("get pipeline %s: %w", id, err)
	}
	return content, current, nil
}

// adoptableWithConnection is adoptablePipeline with the file's connection:
// line applied (pipelineconnection.go).
func (m *PipelineMirror) adoptableWithConnection(ctx context.Context, st *pipelineAdoptState, content string, current *Pipeline) (*Pipeline, connectionChange, string, error) {
	adopted, reason, err := m.adoptablePipeline(ctx, content, current)
	if adopted == nil || err != nil {
		return nil, connectionChange{}, reason, err
	}
	ix, err := m.adoptConnections(ctx, current.CustomerSlug, st)
	if err != nil {
		return nil, connectionChange{}, "", err
	}
	change, reason := applyFileConnection(adopted, adopted.fileConnection, ix, true)
	if reason != "" {
		return nil, connectionChange{}, reason, nil
	}
	return adopted, change, "", nil
}

// adoptablePipeline is parseAdoptablePipeline plus the refusal of a new
// dataset that a transformation lists.
func (m *PipelineMirror) adoptablePipeline(ctx context.Context, content string, current *Pipeline) (*Pipeline, string, error) {
	adopted, reason := parseAdoptablePipeline(content, current)
	if adopted == nil || dltDatasetFolder(adopted.DatasetName) == dltDatasetFolder(current.DatasetName) {
		return adopted, reason, nil
	}
	reason, err := m.datasetTaken(ctx, current.CustomerSlug, adopted.DatasetName)
	if err != nil || reason != "" {
		return nil, reason, err
	}
	return adopted, "", nil
}

// datasetTaken returns why a pipeline can't load into dataset because a
// transformation lists it or it was made for transformations, or "".
func (m *PipelineMirror) datasetTaken(ctx context.Context, customerSlug, dataset string) (string, error) {
	if m.Transformations != nil {
		transformations, err := m.Transformations.ListTransformationsByCustomer(ctx, customerSlug)
		if err != nil {
			return "", fmt.Errorf("list transformations: %w", err)
		}
		if msg := datasetTransformationConflict(dataset, transformations); msg != "" {
			return msg, nil
		}
	}
	return m.Schemas.DatasetReserved(ctx, customerSlug, dataset)
}

// keepAdoptedNames gives an adopted edit the row's name, which is the path
// this edit did not move, and the row's display name when the file has none.
// The file's own display_name the schema checked; one kept from the row may
// predate the rule (displayNameProblem), and this edit is the save that must
// fix it: the reason says why not.
func keepAdoptedNames(adopted, current *Pipeline) string {
	adopted.Name = current.Name
	if adopted.DisplayName == "" {
		adopted.DisplayName = current.DisplayName
	}
	if msg := displayNameProblem(adopted.DisplayName); msg != "" {
		return "its display name is not valid: " + msg + " (write it in a display_name: line)"
	}
	return ""
}

// parseAdoptablePipeline strictly parses a foreign definition edit against
// the current row. It returns the pipeline to store, or nil with a
// user-facing reason the edit cannot be adopted.
func parseAdoptablePipeline(content string, current *Pipeline) (*Pipeline, string) {
	f, reason, err := parsePipelineFile(content)
	if err != nil || reason != "" {
		return nil, cmpOr(reason, "its schema could not be checked")
	}
	if reason := adoptedIdentityChange(f, current); reason != "" {
		return nil, reason
	}
	adopted, err := pipelineFromFile(current.ID, f)
	if err != nil {
		return nil, "the file's source_config cannot be read"
	}
	adopted.Schedule = trimSchedule(adopted.Schedule)
	if err := validatePipelineSchedule(adopted.Schedule); err != nil {
		return nil, "its schedule is not valid: " + refusalReason(adopted.SourceType, err)
	}
	if err := validatePipelineSourceConfig(adopted); err != nil {
		return nil, "its source_config is not valid: " + refusalReason(adopted.SourceType, err)
	}
	if err := validateNewDatasetName(adopted.DatasetName, current.DatasetName); err != nil {
		return nil, err.Error()
	}
	// A repo edit enters no secrets, so it keeps the stored ones — merged,
	// pruned and origin-bound exactly as a Console save without secrets
	// would be: a file that points base_url at another host is refused here
	// rather than handed the secrets typed in for the old one.
	creds, err := resolveSourceCredentials(credentialRequest{
		sourceType:    adopted.SourceType,
		config:        adopted.SourceConfig,
		stored:        current.SourceCredentials,
		existing:      true,
		storedUnknown: current.CredentialsExternal,
		from:          current,
	})
	if err != nil {
		return nil, "its credentials do not fit the new source_config: " + refusalReason(adopted.SourceType, err)
	}
	adopted.CustomerSlug = current.CustomerSlug
	if reason := keepAdoptedNames(adopted, current); reason != "" {
		return nil, reason
	}
	adopted.SourceCredentials = creds
	adopted.CreatedAt = current.CreatedAt
	adopted.CredentialsExternal = current.CredentialsExternal
	adopted.UnresolvedConnection = current.UnresolvedConnection
	return adopted, ""
}

// adoptedIdentityChange is why an edit cannot be adopted because it changes
// what the pipeline is rather than how it runs, or "" when it does not.
func adoptedIdentityChange(f pipelineFile, current *Pipeline) string {
	// The worker reads the file, not this row, and without a dlt_name line it
	// runs the pipeline under its display name (or its id's name): a file
	// rendered before the field existed is fine while that is the same name.
	// Any other name makes the worker start the pipeline over, without its
	// load state; putting the line back keeps the state it had. (Postgres
	// names every row, so only a test's row has no dlt name to compare.)
	if name, _ := importedDltName(f.DltName, &Pipeline{ID: current.ID, Name: current.Name, DisplayName: f.DisplayName}); current.DltName != "" && name != current.DltName {
		return "the file changes the name dlt keeps the pipeline's load state under, which cannot change; put back the line dlt_name: " + current.DltName
	}
	if f.SourceType != current.SourceType {
		// Includes file_upload pipelines, whose files are rendered in their
		// rewritten "filesystem" form — their identity lives in the Console.
		return "the file changes the pipeline's source type"
	}
	return ""
}

// refusalReason words a validation error for a notification body that
// wraps it in a sentence: without the "<source type>: " prefix the message
// carries for the API, and without a closing period.
func refusalReason(sourceType string, err error) string {
	msg := strings.TrimPrefix(err.Error(), sourceType+": ")
	return strings.TrimRight(msg, ". ")
}

// refuseAdoption records the refused sha (once-per-commit notification
// guard) and tells the user their edit could not be taken over.
func (m *PipelineMirror) refuseAdoption(ctx context.Context, client RepoFileClient, p *Pipeline, filePath, treeSHA, reason string) {
	if err := m.DefinitionRenders.MarkPipelineDefinitionRefused(ctx, p.ID, treeSHA); err != nil {
		if m.Logger != nil {
			m.Logger.WarnContext(ctx, "mark definition refused", "pipeline", p.ID, "err", err)
		}
		return
	}
	recordGitRefusal(ctx, client, p.CustomerSlug, gitRefused, pipelinesRepo, filePath, string(p.ID), treeSHA, "invalid_argument")
	// The reason is the whole value of this signal: a box whose users keep
	// hand-editing files the plane then refuses shows up here as one repeated
	// reason, which no counter of "refusals" alone would tell apart.
	recordAdoption(ctx, planePipelines, outcomeRefused,
		attrRepoPath.String(filePath), attrPipelineID.String(string(p.ID)), attrReason.String(reason))
	if m.Notifications == nil {
		return
	}
	n := Notification{
		CustomerSlug: p.CustomerSlug,
		Type:         "info",
		Title:        "Pipeline file edit could not be applied",
		Body:         fmt.Sprintf("%s was edited outside the Console, but %s. The Console keeps its current configuration; fix the file or save the pipeline in the Console to overwrite it.", filePath, reason),
		Link:         "/pipelines?pipeline=" + string(p.ID),
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify refused adoption", "pipeline", p.ID, "err", err)
	}
}

// notifyAdopted raises the "updated from git" notification. Best-effort.
func (m *PipelineMirror) notifyAdopted(ctx context.Context, customerSlug, filePath string, id PipelineID) {
	if m.Notifications == nil {
		return
	}
	n := Notification{
		CustomerSlug: customerSlug,
		Type:         "info",
		Title:        "Pipeline updated from your repo",
		Body:         fmt.Sprintf("%s was edited outside the Console; the change has been applied to the pipeline.", filePath),
		Link:         "/pipelines?pipeline=" + string(id),
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify adopted definition", "pipeline", id, "err", err)
	}
}

// notifyReservedDataset tells the user to rename a dataset that was named
// before such names were refused, or that came with a restored repo. The
// pipeline keeps running: stopping it would lose loads without warning, while
// only the user can decide on a new name. Once per pipeline and folder for the
// life of the process, like the stale OAuth notice.
func (m *PipelineMirror) notifyReservedDataset(ctx context.Context, p *Pipeline) {
	folder := reservedDatasetFolder(p.DatasetName)
	if folder == "" || m.Notifications == nil || !m.reservedDatasets.firstReport(string(p.ID), folder) {
		return
	}
	n := Notification{
		CustomerSlug: p.CustomerSlug,
		Type:         "info",
		Title:        "Rename the dataset of " + p.DisplayName,
		Body: fmt.Sprintf("%s loads into the dataset %q. Its tables are stored in the folder %q, which the workspace uses for its own files, so table files there can be deleted. "+
			"The pipeline keeps running for now. Open it and choose another dataset name: its next run loads from the start into the new dataset. "+
			"Then point your queries, transformations and dashboards at the new dataset.", p.DisplayName, p.DatasetName, folder),
		Link: "/pipelines?pipeline=" + string(p.ID),
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify reserved dataset", "pipeline", p.ID, "err", err)
	}
}

// flagForeignCredentialFiles marks pipelines whose .age file carries a
// commit the mirror did not make (same detection as the save-path converge,
// without any repo write), and records each new commit to a file already
// box-managed. Requires the ownership store; telling a foreign commit from
// the mirror's own also needs the credential render bookkeeping.
func (m *PipelineMirror) flagForeignCredentialFiles(ctx context.Context, client RepoFileClient, customerSlug string, pipelines []Pipeline, ageTree map[string]string) {
	if m.Ownership == nil {
		return
	}
	var renders map[PipelineID]PipelineCredentialRender
	if m.Renders != nil {
		var err error
		if renders, err = m.Renders.GetPipelineCredentialRenders(ctx, customerSlug); err != nil {
			if m.Logger != nil {
				m.Logger.WarnContext(ctx, "get credential renders", "customer", customerSlug, "err", err)
			}
			renders = nil
		}
	}
	slugs := pipelineFileSlugs(pipelines)
	for _, p := range pipelines {
		filePath := "pipelines/" + slugs[p.ID] + ".credentials.age"
		treeSHA, inTree := ageTree[filePath]
		if p.CredentialsExternal {
			m.trackExternalCredentials(ctx, client, p, filePath, treeSHA)
			continue
		}
		row, ok := renders[p.ID]
		if !ok {
			continue
		}
		if !inTree || treeSHA == row.BlobSHA {
			continue
		}
		m.markCredentialsExternal(ctx, client, filePath, p.ID, treeSHA)
	}
}

// trackExternalCredentials records a new commit to (or the removal of) a
// box-managed .credentials.age file: the credentials live only there, so
// its blob SHA is what moves the pipeline's version when they change.
func (m *PipelineMirror) trackExternalCredentials(ctx context.Context, client RepoFileClient, p Pipeline, filePath, treeSHA string) {
	if treeSHA == p.CredentialsExternalSHA {
		return
	}
	ev, err := beginGitChange(ctx, client, p.CustomerSlug, gitCredentials, pipelinesRepo, filePath, string(p.ID), treeSHA)
	if err != nil {
		return // not recorded, not written: the next pass sees the commit again
	}
	err = m.Ownership.SetPipelineCredentialsExternal(ctx, p.ID, true, treeSHA)
	finishGitChange(ctx, ev, "", err)
	if err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "record external credentials commit", "pipeline", p.ID, "err", err)
	}
}

// WorkspaceLister enumerates the workspaces in adopt scope (VM substrate).
type WorkspaceLister interface {
	ListVMWorkspaceSlugs(ctx context.Context) ([]string, error)
}

// AdoptSweeper periodically runs the adopt passes across all VM workspaces —
// the pull half of git-as-source-of-truth, catching edits made directly in
// a box's Gitea between Console saves. Each mirror is optional (nil = that
// plane is not adopted), which is how a caller wires one plane without the
// other; the box wires both.
type AdoptSweeper struct {
	Mirror          *PipelineMirror
	Transformations *TransformationMirror
	// Workflows runs last: a workflow step resolves against the pipelines
	// and transformations the two passes before it may just have imported.
	Workflows  *WorkflowMirror
	Workspaces WorkspaceLister
	Logger     *slog.Logger
	// Audit, optional, records what the sweep adopts and every file its
	// converges commit (a system event per file).
	Audit *Auditor
	// ConvergeOnStart renders each workspace's repos once, right after the
	// first adopt pass, so whatever this process renders differently from
	// the process before it reaches the repo without waiting for a save: a
	// credential file rendered without a binding to its destination (before
	// 0.50.0) is rendered again with one, and the worker no longer depends on
	// reaching this service to check it; a definition file in an older
	// release's shape (id:, name:) is rendered in this one's. After the adopt
	// pass, so an out-of-band edit is taken in before the converge would
	// overwrite it; each kind only where its own pass succeeded.
	//
	// It is also what moves the credential files to a new box age key or
	// storage pair: both reach the process as its environment, so a change
	// is a restart, and the converge encrypts every file the workspace owns
	// again (the render fingerprint covers the recipient and the plaintext).
	// So a kind whose pass or converge fails (Gitea not up yet when the box
	// boots) is converged at a later sweep, once, rather than left to the
	// next save.
	ConvergeOnStart bool

	// reRender is the workspaces a pass attached a connection in and that
	// no converge has rendered since: kept across failed passes and failed
	// converges, so the box's .credentials.age catches up. With
	// Mirror.RenderPending set the database keeps the same mark across a
	// restart. Sweeps run one at a time (Run, SweepOnce), so no lock.
	reRender map[string]bool
	// startConverged is, per workspace, the kinds the startup converge has
	// rendered in this process (ConvergeOnStart).
	startConverged map[string]*adoptedKinds
}

// Run sweeps immediately, then on every tick until ctx is done — same shape
// as StuckRunSweeper.Run, so a box adopts direct Gitea edits right after boot
// instead of a full interval later. Errors are logged, never fatal.
func (s *AdoptSweeper) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		adopted := s.sweep(ctx)
		if s.ConvergeOnStart {
			s.converge(ctx, adopted)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// SweepOnce runs one sweep of every workspace, without the startup
// converge: what Run does on each tick.
func (s *AdoptSweeper) SweepOnce(ctx context.Context) { s.sweep(ctx) }

// adoptedKinds is which of a workspace's adopt passes succeeded in a sweep.
type adoptedKinds struct {
	slug                                  string
	pipelines, transformations, workflows bool
}

// converge renders, for each workspace, the kinds whose adopt pass just
// succeeded and that this process has not rendered yet (ConvergeOnStart):
// pipelines, then transformations, then workflows, whose steps name both. A
// kind whose pass failed is left alone: rendering it from the database would
// overwrite the repo edits the pass did not get to take in. It and a kind
// whose converge failed (logged) are tried again after the next sweep.
func (s *AdoptSweeper) converge(ctx context.Context, adopted []adoptedKinds) {
	if s.startConverged == nil {
		s.startConverged = map[string]*adoptedKinds{}
	}
	for _, a := range adopted {
		done := s.startConverged[a.slug]
		if done == nil {
			done = &adoptedKinds{slug: a.slug}
			s.startConverged[a.slug] = done
		}
		s.convergeSlug(ctx, a, done)
	}
}

// convergeSlug is converge for one workspace: a is which of its passes just
// succeeded, done which kinds are converged already (it records more).
func (s *AdoptSweeper) convergeSlug(ctx context.Context, a adoptedKinds, done *adoptedKinds) {
	for _, k := range []struct {
		ok   bool
		done *bool
		sync RepoSyncer
		name string
	}{
		{a.pipelines && s.Mirror != nil, &done.pipelines, s.Mirror, planePipelines},
		{a.transformations && s.Transformations != nil, &done.transformations, s.Transformations, planeTransformations},
		{a.workflows && s.Workflows != nil, &done.workflows, s.Workflows, planeWorkflows},
	} {
		if !k.ok || *k.done {
			continue
		}
		cctx := ContextWithAuditSlug(s.Audit.SystemScope(ctx, "converge", "converge.startup"), a.slug)
		if err := k.sync.SyncCustomer(cctx, a.slug, nil); err != nil {
			s.Logger.WarnContext(ctx, "startup converge", "customer", a.slug, "repo_plane", k.name, "err", err)
			continue
		}
		*k.done = true
	}
}

// sweep returns, per workspace, which adopt passes succeeded.
func (s *AdoptSweeper) sweep(ctx context.Context) []adoptedKinds {
	// Ticker-driven like the stuck-run sweep, so it needs its own root span to
	// be a trace at all. One span per pass, not per workspace: a box sweeps a
	// single slug, and the per-mirror children already separate the work.
	ctx, span := tracer.Start(ctx, "AdoptSweeper.sweep")
	var listErr error
	defer func() { endSpan(span, listErr) }()

	slugs, err := s.Workspaces.ListVMWorkspaceSlugs(ctx)
	if err != nil {
		listErr = err
		s.Logger.WarnContext(ctx, "adopt sweep: list workspaces", "err", err)
		return nil
	}
	span.SetAttributes(attribute.Int("workspace.count", len(slugs)))
	adopted := make([]adoptedKinds, 0, len(slugs))
	for _, slug := range slugs {
		adopted = append(adopted, s.adoptSlug(ctx, slug))
	}
	return adopted
}

// adoptSlug runs every wired adopt pass for one workspace, under one hold of
// the saves lock, in two rounds: first what git changed (pipelines,
// transformations, then the workflows that reference both), then what git
// removed, dependants first (workflows, transformations, pipelines). So a
// commit that removes a pipeline's file and the workflow step that runs it
// adopts the workflow edit before it tries the pipeline's deletion, which a
// remaining reference would refuse, and goes through in one sweep. A
// mirror's deletions run only when its changes did: a file it could not read
// is not a file that is gone. It reports which passes ran and succeeded.
func (s *AdoptSweeper) adoptSlug(ctx context.Context, slug string) adoptedKinds {
	ctx = ContextWithAuditSlug(s.Audit.SystemScope(ctx, "adopt-sweep", "converge.render"), slug)
	hctx, unlock := s.schemas().HoldSaves(ctx)
	ok, schemasChanged, reRender := s.adoptSlugLocked(hctx, slug)
	unlock()
	if schemasChanged {
		s.Transformations.schemasChanged(ctx, slug)
	}
	s.convergeAttached(ctx, slug, ok.pipelines, reRender)
	return ok
}

// convergeAttached renders slug's files after a pass attached a connection
// (now, or in a pass whose converge has not succeeded yet, in this process or
// marked in the database before a restart): the box's .credentials.age file
// has the new token only once rendered. Not after a failed pass, which would
// overwrite what it did not get to take in.
func (s *AdoptSweeper) convergeAttached(ctx context.Context, slug string, pipelinesOK, attached bool) {
	if attached {
		if s.reRender == nil {
			s.reRender = map[string]bool{}
		}
		s.reRender[slug] = true
	}
	if !pipelinesOK || (!s.reRender[slug] && !s.Mirror.renderPending(ctx, slug)) {
		return
	}
	if err := s.Mirror.SyncCustomer(ctx, slug, nil); err != nil {
		s.Logger.WarnContext(ctx, "converge after attaching a connection", "customer", slug, "err", err)
		return
	}
	delete(s.reRender, slug)
}

func (s *AdoptSweeper) adoptSlugLocked(ctx context.Context, slug string) (ok adoptedKinds, schemasChanged, reRender bool) {
	warn := func(pass string, err error) bool {
		if err != nil {
			s.Logger.WarnContext(ctx, pass, "customer", slug, "err", err)
		}
		return err == nil
	}
	var pipelinesOK, transformationsOK, workflowsOK bool
	if s.Mirror != nil {
		var err error
		reRender, err = s.Mirror.adoptChanges(ctx, slug)
		pipelinesOK = warn("adopt sweep", err)
	}
	if s.Transformations != nil {
		changed, err := s.Transformations.adoptChanges(ctx, slug)
		transformationsOK = warn("transformation adopt sweep", err)
		schemasChanged = changed
	}
	if s.Workflows != nil {
		workflowsOK = warn("workflow adopt sweep", s.Workflows.adoptChanges(ctx, slug))
	}

	if workflowsOK {
		workflowsOK = warn("workflow adopt sweep: deletions", s.Workflows.adoptDeletions(ctx, slug))
	}
	if transformationsOK {
		deleted, err := s.Transformations.adoptDeletions(ctx, slug)
		transformationsOK = warn("transformation adopt sweep: deletions", err)
		schemasChanged = schemasChanged || deleted
	}
	if pipelinesOK {
		pipelinesOK = warn("adopt sweep: deletions", s.Mirror.adoptDeletions(ctx, slug))
	}
	return adoptedKinds{slug, pipelinesOK, transformationsOK, workflowsOK}, schemasChanged, reRender
}

// schemas is the saves lock the wired mirrors share.
func (s *AdoptSweeper) schemas() *TransformationSchemas {
	switch {
	case s.Mirror != nil && s.Mirror.Schemas != nil:
		return s.Mirror.Schemas
	case s.Transformations != nil && s.Transformations.Schemas != nil:
		return s.Transformations.Schemas
	case s.Workflows != nil:
		return s.Workflows.Schemas
	}
	return nil
}

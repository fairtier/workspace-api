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
	"gopkg.in/yaml.v3"
)

// Adopt-on-drift (control-plane/workspace-split Phase 2B): the box's
// pipelines repo is the source of truth, so out-of-band commits are pulled
// INTO the central cache instead of being overwritten. AdoptCustomer is
// strictly read-only toward the repo — it writes only central rows — which
// keeps it safe to run anywhere (the platform worker) without the age or
// OAuth material the rendering converge needs.
//
// Semantics per foreign definition commit (blob sha differs from the last
// recorded render):
//   - parses cleanly, same id, same source type → the central row adopts the
//     repo state; the user is notified "updated from git".
//   - anything else → the file is left alone, the user is notified once (the
//     refused sha is recorded), and the central cache keeps its state. The
//     next Console save still overwrites — an explicit save is newer intent.
//
// Foreign .age commits flip the pipeline to externally-managed credentials
// (see upsertCredentialFile — same flag, shared with the save-path converge).
// New files and deletions are NOT adopted: the Console remains the only
// create/delete path (git-centric gaps #4 decision).

// AdoptCustomer runs one adopt pass for a customer. Out-of-scope customers
// (shared substrate, no deposited credential) are skipped silently.
func (m *PipelineMirror) AdoptCustomer(ctx context.Context, customerSlug string) (err error) {
	ctx, span := tracer.Start(ctx, "PipelineMirror.AdoptCustomer", trace.WithAttributes(
		attrSlug.String(customerSlug),
		attrRepoPlane.String(planePipelines),
	))
	defer func() { endSpan(span, err) }()

	client, _, ok, err := m.clientFor(ctx, customerSlug)
	if err != nil || !ok {
		return err
	}
	if m.DefinitionRenders == nil {
		return nil // no bookkeeping — cannot tell foreign commits apart
	}

	// Under the lock of the API's saves, from reading the rows on: a dataset
	// and a schema of the same name can't both pass their checks.
	defer m.Schemas.LockSaves()()
	st, err := m.loadAdoptState(ctx, client, customerSlug)
	if err != nil {
		return err
	}
	// Hydration first (Phase 3B): rows created here match the tree exactly,
	// so the adopt loop below has nothing left to do for them — and working
	// off the same snapshot keeps the pass at one tree listing.
	if err := m.importUnrendered(ctx, client, customerSlug, st); err != nil {
		return err
	}

	span.SetAttributes(
		attribute.Int("workspace.repo.definition_files", len(st.yamlTree)),
		attribute.Int("workspace.pipelines", len(st.pipelines)),
	)
	for i := range st.pipelines {
		p := &st.pipelines[i]
		if err := m.adoptDefinition(ctx, client, p, st.renders, st.yamlTree); err != nil {
			return err
		}
		m.notifyReservedDataset(ctx, p)
	}
	m.flagForeignCredentialFiles(ctx, customerSlug, st.pipelines, st.ageTree)
	return nil
}

// pipelineAdoptState is the snapshot one adopt pass works from: the two
// managed file sets in the repo tree, and the rows they map onto.
type pipelineAdoptState struct {
	pipelines []Pipeline
	renders   map[PipelineID]PipelineDefinitionRender
	yamlTree  map[string]string
	ageTree   map[string]string
}

func (m *PipelineMirror) loadAdoptState(ctx context.Context, client RepoFileClient, customerSlug string) (*pipelineAdoptState, error) {
	tree, err := client.ListTree(ctx, pipelinesRepo)
	if err != nil {
		return nil, fmt.Errorf("list %s tree: %w", pipelinesRepo, err)
	}
	st := &pipelineAdoptState{}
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
// commit and adopts or refuses it.
func (m *PipelineMirror) adoptDefinition(ctx context.Context, client RepoFileClient, p *Pipeline, defRenders map[PipelineID]PipelineDefinitionRender, yamlTree map[string]string) error {
	row, tracked := defRenders[p.ID]
	if !tracked {
		return nil // never rendered — the next save-converge bootstraps it
	}
	treeSHA, inTree := yamlTree[row.Path]
	if !inTree || treeSHA == row.BlobSHA {
		return nil // deleted files are healed by the next save-converge
	}
	if treeSHA == row.RefusedBlobSHA {
		return nil // already refused and reported this exact commit
	}

	content, current, err := m.readForeignEdit(ctx, client, row.Path, p.ID)
	if err != nil || current == nil {
		return err
	}
	adopted, refuseReason, err := m.adoptablePipeline(ctx, content, current)
	if err != nil {
		return err
	}
	if adopted == nil {
		m.refuseAdoption(ctx, p, row.Path, treeSHA, refuseReason)
		return nil
	}

	adopted.UpdatedAt = time.Now()
	if err := m.Pipelines.UpdatePipeline(ctx, adopted); err != nil {
		return fmt.Errorf("adopt %s: %w", row.Path, err)
	}
	recordAdoption(ctx, planePipelines, outcomeAdopted,
		attrRepoPath.String(row.Path), attrPipelineID.String(string(p.ID)))
	m.recordDefinitionRender(ctx, p.ID, row.Path, treeSHA)
	m.notifyAdopted(ctx, p.CustomerSlug, row.Path, p.ID)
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

// parseAdoptablePipeline strictly parses a foreign definition edit against
// the current row. It returns the pipeline to store, or nil with a
// user-facing reason the edit cannot be adopted.
func parseAdoptablePipeline(content string, current *Pipeline) (*Pipeline, string) {
	var f pipelineFile
	if err := yaml.Unmarshal([]byte(content), &f); err != nil {
		return nil, "the file is not valid YAML"
	}
	if reason := adoptedIdentityChange(f, current); reason != "" {
		return nil, reason
	}
	adopted, err := pipelineFromFile(current.ID, f)
	if err != nil {
		return nil, "the file's source_config cannot be read"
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
	// The name is the path, which this edit did not move; a file with no
	// display name keeps the current one.
	adopted.Name = current.Name
	if adopted.DisplayName == "" {
		adopted.DisplayName = current.DisplayName
	}
	adopted.SourceCredentials = creds
	adopted.CreatedAt = current.CreatedAt
	adopted.CredentialsExternal = current.CredentialsExternal
	return adopted, ""
}

// adoptedIdentityChange is why an edit cannot be adopted because it changes
// what the pipeline is rather than how it runs, or "" when it does not.
func adoptedIdentityChange(f pipelineFile, current *Pipeline) string {
	// The path names the pipeline; an id: the file still carries must be its.
	if f.ID != "" && f.ID != string(current.ID) {
		return "the file's id field does not match this pipeline"
	}
	// The worker reads the file, not this row, and without a dlt_name line it
	// runs the pipeline under its display name (or its id's name): a file
	// rendered before the field existed is fine while that is the same name.
	// Any other name makes the worker start the pipeline over, without its
	// load state; putting the line back keeps the state it had. (Postgres
	// names every row, so only a test's row has no dlt name to compare.)
	if name, _ := importedDltName(f.DltName, &Pipeline{ID: current.ID, Name: current.Name, DisplayName: fileDisplayName(f)}); current.DltName != "" && name != current.DltName {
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
func (m *PipelineMirror) refuseAdoption(ctx context.Context, p *Pipeline, filePath, treeSHA, reason string) {
	if err := m.DefinitionRenders.MarkPipelineDefinitionRefused(ctx, p.ID, treeSHA); err != nil {
		if m.Logger != nil {
			m.Logger.WarnContext(ctx, "mark definition refused", "pipeline", p.ID, "err", err)
		}
		return
	}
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
// without any repo write). Requires the credential render bookkeeping and
// the ownership store; missing either is a no-op.
func (m *PipelineMirror) flagForeignCredentialFiles(ctx context.Context, customerSlug string, pipelines []Pipeline, ageTree map[string]string) {
	if m.Renders == nil || m.Ownership == nil {
		return
	}
	renders, err := m.Renders.GetPipelineCredentialRenders(ctx, customerSlug)
	if err != nil {
		if m.Logger != nil {
			m.Logger.WarnContext(ctx, "get credential renders", "customer", customerSlug, "err", err)
		}
		return
	}
	slugs := pipelineFileSlugs(pipelines)
	for _, p := range pipelines {
		if p.CredentialsExternal {
			continue
		}
		row, ok := renders[p.ID]
		if !ok {
			continue
		}
		filePath := "pipelines/" + slugs[p.ID] + ".credentials.age"
		treeSHA, inTree := ageTree[filePath]
		if !inTree || treeSHA == row.BlobSHA {
			continue
		}
		m.markCredentialsExternal(ctx, filePath, p.ID)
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
	// ConvergeOnStart renders each workspace's pipelines repo once, right
	// after the first adopt pass, so whatever this process renders differently
	// from the process before it reaches the repo without waiting for a
	// save: a credential file rendered without a binding to its destination
	// (before 0.50.0) is rendered again with one, and the worker no longer
	// depends on reaching this service to check it. After the adopt pass, so
	// an out-of-band edit is taken in before the converge would overwrite it.
	ConvergeOnStart bool
}

// Run sweeps immediately, then on every tick until ctx is done — same shape
// as StuckRunSweeper.Run, so a box adopts direct Gitea edits right after boot
// instead of a full interval later. Errors are logged, never fatal.
func (s *AdoptSweeper) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	first := true
	for {
		adopted := s.sweep(ctx)
		if first && s.ConvergeOnStart {
			s.converge(ctx, adopted)
		}
		first = false
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// converge renders the pipelines repo of each workspace whose pipeline adopt
// pass just succeeded (ConvergeOnStart). A workspace whose pass failed is
// left alone: rendering it from the database would overwrite the repo edits
// the pass did not get to take in. Errors are logged; the next save converges.
func (s *AdoptSweeper) converge(ctx context.Context, slugs []string) {
	if s.Mirror == nil {
		return
	}
	for _, slug := range slugs {
		if err := s.Mirror.SyncCustomer(ctx, slug, nil); err != nil {
			s.Logger.WarnContext(ctx, "startup converge", "customer", slug, "err", err)
		}
	}
}

// sweep returns the workspaces whose pipeline adopt pass succeeded.
func (s *AdoptSweeper) sweep(ctx context.Context) []string {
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
	var adopted []string
	for _, slug := range slugs {
		if s.adoptSlug(ctx, slug) {
			adopted = append(adopted, slug)
		}
	}
	return adopted
}

// adoptSlug runs every wired adopt pass for one workspace, in dependency
// order: pipelines, transformations, then the workflows that reference both.
// It reports whether the pipeline pass ran and succeeded.
func (s *AdoptSweeper) adoptSlug(ctx context.Context, slug string) bool {
	type pass struct {
		name  string
		adopt func(context.Context, string) error
	}
	var passes []pass
	if s.Mirror != nil {
		passes = append(passes, pass{"adopt sweep", s.Mirror.AdoptCustomer})
	}
	if s.Transformations != nil {
		passes = append(passes, pass{"transformation adopt sweep", s.Transformations.AdoptCustomer})
	}
	if s.Workflows != nil {
		passes = append(passes, pass{"workflow adopt sweep", s.Workflows.AdoptCustomer})
	}
	pipelinesAdopted := false
	for i, p := range passes {
		err := p.adopt(ctx, slug)
		if err != nil {
			s.Logger.WarnContext(ctx, p.name, "customer", slug, "err", err)
		}
		if i == 0 && s.Mirror != nil {
			pipelinesAdopted = err == nil
		}
	}
	return pipelinesAdopted
}

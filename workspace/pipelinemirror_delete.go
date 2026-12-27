package workspace

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// pipelinesDir is never a file path, so it keys the held-set notification
// apart from any file's.
const pipelinesDir = "pipelines/"

// adoptDeletions archives the pipelines whose rendered file is gone from the
// repo (box only; see mirror_deletions.go for what stops one). It runs after
// adoptChanges, which has already taken in moves and returning files, so a
// file still missing here was removed, or moved to a file that pass refused
// (holdRefusedMove). The caller holds HoldSaves.
func (m *PipelineMirror) adoptDeletions(ctx context.Context, customerSlug string) error {
	st, err := m.deletionState(ctx, customerSlug)
	if err != nil || st == nil {
		return err
	}
	missing, err := m.holdRefusedMoves(ctx, st, m.sortMissing(ctx, st))
	if err != nil {
		return err
	}
	held, err := m.guardMassDeletion(ctx, customerSlug, st, missing)
	if err != nil {
		return err
	}
	for _, f := range missing {
		if held[f.id] {
			continue
		}
		if err := m.adoptDeletion(ctx, st.client, customerSlug, PipelineID(f.id), f.path, st.renders[PipelineID(f.id)]); err != nil {
			return err
		}
	}
	return nil
}

// holdRefusedMoves takes the refused moves out of missing and keeps their
// pipelines (holdRefusedMove), and returns the files that are gone. A file
// whose pipeline's dlt_name an untracked file carries was moved there, by a
// move the restore pass refused. It is sorted out before the mass-deletion
// guard, which counts it (st.refusedMoves) but never holds it: a hold would
// be written back by the next converge, beside the moved file, and the
// refusal that keeps the old path empty would be lost. A row a guard held
// before becomes a refused move too.
func (m *PipelineMirror) holdRefusedMoves(ctx context.Context, st *pipelineAdoptState, missing []missingFile) ([]missingFile, error) {
	if len(missing) == 0 {
		return nil, nil
	}
	movedTo, err := m.untrackedDltNames(ctx, st)
	if err != nil {
		return nil, err
	}
	gone := missing[:0:0]
	for _, f := range missing {
		id := PipelineID(f.id)
		if p := st.pipeline(id); p != nil {
			if to, ok := movedTo[p.DltName]; ok {
				m.holdRefusedMove(ctx, p, f.path, to, st.renders[id])
				st.refusedMoves++
				continue
			}
		}
		gone = append(gone, f)
	}
	return gone, nil
}

// pipeline is the listed live row with id, or nil.
func (st *pipelineAdoptState) pipeline(id PipelineID) *Pipeline {
	for i := range st.pipelines {
		if st.pipelines[i].ID == id {
			return &st.pipelines[i]
		}
	}
	return nil
}

// untrackedDltNames maps the dlt_name each definition file the database does
// not track carries to that file's path. The restore pass has run by now, so
// such a file carrying a live pipeline's dlt_name is a move of that
// pipeline's file the pass refused (pipelinemirror_restore.go).
func (m *PipelineMirror) untrackedDltNames(ctx context.Context, st *pipelineAdoptState) (map[string]string, error) {
	tracked := trackedPaths(st.renders, func(r PipelineDefinitionRender) string { return r.Path })
	out := map[string]string{}
	keep := map[string]bool{}
	for _, filePath := range sortedPaths(st.yamlTree) {
		if tracked[filePath] {
			continue
		}
		key := filePath + "@" + st.yamlTree[filePath]
		keep[key] = true
		name, ok := m.fileDltNames.get(key)
		if !ok {
			content, _, err := st.client.GetContents(ctx, pipelinesRepo, filePath)
			if err != nil {
				return nil, fmt.Errorf("get %s: %w", filePath, err)
			}
			name = fileDltName(content, filePath)
			m.fileDltNames.put(key, name)
		}
		if _, dup := out[name]; name != "" && !dup {
			out[name] = filePath
		}
	}
	m.fileDltNames.retain(keep)
	return out, nil
}

// blobCache maps a file at one blob ("<path>@<sha>") to what was read from
// it; a blob never changes, so an entry is only ever dropped.
type blobCache struct {
	mu   sync.Mutex
	vals map[string]string
}

func (c *blobCache) get(key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.vals[key]
	return v, ok
}

func (c *blobCache) put(key, val string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.vals == nil {
		c.vals = map[string]string{}
	}
	c.vals[key] = val
}

// retain drops every entry not in keep: the files a pass no longer sees.
func (c *blobCache) retain(keep map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.vals {
		if !keep[k] {
			delete(c.vals, k)
		}
	}
}

// fileDltName is the dlt_name a definition file carries, as the restore pass
// reads it (importedDltName), from a file its schema may refuse: any readable
// mapping will do, since the file is only matched against the rows, never
// taken. "" when there is none to read.
func fileDltName(content, filePath string) string {
	doc, reason := decodeDefinition(content)
	if reason != "" {
		return ""
	}
	top, _ := doc.(map[string]any)
	dltName, _ := top["dlt_name"].(string)
	display, _ := top["display_name"].(string)
	name, ok := importedDltName(dltName, &Pipeline{Name: strings.TrimSuffix(path.Base(filePath), ".yaml"), DisplayName: display})
	if !ok {
		return ""
	}
	return name
}

// holdRefusedMove keeps a pipeline whose file was moved to one the workspace
// refused (the import or restore said why, in its own notification) instead
// of archiving it for the path it left. The fixed file completes the move
// (pipelinemirror_restore.go); removing the moved file as well lets the
// deletion through on the next pass. The deletion is marked refused, as one
// a reference holds is, so that no converge writes the old file back over
// the commit that moved it; the user is told once per target. A hold the row
// had is dropped with it: a held file is written back.
func (m *PipelineMirror) holdRefusedMove(ctx context.Context, p *Pipeline, from, to string, row PipelineDefinitionRender) {
	if !row.DeletionRefused || row.DeletionHeld {
		if err := m.DefinitionRenders.MarkPipelineDefinitionDeletion(ctx, p.ID, false, true); err != nil && m.Logger != nil {
			m.Logger.WarnContext(ctx, "mark pipeline deletion refused", "pipeline", p.ID, "err", err)
		}
	}
	if !m.deletionSkips.firstReport(from, "moved to "+to) {
		return
	}
	recordGitRefusal(ctx, nil, p.CustomerSlug, gitDeleteHeld, pipelinesRepo, from, string(p.ID), "", "failed_precondition")
	recordAdoption(ctx, planePipelines, outcomeRefused, attrRepoPath.String(from),
		attrPipelineID.String(string(p.ID)), attrReason.String("refused move"))
	m.notify(ctx, Notification{
		CustomerSlug: p.CustomerSlug,
		Type:         "info",
		Title:        "Pipeline file moved, but the moved file was refused",
		Body:         fmt.Sprintf("%s was moved to %s, which the workspace could not take (another notification says why). The pipeline %s has not been deleted: it keeps its name, run history and load state. Fix %s and the move goes through; remove it as well and the pipeline is deleted.", from, to, p.DisplayName, to),
		Link:         "/pipelines?pipeline=" + string(p.ID),
	})
}

// deletionState is the snapshot a deletion pass works from, or nil when it
// has nothing to do: no importer (central), out of scope, no bookkeeping, or
// an empty listing.
func (m *PipelineMirror) deletionState(ctx context.Context, customerSlug string) (*pipelineAdoptState, error) {
	if m.Importer == nil || m.DefinitionRenders == nil {
		return nil, nil
	}
	client, _, ok, err := m.clientFor(ctx, customerSlug)
	if err != nil || !ok {
		return nil, err
	}
	st, err := m.loadAdoptState(ctx, client, customerSlug)
	if err != nil || st.repoEmpty {
		return nil, err
	}
	return st, nil
}

// sortMissing returns the rendered files the tree no longer has, and clears
// the hold or refusal of a file that is back. The saved pipeline is left out:
// its converge writes the file.
func (m *PipelineMirror) sortMissing(ctx context.Context, st *pipelineAdoptState) []missingFile {
	var missing []missingFile
	for _, p := range st.pipelines {
		row, tracked := st.renders[p.ID]
		if !tracked {
			continue
		}
		_, inTree := st.yamlTree[row.Path]
		switch {
		case st.isSaved(p.ID):
			if !inTree {
				st.savedMissing++ // not deleted, but it counts toward the guard
			}
			continue
		case inTree:
			if row.DeletionPending() {
				m.clearDeletion(ctx, p.ID)
			}
			m.deletionSkips.forget(row.Path)
			continue
		}
		missing = append(missing, missingFile{id: string(p.ID), path: row.Path, held: row.DeletionHeld})
	}
	return missing
}

// clearDeletion drops the hold or refusal of a file that is back.
// Best-effort: a flag left set only keeps a pipeline that a later removal
// would otherwise archive, and the next pass tries again.
func (m *PipelineMirror) clearDeletion(ctx context.Context, id PipelineID) {
	if err := m.DefinitionRenders.MarkPipelineDefinitionDeletion(ctx, id, false, false); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "clear pipeline deletion flags", "pipeline", id, "err", err)
	}
}

// guardMassDeletion holds the missing files when massDeletionFiles or more
// are missing at once, and returns every held one. A hold is persisted and
// lasts until the file is back (or rendered or adopted again) or the
// pipeline is deleted in the Console.
func (m *PipelineMirror) guardMassDeletion(ctx context.Context, customerSlug string, st *pipelineAdoptState, missing []missingFile) (map[string]bool, error) {
	held := map[string]bool{}
	for _, f := range missing {
		if f.held {
			held[f.id] = true
		}
	}
	hold := filesToHold(missing, st.savedMissing+st.refusedMoves)
	for _, f := range hold {
		if err := m.DefinitionRenders.MarkPipelineDefinitionDeletion(ctx, PipelineID(f.id), true, false); err != nil {
			// Not persisted, not archived: the pass stops here and the next
			// sweep tries again.
			return nil, fmt.Errorf("hold deletion of %s: %w", f.path, err)
		}
		held[f.id] = true
	}
	if len(held) == 0 {
		// Nothing held any more: the same files going missing again later is
		// a new event and is reported again.
		m.deletionSkips.forget(pipelinesDir)
		return held, nil
	}
	if len(hold) > 0 {
		m.reportHeld(ctx, customerSlug, heldPaths(missing, held))
	}
	return held, nil
}

// reportHeld raises one notification per distinct set of held files.
func (m *PipelineMirror) reportHeld(ctx context.Context, customerSlug string, held []string) {
	trace.SpanFromContext(ctx).AddEvent("workspace.repo.mass_deletion_held",
		trace.WithAttributes(attribute.Int("workspace.repo.missing_files", len(held))))
	if !m.deletionSkips.firstReport(pipelinesDir, strings.Join(held, "\n")) {
		return
	}
	for _, f := range held {
		recordGitRefusal(ctx, nil, customerSlug, gitDeleteHeld, pipelinesRepo, f, "", "", "failed_precondition")
	}
	recordAdoption(ctx, planePipelines, outcomeSkipped, attrReason.String("mass deletion"))
	if m.Logger != nil {
		m.Logger.WarnContext(ctx, "pipeline files removed in bulk; archiving nothing", "slug", customerSlug, "files", held)
	}
	m.notify(ctx, Notification{
		CustomerSlug: customerSlug,
		Type:         "info",
		Title:        "Pipeline files removed: nothing deleted",
		Body:         fmt.Sprintf("%d pipeline files are missing from your workspace repo (%s). Removing several at once looks more like a reset or a bad merge than a decision, so no pipeline has been deleted. Restore the files from git history, or delete the pipelines in the Console. Once no other pipeline file is missing, removing a single file deletes its pipeline again.", len(held), strings.Join(held, ", ")),
		Link:         "/pipelines",
	})
}

// adoptDeletion archives one pipeline whose file was removed, or records why
// it can't be: something still uses it.
func (m *PipelineMirror) adoptDeletion(ctx context.Context, client RepoFileClient, customerSlug string, id PipelineID, filePath string, row PipelineDefinitionRender) error {
	p, err := m.Pipelines.GetPipeline(ctx, id)
	if errors.Is(err, ErrPipelineNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get pipeline %s: %w", id, err)
	}
	// Asked first, so a deletion held for its dependants is not an event
	// on every pass: refuseDeletion records it once.
	if deps, derr := m.Pipelines.PipelineDependants(ctx, id); derr == nil && len(deps) > 0 {
		m.refuseDeletion(ctx, p, filePath, row, &ErrInUse{Dependants: deps})
		return nil
	}
	ev, err := beginGitChange(ctx, client, customerSlug, gitDelete, pipelinesRepo, filePath, string(id), "")
	if err != nil {
		return fmt.Errorf("adopt deletion of %s: %w", filePath, err)
	}
	err = m.Pipelines.ArchivePipeline(ctx, id, time.Now(), Precondition{})
	var inUse *ErrInUse
	switch {
	case errors.As(err, &inUse):
		// Not deleted: the held event below says so, once.
		ev.Finish(ctx, AuditInvalid, "failed_precondition", nil)
		m.refuseDeletion(ctx, p, filePath, row, inUse)
		return nil
	case errors.Is(err, ErrPipelineNotFound):
		ev.Finish(ctx, AuditInvalid, "not_found", nil)
		return nil
	case err != nil:
		finishGitChange(ctx, ev, "", err)
		return fmt.Errorf("adopt deletion of %s: %w", filePath, err)
	}
	finishGitChange(ctx, ev, "", nil)
	m.deletionSkips.forget(filePath)
	recordAdoption(ctx, planePipelines, outcomeDeleted, attrRepoPath.String(filePath), attrPipelineID.String(string(id)))
	m.notify(ctx, Notification{
		CustomerSlug: customerSlug,
		Type:         "info",
		Title:        "Pipeline deleted from your repo",
		Body:         fmt.Sprintf("%s was removed outside the Console, so the pipeline %s has been deleted. It stays under Deleted with its run history; putting the file back restores it, with its run history and load state.", filePath, p.DisplayName),
		Link:         "/pipelines",
	})
	return nil
}

// refuseDeletion keeps a pipeline whose file was removed while something
// still uses it, and says so once per set of dependants. The deletion is
// tried again on every pass.
func (m *PipelineMirror) refuseDeletion(ctx context.Context, p *Pipeline, filePath string, row PipelineDefinitionRender, inUse *ErrInUse) {
	if !row.DeletionRefused {
		if err := m.DefinitionRenders.MarkPipelineDefinitionDeletion(ctx, p.ID, false, true); err != nil && m.Logger != nil {
			m.Logger.WarnContext(ctx, "mark pipeline deletion refused", "pipeline", p.ID, "err", err)
		}
	}
	if !m.deletionSkips.firstReport(filePath, refusedDeletionKey(inUse)) {
		return
	}
	recordGitRefusal(ctx, nil, p.CustomerSlug, gitDeleteHeld, pipelinesRepo, filePath, string(p.ID), "", "failed_precondition")
	recordAdoption(ctx, planePipelines, outcomeRefused, attrRepoPath.String(filePath),
		attrPipelineID.String(string(p.ID)), attrReason.String("in use"))
	m.notify(ctx, Notification{
		CustomerSlug: p.CustomerSlug,
		Type:         "info",
		Title:        "Pipeline file removed, but the pipeline is still in use",
		Body:         fmt.Sprintf("%s was removed outside the Console, but the pipeline %s is %s. It has not been deleted; once nothing uses it any more, it is deleted on the next check of the repo.", filePath, p.DisplayName, inUse.Error()),
		Link:         "/pipelines?pipeline=" + string(p.ID),
	})
}

// notify sends n, best-effort.
func (m *PipelineMirror) notify(ctx context.Context, n Notification) {
	if m.Notifications == nil {
		return
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify", "title", n.Title, "err", err)
	}
}

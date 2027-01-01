package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect"

	boxrepov1 "github.com/fairtier/workspace-api/proto/boxrepo/v1"
	notificationv1 "github.com/fairtier/workspace-api/proto/notification/v1"
)

const reposNote = `The workspace has three git repositories: "transformations" (the dbt project: models/*.sql, schema .yml files, dbt_project.yml; plus the workspace's own definition files, transformations/<name>.yaml and workflows/<name>.yaml, which the workspace renders and adopts edits from; get_file_schema has their JSON Schemas), "rill" (Rill dashboards: sources, models and dashboard .yaml files; present only when Rill is enabled) and "pipelines" (the pipeline definition files pipelines/<name>.yaml, the files the workspace's worker runs; get_file_schema has their schema). ` + proposalNote + ` In "pipelines" only pipelines/<name>.yaml can be written, and the write is checked before it is committed: a file the workspace would not take in is refused with the reason, and an accepted one is taken in at once (the pipeline's version moves); a new pipelines/<name>.yaml creates the pipeline <name> and must say enabled: false (a pipeline an agent creates starts disabled; a person enables it), and an edit may not enable a disabled pipeline. The same holds for workflows/<name>.yaml and transformations/<name>.yaml in "transformations": a new one must say enabled: false, and an edit may not enable a disabled one; a transformation file may also not change repo_url or repo_ref. Its credential files are never listed or read, and nothing there can be deleted; credentials are entered by a person in the Console. To create or change a workflow prefer create_workflow/update_workflow: they validate immediately, while an edited workflows/*.yaml file is only picked up on the next sweep (minutes) and a mistake shows up as a notification.`

// proposalNote is the rule for code an engine runs (workspace/proposal.go).
const proposalNote = `Changes to the dbt project (every file in "transformations" but transformations/*.yaml and workflows/*.yaml) and to every file in "rill" are proposals: write them with a proposal name (a short lowercase name such as "orders-dashboard"), and they are committed to the branch proposal/<name>, with a pull request into the default branch that a person reviews and merges in the workspace's git server. Nothing runs a proposal until it is merged: a write of those files without a proposal is refused. Write every file of one change to the same proposal; read them back with read_repo_file and the same proposal (its sha is the one to pass next). A merged or closed proposal takes no more writes: name a new one.`

const listRepoFilesDesc = `List the files in one of the workspace's git repositories, with each file's blob sha; with a proposal, the files on that proposal's branch. ` + reposNote + ` Dotfiles, platform-managed files and anything that looks like a secrets file are not listed.`

const readRepoFileDesc = `Read one file from one of the workspace's git repositories (with a proposal, as it is on that proposal's branch). Returns the content and its blob sha — pass that sha to write_repo_file to update the file. For a pipeline's definition file it also returns the pipeline's id and version — pass that version as expected_version. ` + reposNote + ` Files over 256 KB and secrets files are refused.`

const writeRepoFileDesc = `Create or update one file in one of the workspace's git repositories: a commit on the default branch, or with a proposal on the proposal's branch. ` + reposNote + `

To update an existing file, pass the sha read_repo_file returned (for a proposal: before its first write, the sha read without one, from the default branch; after it, the sha read with the same proposal, from its branch): the write is refused if the file changed since (read it again and merge). Omit sha only to create a new file. For a pipeline's definition file also pass the version read_repo_file returned as expected_version, to have the write refused if the pipeline changed since in any other way; the result says whether the workspace took the file in ("adopted") and the pipeline's new version. A proposal's result names its branch and pull request. Every commit records the audit event and the credential that made it.`

type repoIn struct {
	Repo     string `json:"repo" jsonschema:"which repository: transformations, rill or pipelines"`
	Proposal string `json:"proposal,omitempty" jsonschema:"optional: list the files of this proposal's branch instead of the default branch"`
}

type repoFile struct {
	Path string `json:"path"`
	Sha  string `json:"sha"`
}

type listRepoFilesOut struct {
	Files []repoFile `json:"files"`
}

func listRepoFiles(ctx context.Context, b Backends, in repoIn) (listRepoFilesOut, error) {
	resp, err := b.Repos.ListFiles(ctx, connect.NewRequest(&boxrepov1.ListFilesRequest{Repo: in.Repo, Proposal: in.Proposal}))
	if err != nil {
		return listRepoFilesOut{}, err
	}
	out := listRepoFilesOut{Files: make([]repoFile, 0, len(resp.Msg.Files))}
	for _, f := range resp.Msg.Files {
		if isSecretPath(f.Path) {
			continue
		}
		out.Files = append(out.Files, repoFile{Path: f.Path, Sha: f.Sha})
	}
	return out, nil
}

type readRepoFileIn struct {
	Repo     string `json:"repo" jsonschema:"which repository: transformations, rill or pipelines"`
	Path     string `json:"path" jsonschema:"file path relative to the repository root, as list_repo_files reports it"`
	Proposal string `json:"proposal,omitempty" jsonschema:"optional: read the file as it is on this proposal's branch"`
}

type readRepoFileOut struct {
	Path    string `json:"path"`
	Sha     string `json:"sha"`
	Content string `json:"content"`
	// PipelineID and Version are a pipeline definition file's pipeline.
	PipelineID string `json:"pipeline_id,omitempty"`
	Version    string `json:"version,omitempty"`
}

func readRepoFile(ctx context.Context, b Backends, in readRepoFileIn) (readRepoFileOut, error) {
	if isSecretPath(in.Path) {
		return readRepoFileOut{}, secretPathError(in.Path)
	}
	resp, err := b.Repos.GetFile(ctx, connect.NewRequest(&boxrepov1.GetFileRequest{Repo: in.Repo, Path: in.Path, Proposal: in.Proposal}))
	if err != nil {
		return readRepoFileOut{}, err
	}
	// Refused rather than truncated: a truncated file handed back to an
	// agent that then writes it would silently drop the tail.
	if n := len(resp.Msg.Content); n > maxFileBytes {
		return readRepoFileOut{}, fmt.Errorf("%s is %d KB; read_repo_file returns files up to %d KB", in.Path, n>>10, maxFileBytes>>10)
	}
	return readRepoFileOut{
		Path: in.Path, Sha: resp.Msg.Sha, Content: resp.Msg.Content,
		PipelineID: resp.Msg.PipelineId, Version: resp.Msg.Version,
	}, nil
}

type writeRepoFileIn struct {
	Repo    string `json:"repo" jsonschema:"which repository: transformations, rill or pipelines"`
	Path    string `json:"path" jsonschema:"file path relative to the repository root"`
	Content string `json:"content" jsonschema:"the complete new file content"`
	Message string `json:"message" jsonschema:"the commit message: what changed and why"`
	Sha     string `json:"sha,omitempty" jsonschema:"the blob sha read_repo_file returned; required to update an existing file, omitted to create a new one"`
	// ExpectedVersion is named as the other write tools name it, so the
	// audit event records it as the version the change was made against.
	ExpectedVersion string `json:"expected_version,omitempty" jsonschema:"for a pipeline definition file (repo pipelines): the version read_repo_file returned; the write is refused if the pipeline changed since. Omit for a new file and for the other repositories"`
	Proposal        string `json:"proposal,omitempty" jsonschema:"the proposal this change belongs to (a short lowercase name, e.g. orders-dashboard): the commit goes to the branch proposal/<name> and a pull request a person merges. Required for the dbt project and every rill file; leave it out for pipelines/*.yaml, workflows/*.yaml and transformations/*.yaml, which are written to the default branch"`
}

type writeRepoFileOut struct {
	Path      string `json:"path"`
	Sha       string `json:"sha"`
	CommitSha string `json:"commit_sha,omitempty"`
	// Adopted, PipelineID and Version: for a write to the pipelines repo,
	// whether the workspace took the file in, and the pipeline it is.
	Adopted    *bool  `json:"adopted,omitempty"`
	PipelineID string `json:"pipeline_id,omitempty"`
	Version    string `json:"version,omitempty"`
	// Branch and PullRequest: for a proposal, where the change waits for a
	// person.
	Branch      string          `json:"branch,omitempty"`
	PullRequest *pullRequestOut `json:"pull_request,omitempty"`
	Next        string          `json:"next,omitempty"`
	// Rill is Rill's verdict on a write to the rill repository.
	Rill *rillStatusOut `json:"rill,omitempty"`
}

type pullRequestOut struct {
	Number int64  `json:"number"`
	URL    string `json:"url,omitempty"`
}

// checkWriteInput refuses a write before it reaches the repository.
func checkWriteInput(in writeRepoFileIn) error {
	switch {
	case isSecretPath(in.Path):
		return secretPathError(in.Path)
	case strings.TrimSpace(in.Message) == "":
		return errors.New("message is required: say what changed and why")
	case len(in.Content) > maxWriteBytes:
		return fmt.Errorf("content is %d KB; write_repo_file accepts up to %d KB", len(in.Content)>>10, maxWriteBytes>>10)
	}
	return nil
}

func writeRepoFile(ctx context.Context, b Backends, in writeRepoFileIn) (writeRepoFileOut, error) {
	if err := checkWriteInput(in); err != nil {
		return writeRepoFileOut{}, err
	}
	resp, err := b.Repos.PutFile(ctx, connect.NewRequest(&boxrepov1.PutFileRequest{
		Repo: in.Repo, Path: in.Path, Content: in.Content, Sha: in.Sha, ExpectedVersion: in.ExpectedVersion,
		Proposal: in.Proposal,
		// The commit's trailer (FairTier-Event, FairTier-Via) names this
		// call's audit event and credential; see docs/mcp.md § Audit.
		Message: strings.TrimSpace(in.Message),
	}))
	if err != nil {
		return writeRepoFileOut{}, err
	}
	out := writeRepoFileOut{Path: in.Path, Sha: resp.Msg.Sha, CommitSha: resp.Msg.CommitSha}
	if in.Proposal != "" {
		return proposalOut(out, resp.Msg), nil
	}
	if in.Repo == "pipelines" {
		adopted := resp.Msg.Adopted
		out.Adopted, out.PipelineID, out.Version = &adopted, resp.Msg.PipelineId, resp.Msg.Version
		if !adopted {
			out.Next = "The file is committed, but the workspace has not taken it in yet: its next sweep (minutes) does, or refuses it with a notification. Check list_notifications and get_pipeline later."
		}
	}
	if in.Repo == "rill" && b.Dashboards != nil {
		// The write already succeeded; a failed check only says so.
		st, err := rillStatus(ctx, b.Dashboards, in.Path, resp.Msg.Sha, resp.Msg.CommitSha, writeStatusWait)
		if err != nil {
			st = rillStatusOut{
				State: "unknown", Detail: truncate(redactString("could not check whether Rill loaded it: "+err.Error()), maxErrorMessageLen),
				Next: "The file is committed. Try get_repo_file_status later.",
			}
		}
		out.Rill = &st
	}
	return out, nil
}

const listNotificationsDesc = `List the workspace's recent notifications, newest first: pipeline and transformation failures, completed loads and other events the Console shows in its bell, with the unread count. A quick way to see what went wrong recently. It lists what every member of the workspace sees; notifications meant for its administrators only are not included.`

// proposalOut is a proposal write's result: where the change waits.
func proposalOut(out writeRepoFileOut, m *boxrepov1.PutFileResponse) writeRepoFileOut {
	out.Branch = m.Branch
	if m.PullRequestNumber == 0 {
		out.Next = fmt.Sprintf("Committed to %s, but its pull request could not be opened yet; the next write to this proposal opens it. Nothing runs the branch until a person merges it.", m.Branch)
		return out
	}
	out.PullRequest = &pullRequestOut{Number: m.PullRequestNumber, URL: m.PullRequestUrl}
	out.Next = fmt.Sprintf("Committed to %s. Nothing runs it until a person merges pull request #%d; tell them what it changes and why. Write the other files of this change to the same proposal.", m.Branch, m.PullRequestNumber)
	return out
}

type notification struct {
	ID        string `json:"id"`
	Type      string `json:"type"`
	Title     string `json:"title"`
	Body      string `json:"body,omitempty"`
	Link      string `json:"link,omitempty"`
	Read      bool   `json:"read"`
	CreatedAt string `json:"created_at"`
}

type listNotificationsOut struct {
	UnreadCount   int32          `json:"unread_count"`
	Notifications []notification `json:"notifications"`
}

func listNotifications(ctx context.Context, b Backends, _ struct{}) (listNotificationsOut, error) {
	resp, err := b.Notifications.ListNotifications(ctx, connect.NewRequest(&notificationv1.ListNotificationsRequest{}))
	if err != nil {
		return listNotificationsOut{}, err
	}
	out := listNotificationsOut{
		UnreadCount:   resp.Msg.UnreadCount,
		Notifications: make([]notification, 0, len(resp.Msg.Notifications)),
	}
	for _, n := range resp.Msg.Notifications {
		out.Notifications = append(out.Notifications, notification{
			ID: n.Id, Type: n.Type, Title: n.Title, Link: n.Link, Read: n.Read, CreatedAt: n.CreatedAt,
			Body: truncate(redactString(n.Body), maxNotificationBody),
		})
	}
	return out, nil
}

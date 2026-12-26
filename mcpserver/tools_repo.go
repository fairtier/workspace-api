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

const reposNote = `The workspace has three git repositories: "transformations" (the dbt project: models/*.sql, schema .yml files, dbt_project.yml; plus the workspace's own definition files, transformations/<name>.yaml and workflows/<name>.yaml, which the workspace renders and adopts edits from; get_file_schema has their JSON Schemas), "rill" (Rill dashboards: sources, models and dashboard .yaml files; present only when Rill is enabled) and "pipelines" (the pipeline definition files pipelines/<name>.yaml, the files the workspace's worker runs; get_file_schema has their schema). In "pipelines" only pipelines/<name>.yaml can be written, and the write is checked before it is committed: a file the workspace would not take in is refused with the reason, and an accepted one is taken in at once (the pipeline's version moves); a new pipelines/<name>.yaml creates the pipeline <name> and must say enabled: false (a pipeline an agent creates starts disabled; a person enables it), and an edit may not enable a disabled pipeline. The same holds for workflows/<name>.yaml in "transformations": a new one must say enabled: false (without the key a workflow is enabled), and an edit may not enable a disabled workflow. Its credential files are never listed or read, and nothing there can be deleted; credentials are entered by a person in the Console. To create or change a workflow prefer create_workflow/update_workflow: they validate immediately, while an edited workflows/*.yaml file is only picked up on the next sweep (minutes) and a mistake shows up as a notification.`

const listRepoFilesDesc = `List the files in one of the workspace's git repositories, with each file's blob sha. ` + reposNote + ` Dotfiles, platform-managed files and anything that looks like a secrets file are not listed.`

const readRepoFileDesc = `Read one file from one of the workspace's git repositories. Returns the content and its blob sha — pass that sha to write_repo_file to update the file. For a pipeline's definition file it also returns the pipeline's id and version — pass that version as expected_version. ` + reposNote + ` Files over 256 KB and secrets files are refused.`

const writeRepoFileDesc = `Create or update one file in one of the workspace's git repositories, as a commit on the default branch. ` + reposNote + `

To update an existing file, pass the sha read_repo_file returned: the write is refused if the file changed since (read it again and merge). Omit sha only to create a new file. For a pipeline's definition file also pass the version read_repo_file returned as expected_version, to have the write refused if the pipeline changed since in any other way; the result says whether the workspace took the file in ("adopted") and the pipeline's new version. The workspace picks up the change on its own: transformations use the new commit on their next run. A write to the rill repository waits up to 20 seconds for Rill to load it and returns Rill's verdict in "rill" (see get_repo_file_status for the states): a rejected file is still committed, and the result says so with Rill's own messages and lines — fix it and write again with the new sha. Every commit records the audit event and the credential that made it.`

const listNotificationsDesc = `List the workspace's recent notifications, newest first: pipeline and transformation failures, completed loads and other events the Console shows in its bell, with the unread count. A quick way to see what went wrong recently.`

type repoIn struct {
	Repo string `json:"repo" jsonschema:"which repository: transformations, rill or pipelines"`
}

type repoFile struct {
	Path string `json:"path"`
	Sha  string `json:"sha"`
}

type listRepoFilesOut struct {
	Files []repoFile `json:"files"`
}

func listRepoFiles(ctx context.Context, b Backends, in repoIn) (listRepoFilesOut, error) {
	resp, err := b.Repos.ListFiles(ctx, connect.NewRequest(&boxrepov1.ListFilesRequest{Repo: in.Repo}))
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
	Repo string `json:"repo" jsonschema:"which repository: transformations, rill or pipelines"`
	Path string `json:"path" jsonschema:"file path relative to the repository root, as list_repo_files reports it"`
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
	resp, err := b.Repos.GetFile(ctx, connect.NewRequest(&boxrepov1.GetFileRequest{Repo: in.Repo, Path: in.Path}))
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
	Next       string `json:"next,omitempty"`
	// Rill is Rill's verdict on a write to the rill repository.
	Rill *rillStatusOut `json:"rill,omitempty"`
}

func writeRepoFile(ctx context.Context, b Backends, in writeRepoFileIn) (writeRepoFileOut, error) {
	if isSecretPath(in.Path) {
		return writeRepoFileOut{}, secretPathError(in.Path)
	}
	if strings.TrimSpace(in.Message) == "" {
		return writeRepoFileOut{}, errors.New("message is required: say what changed and why")
	}
	if len(in.Content) > maxWriteBytes {
		return writeRepoFileOut{}, fmt.Errorf("content is %d KB; write_repo_file accepts up to %d KB", len(in.Content)>>10, maxWriteBytes>>10)
	}
	resp, err := b.Repos.PutFile(ctx, connect.NewRequest(&boxrepov1.PutFileRequest{
		Repo: in.Repo, Path: in.Path, Content: in.Content, Sha: in.Sha, ExpectedVersion: in.ExpectedVersion,
		// The commit's trailer (FairTier-Event, FairTier-Via) names this
		// call's audit event and credential; see docs/mcp.md § Audit.
		Message: strings.TrimSpace(in.Message),
	}))
	if err != nil {
		return writeRepoFileOut{}, err
	}
	out := writeRepoFileOut{Path: in.Path, Sha: resp.Msg.Sha, CommitSha: resp.Msg.CommitSha}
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

package server

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	boxrepov1 "github.com/fairtier/workspace-api/proto/boxrepo/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// BoxRepoServer implements the ConnectRPC BoxRepoService handler: the
// Console's read/write surface over the box's Gitea repos (Rill project,
// hosted dbt transformations).
type BoxRepoServer struct {
	Service *workspace.BoxRepoService
}

// ListFiles returns the customer-authored file tree of a box repo.
func (s *BoxRepoServer) ListFiles(ctx context.Context, req *connect.Request[boxrepov1.ListFilesRequest]) (*connect.Response[boxrepov1.ListFilesResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	var entries []workspace.RepoFileEntry
	var err error
	if req.Msg.Proposal != "" {
		entries, err = s.Service.ListProposalFiles(ctx, callerID, req.Msg.Repo, req.Msg.Proposal)
	} else {
		entries, err = s.Service.ListFiles(ctx, callerID, req.Msg.Repo)
	}
	if err != nil {
		return nil, boxRepoError(err)
	}

	files := make([]*boxrepov1.FileEntry, 0, len(entries))
	for _, e := range entries {
		files = append(files, &boxrepov1.FileEntry{Path: e.Path, Sha: e.SHA})
	}
	return connect.NewResponse(&boxrepov1.ListFilesResponse{Files: files}), nil
}

// GetFile returns one file's content and blob sha.
func (s *BoxRepoServer) GetFile(ctx context.Context, req *connect.Request[boxrepov1.GetFileRequest]) (*connect.Response[boxrepov1.GetFileResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	var f workspace.RepoFile
	var err error
	if req.Msg.Proposal != "" {
		f, err = s.Service.GetProposalFile(ctx, callerID, req.Msg.Repo, req.Msg.Proposal, req.Msg.Path)
	} else {
		f, err = s.Service.GetRepoFile(ctx, callerID, req.Msg.Repo, req.Msg.Path)
	}
	if err != nil {
		return nil, boxRepoError(err)
	}
	resp := &boxrepov1.GetFileResponse{Content: f.Content, Sha: f.SHA}
	if f.PipelineID != "" {
		resp.PipelineId, resp.Version = string(f.PipelineID), versionToPB(f.Version)
	}
	return connect.NewResponse(resp), nil
}

// PutFile creates or updates one file as a commit on the default branch,
// or on a proposal's branch.
func (s *BoxRepoServer) PutFile(ctx context.Context, req *connect.Request[boxrepov1.PutFileRequest]) (*connect.Response[boxrepov1.PutFileResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if req.Msg.Proposal != "" {
		return s.propose(ctx, callerID, req.Msg)
	}

	pre, err := optionalVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	res, err := s.Service.PutFileChecked(ctx, callerID, req.Msg.Repo, req.Msg.Path, req.Msg.Content, req.Msg.Sha, req.Msg.Message, pre)
	if err != nil {
		return nil, boxRepoError(err)
	}
	resp := &boxrepov1.PutFileResponse{Sha: res.SHA, CommitSha: res.CommitSHA}
	if p := res.Pipeline; p != nil && p.Adopted {
		resp.Adopted, resp.PipelineId, resp.Version = true, string(p.PipelineID), versionToPB(p.Version)
	}
	return connect.NewResponse(resp), nil
}

// propose is PutFile with a proposal.
func (s *BoxRepoServer) propose(ctx context.Context, callerID core.UserID, m *boxrepov1.PutFileRequest) (*connect.Response[boxrepov1.PutFileResponse], error) {
	if m.ExpectedVersion != "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("expected_version applies to pipeline definition files, which are not proposed"))
	}
	res, err := s.Service.ProposeFile(ctx, callerID, m.Repo, m.Proposal, m.Path, m.Content, m.Sha, m.Message)
	if err != nil {
		return nil, boxRepoError(err)
	}
	resp := &boxrepov1.PutFileResponse{Sha: res.SHA, CommitSha: res.CommitSHA, Branch: res.Branch}
	if pr := res.PullRequest; pr != nil {
		resp.PullRequestNumber, resp.PullRequestUrl = pr.Number, pr.URL
	}
	return connect.NewResponse(resp), nil
}

// ListFileHistory returns the newest-first commit history of one file.
func (s *BoxRepoServer) ListFileHistory(ctx context.Context, req *connect.Request[boxrepov1.ListFileHistoryRequest]) (*connect.Response[boxrepov1.ListFileHistoryResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	commits, err := s.Service.ListFileHistory(ctx, callerID, req.Msg.Repo, req.Msg.Path)
	if err != nil {
		return nil, boxRepoError(err)
	}
	out := make([]*boxrepov1.FileCommit, 0, len(commits))
	for _, c := range commits {
		out = append(out, &boxrepov1.FileCommit{
			Sha:         c.SHA,
			Message:     c.Message,
			AuthorName:  c.AuthorName,
			AuthorEmail: c.AuthorEmail,
			Date:        c.Date,
		})
	}
	return connect.NewResponse(&boxrepov1.ListFileHistoryResponse{Commits: out}), nil
}

// GetFileAtRef returns one file's content as of a commit sha.
func (s *BoxRepoServer) GetFileAtRef(ctx context.Context, req *connect.Request[boxrepov1.GetFileAtRefRequest]) (*connect.Response[boxrepov1.GetFileAtRefResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	content, err := s.Service.GetFileAtRef(ctx, callerID, req.Msg.Repo, req.Msg.Path, req.Msg.Ref)
	if err != nil {
		return nil, boxRepoError(err)
	}
	return connect.NewResponse(&boxrepov1.GetFileAtRefResponse{Content: content}), nil
}

// SetPushMirror configures (or replaces) a box repo's push mirror to the
// customer's own remote. The remote credential passes through to the box's
// Gitea and is never persisted centrally; only its fingerprint is kept.
func (s *BoxRepoServer) SetPushMirror(ctx context.Context, req *connect.Request[boxrepov1.SetPushMirrorRequest]) (*connect.Response[boxrepov1.SetPushMirrorResponse], error) {
	// A mirror sends the whole repository wherever it points: a person's
	// act, never a token's.
	if err := refuseAccessToken(ctx, req.Header()); err != nil {
		return nil, err
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	m, err := s.Service.SetPushMirror(ctx, callerID, req.Msg.Repo, req.Msg.RemoteUrl, req.Msg.RemoteUsername, req.Msg.RemotePassword, pre)
	if err != nil {
		return nil, boxRepoError(err)
	}
	return connect.NewResponse(&boxrepov1.SetPushMirrorResponse{Mirror: pushMirrorProto(m)}), nil
}

// GetPushMirror returns a box repo's mirror status (credential-stripped).
func (s *BoxRepoServer) GetPushMirror(ctx context.Context, req *connect.Request[boxrepov1.GetPushMirrorRequest]) (*connect.Response[boxrepov1.GetPushMirrorResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	mirror, ok, err := s.Service.GetPushMirror(ctx, callerID, req.Msg.Repo)
	if err != nil {
		return nil, boxRepoError(err)
	}
	if !ok {
		return connect.NewResponse(&boxrepov1.GetPushMirrorResponse{Configured: false, Version: versionToPB(0)}), nil
	}
	return connect.NewResponse(pushMirrorProto(mirror)), nil
}

// pushMirrorProto is the wire form of a configured mirror.
func pushMirrorProto(m *workspace.PushMirror) *boxrepov1.GetPushMirrorResponse {
	return &boxrepov1.GetPushMirrorResponse{
		Configured:                true,
		RemoteUrl:                 m.RemoteURL,
		LastUpdate:                m.LastUpdate,
		LastError:                 m.LastError,
		RemoteUsername:            m.RemoteUsername,
		RemotePasswordFingerprint: m.PasswordFingerprint,
		Version:                   versionToPB(m.Version),
	}
}

// DeletePushMirror removes a box repo's push mirror.
func (s *BoxRepoServer) DeletePushMirror(ctx context.Context, req *connect.Request[boxrepov1.DeletePushMirrorRequest]) (*connect.Response[boxrepov1.DeletePushMirrorResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	if err := s.Service.DeletePushMirror(ctx, callerID, req.Msg.Repo, pre); err != nil {
		return nil, boxRepoError(err)
	}
	return connect.NewResponse(&boxrepov1.DeletePushMirrorResponse{}), nil
}

// SyncPushMirror triggers an immediate push to the mirror remote.
func (s *BoxRepoServer) SyncPushMirror(ctx context.Context, req *connect.Request[boxrepov1.SyncPushMirrorRequest]) (*connect.Response[boxrepov1.SyncPushMirrorResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	if err := s.Service.SyncPushMirror(ctx, callerID, req.Msg.Repo); err != nil {
		return nil, boxRepoError(err)
	}
	return connect.NewResponse(&boxrepov1.SyncPushMirrorResponse{}), nil
}

// boxRepoError maps box-repo domain errors onto Connect codes.
func boxRepoError(err error) error {
	switch {
	case errors.Is(err, workspace.ErrBoxRepoUnavailable),
		errors.Is(err, workspace.ErrBoxCredentialNotFound):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, workspace.ErrRepoFileChanged):
		return connect.NewError(connect.CodeAborted, err)
	case errors.As(err, new(*workspace.ErrProposalClosed)):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	default:
		return domainError(err)
	}
}

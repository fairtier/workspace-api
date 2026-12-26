package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	alertwebhookv1 "github.com/fairtier/workspace-api/proto/alertwebhook/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// AlertWebhookServer implements alertwebhook.v1.AlertWebhookService: the
// Console's failure webhook card. The address is write-only; a read shows its
// origin and a keyed fingerprint.
type AlertWebhookServer struct {
	Service *workspace.AlertWebhookService
	// Fingerprints fingerprints the stored address for the read; nil shows
	// none.
	Fingerprints *workspace.SecretFingerprints
}

func (s *AlertWebhookServer) GetAlertWebhook(ctx context.Context, req *connect.Request[alertwebhookv1.GetAlertWebhookRequest]) (*connect.Response[alertwebhookv1.GetAlertWebhookResponse], error) {
	// Whole service off for tokens: an administrator's setting, never a
	// machine's (accessTokenRefused).
	callerID, err := alertWebhookCaller(ctx, req.Header())
	if err != nil {
		return nil, err
	}
	w, err := s.Service.Get(ctx, callerID)
	if err != nil {
		return nil, alertWebhookError(err)
	}
	return connect.NewResponse(s.state(w)), nil
}

func (s *AlertWebhookServer) SetAlertWebhook(ctx context.Context, req *connect.Request[alertwebhookv1.SetAlertWebhookRequest]) (*connect.Response[alertwebhookv1.SetAlertWebhookResponse], error) {
	callerID, err := alertWebhookCaller(ctx, req.Header())
	if err != nil {
		return nil, err
	}
	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	w, err := s.Service.Set(ctx, callerID, req.Msg.Url, pre)
	if err != nil {
		return nil, alertWebhookError(err)
	}
	return connect.NewResponse(&alertwebhookv1.SetAlertWebhookResponse{Webhook: s.state(w)}), nil
}

func (s *AlertWebhookServer) DeleteAlertWebhook(ctx context.Context, req *connect.Request[alertwebhookv1.DeleteAlertWebhookRequest]) (*connect.Response[alertwebhookv1.DeleteAlertWebhookResponse], error) {
	callerID, err := alertWebhookCaller(ctx, req.Header())
	if err != nil {
		return nil, err
	}
	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	if err := s.Service.Delete(ctx, callerID, pre); err != nil {
		return nil, alertWebhookError(err)
	}
	return connect.NewResponse(&alertwebhookv1.DeleteAlertWebhookResponse{}), nil
}

func (s *AlertWebhookServer) TestAlertWebhook(ctx context.Context, req *connect.Request[alertwebhookv1.TestAlertWebhookRequest]) (*connect.Response[alertwebhookv1.TestAlertWebhookResponse], error) {
	callerID, err := alertWebhookCaller(ctx, req.Header())
	if err != nil {
		return nil, err
	}
	res, err := s.Service.Test(ctx, callerID)
	if err != nil {
		return nil, alertWebhookError(err)
	}
	return connect.NewResponse(&alertwebhookv1.TestAlertWebhookResponse{
		Delivered:  res.Delivered,
		HttpStatus: int32(res.HTTPStatus), //nolint:gosec // an HTTP status code
		Error:      res.Error,
	}), nil
}

// alertWebhookCaller refuses an access token and an anonymous caller.
func alertWebhookCaller(ctx context.Context, h http.Header) (core.UserID, error) {
	if err := refuseAccessToken(ctx, h); err != nil {
		return "", err
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return "", connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	return callerID, nil
}

// alertWebhookError maps the service's refusals; the rest go through the
// shared domain mapping (version conflicts, an unavailable member list).
func alertWebhookError(err error) error {
	switch {
	case errors.Is(err, workspace.ErrInvalidAlertWebhookURL):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, workspace.ErrAlertWebhookNotFound):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, workspace.ErrAlertWebhookNotAdmin):
		return connect.NewError(connect.CodePermissionDenied, err)
	case errors.Is(err, workspace.ErrAlertWebhookUnavailable):
		return connect.NewError(connect.CodeUnimplemented, err)
	default:
		return domainError(err)
	}
}

// state is the read shape: never the address, only its origin and a keyed
// fingerprint. None stored is version "0".
func (s *AlertWebhookServer) state(w *workspace.AlertWebhook) *alertwebhookv1.GetAlertWebhookResponse {
	if w == nil {
		return &alertwebhookv1.GetAlertWebhookResponse{Version: versionToPB(0)}
	}
	out := &alertwebhookv1.GetAlertWebhookResponse{
		Configured:     true,
		UrlOrigin:      w.Origin(),
		UrlFingerprint: s.Fingerprints.Of("alert_webhook", "url", []byte(w.URL)),
		UpdatedBy:      w.UpdatedBy,
		Version:        versionToPB(w.Version),
	}
	if !w.UpdatedAt.IsZero() {
		out.UpdatedAt = w.UpdatedAt.UTC().Format(time.RFC3339)
	}
	return out
}

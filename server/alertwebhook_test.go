package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/crypto"
	alertwebhookv1 "github.com/fairtier/workspace-api/proto/alertwebhook/v1"
	"github.com/fairtier/workspace-api/workspace"
)

type oneWorkspace struct{}

func (oneWorkspace) GetWorkspace(context.Context, string) (*workspace.Workspace, error) {
	return &workspace.Workspace{Slug: "acme"}, nil
}

func (oneWorkspace) GetWorkspaceByUser(context.Context, core.UserID) (*workspace.Workspace, error) {
	return &workspace.Workspace{Slug: "acme"}, nil
}

type oneWebhook struct{ w *workspace.AlertWebhook }

func (s *oneWebhook) GetAlertWebhook(context.Context, string) (*workspace.AlertWebhook, error) {
	if s.w == nil {
		return nil, workspace.ErrAlertWebhookNotFound
	}
	return s.w, nil
}

func (s *oneWebhook) SetAlertWebhook(_ context.Context, w *workspace.AlertWebhook, pre workspace.Precondition) (int64, error) {
	if err := pre.Check("alert_webhook", 0); s.w == nil && err != nil {
		return 0, err
	}
	w.Version = 7
	w.UpdatedAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	s.w = w
	return 7, nil
}

func (s *oneWebhook) DeleteAlertWebhook(context.Context, string, workspace.Precondition) error {
	s.w = nil
	return nil
}

type noPoster struct{}

func (noPoster) PostWebhook(context.Context, string, []byte) (int, error) { return 0, nil }

// A read never returns the address: its origin and a keyed fingerprint stand
// in for it, and the save answers the same way.
func TestAlertWebhookServer_ReadHidesTheAddress(t *testing.T) {
	const admin core.UserID = "customer-acme/alice"
	srv := &AlertWebhookServer{
		Service: &workspace.AlertWebhookService{
			Workspaces: oneWorkspace{}, Store: &oneWebhook{}, Poster: noPoster{},
			Members: &workspace.StaticMemberDirectory{Members: []workspace.Member{{Subject: admin, Admin: true}}},
		},
		Fingerprints: &workspace.SecretFingerprints{FP: crypto.NewHMACFingerprinter([]byte("0123456789abcdef0123456789abcdef")), Keyed: true},
	}
	ctx := core.ContextWithUserID(context.Background(), admin)

	got, err := srv.GetAlertWebhook(ctx, connect.NewRequest(&alertwebhookv1.GetAlertWebhookRequest{}))
	if err != nil || got.Msg.Configured || got.Msg.Version != "0" {
		t.Fatalf("get of none = %+v, %v", got, err)
	}

	_, err = srv.SetAlertWebhook(ctx, connect.NewRequest(&alertwebhookv1.SetAlertWebhookRequest{Url: "http://127.0.0.1/x", ExpectedVersion: "0"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("set of a loopback address: %v, want INVALID_ARGUMENT", err)
	}
	_, err = srv.SetAlertWebhook(ctx, connect.NewRequest(&alertwebhookv1.SetAlertWebhookRequest{Url: "https://hooks.example.com/x"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("set without expected_version: %v, want INVALID_ARGUMENT", err)
	}

	set, err := srv.SetAlertWebhook(ctx, connect.NewRequest(&alertwebhookv1.SetAlertWebhookRequest{
		Url: "https://hooks.example.com/services/T0/B0/s3cret", ExpectedVersion: "0",
	}))
	if err != nil {
		t.Fatal(err)
	}
	w := set.Msg.Webhook
	if !w.Configured || w.UrlOrigin != "https://hooks.example.com" || w.UrlFingerprint == "" || w.Version != "7" || w.UpdatedAt != "2026-01-02T03:04:05Z" {
		t.Errorf("state = %+v", w)
	}
	if strings.Contains(w.String(), "s3cret") {
		t.Errorf("the read carries the address: %v", w)
	}

	_, err = srv.TestAlertWebhook(core.ContextWithUserID(context.Background(), "customer-acme/bob"), connect.NewRequest(&alertwebhookv1.TestAlertWebhookRequest{}))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("a non-member's test: %v, want PERMISSION_DENIED", err)
	}
}

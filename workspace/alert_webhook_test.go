package workspace_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// memAlertWebhooks is an in-memory workspace.AlertWebhookStore.
type memAlertWebhooks struct {
	mu   sync.Mutex
	rows map[string]workspace.AlertWebhook
	next int64
}

func (m *memAlertWebhooks) GetAlertWebhook(_ context.Context, slug string) (*workspace.AlertWebhook, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, ok := m.rows[slug]
	if !ok {
		return nil, workspace.ErrAlertWebhookNotFound
	}
	return &w, nil
}

func (m *memAlertWebhooks) SetAlertWebhook(_ context.Context, w *workspace.AlertWebhook, pre workspace.Precondition) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rows == nil {
		m.rows = map[string]workspace.AlertWebhook{}
	}
	if err := pre.Check("alert_webhook", m.rows[w.CustomerSlug].Version); err != nil {
		return 0, err
	}
	m.next++
	stored := *w
	stored.Version = m.next
	stored.UpdatedAt = time.Now()
	m.rows[w.CustomerSlug] = stored
	return stored.Version, nil
}

func (m *memAlertWebhooks) DeleteAlertWebhook(_ context.Context, slug string, pre workspace.Precondition) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := pre.Check("alert_webhook", m.rows[slug].Version); err != nil {
		return err
	}
	delete(m.rows, slug)
	return nil
}

// plainPoster posts with a plain client, so an httptest receiver on loopback
// is reachable; the public-address guard is package webhook's, tested there.
type plainPoster struct{}

func (plainPoster) PostWebhook(ctx context.Context, rawURL string, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return resp.StatusCode, fmt.Errorf("the receiver answered HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}

// receiver is an httptest webhook receiver that keeps every body.
type receiver struct {
	srv    *httptest.Server
	mu     sync.Mutex
	bodies []workspace.WebhookPayload
	status int
}

func newReceiver(t *testing.T) *receiver {
	t.Helper()
	r := &receiver{status: http.StatusOK}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		b, _ := io.ReadAll(req.Body)
		var p workspace.WebhookPayload
		if err := json.Unmarshal(b, &p); err != nil {
			t.Errorf("receiver: body is not the payload: %v (%s)", err, b)
		}
		r.mu.Lock()
		r.bodies = append(r.bodies, p)
		status := r.status
		r.mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *receiver) got() []workspace.WebhookPayload {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]workspace.WebhookPayload(nil), r.bodies...)
}

const (
	webhookAdmin  core.UserID = "user-admin"
	webhookMember core.UserID = "user-member"
)

// newWebhookService is a service for workspace "acme" whose stored address
// (when url is not empty) is url, seeded past the save-time check so that an
// httptest receiver on loopback can stand in for a public one.
func newWebhookService(url string) (*workspace.AlertWebhookService, *memAlertWebhooks) {
	store := &memAlertWebhooks{}
	if url != "" {
		_, _ = store.SetAlertWebhook(context.Background(), &workspace.AlertWebhook{CustomerSlug: "acme", URL: url}, workspace.Precondition{})
	}
	return &workspace.AlertWebhookService{
		Workspaces: acmeCustomerReader(),
		Store:      store,
		Poster:     plainPoster{},
		Members: &workspace.StaticMemberDirectory{Members: []workspace.Member{
			{Subject: webhookAdmin, Admin: true},
			{Subject: webhookMember},
		}},
		ConsoleURL: "https://console.example.com",
		Logger:     slog.Default(),
	}, store
}

func onlyPayload(t *testing.T, r *receiver) workspace.WebhookPayload {
	t.Helper()
	got := r.got()
	if len(got) != 1 {
		t.Fatalf("receiver got %d bodies, want 1: %+v", len(got), got)
	}
	return got[0]
}

func TestAlertWebhook_FailedPipelineRunIsPosted(t *testing.T) {
	r := newReceiver(t)
	hook, _ := newWebhookService(r.srv.URL + "/hook")
	pipe := &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme", Name: "orders", DisplayName: "Orders"}
	svc := &workspace.PipelineService{
		Pipelines: &mockPipelineRepo{
			getPipelineFn:       func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) { return pipe, nil },
			createPipelineRunFn: func(context.Context, *workspace.PipelineRun) error { return nil },
		},
		Alerts: hook,
		Logger: slog.Default(),
	}
	run := &workspace.PipelineRun{
		PipelineID: "pipe-1", Status: "failed",
		ErrorMessage: "Traceback (most recent call last):\n  File \"x\"\nOperationalError: could not connect to postgres://loader:s3cret@db.example.com/shop",
	}
	if err := svc.ReportPipelineRun(context.Background(), "", run); err != nil {
		t.Fatalf("ReportPipelineRun() error = %v", err)
	}

	p := onlyPayload(t, r)
	if p.Event != "run.failed" || p.Kind != "pipeline" || p.Workspace != "acme" || p.ID != "pipe-1" || p.Name != "orders" || p.DisplayName != "Orders" {
		t.Errorf("payload = %+v", p)
	}
	if strings.Contains(p.Error, "s3cret") || strings.Contains(p.Text, "s3cret") {
		t.Errorf("the URL's password left the workspace: error %q, text %q", p.Error, p.Text)
	}
	if !strings.HasPrefix(p.Error, "OperationalError: could not connect to postgres://[redacted]@db.example.com") {
		t.Errorf("error = %q, want the cause's line, redacted", p.Error)
	}
	if p.URL != "https://console.example.com/pipelines?pipeline=pipe-1" {
		t.Errorf("url = %q", p.URL)
	}
	if !strings.HasPrefix(p.Text, `Pipeline "Orders" failed in workspace acme: OperationalError`) || !strings.Contains(p.Text, p.URL) {
		t.Errorf("text = %q", p.Text)
	}
	if _, err := time.Parse(time.RFC3339, p.OccurredAt); err != nil {
		t.Errorf("occurred_at = %q: %v", p.OccurredAt, err)
	}
}

func TestAlertWebhook_FailedTransformationRunIsPosted(t *testing.T) {
	r := newReceiver(t)
	hook, _ := newWebhookService(r.srv.URL)
	tf := &workspace.Transformation{ID: "tf-1", CustomerSlug: "acme", Name: "marts", DisplayName: "Marts"}
	svc := &workspace.TransformationService{
		Transformations: &mockTransformationRepo{
			getTransformationFn:       func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) { return tf, nil },
			createTransformationRunFn: func(context.Context, *workspace.TransformationRun) error { return nil },
		},
		Alerts: hook,
		Logger: slog.Default(),
	}
	run := &workspace.TransformationRun{TransformationID: "tf-1", Status: "failed", ModelsFailed: 2, TestsFailed: 1}
	if err := svc.ReportTransformationRun(context.Background(), "acme", run); err != nil {
		t.Fatalf("ReportTransformationRun() error = %v", err)
	}
	p := onlyPayload(t, r)
	if p.Kind != "transformation" || p.Name != "marts" || p.Error != "2 models and 1 tests failed." ||
		p.URL != "https://console.example.com/transformations?transformation=tf-1" {
		t.Errorf("payload = %+v", p)
	}

	// A success sends nothing.
	if err := svc.ReportTransformationRun(context.Background(), "acme", &workspace.TransformationRun{TransformationID: "tf-1", Status: "success"}); err != nil {
		t.Fatal(err)
	}
	if n := len(r.got()); n != 1 {
		t.Errorf("receiver got %d bodies after a success, want still 1", n)
	}
}

func TestAlertWebhook_FailedWorkflowRunIsPosted(t *testing.T) {
	r := newReceiver(t)
	hook, _ := newWebhookService(r.srv.URL)
	fx := newWorkflowFixture()
	fx.svc.Alerts = hook
	w := fx.create(t, "nightly", pipeStep(pipeAcme), trStep(trAcme))
	failed := stepRun(0, "pipeline", pipeAcme, "failed")
	failed.Name = "orders"
	failed.ErrorMessage = "source down"
	report := func() {
		t.Helper()
		if err := fx.svc.ReportWorkflowRun(context.Background(), "acme", &workspace.WorkflowRun{
			ID: runA, WorkflowID: w.ID, Status: "failed", ErrorMessage: "step failed",
			StepRuns: []workspace.WorkflowStepRun{failed, stepRun(1, "transformation", trAcme, "skipped")},
		}); err != nil {
			t.Fatalf("ReportWorkflowRun() error = %v", err)
		}
	}
	report()
	report() // a repeated report of the same failed run alerts once

	p := onlyPayload(t, r)
	if p.Kind != "workflow" || p.Name != "nightly" || p.RunID != runA || p.Error != "source down" ||
		p.FailedStep != `step 1 (pipeline "orders")` || !strings.HasPrefix(p.URL, "https://console.example.com/workflows?workflow=") {
		t.Errorf("payload = %+v", p)
	}
	if !strings.Contains(p.Text, `failed in workspace acme at step 1 (pipeline "orders"): source down`) {
		t.Errorf("text = %q", p.Text)
	}
}

func TestAlertWebhook_NothingSentWhenUnset(t *testing.T) {
	r := newReceiver(t)
	hook, _ := newWebhookService("")
	err := hook.AlertRunFailure(context.Background(), workspace.RunFailure{CustomerSlug: "acme", Kind: workspace.RunKindPipeline, Error: "boom"})
	if err != nil {
		t.Fatalf("AlertRunFailure() error = %v, want nil with no webhook set", err)
	}
	if n := len(r.got()); n != 0 {
		t.Errorf("receiver got %d bodies, want none", n)
	}
	if _, err := hook.Test(context.Background(), webhookAdmin); !errors.Is(err, workspace.ErrAlertWebhookNotFound) {
		t.Errorf("Test() error = %v, want ErrAlertWebhookNotFound", err)
	}
}

func TestAlertWebhook_SetRefusesPrivateAddresses(t *testing.T) {
	hook, store := newWebhookService("")
	for _, u := range []string{
		"http://127.0.0.1:8080/hook",
		"http://localhost/hook",
		"https://10.1.2.3/hook",
		"http://192.168.1.10/hook",
		"http://169.254.169.254/latest/meta-data",
		"http://100.64.0.1/hook",
		"http://[::1]/hook",
		"http://[fd00::1]/hook",
		"http://workspace-api/hook",
		"http://gitea.default.svc/hook",
		"http://0x7f.1/hook",
		"ftp://hooks.example.com/x",
		"hooks.example.com/x",
		"https://hooks.example.com/x#frag",
		"https://hooks.example.com/" + strings.Repeat("a", 2048),
		"",
	} {
		if _, err := hook.Set(context.Background(), webhookAdmin, u, workspace.IfVersion(0)); !errors.Is(err, workspace.ErrInvalidAlertWebhookURL) {
			t.Errorf("Set(%q) error = %v, want ErrInvalidAlertWebhookURL", u, err)
		}
	}
	if len(store.rows) != 0 {
		t.Fatalf("a refused address was stored: %+v", store.rows)
	}

	w, err := hook.Set(context.Background(), webhookAdmin, "  https://hooks.example.com/services/T0/B0/secret ", workspace.IfVersion(0))
	if err != nil {
		t.Fatalf("Set(public) error = %v", err)
	}
	if w.URL != "https://hooks.example.com/services/T0/B0/secret" || w.Origin() != "https://hooks.example.com" || w.UpdatedBy != string(webhookAdmin) {
		t.Errorf("stored = %+v (origin %q)", w, w.Origin())
	}
}

func TestAlertWebhook_AdministratorsOnly(t *testing.T) {
	r := newReceiver(t)
	hook, _ := newWebhookService(r.srv.URL)
	ctx := context.Background()
	if _, err := hook.Set(ctx, webhookMember, "https://hooks.example.com/x", workspace.Precondition{}); !errors.Is(err, workspace.ErrAlertWebhookNotAdmin) {
		t.Errorf("member Set() error = %v, want ErrAlertWebhookNotAdmin", err)
	}
	if err := hook.Delete(ctx, webhookMember, workspace.Precondition{}); !errors.Is(err, workspace.ErrAlertWebhookNotAdmin) {
		t.Errorf("member Delete() error = %v, want ErrAlertWebhookNotAdmin", err)
	}
	if _, err := hook.Test(ctx, webhookMember); !errors.Is(err, workspace.ErrAlertWebhookNotAdmin) {
		t.Errorf("member Test() error = %v, want ErrAlertWebhookNotAdmin", err)
	}
	if n := len(r.got()); n != 0 {
		t.Errorf("a member's test reached the receiver %d times", n)
	}
	// Any member reads whether one is set.
	if w, err := hook.Get(ctx, webhookMember); err != nil || w == nil {
		t.Errorf("member Get() = %+v, %v", w, err)
	}
	// No directory: unavailable, never allowed.
	hook.Members = nil
	if _, err := hook.Set(ctx, webhookAdmin, "https://hooks.example.com/x", workspace.Precondition{}); !errors.Is(err, workspace.ErrMembersUnavailable) {
		t.Errorf("Set() with no directory error = %v, want ErrMembersUnavailable", err)
	}
}

func TestAlertWebhook_SendTest(t *testing.T) {
	r := newReceiver(t)
	hook, _ := newWebhookService(r.srv.URL)
	res, err := hook.Test(context.Background(), webhookAdmin)
	if err != nil || !res.Delivered || res.HTTPStatus != http.StatusOK || res.Error != "" {
		t.Fatalf("Test() = %+v, %v", res, err)
	}
	p := onlyPayload(t, r)
	if p.Event != "test" || p.Workspace != "acme" || !strings.Contains(p.Text, "acme") {
		t.Errorf("payload = %+v", p)
	}

	// A refusal is a result, not an error.
	r.mu.Lock()
	r.status = http.StatusNotFound
	r.mu.Unlock()
	res, err = hook.Test(context.Background(), webhookAdmin)
	if err != nil || res.Delivered || res.HTTPStatus != http.StatusNotFound || !strings.Contains(res.Error, "404") {
		t.Fatalf("Test() against a 404 = %+v, %v", res, err)
	}
}

// recordingFailureAlerter records what reached it.
type recordingFailureAlerter struct {
	mu  sync.Mutex
	got []workspace.RunFailure
	err error
}

func (a *recordingFailureAlerter) AlertRunFailure(_ context.Context, f workspace.RunFailure) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.got = append(a.got, f)
	return a.err
}

func TestFanOutAlerts(t *testing.T) {
	if workspace.FanOutAlerts(nil, nil) != nil {
		t.Error("FanOutAlerts(nil, nil) is not nil")
	}
	one := &recordingFailureAlerter{}
	if workspace.FanOutAlerts(nil, one) != workspace.FailureAlerter(one) {
		t.Error("FanOutAlerts of one alerter is not that alerter")
	}
	relay, hook := &recordingFailureAlerter{err: errors.New("relay down")}, &recordingFailureAlerter{}
	err := workspace.FanOutAlerts(relay, hook).AlertRunFailure(context.Background(), workspace.RunFailure{Kind: workspace.RunKindWorkflow})
	if err == nil || !strings.Contains(err.Error(), "relay down") {
		t.Errorf("err = %v, want the relay's", err)
	}
	if len(relay.got) != 1 || len(hook.got) != 1 {
		t.Errorf("relay got %d, webhook got %d; want one each (one sender's failure stops neither)", len(relay.got), len(hook.got))
	}
}

// The reminder before a workspace-owned token expires goes to the webhook as
// an event of its own, naming the token by its name and prefix.
func TestAlertWebhook_TokenExpiryIsPosted(t *testing.T) {
	r := newReceiver(t)
	hook, _ := newWebhookService(r.srv.URL)
	at := time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC)
	err := hook.AlertTokenExpiry(context.Background(), workspace.TokenExpiry{
		CustomerSlug: "acme", TokenID: "tok-1", Name: "github <deploy>", Prefix: "ftw_abcd1234",
		ExpiresAt: at.Add(3 * 24 * time.Hour), At: at,
	})
	if err != nil {
		t.Fatalf("AlertTokenExpiry() error = %v", err)
	}
	p := onlyPayload(t, r)
	if p.Event != "access_token.expiring" || p.Kind != "access_token" || p.Workspace != "acme" ||
		p.ID != "tok-1" || p.Name != "github <deploy>" || p.TokenPrefix != "ftw_abcd1234" ||
		p.ExpiresAt != "2027-03-04T09:00:00Z" || p.OccurredAt != "2027-03-01T09:00:00Z" ||
		p.RunID != "" || p.Error != "" {
		t.Errorf("payload = %+v", p)
	}
	if p.URL != "https://console.example.com/agents" {
		t.Errorf("url = %q", p.URL)
	}
	want := `Workspace access token "github &lt;deploy&gt;" (ftw_abcd1234…) in workspace acme expires in 3 days, on 2027-03-04 09:00 UTC.`
	if !strings.HasPrefix(p.Text, want) || !strings.HasSuffix(p.Text, "\n"+p.URL) {
		t.Errorf("text = %q, want it to start %q and end with the url", p.Text, want)
	}

	// None set: nothing sent, no error.
	quiet, _ := newWebhookService("")
	if err := quiet.AlertTokenExpiry(context.Background(), workspace.TokenExpiry{CustomerSlug: "acme"}); err != nil {
		t.Fatalf("no webhook: error = %v", err)
	}
}

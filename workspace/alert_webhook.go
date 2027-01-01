package workspace

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/fairtier/workspace-api/core"
)

// The failure webhook: one address per workspace that the workspace itself
// POSTs to when a pipeline, transformation or workflow run fails. It is the
// out-of-band alert that needs nothing outside the workspace — no FairTier
// service, no mail server — so a self-hosted workspace has one too. On a
// hosted workspace it runs beside the FairTier API's alert relay (FanOutAlerts),
// never instead of it.
//
// The address is a secret (a chat webhook's path is its credential):
// write-only, encrypted at rest, and shown back only as its origin and a keyed
// fingerprint. Only a workspace administrator sets, removes or tests it.

// AlertWebhook is the stored webhook. URL is plaintext in the domain; the
// postgres layer encrypts it at rest.
type AlertWebhook struct {
	CustomerSlug string
	URL          string
	UpdatedAt    time.Time
	// UpdatedBy is the subject of whoever last saved it.
	UpdatedBy string
	// Version is the webhook's resource version (resource_version.go): it
	// moves when the address changes.
	Version int64
}

// Origin is the address's scheme and host, what a read may show of it.
func (w *AlertWebhook) Origin() string {
	u, err := url.Parse(w.URL)
	if err != nil {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

// AlertWebhookStore persists the workspace's failure webhook.
type AlertWebhookStore interface {
	// GetAlertWebhook returns the stored webhook, or ErrAlertWebhookNotFound.
	GetAlertWebhook(ctx context.Context, customerSlug string) (*AlertWebhook, error)
	// SetAlertWebhook stores or replaces it and returns the version it left
	// it at. When pre is set the stored webhook must be at that version (0:
	// there is none yet), or it is refused with *ErrVersionConflict.
	SetAlertWebhook(ctx context.Context, w *AlertWebhook, pre Precondition) (int64, error)
	// DeleteAlertWebhook removes it. None is not an error unless pre is set:
	// then the webhook must be at that version (0 holds only while there is
	// none).
	DeleteAlertWebhook(ctx context.Context, customerSlug string, pre Precondition) error
}

// WebhookPoster delivers one JSON body to a webhook address. The adapter
// (package webhook) owns the transport rules: public addresses only, checked
// again on every connection; a bounded time; a bounded retry; no redirects.
type WebhookPoster interface {
	// PostWebhook POSTs body to rawURL. status is the receiver's last HTTP
	// status (0 when none arrived). err is non-nil unless it answered 2xx,
	// and its text never contains rawURL, so it may be shown and logged.
	PostWebhook(ctx context.Context, rawURL string, body []byte) (status int, err error)
}

var (
	// ErrAlertWebhookNotFound: the workspace has no failure webhook.
	ErrAlertWebhookNotFound = errors.New("no failure webhook is set for this workspace")
	// ErrInvalidAlertWebhookURL refuses an address on save.
	ErrInvalidAlertWebhookURL = errors.New("the webhook address must be a public http(s) URL of at most 2048 characters (not localhost, a private or link-local address, or a single-label name)")
	// ErrAlertWebhookNotAdmin: only an administrator sets, removes or tests it.
	ErrAlertWebhookNotAdmin = errors.New("only a workspace administrator can change or test the failure webhook")
	// ErrAlertWebhookUnavailable: this deployment has no store or sender for it.
	ErrAlertWebhookUnavailable = errors.New("the failure webhook is not available on this deployment")
)

// maxAlertWebhookURLLen bounds a stored address.
const maxAlertWebhookURLLen = 2048

// ValidateAlertWebhookURL trims raw and accepts it only as an absolute
// http(s) URL whose host is plausibly public (isPublicHTTPURL, the gate a
// source's URL passes too) and that carries no fragment. A syntactic gate: a
// public name that resolves to a private address is refused by the sender on
// every connection (package webhook).
func ValidateAlertWebhookURL(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > maxAlertWebhookURLLen || !isPublicHTTPURL(s) {
		return "", ErrInvalidAlertWebhookURL
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" || u.Fragment != "" || u.Opaque != "" {
		return "", ErrInvalidAlertWebhookURL
	}
	return s, nil
}

// AlertWebhookService manages the failure webhook and sends to it. It is a
// FailureAlerter: wire it into the run services (through FanOutAlerts beside
// any other sender).
type AlertWebhookService struct {
	Workspaces Resolver
	Store      AlertWebhookStore
	Poster     WebhookPoster
	// Members is the workspace's member directory: who is an administrator
	// (LookupRole). Nil refuses every change as unavailable.
	Members MemberDirectory
	// ConsoleURL is the Console's origin ("https://console.example.com"),
	// prefixed to a failure's Link to give the receiver a clickable address.
	// Empty sends no url field.
	ConsoleURL string
	// Now is the clock; nil is time.Now.
	Now    func() time.Time
	Logger *slog.Logger
}

func (s *AlertWebhookService) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *AlertWebhookService) available() error {
	if s == nil || s.Store == nil || s.Poster == nil {
		return ErrAlertWebhookUnavailable
	}
	return nil
}

// slugOf resolves the caller's workspace.
func (s *AlertWebhookService) slugOf(ctx context.Context, callerID core.UserID) (string, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return "", fmt.Errorf("get customer: %w", err)
	}
	return ws.Slug, nil
}

// adminSlug resolves the caller's workspace and refuses a non-administrator.
func (s *AlertWebhookService) adminSlug(ctx context.Context, callerID core.UserID) (string, error) {
	if err := s.available(); err != nil {
		return "", err
	}
	slug, err := s.slugOf(ctx, callerID)
	if err != nil {
		return "", err
	}
	if err := requireAdminRole(ctx, s.Members, s.Logger, callerID, ErrAlertWebhookNotAdmin); err != nil {
		return "", err
	}
	return slug, nil
}

// Get returns the caller's workspace's webhook, nil when none is set.
func (s *AlertWebhookService) Get(ctx context.Context, callerID core.UserID) (*AlertWebhook, error) {
	if err := s.available(); err != nil {
		return nil, err
	}
	slug, err := s.slugOf(ctx, callerID)
	if err != nil {
		return nil, err
	}
	w, err := s.Store.GetAlertWebhook(ctx, slug)
	if errors.Is(err, ErrAlertWebhookNotFound) {
		return nil, nil
	}
	return w, err
}

// Set stores the address after checking it, and returns the stored webhook.
func (s *AlertWebhookService) Set(ctx context.Context, callerID core.UserID, rawURL string, pre Precondition) (*AlertWebhook, error) {
	slug, err := s.adminSlug(ctx, callerID)
	if err != nil {
		return nil, err
	}
	u, err := ValidateAlertWebhookURL(rawURL)
	if err != nil {
		return nil, err
	}
	w := &AlertWebhook{CustomerSlug: slug, URL: u, UpdatedBy: string(callerID)}
	if _, err := s.Store.SetAlertWebhook(ctx, w, pre); err != nil {
		return nil, err
	}
	if s.Logger != nil {
		// The origin only: the path is the receiver's credential.
		s.Logger.InfoContext(ctx, "failure webhook set", "slug", slug, "origin", w.Origin())
	}
	return s.Store.GetAlertWebhook(ctx, slug)
}

// Delete removes the webhook.
func (s *AlertWebhookService) Delete(ctx context.Context, callerID core.UserID, pre Precondition) error {
	slug, err := s.adminSlug(ctx, callerID)
	if err != nil {
		return err
	}
	if err := s.Store.DeleteAlertWebhook(ctx, slug, pre); err != nil {
		return err
	}
	if s.Logger != nil {
		s.Logger.InfoContext(ctx, "failure webhook removed", "slug", slug)
	}
	return nil
}

// WebhookTestResult is what a test send found.
type WebhookTestResult struct {
	Delivered  bool
	HTTPStatus int
	// Error says why it was not delivered; never the address.
	Error string
}

// Test sends one test message to the stored address. A receiver that
// refuses it is a result, not an error; ErrAlertWebhookNotFound when none is
// set.
func (s *AlertWebhookService) Test(ctx context.Context, callerID core.UserID) (WebhookTestResult, error) {
	slug, err := s.adminSlug(ctx, callerID)
	if err != nil {
		return WebhookTestResult{}, err
	}
	w, err := s.Store.GetAlertWebhook(ctx, slug)
	if err != nil {
		return WebhookTestResult{}, err
	}
	body, err := json.Marshal(webhookTestPayload(slug, s.now()))
	if err != nil {
		return WebhookTestResult{}, fmt.Errorf("marshal webhook test: %w", err)
	}
	status, err := s.Poster.PostWebhook(ctx, w.URL, body)
	if err != nil {
		return WebhookTestResult{HTTPStatus: status, Error: err.Error()}, nil
	}
	return WebhookTestResult{Delivered: true, HTTPStatus: status}, nil
}

// AlertRunFailure sends f to the workspace's webhook, if one is set. Nothing
// is sent, and nil returned, when none is.
func (s *AlertWebhookService) AlertRunFailure(ctx context.Context, f RunFailure) error {
	if s.available() != nil {
		return nil
	}
	w, err := s.Store.GetAlertWebhook(ctx, f.CustomerSlug)
	if errors.Is(err, ErrAlertWebhookNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failure webhook: %w", err)
	}
	if f.FailedAt.IsZero() {
		f.FailedAt = s.now()
	}
	body, err := json.Marshal(webhookFailurePayload(f, s.ConsoleURL))
	if err != nil {
		return fmt.Errorf("marshal failure webhook: %w", err)
	}
	if _, err := s.Poster.PostWebhook(ctx, w.URL, body); err != nil {
		return fmt.Errorf("failure webhook (%s): %w", w.Origin(), err)
	}
	return nil
}

// TokenExpiry is a workspace-owned access token about to expire, as the
// workspace's alert channel announces it (TokenExpiryReminder).
type TokenExpiry struct {
	CustomerSlug string
	TokenID      string
	Name         string
	// Prefix is the token's public prefix, what the AI agents page shows.
	Prefix    string
	ExpiresAt time.Time
	// At is when the reminder was raised.
	At time.Time
}

// TokenExpiryAlerter sends the reminder before a workspace-owned token
// expires out of the workspace, to where an administrator has said
// something needing attention should go.
type TokenExpiryAlerter interface {
	AlertTokenExpiry(ctx context.Context, e TokenExpiry) error
}

var _ TokenExpiryAlerter = (*AlertWebhookService)(nil)

// AlertTokenExpiry sends e to the workspace's webhook, if one is set, as its
// own event ("access_token.expiring"), so a receiver that wants only failed
// runs can drop it. Nothing is sent, and nil returned, when none is.
func (s *AlertWebhookService) AlertTokenExpiry(ctx context.Context, e TokenExpiry) error {
	if s.available() != nil {
		return nil
	}
	w, err := s.Store.GetAlertWebhook(ctx, e.CustomerSlug)
	if errors.Is(err, ErrAlertWebhookNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failure webhook: %w", err)
	}
	if e.At.IsZero() {
		e.At = s.now()
	}
	body, err := json.Marshal(webhookTokenExpiryPayload(e, s.ConsoleURL))
	if err != nil {
		return fmt.Errorf("marshal token expiry webhook: %w", err)
	}
	if _, err := s.Poster.PostWebhook(ctx, w.URL, body); err != nil {
		return fmt.Errorf("failure webhook (%s): %w", w.Origin(), err)
	}
	return nil
}

// WebhookPayload is the JSON body the failure webhook receives. text is
// what Slack-compatible incoming webhooks show as the message; the other
// fields are for a receiver of one's own. Fields are added, never renamed
// (README § "Failure webhook").
type WebhookPayload struct {
	// Text is a one-paragraph message: what failed, where, why, and a link.
	Text string `json:"text"`
	// Event is "run.failed", "access_token.expiring", or "test" for a Send
	// test.
	Event string `json:"event"`
	// Workspace is the workspace's slug.
	Workspace   string `json:"workspace"`
	Kind        string `json:"kind,omitempty"`
	ID          string `json:"id,omitempty"`
	Name        string `json:"name,omitempty"`
	DisplayName string `json:"display_name,omitempty"`
	RunID       string `json:"run_id,omitempty"`
	// Error is the run's error, credentials in URLs redacted, cut to its
	// cause's line (AlertErrorText).
	Error      string `json:"error,omitempty"`
	FailedStep string `json:"failed_step,omitempty"`
	// TokenPrefix and ExpiresAt (RFC 3339) are an expiring access token's.
	TokenPrefix string `json:"token_prefix,omitempty"`
	ExpiresAt   string `json:"expires_at,omitempty"`
	// URL opens the resource's run history in the Console (for a token,
	// the AI agents page).
	URL        string `json:"url,omitempty"`
	OccurredAt string `json:"occurred_at"`
}

const (
	webhookEventFailed        = "run.failed"
	webhookEventTokenExpiring = "access_token.expiring"
	webhookEventTest          = "test"
)

// webhookKindAccessToken is the kind of an access token's event.
const webhookKindAccessToken = "access_token"

// tokenAgentsPath is the Console page that lists the workspace's tokens.
const tokenAgentsPath = "/agents"

func webhookTokenExpiryPayload(e TokenExpiry, consoleURL string) WebhookPayload {
	p := WebhookPayload{
		Event:       webhookEventTokenExpiring,
		Workspace:   e.CustomerSlug,
		Kind:        webhookKindAccessToken,
		ID:          e.TokenID,
		Name:        e.Name,
		TokenPrefix: e.Prefix,
		ExpiresAt:   e.ExpiresAt.UTC().Format(time.RFC3339),
		OccurredAt:  e.At.UTC().Format(time.RFC3339),
	}
	if consoleURL != "" {
		p.URL = strings.TrimSuffix(consoleURL, "/") + tokenAgentsPath
	}
	text := fmt.Sprintf("Workspace access token %q (%s…) in workspace %s expires %s, on %s. "+
		"Whatever uses it, such as a CI job, stops working then: create a replacement, move the job to it and revoke this one.",
		e.Name, e.Prefix, e.CustomerSlug, expiresIn(e.ExpiresAt, e.At), e.ExpiresAt.UTC().Format("2006-01-02 15:04 UTC"))
	if p.URL != "" {
		text += "\n" + p.URL
	}
	p.Text = slackEscape(text)
	return p
}

// expiresIn says how far at is from expiresAt in whole days, rounded up:
// "in 3 days", "in 1 day".
func expiresIn(expiresAt, at time.Time) string {
	days := int((expiresAt.Sub(at) + 24*time.Hour - 1) / (24 * time.Hour))
	if days == 1 {
		return "in 1 day"
	}
	return fmt.Sprintf("in %d days", days)
}

func webhookFailurePayload(f RunFailure, consoleURL string) WebhookPayload {
	p := WebhookPayload{
		Event:       webhookEventFailed,
		Workspace:   f.CustomerSlug,
		Kind:        string(f.Kind),
		ID:          f.ID,
		Name:        f.Name,
		DisplayName: f.DisplayName,
		RunID:       f.RunID,
		Error:       AlertErrorText(f.Error),
		FailedStep:  f.FailedStep,
		OccurredAt:  f.FailedAt.UTC().Format(time.RFC3339),
	}
	if consoleURL != "" && f.Link != "" {
		p.URL = strings.TrimSuffix(consoleURL, "/") + f.Link
	}

	label := cmp.Or(f.DisplayName, f.Name, f.ID)
	text := fmt.Sprintf("%s %q failed in workspace %s", kindTitle(f.Kind), label, f.CustomerSlug)
	if p.FailedStep != "" {
		text += " at " + p.FailedStep
	}
	if p.Error != "" {
		text += ": " + p.Error
	} else {
		text += "."
	}
	if p.URL != "" {
		text += "\n" + p.URL
	}
	p.Text = slackEscape(text)
	return p
}

func webhookTestPayload(slug string, at time.Time) WebhookPayload {
	return WebhookPayload{
		Text:       slackEscape(fmt.Sprintf("Test message from workspace %s: failed runs will be announced here.", slug)),
		Event:      webhookEventTest,
		Workspace:  slug,
		OccurredAt: at.UTC().Format(time.RFC3339),
	}
}

func kindTitle(k RunKind) string {
	switch k {
	case RunKindPipeline:
		return "Pipeline"
	case RunKindTransformation:
		return "Transformation"
	case RunKindWorkflow:
		return "Workflow"
	default:
		return "Run"
	}
}

// slackEscape escapes the three characters Slack's message text reserves for
// its own markup (links, mentions), so an error message that contains "<" is
// shown as written rather than read as a link or a mention.
func slackEscape(s string) string {
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(s)
}

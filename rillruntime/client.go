// Package rillruntime reads a Rill instance's runtime API — the files it has
// on disk, its project parser and its resources — for the dashboard status
// check (workspace.DashboardService), and the sync status of the Rill
// project's snapshot sidecar.
//
// It speaks the REST gateway of `rill start` (Rill Developer), checked against
// v0.92.2. Rill Developer has no authentication of its own: a request without
// an Authorization header gets its local-development claims, which may read
// everything, so this client sends none. It only ever reads.
package rillruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/fairtier/workspace-api/telemetry"
	"github.com/fairtier/workspace-api/workspace"
)

// instance is the one instance `rill start` serves.
const instance = "default"

// parserKind is the project parser's resource kind.
const parserKind = "rill.runtime.v1.ProjectParser"

// maxBody bounds a response read; a project listing with full specs is tens of
// kilobytes, a large one a few megabytes.
const maxBody = 32 << 20

var defaultClient = telemetry.InstrumentHTTPClient(&http.Client{Timeout: 10 * time.Second})

// Client reads one Rill instance.
type Client struct {
	// BaseURL is the instance's address, e.g. http://rill:9009.
	BaseURL string
	// HTTPClient overrides the default (tests).
	HTTPClient *http.Client
}

var _ workspace.RillRuntime = (*Client)(nil)

// New returns a client for the Rill instance at baseURL; it satisfies the
// workspace.DashboardService.NewRuntime factory shape.
func New(baseURL string) workspace.RillRuntime {
	return &Client{BaseURL: strings.TrimRight(baseURL, "/")}
}

func (c *Client) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return defaultClient
}

// rillPath maps a repo-relative path to Rill's form, which is rooted.
func rillPath(p string) string { return "/" + strings.TrimPrefix(p, "/") }

// repoPath maps Rill's rooted path back to the repo-relative form.
func repoPath(p string) string { return strings.TrimPrefix(p, "/") }

// apiError is the gateway's error body.
type apiError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// statusError is a non-2xx answer.
type statusError struct {
	status int
	body   apiError
}

func (e *statusError) Error() string {
	return fmt.Sprintf("rill answered %d: %s", e.status, e.body.Message)
}

func (c *Client) get(ctx context.Context, path string, query url.Values, out any) error {
	u := c.BaseURL + "/v1/instances/" + instance + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("rill %s: %w", path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return fmt.Errorf("rill %s: read: %w", path, err)
	}
	if resp.StatusCode/100 != 2 {
		se := &statusError{status: resp.StatusCode}
		_ = json.Unmarshal(body, &se.body)
		return se
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("rill %s: decode: %w", path, err)
	}
	return nil
}

type fileResponse struct {
	Blob      string     `json:"blob"`
	UpdatedOn *time.Time `json:"updatedOn"`
}

// GetFile returns a file as on Rill's disk. Rill v0.92.2 answers a missing
// file with 500 and gRPC code 2 ("open <path>: no such file or directory");
// a NotFound code is accepted too.
func (c *Client) GetFile(ctx context.Context, path string) (workspace.RillFile, error) {
	var fr fileResponse
	err := c.get(ctx, "/files/entry", url.Values{"path": {rillPath(path)}}, &fr)
	var se *statusError
	if errors.As(err, &se) && (se.status == http.StatusNotFound || se.body.Code == 5 ||
		strings.Contains(se.body.Message, "no such file or directory")) {
		return workspace.RillFile{}, workspace.ErrRillFileMissing
	}
	if err != nil {
		return workspace.RillFile{}, err
	}
	f := workspace.RillFile{Blob: fr.Blob}
	if fr.UpdatedOn != nil {
		f.UpdatedOn = *fr.UpdatedOn
	}
	return f, nil
}

type resourceName struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

func (n resourceName) domain() workspace.RillResourceName {
	return workspace.RillResourceName{Kind: n.Kind, Name: n.Name}
}

// int64String decodes protojson's int64, which is a JSON string ("3"); a bare
// number is accepted too.
type int64String int64

func (v *int64String) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || s == "null" {
		*v = 0
		return nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return err
	}
	*v = int64String(n)
	return nil
}

type resourceMeta struct {
	Name              resourceName   `json:"name"`
	Refs              []resourceName `json:"refs"`
	FilePaths         []string       `json:"filePaths"`
	Version           int64String    `json:"version"`
	StateUpdatedOn    *time.Time     `json:"stateUpdatedOn"`
	ReconcileStatus   string         `json:"reconcileStatus"`
	ReconcileError    string         `json:"reconcileError"`
	ReconcileWarnings []string       `json:"reconcileWarnings"`
}

type parseError struct {
	Message       string `json:"message"`
	FilePath      string `json:"filePath"`
	StartLocation *struct {
		Line int `json:"line"`
	} `json:"startLocation"`
	Warning bool `json:"warning"`
}

type resource struct {
	Meta          resourceMeta `json:"meta"`
	ProjectParser *struct {
		State struct {
			ParseErrors []parseError `json:"parseErrors"`
		} `json:"state"`
	} `json:"projectParser"`
}

type listResponse struct {
	Resources    []resource `json:"resources"`
	Initializing bool       `json:"initializing"`
}

// ProjectState lists every resource. Only the metadata of each is kept; the
// specs Rill sends along are not needed here.
func (c *Client) ProjectState(ctx context.Context) (workspace.RillProjectState, error) {
	var lr listResponse
	if err := c.get(ctx, "/resources", nil, &lr); err != nil {
		return workspace.RillProjectState{}, err
	}
	st := workspace.RillProjectState{Initializing: lr.Initializing}
	for _, r := range lr.Resources {
		if r.Meta.Name.Kind == parserKind {
			r.addParserState(&st)
			continue
		}
		st.Resources = append(st.Resources, r.Meta.domain())
	}
	return st, nil
}

// addParserState copies the project parser's reparse time and parse errors.
func (r resource) addParserState(st *workspace.RillProjectState) {
	if r.Meta.StateUpdatedOn != nil {
		st.ParserUpdatedOn = *r.Meta.StateUpdatedOn
	}
	if r.ProjectParser == nil {
		return
	}
	for _, pe := range r.ProjectParser.State.ParseErrors {
		e := workspace.RillParseError{Path: repoPath(pe.FilePath), Message: pe.Message, Warning: pe.Warning}
		if pe.StartLocation != nil {
			e.Line = pe.StartLocation.Line
		}
		st.ParseErrors = append(st.ParseErrors, e)
	}
}

func (m resourceMeta) domain() workspace.RillResource {
	r := workspace.RillResource{
		Name:              m.Name.domain(),
		Version:           int64(m.Version),
		ReconcileError:    m.ReconcileError,
		ReconcileWarnings: m.ReconcileWarnings,
		Status:            reconcileStatus(m.ReconcileStatus),
	}
	for _, ref := range m.Refs {
		r.Refs = append(r.Refs, ref.domain())
	}
	for _, p := range m.FilePaths {
		r.Paths = append(r.Paths, repoPath(p))
	}
	return r
}

func reconcileStatus(s string) workspace.RillReconcileStatus {
	switch s {
	case "RECONCILE_STATUS_IDLE":
		return workspace.RillReconcileIdle
	case "RECONCILE_STATUS_PENDING":
		return workspace.RillReconcilePending
	case "RECONCILE_STATUS_RUNNING":
		return workspace.RillReconcileRunning
	default:
		return workspace.RillReconcileUnknown
	}
}

// ResourcesAt lists the resources that come from one file.
func (c *Client) ResourcesAt(ctx context.Context, path string) ([]workspace.RillResourceName, error) {
	var lr listResponse
	if err := c.get(ctx, "/resources", url.Values{"path": {rillPath(path)}}, &lr); err != nil {
		return nil, err
	}
	names := make([]workspace.RillResourceName, 0, len(lr.Resources))
	for _, r := range lr.Resources {
		names = append(names, r.Meta.Name.domain())
	}
	return names, nil
}

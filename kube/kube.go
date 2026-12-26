// Package kube reads the few cluster objects the machine status needs from
// the Kubernetes API the workspace API runs under: two CronJobs by name and
// the Argo CD Applications. It is a plain HTTPS client with the pod's
// mounted service account token and CA, not client-go: the workspace API
// runs in 128 MiB, and three GETs do not need a client library and its
// caches.
//
// What it may read is the chart's to grant (workspace-gitops
// charts/workspace-api/templates/rbac.yaml): get on the two CronJobs by
// name, get and list on Applications. Nothing here writes, and the grants
// allow no write.
package kube

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// The service account files every pod gets unless automounting is off.
const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

// ArgoCDNamespace is where Argo CD keeps its Applications on a machine.
const ArgoCDNamespace = "argocd"

// Response limits. A CronJob is a few KiB; an Application with its resource
// tree and history can be some hundred KiB, so Applications are listed in
// pages.
const (
	maxObjectBytes   = 1 << 20
	maxPageBytes     = 8 << 20
	applicationsPage = 10
	maxPages         = 20
)

// Client is the cluster reader. Build it with InCluster.
type Client struct {
	// BaseURL is the API server, e.g. https://10.43.0.1:443.
	BaseURL string
	// Namespace holds the CronJobs: the workspace API's own.
	Namespace string
	// ArgoNamespace holds the Applications.
	ArgoNamespace string
	// TokenFile and CAFile are read on use, so a rotated token is picked up
	// and a token mounted later is too.
	TokenFile string
	CAFile    string
	// HTTP, when set, is used as is (tests); otherwise a client trusting
	// CAFile is built on first use.
	HTTP *http.Client

	mu     sync.Mutex
	client *http.Client
}

// InCluster returns a Client for the cluster the process runs in, or false
// outside Kubernetes (no KUBERNETES_SERVICE_HOST). A pod without a mounted
// token still gets a Client: its reads are then "not permitted".
func InCluster(getenv func(string) string) (*Client, bool) {
	host, port := getenv("KUBERNETES_SERVICE_HOST"), getenv("KUBERNETES_SERVICE_PORT")
	if host == "" {
		return nil, false
	}
	if port == "" {
		port = "443"
	}
	ns, _ := os.ReadFile(serviceAccountDir + "/namespace")
	return &Client{
		BaseURL:       "https://" + net.JoinHostPort(host, port),
		Namespace:     strings.TrimSpace(string(ns)),
		ArgoNamespace: ArgoCDNamespace,
		TokenFile:     serviceAccountDir + "/token",
		CAFile:        serviceAccountDir + "/ca.crt",
	}, true
}

// cronJob is the part of a batch/v1 CronJob read here.
type cronJob struct {
	Spec struct {
		Schedule string `json:"schedule"`
		Suspend  *bool  `json:"suspend"`
	} `json:"spec"`
	Status struct {
		Active             []json.RawMessage `json:"active"`
		LastScheduleTime   *time.Time        `json:"lastScheduleTime"`
		LastSuccessfulTime *time.Time        `json:"lastSuccessfulTime"`
	} `json:"status"`
}

// GetCronJob reads a CronJob of the client's namespace.
func (c *Client) GetCronJob(ctx context.Context, name string) (workspace.CronJobState, error) {
	if c.Namespace == "" {
		// No namespace file: no service account mounted.
		return workspace.CronJobState{}, workspace.ErrMachineNotPermitted
	}
	var cj cronJob
	path := "/apis/batch/v1/namespaces/" + url.PathEscape(c.Namespace) + "/cronjobs/" + url.PathEscape(name)
	if err := c.get(ctx, path, maxObjectBytes, &cj); err != nil {
		return workspace.CronJobState{}, err
	}
	st := workspace.CronJobState{
		Schedule:   cj.Spec.Schedule,
		Suspended:  cj.Spec.Suspend != nil && *cj.Spec.Suspend,
		ActiveRuns: len(cj.Status.Active),
	}
	if t := cj.Status.LastScheduleTime; t != nil {
		st.LastScheduleTime = t.UTC()
	}
	if t := cj.Status.LastSuccessfulTime; t != nil {
		st.LastSuccessfulTime = t.UTC()
	}
	return st, nil
}

// applicationList is the part of an argoproj.io/v1alpha1 ApplicationList
// read here.
type applicationList struct {
	Metadata struct {
		Continue string `json:"continue"`
	} `json:"metadata"`
	Items []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Spec struct {
			Source *struct {
				TargetRevision string `json:"targetRevision"`
			} `json:"source"`
		} `json:"spec"`
		Status struct {
			Sync struct {
				Status   string `json:"status"`
				Revision string `json:"revision"`
				// A multi-source Application (spec.sources) reports one
				// revision per source here and leaves revision empty.
				Revisions []string `json:"revisions"`
			} `json:"sync"`
			Health struct {
				Status string `json:"status"`
			} `json:"health"`
			Conditions []struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"conditions"`
		} `json:"status"`
	} `json:"items"`
}

// ListApplications reads every Application in the Argo CD namespace, a
// page at a time. More than maxPages pages is an error rather than a part
// of the list.
func (c *Client) ListApplications(ctx context.Context) ([]workspace.ArgoApplication, error) {
	base := "/apis/argoproj.io/v1alpha1/namespaces/" + url.PathEscape(c.ArgoNamespace) + "/applications"
	var out []workspace.ArgoApplication
	cont := ""
	for range maxPages {
		q := url.Values{"limit": {fmt.Sprint(applicationsPage)}}
		if cont != "" {
			q.Set("continue", cont)
		}
		var page applicationList
		if err := c.get(ctx, base+"?"+q.Encode(), maxPageBytes, &page); err != nil {
			return nil, err
		}
		out = appendApplications(out, page)
		if cont = page.Metadata.Continue; cont == "" {
			return out, nil
		}
	}
	return nil, fmt.Errorf("more than %d applications", applicationsPage*maxPages)
}

func appendApplications(out []workspace.ArgoApplication, page applicationList) []workspace.ArgoApplication {
	for _, it := range page.Items {
		a := workspace.ArgoApplication{
			Name:         it.Metadata.Name,
			SyncStatus:   it.Status.Sync.Status,
			HealthStatus: it.Status.Health.Status,
			Revision:     it.Status.Sync.Revision,
		}
		if a.Revision == "" {
			a.Revision = strings.Join(it.Status.Sync.Revisions, ",")
		}
		if it.Spec.Source != nil {
			a.TargetRevision = it.Spec.Source.TargetRevision
		}
		for _, cond := range it.Status.Conditions {
			a.Conditions = append(a.Conditions, cond.Type+": "+cond.Message)
		}
		out = append(out, a)
	}
	return out
}

// get GETs path and decodes the JSON answer into v. No token, a refusal
// (401, 403) is workspace.ErrMachineNotPermitted; 404 is
// workspace.ErrMachineNotFound.
func (c *Client) get(ctx context.Context, path string, limit int64, v any) error {
	token, err := c.token()
	if err != nil {
		return err
	}
	client, err := c.httpClient()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("kubernetes api: %w", err)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return workspace.ErrMachineNotPermitted
	case resp.StatusCode == http.StatusNotFound:
		return workspace.ErrMachineNotFound
	case resp.StatusCode != http.StatusOK:
		return fmt.Errorf("kubernetes api: HTTP %d", resp.StatusCode)
	}
	return decodeLimited(resp.Body, limit, v)
}

// token reads the service account token; none mounted (or an empty file)
// is workspace.ErrMachineNotPermitted.
func (c *Client) token() (string, error) {
	b, err := os.ReadFile(c.TokenFile)
	if errors.Is(err, fs.ErrNotExist) {
		return "", workspace.ErrMachineNotPermitted
	}
	if err != nil {
		return "", fmt.Errorf("read service account token: %w", err)
	}
	t := strings.TrimSpace(string(b))
	if t == "" {
		return "", workspace.ErrMachineNotPermitted
	}
	return t, nil
}

// decodeLimited decodes the answer as it streams, into the few fields the
// target declares, so what is ignored (an Application's resource tree and
// history) is never held whole. An answer longer than limit is an error.
func decodeLimited(r io.Reader, limit int64, v any) error {
	lr := &io.LimitedReader{R: r, N: limit + 1}
	if err := json.NewDecoder(lr).Decode(v); err != nil {
		if lr.N <= 0 {
			return fmt.Errorf("kubernetes api: answer larger than %d bytes", limit)
		}
		return fmt.Errorf("kubernetes api: decode: %w", err)
	}
	return nil
}

// httpClient is c.HTTP, or a client trusting the cluster's CA, built once
// it can be. A missing CA file is the same as a missing token. Unlike the
// token, the CA is kept for the life of the process: a rotated cluster CA
// takes a restart of the pod (which a CA rotation restarts anyway).
func (c *Client) httpClient() (*http.Client, error) {
	if c.HTTP != nil {
		return c.HTTP, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.client != nil {
		return c.client, nil
	}
	pem, err := os.ReadFile(c.CAFile)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, workspace.ErrMachineNotPermitted
	}
	if err != nil {
		return nil, fmt.Errorf("read cluster CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("cluster CA: no certificate")
	}
	c.client = &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig:     &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
			MaxIdleConns:        2,
			IdleConnTimeout:     30 * time.Second,
			TLSHandshakeTimeout: 5 * time.Second,
		},
	}
	return c.client, nil
}

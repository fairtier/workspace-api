package casdoor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/casdoor/casdoor-go-sdk/casdoorsdk"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

func TestMemberDirectory(t *testing.T) {
	users := []*casdoorsdk.User{
		{Owner: "customer-acme", Name: "alice", Id: "a1", DisplayName: "Alice"},
		{Owner: "customer-acme", Name: "admin", Id: "ad", IsAdmin: true},
		{Owner: "customer-acme", Name: "gone", Id: "g1", IsForbidden: true},
		{Owner: "customer-acme", Name: "deleted", Id: "d1", IsDeleted: true},
		{Owner: "built-in", Name: "admin", Id: "b1", IsAdmin: true},
		{Owner: "customer-acme", Name: "legacy"},
	}
	d := &MemberDirectory{Org: "customer-acme", list: func(context.Context) ([]*casdoorsdk.User, error) { return users, nil }}
	ctx := context.Background()
	for _, sub := range []core.UserID{"a1", "customer-acme/alice", "ad", "customer-acme/legacy"} {
		if _, err := d.GetMember(ctx, sub); err != nil {
			t.Errorf("%s: %v, want a member", sub, err)
		}
	}
	for _, sub := range []core.UserID{"", "g1", "customer-acme/gone", "d1", "b1", "built-in/admin", "nobody"} {
		if _, err := d.GetMember(ctx, sub); !errors.Is(err, workspace.ErrNotMember) {
			t.Errorf("%q: err = %v, want ErrNotMember", sub, err)
		}
	}
	if m, _ := d.GetMember(ctx, "ad"); !m.Admin {
		t.Error("the organization's admin is not an administrator")
	}
	if m, _ := d.GetMember(ctx, "a1"); m.Admin || m.Label() != "Alice" || m.Subject != "a1" {
		t.Errorf("alice = %+v", m)
	}
}

func TestMemberDirectory_CachesForTTLAndNeverServesStaleAfterAnError(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	var fail atomic.Bool
	users := []*casdoorsdk.User{{Owner: "o", Name: "alice", Id: "a1"}}
	d := &MemberDirectory{
		Org: "o",
		now: func() time.Time { return now },
		list: func(context.Context) ([]*casdoorsdk.User, error) {
			calls.Add(1)
			if fail.Load() {
				return nil, errors.New("down")
			}
			return users, nil
		},
	}
	ctx := context.Background()
	for range 3 {
		if _, err := d.GetMember(ctx, "a1"); err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("%d list calls within the TTL, want 1", calls.Load())
	}

	// Past the TTL the list is read again: a removal shows within it.
	users = []*casdoorsdk.User{{Owner: "o", Name: "bob", Id: "b1"}}
	now = now.Add(DefaultMemberCacheTTL)
	if _, err := d.GetMember(ctx, "a1"); !errors.Is(err, workspace.ErrNotMember) {
		t.Fatalf("after the TTL: err = %v, want ErrNotMember", err)
	}

	// A failed read is an error, not the previous answer and not a removal.
	now = now.Add(DefaultMemberCacheTTL)
	fail.Store(true)
	if _, err := d.GetMember(ctx, "b1"); err == nil || errors.Is(err, workspace.ErrNotMember) {
		t.Fatalf("outage: err = %v, want an error that is not ErrNotMember", err)
	}
}

func TestMemberDirectory_EmptyOrganizationIsAnError(t *testing.T) {
	d := &MemberDirectory{Org: "o", list: func(context.Context) ([]*casdoorsdk.User, error) { return nil, nil }}
	if _, err := d.GetMember(context.Background(), "a1"); err == nil || errors.Is(err, workspace.ErrNotMember) {
		t.Fatalf("err = %v, want an error that is not ErrNotMember", err)
	}
}

func TestMemberDirectory_UnconfiguredIsAnError(t *testing.T) {
	d := &MemberDirectory{Org: "o"}
	if _, err := d.GetMember(context.Background(), "a1"); err == nil || errors.Is(err, workspace.ErrNotMember) {
		t.Fatalf("err = %v, want an error that is not ErrNotMember", err)
	}
}

func TestMemberDirectory_AsksCasdoor(t *testing.T) {
	var gotQuery url.Values
	var gotUser, gotPass string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/get-users" {
			http.NotFound(w, r)
			return
		}
		gotQuery = r.URL.Query()
		gotUser, gotPass, _ = r.BasicAuth()
		_, _ = w.Write([]byte(`{"status":"ok","msg":"","data":[{"owner":"customer-acme","name":"alice","id":"a1","isAdmin":true,"isForbidden":false}]}`))
	}))
	t.Cleanup(srv.Close)
	d := &MemberDirectory{Endpoint: srv.URL + "/", ClientID: "id", ClientSecret: "secret", Org: "customer-acme", Client: srv.Client()}
	m, err := d.GetMember(context.Background(), "a1")
	if err != nil {
		t.Fatal(err)
	}
	if !m.Admin || m.Name != "alice" {
		t.Errorf("member = %+v", m)
	}
	if gotQuery.Get("owner") != "customer-acme" || gotUser != "id" || gotPass != "secret" {
		t.Errorf("request: owner %q, basic auth %q/%q", gotQuery.Get("owner"), gotUser, gotPass)
	}
}

func TestParseUsers(t *testing.T) {
	if _, err := parseUsers([]byte(`{"status":"error","msg":"Unauthorized operation"}`)); err == nil {
		t.Error("an error envelope parsed as a member list")
	}
	users, err := parseUsers([]byte(` [{"owner":"o","name":"a","id":"1"}]`))
	if err != nil || len(users) != 1 || users[0].Id != "1" {
		t.Errorf("bare array: %v, %v", users, err)
	}
	if _, err := parseUsers([]byte(`<html>`)); err == nil {
		t.Error("garbage parsed")
	}
}

func TestMemberDirectory_AnswerWithoutTheOrganizationIsAnError(t *testing.T) {
	d := &MemberDirectory{Org: "customer-acme", list: func(context.Context) ([]*casdoorsdk.User, error) {
		return []*casdoorsdk.User{{Owner: "built-in", Name: "admin", Id: "b1"}}, nil
	}}
	if _, err := d.GetMember(context.Background(), "b1"); err == nil || errors.Is(err, workspace.ErrNotMember) {
		t.Fatalf("err = %v, want an error that is not ErrNotMember", err)
	}
	// All of the organization's people disabled is a real answer.
	d = &MemberDirectory{Org: "o", list: func(context.Context) ([]*casdoorsdk.User, error) {
		return []*casdoorsdk.User{{Owner: "o", Name: "a", Id: "a1", IsForbidden: true}}, nil
	}}
	if _, err := d.GetMember(context.Background(), "a1"); !errors.Is(err, workspace.ErrNotMember) {
		t.Fatalf("all disabled: err = %v, want ErrNotMember", err)
	}
}

func TestMemberDirectory_FailureIsRememberedBriefly(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	d := &MemberDirectory{Org: "o", now: func() time.Time { return now }, list: func(context.Context) ([]*casdoorsdk.User, error) {
		calls.Add(1)
		return nil, errors.New("down")
	}}
	for range 3 {
		_, _ = d.GetMember(context.Background(), "a1")
	}
	if calls.Load() != 1 {
		t.Fatalf("%d reads during one failure window, want 1", calls.Load())
	}
	now = now.Add(memberFailureTTL)
	_, _ = d.GetMember(context.Background(), "a1")
	if calls.Load() != 2 {
		t.Fatalf("no new read after the failure window: %d", calls.Load())
	}
}

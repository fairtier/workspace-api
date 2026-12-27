package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/core"
)

type fakeConnectionStore struct {
	conns map[string]*Connection
}

func (f *fakeConnectionStore) CreateConnection(_ context.Context, c *Connection) error {
	if f.conns == nil {
		f.conns = map[string]*Connection{}
	}
	f.conns[c.ID] = c
	return nil
}

func (f *fakeConnectionStore) ReauthorizeConnection(_ context.Context, slug, id string, creds json.RawMessage, pre Precondition) (int64, error) {
	c, ok := f.conns[id]
	if !ok || c.CustomerSlug != slug {
		return 0, ErrConnectionNotFound
	}
	if err := pre.Check("connection", c.Version); err != nil {
		return 0, err
	}
	c.Credentials = creds
	c.Status = "active"
	c.Version++
	return c.Version, nil
}

func (f *fakeConnectionStore) GetConnection(_ context.Context, slug, id string) (*Connection, error) {
	c, ok := f.conns[id]
	if !ok || c.CustomerSlug != slug {
		return nil, ErrConnectionNotFound
	}
	return c, nil
}

func (f *fakeConnectionStore) GetConnectionByName(_ context.Context, slug, name string) (*Connection, error) {
	for _, c := range f.conns {
		if c.CustomerSlug == slug && c.Name == name {
			return c, nil
		}
	}
	return nil, ErrConnectionNotFound
}

// UpdateConnectionDisplayName checks pre and moves the version as the
// store's trigger does.
func (f *fakeConnectionStore) UpdateConnectionDisplayName(_ context.Context, slug, id, display string, pre Precondition) (int64, error) {
	c, ok := f.conns[id]
	if !ok || c.CustomerSlug != slug {
		return 0, ErrConnectionNotFound
	}
	if err := pre.Check("connection", c.Version); err != nil {
		return 0, err
	}
	for _, o := range f.conns {
		if o.ID != id && o.CustomerSlug == slug && o.DisplayName == display {
			return 0, ErrConnectionAlreadyExists
		}
	}
	c.DisplayName = display
	c.Version++
	return c.Version, nil
}

func (f *fakeConnectionStore) ListConnections(_ context.Context, slug string) ([]Connection, error) {
	var out []Connection
	for _, c := range f.conns {
		if c.CustomerSlug == slug {
			out = append(out, *c)
		}
	}
	return out, nil
}

func (f *fakeConnectionStore) DeleteConnection(_ context.Context, slug, id string, pre Precondition) error {
	if c, ok := f.conns[id]; ok && c.CustomerSlug == slug {
		if err := pre.Check("connection", c.Version); err != nil {
			return err
		}
		delete(f.conns, id)
	}
	return nil
}

type fakeGrantStore struct{ grant *GoogleOAuthGrant }

func (f *fakeGrantStore) CreateGoogleOAuthGrant(context.Context, *GoogleOAuthGrant) error { return nil }

func (f *fakeGrantStore) ConsumeGoogleOAuthGrant(_ context.Context, grantID, slug string) (*GoogleOAuthGrant, error) {
	if f.grant == nil || f.grant.GrantID != grantID || f.grant.CustomerSlug != slug {
		return nil, ErrOAuthGrantNotFound
	}
	g := f.grant
	f.grant = nil // one-time use
	return g, nil
}

func (f *fakeGrantStore) DeleteExpiredGoogleOAuthGrants(context.Context) (int64, error) {
	return 0, nil
}

type fakeOAuthClients struct{ client *OAuthClient }

func (f *fakeOAuthClients) UpsertOAuthClient(context.Context, *OAuthClient, Precondition) (int64, error) {
	return 1, nil
}

func (f *fakeOAuthClients) GetOAuthClient(context.Context, string, string) (*OAuthClient, error) {
	if f.client == nil {
		return nil, ErrOAuthClientNotFound
	}
	return f.client, nil
}

func (f *fakeOAuthClients) DeleteOAuthClient(context.Context, string, string, Precondition) error {
	return nil
}

func googleConn(id, slug, refreshToken, email, clientID string) *Connection {
	creds, _ := json.Marshal(googleConnectionCredentials{
		RefreshToken: refreshToken, Email: email, ClientID: clientID,
	})
	return &Connection{
		ID: id, CustomerSlug: slug, Type: ConnectionTypeGoogle,
		Name: email, Status: "active", Credentials: creds,
	}
}

// An unrecorded scope set is "unknown", never "nothing granted": connections
// minted before scopes were tracked must keep working, or the save-time gate
// breaks pipelines over a measurement that was never taken.
func TestHasGoogleScopeUnknownPasses(t *testing.T) {
	legacy := &Connection{Type: ConnectionTypeGoogle, Credentials: json.RawMessage(`{"refresh_token":"rt"}`)}
	if !legacy.HasGoogleScope(core.GoogleDriveFileScope) {
		t.Fatal("a connection with no recorded scopes must not be refused")
	}
	if got := legacy.GoogleScopes(); len(got) != 0 {
		t.Fatalf("GoogleScopes on a legacy connection = %v", got)
	}
}

func TestCreateGoogleConnectionConsumesGrant(t *testing.T) {
	store := &fakeConnectionStore{}
	grants := &fakeGrantStore{grant: &GoogleOAuthGrant{
		GrantID: "g1", CustomerSlug: "acme",
		RefreshToken: "rt-1", Email: "alice@corp.com", ClientID: "client-1",
		Scopes: []string{"openid", "email", core.GoogleSheetsReadonlyScope},
	}}
	svc := &ConnectionService{Connections: store, GoogleOAuth: grants}

	c, err := svc.CreateGoogleConnection(context.Background(), "acme", "g1", ConnectionNames{})
	if err != nil {
		t.Fatalf("CreateGoogleConnection: %v", err)
	}
	if c.DisplayName != "alice@corp.com" {
		t.Fatalf("display name should default to the granting email, got %q", c.DisplayName)
	}
	if c.Name != "alice-corp-com" {
		t.Fatalf("name should derive from the display name, got %q", c.Name)
	}
	if c.GoogleEmail() != "alice@corp.com" {
		t.Fatalf("GoogleEmail: got %q", c.GoogleEmail())
	}
	gc, err := c.googleCredentials()
	if err != nil {
		t.Fatalf("googleCredentials: %v", err)
	}
	if gc.RefreshToken != "rt-1" || gc.ClientID != "client-1" {
		t.Fatalf("credentials not carried over: %+v", gc)
	}
	// What the consent granted travels with the token it describes, so the
	// picker can tell a Sheets-only account from a Drive-capable one.
	if !c.HasGoogleScope(core.GoogleSheetsReadonlyScope) || c.HasGoogleScope(core.GoogleDriveFileScope) {
		t.Fatalf("scopes not carried from the grant: %v", c.GoogleScopes())
	}

	// One-time use: the same grant cannot mint a second connection.
	if _, err := svc.CreateGoogleConnection(context.Background(), "acme", "g1", ConnectionNames{}); !errors.Is(err, ErrOAuthGrantNotFound) {
		t.Fatalf("expected ErrOAuthGrantNotFound on reuse, got %v", err)
	}
}

// Reconnecting an account that is already connected must re-authorize the
// EXISTING connection, keeping its id — every pipeline references it by id, so
// minting a second connection would leave all of them on the dead token, and
// refusing (the old behaviour) made the documented fix for a stale grant the
// one operation the API could not perform.
func TestCreateGoogleConnectionReauthorizesSameAccount(t *testing.T) {
	ctx := context.Background()
	store := &fakeConnectionStore{}
	_ = store.CreateConnection(ctx, googleConn("c1", "acme", "rt-old", "alice@corp.com", "old-client"))

	grants := &fakeGrantStore{grant: &GoogleOAuthGrant{
		GrantID: "g2", CustomerSlug: "acme",
		RefreshToken: "rt-new", Email: "alice@corp.com", ClientID: "new-client",
	}}
	svc := &ConnectionService{Connections: store, GoogleOAuth: grants}

	c, err := svc.CreateGoogleConnection(ctx, "acme", "g2", ConnectionNames{})
	if err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	if c.ID != "c1" {
		t.Fatalf("reconnect must keep the connection id, got %q", c.ID)
	}
	if len(store.conns) != 1 {
		t.Fatalf("reconnect must not fork a second connection, got %d", len(store.conns))
	}
	gc, err := store.conns["c1"].googleCredentials()
	if err != nil {
		t.Fatalf("googleCredentials: %v", err)
	}
	if gc.RefreshToken != "rt-new" || gc.ClientID != "new-client" {
		t.Fatalf("stored credentials not replaced: %+v", gc)
	}
}

// A DIFFERENT account signing in is a new connection, never a rebind of the
// existing one — pipelines referencing it would silently start reading another
// person's sheets.
func TestCreateGoogleConnectionDistinctAccountIsSeparate(t *testing.T) {
	ctx := context.Background()
	store := &fakeConnectionStore{}
	_ = store.CreateConnection(ctx, googleConn("c1", "acme", "rt-1", "alice@corp.com", "client-1"))

	grants := &fakeGrantStore{grant: &GoogleOAuthGrant{
		GrantID: "g2", CustomerSlug: "acme",
		RefreshToken: "rt-2", Email: "bob@corp.com", ClientID: "client-1",
	}}
	svc := &ConnectionService{Connections: store, GoogleOAuth: grants}

	c, err := svc.CreateGoogleConnection(ctx, "acme", "g2", ConnectionNames{})
	if err != nil {
		t.Fatalf("connect second account: %v", err)
	}
	if c.ID == "c1" {
		t.Fatal("a different Google account must not rebind an existing connection")
	}
	if len(store.conns) != 2 {
		t.Fatalf("expected two connections, got %d", len(store.conns))
	}
}

// The connection read happens BEFORE the grant is redeemed: a grant is
// one-time and unspendable twice, so a failure that could have been detected
// first must not cost the customer another trip through Google's consent
// screen.
func TestCreateGoogleConnectionKeepsGrantWhenStoreFails(t *testing.T) {
	grants := &fakeGrantStore{grant: &GoogleOAuthGrant{
		GrantID: "g1", CustomerSlug: "acme",
		RefreshToken: "rt-1", Email: "alice@corp.com", ClientID: "client-1",
	}}
	svc := &ConnectionService{Connections: &failingListStore{}, GoogleOAuth: grants}

	if _, err := svc.CreateGoogleConnection(context.Background(), "acme", "g1", ConnectionNames{}); err == nil {
		t.Fatal("expected the list failure to surface")
	}
	if grants.grant == nil {
		t.Fatal("the grant was consumed despite the save never being attempted")
	}
}

// failingListStore fails the pre-redemption read and nothing else.
type failingListStore struct{ fakeConnectionStore }

func (*failingListStore) ListConnections(context.Context, string) ([]Connection, error) {
	return nil, errors.New("postgres is down")
}

// TestResolverConnectionParity is the contract the dlt-worker depends on: a
// pipeline referencing a connection must serve/render EXACTLY the bytes an
// embedded credential does, so the worker never learns which storage form a
// pipeline uses and needs no new reader branch.
//
// Table-driven over every Google-backed source type. Parity is required
// WITHIN a type, not across types: google_sheets serves the oauth member the
// dlt source reads, duckdb/gdrive serves the flattened DuckDB secret the
// extension reads, and those are different shapes by design.
func TestResolverConnectionParity(t *testing.T) {
	for _, tc := range []struct {
		name        string
		sourceType  string
		embedded    func() json.RawMessage
		referencing func() json.RawMessage
		wantSecret  string
	}{
		{
			name:       "google_sheets",
			sourceType: "google_sheets",
			embedded: func() json.RawMessage {
				raw, _ := storedGoogleOAuthCreds("google_sheets", nil, "rt-1", "alice@corp.com", "client-1")
				return raw
			},
			referencing: func() json.RawMessage {
				raw, _ := json.Marshal(googleSheetsCreds{OAuth: &googleOAuthCredential{ConnectionID: "c1"}})
				return raw
			},
			wantSecret: `"client_secret":"sec-1"`,
		},
		{
			name:       "duckdb gdrive",
			sourceType: "duckdb",
			embedded: func() json.RawMessage {
				raw, _ := storedGoogleOAuthCreds("duckdb", nil, "rt-1", "alice@corp.com", "client-1")
				return raw
			},
			referencing: func() json.RawMessage {
				raw, _ := json.Marshal(duckdbCreds{OAuth: &googleOAuthCredential{ConnectionID: "c1"}})
				return raw
			},
			// The gdrive extension authenticates through a DuckDB secret, so
			// the served form is the flattened one, not the oauth member.
			wantSecret: `"CLIENT_SECRET":"sec-1"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := &fakeConnectionStore{}
			_ = store.CreateConnection(ctx, googleConn("c1", "acme", "rt-1", "alice@corp.com", "client-1"))
			clients := &fakeOAuthClients{client: &OAuthClient{ClientID: "client-1", ClientSecret: "sec-1"}}

			inject := func(raw json.RawMessage) json.RawMessage {
				r := newOAuthClientResolver(clients, store, "acme")
				p := &Pipeline{SourceType: tc.sourceType, SourceCredentials: raw}
				out, ok := r.inject(ctx, p)
				if !ok {
					t.Fatalf("inject returned false for %s", raw)
				}
				return out
			}

			got, want := inject(tc.referencing()), inject(tc.embedded())
			if string(got) != string(want) {
				t.Fatalf("connection-referencing render differs from embedded:\n got: %s\nwant: %s", got, want)
			}
			if !strings.Contains(string(got), tc.wantSecret) {
				t.Fatalf("client pair not injected: %s", got)
			}
			if strings.Contains(string(got), "connection_id") {
				t.Fatalf("connection_id must not leak into the worker-facing shape: %s", got)
			}
		})
	}
}

// TestResolverPreservesSiblingCredentials guards the merge in
// resolveConnectionCredential. A duckdb credential carries attach_params and
// its own secret keys beside the oauth member; rebuilding the envelope from
// the connection alone would serve the pipeline with the rest of its
// credentials silently stripped, and the run would fail somewhere unrelated.
func TestResolverPreservesSiblingCredentials(t *testing.T) {
	ctx := context.Background()
	store := &fakeConnectionStore{}
	_ = store.CreateConnection(ctx, googleConn("c1", "acme", "rt-1", "alice@corp.com", "client-1"))
	clients := &fakeOAuthClients{client: &OAuthClient{ClientID: "client-1", ClientSecret: "sec-1"}}

	referencing, _ := json.Marshal(duckdbCreds{
		AttachParams: map[string]string{"host": "db.example.com"},
		Secret:       map[string]string{"EXTRA": "keep-me"},
		OAuth:        &googleOAuthCredential{ConnectionID: "c1"},
	})
	r := newOAuthClientResolver(clients, store, "acme")
	p := &Pipeline{SourceType: "duckdb", SourceCredentials: referencing}
	out, ok := r.inject(ctx, p)
	if !ok {
		t.Fatal("expected the resolved credential to be returned")
	}
	for _, want := range []string{
		`"host":"db.example.com"`,
		`"EXTRA":"keep-me"`,
		`"REFRESH_TOKEN":"rt-1"`,
		`"CLIENT_SECRET":"sec-1"`,
		`"PROVIDER":"config"`,
	} {
		if !strings.Contains(string(out), want) {
			t.Errorf("served credential lost %s: %s", want, out)
		}
	}
	if strings.Contains(string(out), `"oauth"`) {
		t.Errorf("the oauth member must not reach the worker: %s", out)
	}
}

// TestResolverConnectionWithoutClientPair: a resolved connection still renders
// its refresh token when the customer has no OAuth app connected — failing the
// run on a missing client_id (the honest signal), not a missing refresh_token.
func TestResolverConnectionWithoutClientPair(t *testing.T) {
	ctx := context.Background()
	store := &fakeConnectionStore{}
	_ = store.CreateConnection(ctx, googleConn("c1", "acme", "rt-1", "alice@corp.com", "client-1"))

	referencing, _ := json.Marshal(googleSheetsCreds{OAuth: &googleOAuthCredential{ConnectionID: "c1"}})
	r := newOAuthClientResolver(&fakeOAuthClients{}, store, "acme")
	p := &Pipeline{SourceType: "google_sheets", SourceCredentials: referencing}
	out, ok := r.inject(ctx, p)
	if !ok {
		t.Fatal("expected the resolved credential to be returned")
	}
	if !strings.Contains(string(out), `"refresh_token":"rt-1"`) {
		t.Fatalf("refresh token not resolved: %s", out)
	}
	if strings.Contains(string(out), "client_secret") {
		t.Fatalf("no client pair should be present: %s", out)
	}
}

// A rename or delete against a version the connection is no longer at is
// refused, a no-op rename included; with no version it goes through.
func TestConnectionService_Versions(t *testing.T) {
	ctx := context.Background()
	store := &fakeConnectionStore{conns: map[string]*Connection{
		"c1": {ID: "c1", CustomerSlug: "acme", Type: ConnectionTypeGoogle, Name: "finance", DisplayName: "Finance", Version: 5},
	}}
	svc := &ConnectionService{Connections: store}
	var conflict *ErrVersionConflict
	if _, err := svc.UpdateConnection(ctx, "acme", "c1", "Finance", "", IfVersion(4)); !errors.As(err, &conflict) || conflict.Current != 5 {
		t.Fatalf("stale no-op rename: err = %v", err)
	}
	c, err := svc.UpdateConnection(ctx, "acme", "c1", "Money", "", IfVersion(5))
	if err != nil || c.Version != 6 {
		t.Fatalf("rename: %+v, %v", c, err)
	}
	if err := svc.DeleteConnection(ctx, "acme", "c1", IfVersion(5)); !errors.As(err, &conflict) {
		t.Fatalf("stale delete: err = %v", err)
	}
	if _, err := svc.UpdateConnection(ctx, "acme", "c1", "Sales", "", Precondition{}); err != nil {
		t.Fatalf("rename without a version: %v", err)
	}
	if err := svc.DeleteConnection(ctx, "acme", "c1", Precondition{}); err != nil {
		t.Fatal(err)
	}
}

// UpdateConnection with a grant re-authorizes the connection in place, with
// the rename and the version in the same update; another connection's
// account is refused, and a refused update spends no grant.
func TestConnectionService_UpdateWithGrant(t *testing.T) {
	ctx := context.Background()
	store := &fakeConnectionStore{}
	c1 := googleConn("c1", "acme", "rt-old", "alice@corp.com", "client")
	c1.DisplayName, c1.Version = "Alice", 3
	_ = store.CreateConnection(ctx, c1)
	c2 := googleConn("c2", "acme", "rt-bob", "bob@corp.com", "client")
	c2.DisplayName, c2.Version = "Bob", 4
	_ = store.CreateConnection(ctx, c2)
	grant := func(id, email string) *GoogleOAuthGrant {
		return &GoogleOAuthGrant{GrantID: id, CustomerSlug: "acme", RefreshToken: "rt-" + id, Email: email, ClientID: "client"}
	}
	grants := &fakeGrantStore{}
	svc := &ConnectionService{Connections: store, GoogleOAuth: grants}

	var conflict *ErrVersionConflict
	grants.grant = grant("g1", "alice@corp.com")
	if _, err := svc.UpdateConnection(ctx, "acme", "c1", "", "", IfVersion(2), WithGoogleGrant("g1")); !errors.As(err, &conflict) {
		t.Fatalf("stale: err = %v", err)
	}
	if _, err := svc.UpdateConnection(ctx, "acme", "c1", "Bob", "", Precondition{}, WithGoogleGrant("g1")); !errors.Is(err, ErrConnectionAlreadyExists) {
		t.Fatalf("a taken display name: err = %v", err)
	}
	if grants.grant == nil {
		t.Fatal("a refused update spent the grant")
	}

	c, err := svc.UpdateConnection(ctx, "acme", "c1", "Alice (finance)", "", IfVersion(3), WithGoogleGrant("g1"))
	if err != nil {
		t.Fatal(err)
	}
	if c.ID != "c1" || c.DisplayName != "Alice (finance)" || c.Version <= 4 || c.Status != "active" {
		t.Fatalf("updated = %+v", c)
	}
	if gc, _ := store.conns["c1"].googleCredentials(); gc.RefreshToken != "rt-g1" {
		t.Fatalf("stored token = %q, want the grant's", gc.RefreshToken)
	}

	grants.grant = grant("g2", "bob@corp.com")
	if _, err := svc.UpdateConnection(ctx, "acme", "c1", "", "", Precondition{}, WithGoogleGrant("g2")); !errors.Is(err, ErrConnectionAlreadyExists) {
		t.Fatalf("another connection's account: err = %v", err)
	}
	grants.grant = grant("g3", "carol@corp.com")
	if _, err := svc.UpdateConnection(ctx, "acme", "c1", "", "", Precondition{}, WithGoogleGrant("g3")); err != nil {
		t.Fatalf("a different account no other connection holds: %v", err)
	}
	if store.conns["c1"].GoogleEmail() != "carol@corp.com" {
		t.Errorf("account = %q", store.conns["c1"].GoogleEmail())
	}
}

// A display name with whitespace at either end, or only whitespace, is
// refused on display_name before a grant is spent or anything is written;
// a stored one from before the rule still reads, and an update that sends no
// name leaves it.
func TestConnectionService_DisplayNameWhitespace(t *testing.T) {
	ctx := context.Background()
	store := &fakeConnectionStore{conns: map[string]*Connection{
		"c1": {ID: "c1", CustomerSlug: "acme", Type: ConnectionTypeGoogle, Name: "finance", DisplayName: "Finance ", Version: 5},
	}}
	grants := &fakeGrantStore{grant: &GoogleOAuthGrant{
		GrantID: "g1", CustomerSlug: "acme", RefreshToken: "rt-1", Email: "alice@corp.com", ClientID: "client-1",
	}}
	svc := &ConnectionService{Connections: store, GoogleOAuth: grants}
	refused := func(what string, err error) {
		t.Helper()
		var invalid *ErrInvalidName
		if !errors.As(err, &invalid) || invalid.Field != "display_name" {
			t.Errorf("%s: err = %v, want a display_name refusal", what, err)
		}
	}
	for _, name := range []string{" Sales", "Sales ", "  "} {
		_, err := svc.CreateGoogleConnection(ctx, "acme", "g1", ConnectionNames{DisplayName: name})
		refused("create "+name, err)
		_, err = svc.UpdateConnection(ctx, "acme", "c1", name, "", Precondition{})
		refused("update "+name, err)
		_, err = svc.UpdateConnection(ctx, "acme", "c1", name, "", Precondition{}, WithGoogleGrant("g1"))
		refused("re-authorizing update "+name, err)
	}
	if grants.grant == nil {
		t.Fatal("a refused create or update spent the grant")
	}
	if c, err := svc.GetConnection(ctx, "acme", "c1", ""); err != nil || c.DisplayName != "Finance " || c.Version != 5 {
		t.Fatalf("after refusals: %+v, %v; want the stored connection unchanged", c, err)
	}
	if c, err := svc.UpdateConnection(ctx, "acme", "c1", "", "", Precondition{}); err != nil || c.DisplayName != "Finance " {
		t.Fatalf("update sending no name: %+v, %v", c, err)
	}
	if c, err := svc.UpdateConnection(ctx, "acme", "c1", "Finance", "", Precondition{}); err != nil || c.DisplayName != "Finance" {
		t.Fatalf("update fixing the name: %+v, %v", c, err)
	}
}

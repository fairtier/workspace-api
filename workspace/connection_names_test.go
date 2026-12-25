package workspace

import (
	"context"
	"errors"
	"testing"
)

// A connection's name (the API's slug) is fixed at create: given, it must be
// a label, refused before the grant is spent; empty, it derives from the
// display name, made free with -2.
func TestCreateGoogleConnection_Names(t *testing.T) {
	ctx := context.Background()
	grant := func(email string) *fakeGrantStore {
		return &fakeGrantStore{grant: &GoogleOAuthGrant{GrantID: "g", CustomerSlug: "acme", RefreshToken: "rt", Email: email}}
	}

	t.Run("an invalid slug is refused and the grant is kept", func(t *testing.T) {
		grants := grant("a@example.com")
		svc := &ConnectionService{Connections: &fakeConnectionStore{}, GoogleOAuth: grants}
		_, err := svc.CreateGoogleConnection(ctx, "acme", "g", ConnectionNames{Name: "Not A Label"})
		var inv *ErrInvalidName
		if !errors.As(err, &inv) || inv.Field != "slug" {
			t.Fatalf("err = %v, want ErrInvalidName on slug", err)
		}
		if grants.grant == nil {
			t.Error("the grant was spent on a refused name")
		}
	})

	t.Run("a taken slug is refused and the grant is kept", func(t *testing.T) {
		grants := grant("a@example.com")
		store := &fakeConnectionStore{conns: map[string]*Connection{
			"old": {ID: "old", CustomerSlug: "acme", Type: ConnectionTypeGoogle, Name: "finance", DisplayName: "Finance", Credentials: []byte(`{"email":"b@example.com"}`)},
		}}
		svc := &ConnectionService{Connections: store, GoogleOAuth: grants}
		if _, err := svc.CreateGoogleConnection(ctx, "acme", "g", ConnectionNames{Name: "finance"}); !errors.Is(err, ErrConnectionAlreadyExists) {
			t.Fatalf("err = %v, want ErrConnectionAlreadyExists", err)
		}
		if grants.grant == nil {
			t.Error("the grant was spent on a taken name")
		}
	})

	t.Run("given names are kept", func(t *testing.T) {
		svc := &ConnectionService{Connections: &fakeConnectionStore{}, GoogleOAuth: grant("a@example.com")}
		c, err := svc.CreateGoogleConnection(ctx, "acme", "g", ConnectionNames{Name: "finance", DisplayName: "Finance team"})
		if err != nil || c.Name != "finance" || c.DisplayName != "Finance team" {
			t.Fatalf("c = %+v, %v", c, err)
		}
	})

	t.Run("a derived slug is made free", func(t *testing.T) {
		store := &fakeConnectionStore{conns: map[string]*Connection{
			"old": {ID: "old", CustomerSlug: "acme", Type: ConnectionTypeGoogle, Name: "ucty", DisplayName: "other", Credentials: []byte(`{"email":"b@example.com"}`)},
		}}
		svc := &ConnectionService{Connections: store, GoogleOAuth: grant("a@example.com")}
		c, err := svc.CreateGoogleConnection(ctx, "acme", "g", ConnectionNames{DisplayName: "Účty"})
		if err != nil || c.Name != "ucty-2" || c.DisplayName != "Účty" {
			t.Fatalf("c = %+v, %v; want ucty-2", c, err)
		}
	})

	t.Run("a reconnect keeps the connection's names", func(t *testing.T) {
		store := &fakeConnectionStore{conns: map[string]*Connection{
			"c1": {ID: "c1", CustomerSlug: "acme", Type: ConnectionTypeGoogle, Name: "finance", DisplayName: "Finance", Credentials: []byte(`{"email":"a@example.com"}`)},
		}}
		svc := &ConnectionService{Connections: store, GoogleOAuth: grant("a@example.com")}
		c, err := svc.CreateGoogleConnection(ctx, "acme", "g", ConnectionNames{DisplayName: "Other"})
		if err != nil || c.ID != "c1" || c.Name != "finance" || c.DisplayName != "Finance" {
			t.Fatalf("c = %+v, %v; want the same connection, names kept", c, err)
		}
	})
}

func TestUpdateConnection(t *testing.T) {
	ctx := context.Background()
	store := &fakeConnectionStore{conns: map[string]*Connection{
		"c1": {ID: "c1", CustomerSlug: "acme", Type: ConnectionTypeGoogle, Name: "finance", DisplayName: "Finance"},
		"c2": {ID: "c2", CustomerSlug: "acme", Type: ConnectionTypeGoogle, Name: "sales", DisplayName: "Sales"},
	}}
	svc := &ConnectionService{Connections: store}

	var inv *ErrInvalidName
	if _, err := svc.UpdateConnection(ctx, "acme", "c1", "Money", "money", Precondition{}); !errors.As(err, &inv) {
		t.Fatalf("a slug change: err = %v, want ErrInvalidName", err)
	}
	if store.conns["c1"].DisplayName != "Finance" {
		t.Error("a refused update saved the display name")
	}
	if _, err := svc.UpdateConnection(ctx, "acme", "c1", "Sales", "", Precondition{}); !errors.Is(err, ErrConnectionAlreadyExists) {
		t.Errorf("a taken display name: err = %v", err)
	}
	c, err := svc.UpdateConnection(ctx, "acme", "c1", "Money", "finance", Precondition{})
	if err != nil || c.DisplayName != "Money" || c.Name != "finance" {
		t.Fatalf("c = %+v, %v", c, err)
	}
	if _, err := svc.UpdateConnection(ctx, "other", "c1", "x", "", Precondition{}); !errors.Is(err, ErrConnectionNotFound) {
		t.Errorf("another workspace's connection: err = %v", err)
	}

	got, err := svc.GetConnection(ctx, "acme", "", "sales")
	if err != nil || got.ID != "c2" {
		t.Fatalf("by slug = %+v, %v", got, err)
	}
	if _, err := svc.GetConnection(ctx, "acme", "", "nope"); !errors.Is(err, ErrConnectionNotFound) {
		t.Errorf("an unknown slug: err = %v", err)
	}
}

package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// An imported definition stays unverified through every save but one that
// enters credentials; the poll's read carries the flag.
func TestPipelineDestinationUnverified(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	ctx := context.Background()
	slug := fmt.Sprintf("destunverified-%d", time.Now().UnixNano())
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug) })

	created := &workspace.Pipeline{
		CustomerSlug: slug, Name: "created", SourceType: "filesystem", DatasetName: "ds1",
		SourceConfig: json.RawMessage(`{"bucket_url":"s3://a/"}`), Enabled: true, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := r.CreatePipeline(ctx, created); err != nil {
		t.Fatal(err)
	}
	imported := &workspace.Pipeline{
		ID: "6c1d2e3f-4a5b-4c6d-8e7f-9a0b1c2d3e4f", CustomerSlug: slug, Name: "imported", SourceType: "filesystem", DatasetName: "ds2",
		SourceConfig: json.RawMessage(`{"bucket_url":"s3://b/"}`), Enabled: true, CredentialsExternal: true, DestinationUnverified: true,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := r.ImportPipeline(ctx, imported); err != nil {
		t.Fatal(err)
	}

	flags := func() map[string]bool {
		t.Helper()
		ps, err := r.GetEnabledPipelines(ctx, slug)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]bool{}
		for _, p := range ps {
			out[p.Name] = p.DestinationUnverified
			// The poll serves the dlt_name: a created pipeline is given one.
			if p.Name == "created" && (p.DltName == "" || p.DltName != created.DltName) {
				t.Errorf("enabled pipeline %s read with dlt_name %q, want %q", p.Name, p.DltName, created.DltName)
			}
		}
		return out
	}
	if got := flags(); got["created"] || !got["imported"] {
		t.Fatalf("after create and import: %v", got)
	}

	// A save that keeps the credentials (a rename, an adopted repo edit).
	imported.Name = "imported"
	imported.UpdatedAt = time.Now()
	if err := r.UpdatePipeline(ctx, imported); err != nil {
		t.Fatal(err)
	}
	if got, _ := r.GetPipeline(ctx, imported.ID); !got.DestinationUnverified {
		t.Fatal("a save without entered credentials must keep the definition unverified")
	}

	imported.CredentialsEntered = true
	if err := r.UpdatePipeline(ctx, imported); err != nil {
		t.Fatal(err)
	}
	if got := flags(); got["imported"] {
		t.Fatalf("entered credentials must verify the definition: %v", got)
	}

	// A delete's compensation re-creates the row it read: both flags survive.
	again := &workspace.Pipeline{
		CustomerSlug: slug, Name: "recreated", SourceType: "filesystem", DatasetName: "ds3",
		SourceConfig: json.RawMessage(`{"bucket_url":"s3://c/"}`), Enabled: true,
		CredentialsExternal: true, DestinationUnverified: true, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := r.CreatePipeline(ctx, again); err != nil {
		t.Fatal(err)
	}
	got, err := r.GetPipeline(ctx, again.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !got.CredentialsExternal || !got.DestinationUnverified {
		t.Fatalf("re-created row lost its flags: external=%v unverified=%v", got.CredentialsExternal, got.DestinationUnverified)
	}
}

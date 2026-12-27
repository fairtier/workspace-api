package workspace_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

func TestCheckIdempotentModels(t *testing.T) {
	const guardTime = "\n{% if is_incremental() %}\nwhere updated_at > (select max(updated_at) from {{ this }})\n{% endif %}"
	cases := []struct {
		name    string
		files   []workspace.DraftFile
		wantErr string // empty: accepted
	}{
		{name: "no config is the project's table", files: sqlOnly("select * from {{ source('shop', 'orders') }}")},
		{name: "explicit table", files: sqlOnly("{{ config(materialized='table') }}\nselect 1 as id")},
		{
			name:  "delete+insert with a key and a guard",
			files: sqlOnly("{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key=['event_hour', 'event_type']) }}\nselect 1" + guardTime),
		},
		{
			name:  "merge, double quotes, trimmed tags",
			files: sqlOnly("{{- config(\n  materialized = \"incremental\",\n  incremental_strategy = \"merge\",\n  unique_key = \"id\"\n) -}}\nselect 1\n{%- if is_incremental() -%}\nwhere x >= (select max(x) from {{this}})\n{%- endif -%}"),
		},
		{
			name:  "append with a strict guard",
			files: sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1" + guardTime),
		},
		{
			name: "config in schema.yml",
			files: []workspace.DraftFile{
				{Path: "models/staging/stg_events.sql", Content: "select 1"},
				{Path: "models/staging/schema.yml", Content: "version: 2\nmodels:\n  - name: stg_events\n    config:\n      materialized: incremental\n      incremental_strategy: append\n"},
			},
			wantErr: "is_incremental()",
		},
		{
			name: "the model's config call wins over schema.yml",
			files: []workspace.DraftFile{
				{Path: "models/staging/stg_events.sql", Content: "{{ config(materialized='table') }}\nselect 1"},
				{Path: "models/staging/schema.yml", Content: "version: 2\nmodels:\n  - name: stg_events\n    config:\n      materialized: incremental\n"},
			},
		},
		{name: "view", files: sqlOnly("{{ config(materialized='view') }}\nselect 1"), wantErr: `materialized "view"`},
		{name: "ephemeral", files: sqlOnly("{{ config(materialized='ephemeral') }}\nselect 1"), wantErr: `materialized "ephemeral"`},
		{
			name:    "incremental without a strategy",
			files:   sqlOnly("{{ config(materialized='incremental', unique_key='id') }}\nselect 1" + guardTime),
			wantErr: "must set incremental_strategy",
		},
		{
			name:    "microbatch",
			files:   sqlOnly("{{ config(materialized='incremental', incremental_strategy='microbatch', event_time='t') }}\nselect 1" + guardTime),
			wantErr: `"microbatch"`,
		},
		{
			name:    "delete+insert without a key",
			files:   sqlOnly("{{ config(materialized='incremental', incremental_strategy='delete+insert') }}\nselect 1" + guardTime),
			wantErr: "needs a unique_key",
		},
		{
			name:    "merge with an empty key list",
			files:   sqlOnly("{{ config(materialized='incremental', incremental_strategy='merge', unique_key=[]) }}\nselect 1" + guardTime),
			wantErr: "needs a unique_key",
		},
		{
			name:    "append without a guard adds everything again",
			files:   sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect * from {{ source('web', 'events') }}"),
			wantErr: "is_incremental()",
		},
		{
			name:    "a guard that ignores the table",
			files:   sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if is_incremental() %}\nwhere day = current_date\n{% endif %}\nfrom {{ this }}"),
			wantErr: "compare against {{ this }}",
		},
		{
			name:    "a negated guard is no guard",
			files:   sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if not is_incremental() %}\nwhere x > (select max(x) from {{ this }})\n{% endif %}"),
			wantErr: "is_incremental()",
		},
		{
			name:    "append with >= adds the newest rows again",
			files:   sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if is_incremental() %}\nwhere t >= (select max(t) from {{ this }})\n{% endif %}"),
			wantErr: "not >=",
		},
		{
			name:    "append with >= on a coalesced max",
			files:   sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if is_incremental() %}\nwhere t >= coalesce((select max(t) from {{ this }}), '1900-01-01')\n{% endif %}"),
			wantErr: "not >=",
		},
		{
			name:    "append with >= inside the subquery's coalesce",
			files:   sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if is_incremental() %}\nwhere t >= (select coalesce(max(t), 0) from {{ this }})\n{% endif %}"),
			wantErr: "not >=",
		},
		{
			name:  "append with >= past the newest bucket is fine",
			files: sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if is_incremental() %}\nwhere t >= (select max(h) + interval 1 hour from {{ this }})\n{% endif %}"),
		},
		{
			name:  "delete+insert may re-read the newest bucket with >=",
			files: sqlOnly("{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='h') }}\nselect 1\n{% if is_incremental() %}\nwhere h >= (select max(h) from {{ this }})\n{% endif %}"),
		},
		{
			name:  "a commented-out config is not the config",
			files: sqlOnly("{# {{ config(materialized='view') }} #}\n{{ config(materialized='table') }}\nselect 1"),
		},
		{
			name:  "a commented-out guard is not the guard",
			files: sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{# {% if is_incremental() %} where 1 = 1 {% endif %} #}" + guardTime),
		},
		{
			name:  "is_incremental() in a compound condition",
			files: sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if execute and is_incremental() %}\nwhere t > (select max(t) from {{ this }})\n{% endif %}"),
		},
		{
			name:  "a condition over two lines",
			files: sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if execute\n   and is_incremental() %}\nwhere t > (select max(t) from {{ this }})\n{% endif %}"),
		},
		{
			name:  "is_incremental() in an elif",
			files: sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if var('backfill', false) %}\nwhere true\n{% elif is_incremental() %}\nwhere t > (select max(t) from {{ this }})\n{% endif %}"),
		},
		{
			name:  "is_incremental() in parentheses",
			files: sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if (is_incremental()) %}\nwhere t > (select max(t) from {{ this }})\n{% endif %}"),
		},
		{
			name:    "append with >= on a max with an alias and a filter",
			files:   sqlOnly("{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1\n{% if is_incremental() %}\nwhere t >= (select max(x.t) as m from {{ this }} x where x.t is not null)\n{% endif %}"),
			wantErr: "not >=",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := workspace.CheckIdempotentModels(tc.files)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("want accepted, got %v", err)
				}
				return
			}
			var inv *workspace.ErrInvalidSourceConfig
			if !errors.As(err, &inv) || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("want an invalid-config error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func sqlOnly(content string) []workspace.DraftFile {
	return []workspace.DraftFile{{Path: "models/marts/m.sql", Content: content}}
}

func TestAssistService_DraftTransformationRefusesUnsafeModel(t *testing.T) {
	svc := &workspace.AssistService{
		Workspaces: acmeReader(),
		Transformations: &mockTransformationDrafter{fn: func(context.Context, string) (*workspace.TransformationDraft, error) {
			return &workspace.TransformationDraft{Name: "Events", Files: []workspace.DraftFile{
				{Path: "models/staging/stg_events.sql", Content: "{{ config(materialized='incremental', incremental_strategy='append') }}\nselect 1"},
			}}, nil
		}},
	}
	_, err := svc.DraftTransformation(context.Background(), "u1", "events, incrementally")
	if err == nil || !strings.Contains(err.Error(), "not safe to run twice") {
		t.Fatalf("want the draft refused as not safe to run twice, got %v", err)
	}
}

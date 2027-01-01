package server

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	queryv1 "github.com/fairtier/workspace-api/proto/query/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// QuerySchemaSource implements workspace.SchemaSource over the same
// QueryServer the SQL editor uses: the tenant binding, the lazy-bind DESCRIBE
// quirk, and the error mapping are all inherited rather than re-derived. The
// callerID parameters exist for the domain interface's clarity; the identity
// actually used is the one the auth interceptor bound into ctx — the same
// value, arriving by the same path as every editor query.
type QuerySchemaSource struct {
	Query *QueryServer
}

// Tables lists every table in the caller's warehouse.
func (q *QuerySchemaSource) Tables(ctx context.Context, _ core.UserID) ([]workspace.TableRef, error) {
	resp, err := q.Query.ListTables(ctx, connect.NewRequest(&queryv1.ListTablesRequest{}))
	if err != nil {
		return nil, err
	}
	out := make([]workspace.TableRef, 0, len(resp.Msg.Tables))
	for _, t := range resp.Msg.Tables {
		out = append(out, workspace.TableRef{Namespace: t.Namespace, Name: t.Name})
	}
	return out, nil
}

// Describe describes refs in a fixed number of engine statements, however
// many there are: one catalog lookup for all of them (the fence DescribeTable
// uses: only a table or view the catalog lists is described, by its full name
// as the catalog spells it, so a ref's text never reaches DESCRIBE), then at
// most describeStatements statements of DESCRIBEs, in parallel, which force
// the lazy Iceberg bind. Only a statement that fails because a table does not
// bind costs more: its tables are then described one by one. The error is an
// answer only when no statement of DESCRIBEs succeeded.
func (q *QuerySchemaSource) Describe(ctx context.Context, _ core.UserID, refs []workspace.TableRef) (map[workspace.TableRef][]workspace.ColumnSchema, error) {
	names := make([]tableName, len(refs))
	for i, r := range refs {
		names[i] = tableName{namespace: r.Namespace, name: r.Name}
	}
	found, err := q.Query.catalogTables(ctx, names)
	if err != nil {
		return nil, err
	}
	var listed []catalogRef
	var listedRefs []workspace.TableRef
	for i, f := range found {
		if f != (catalogRef{}) {
			listed = append(listed, f)
			listedRefs = append(listedRefs, refs[i])
		}
	}
	described, err := q.Query.describeMany(ctx, listed)
	if err != nil {
		return nil, err
	}
	out := make(map[workspace.TableRef][]workspace.ColumnSchema, len(listed))
	for i, cols := range described {
		if len(cols) > 0 {
			out[listedRefs[i]] = columnSchemas(cols)
		}
	}
	return out, nil
}

func columnSchemas(cols []*queryv1.ColumnSchema) []workspace.ColumnSchema {
	out := make([]workspace.ColumnSchema, 0, len(cols))
	for _, c := range cols {
		out = append(out, workspace.ColumnSchema{Name: c.Name, Type: c.Type, Nullable: c.Nullable})
	}
	return out
}

// Explain plans the statement without executing it. The one guard of our own:
// EXPLAIN binds a single statement, so a draft carrying more than one is
// refused here rather than sent with a prefix that would only cover the
// first.
func (q *QuerySchemaSource) Explain(ctx context.Context, _ core.UserID, sql string) error {
	trimmed := strings.TrimSuffix(strings.TrimSpace(sql), ";")
	if strings.Contains(trimmed, ";") {
		return errors.New("the draft contains multiple statements; only a single query can be validated")
	}
	_, err := q.Query.execute(ctx, "EXPLAIN "+trimmed, 1)
	if err == nil {
		return nil
	}
	// Surface the engine's message (queryError already unwrapped it into a
	// Connect error) — this string lands in the draft's notes.
	var cerr *connect.Error
	if errors.As(err, &cerr) {
		return errors.New(cerr.Message())
	}
	return err
}

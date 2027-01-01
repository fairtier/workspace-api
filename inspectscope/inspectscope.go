// Package inspectscope names the procedures a workspace:inspect access token
// may call on the ConnectRPC API: what terraform plan, refresh and import
// (terraform-provider-fairtier and its zero-diff check) read, and no more,
// since its holder is typically a pull request's CI, code from anyone who may
// open one.
//
// The server enforces this list (server.InspectTokenMayCall). It is a package
// of its own, importing only the standard library, so that a client or a test double can follow
// the server's list from the released module instead of a copy.
package inspectscope

import "slices"

// procedures is the allowlist, by "/<service>/<method>". A list of its own,
// not derived from the manage list's classes: every read a workspace:manage
// token may make is a decision (server.TestAccessTokenInspectRPCs_EveryReadDecided
// fails on one that is neither here nor on the server's refused list). Every
// entry must be on the manage allowlist too, which spends its rate class.
var procedures = map[string]bool{
	// The resources managed as code, by name and by list.
	"/pipeline.v1.PipelineService/GetPipeline":                     true,
	"/pipeline.v1.PipelineService/ListPipelines":                   true,
	"/transformation.v1.TransformationService/GetTransformation":   true,
	"/transformation.v1.TransformationService/ListTransformations": true,
	"/workflow.v1.WorkflowService/GetWorkflow":                     true,
	"/workflow.v1.WorkflowService/ListWorkflows":                   true,
	"/connection.v1.ConnectionService/GetConnection":               true,
	"/connection.v1.ConnectionService/ListConnections":             true,
	"/warehouse.v1.WarehouseService/GetWarehouse":                  true,
	"/warehouse.v1.WarehouseService/ListWarehouses":                true,
	// The catalog's table names and a table's columns (the query budget):
	// a data source a configuration may read. Never rows; DescribeTable
	// describes only what the catalog lists. Not ExecuteQuery: its SQL is
	// read-write.
	"/query.v1.QueryService/ListTables":    true,
	"/query.v1.QueryService/DescribeTable": true,
}

// Allows reports whether a workspace:inspect token may call the procedure
// ("/<service>/<method>", as connect's Spec().Procedure gives it).
func Allows(procedure string) bool {
	return procedures[procedure]
}

// Procedures returns every procedure Allows admits, sorted. The slice is the
// caller's.
func Procedures() []string {
	out := make([]string, 0, len(procedures))
	for p := range procedures {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

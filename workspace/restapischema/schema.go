// Package restapischema embeds the JSON Schema of a rest_api pipeline's
// source_config.
//
// The schema is generated in dlt-worker (src/dlt_worker/rest_api_schema.py,
// from dlt's RESTAPIConfig types plus FairTier's restrictions) and vendored
// here unchanged at the commit DLT_WORKER_VERSION in the Makefile names.
// Never edit the .json file by hand: run `make rest-api-schema`, which also
// refreshes the shared test corpus in workspace/testdata/rest_api. CI
// re-fetches both at the pin and fails on any difference.
package restapischema

import _ "embed"

// JSON is the schema document (JSON Schema draft 2020-12).
//
//go:embed rest_api_source_config.schema.json
var JSON []byte

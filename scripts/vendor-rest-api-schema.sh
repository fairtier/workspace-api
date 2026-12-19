#!/usr/bin/env bash
# Vendor the rest_api source_config schema and its shared test corpus from
# dlt-worker at one commit or tag. Run through `make rest-api-schema`, which
# passes DLT_WORKER_REPO and DLT_WORKER_VERSION; CI runs the same target and
# fails on any difference from what is committed.
#
#   schema  src/dlt_worker/schemas/rest_api_source_config.schema.json
#           -> workspace/restapischema/rest_api_source_config.schema.json
#   corpus  tests/fixtures/rest_api/{valid,invalid}/*.json
#           -> workspace/testdata/rest_api/{valid,invalid}/
#
# Usage: scripts/vendor-rest-api-schema.sh <repo url> <commit sha or tag>
set -euo pipefail

repo="${1:?repo url}"
version="${2:?commit sha or tag}"
root="$(cd "$(dirname "$0")/.." && pwd)"

src="$(mktemp -d "${TMPDIR:-/tmp}/dlt-worker-src.XXXXXX")"
trap 'rm -rf "$src"' EXIT

git -C "$src" init --quiet
git -C "$src" remote add origin "$repo"
# Fetching one object by sha works on GitHub; a tag name resolves the same way.
git -C "$src" fetch --quiet --depth 1 origin "$version"
git -C "$src" checkout --quiet FETCH_HEAD -- \
  src/dlt_worker/schemas/rest_api_source_config.schema.json \
  tests/fixtures/rest_api

cp "$src/src/dlt_worker/schemas/rest_api_source_config.schema.json" \
  "$root/workspace/restapischema/rest_api_source_config.schema.json"

# Replace the corpus whole, so a case removed upstream is removed here too.
rm -rf "$root/workspace/testdata/rest_api"
mkdir -p "$root/workspace/testdata/rest_api"
cp -R "$src/tests/fixtures/rest_api/." "$root/workspace/testdata/rest_api/"

echo "vendored rest_api schema and corpus from $repo at $version"

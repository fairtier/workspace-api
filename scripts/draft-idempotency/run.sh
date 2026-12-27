#!/usr/bin/env bash
# Builds every recorded transformation draft with a dlt-worker image's dbt,
# against a local Iceberg catalog, and checks each is safe to run twice.
# See docs/transformation-drafts.md.
#
#   scripts/draft-idempotency/run.sh [drafts-dir] [slug ...]
#
# DLT_WORKER_IMAGE picks the worker; its default is the tag workspace-gitops
# charts/dlt/values.yaml pins, and that repo's CI fails while they differ
# (charts/dlt/tests/draft-check-image.sh reads the IMAGE= line below, so keep
# its shape). Move it here first, then the pin there. Needs Docker and network
# access (images, DuckDB extensions). Starts its own catalog and object store
# and removes them, volumes included.
set -euo pipefail

IMAGE=${DLT_WORKER_IMAGE:-ghcr.io/fairtier/dlt-worker:0.43.0}
HERE=$(cd "$(dirname "$0")" && pwd)
DRAFTS=$(cd "${1:-$HERE/../../llm/testdata/transformation_drafts}" && pwd)
shift || true

compose() { docker compose -f "$HERE/compose.yml" "$@"; }
trap 'compose down -v >/dev/null 2>&1 || true' EXIT
compose down -v >/dev/null 2>&1 || true
# The init services exit when done, which `up --wait` counts as a failure.
up() {
  compose up -d --quiet-pull >/dev/null 2>&1 &&
    compose wait minio-init lakekeeper-init >/dev/null &&
    compose up -d --wait token >/dev/null 2>&1
}
up || { echo "the local catalog did not start"; compose logs --tail 30; exit 1; }

echo "drafts: $DRAFTS, worker: $IMAGE"
docker run --rm --network draft-idempotency_default \
  -v "$HERE:/check:ro" -v "$DRAFTS:/drafts:ro" \
  --entrypoint python "$IMAGE" /check/check.py /drafts "$@"

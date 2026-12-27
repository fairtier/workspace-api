#!/usr/bin/env bash
# Local soak for the push webhooks (workspace/git_push.go): boots a
# throwaway Gitea in Docker matching the box image, with the rights the box
# gives workspace-api (an admin collaborator of the repository, not a site
# admin) and a second user who pushes, and runs gitea/soak_pushhook_test.go
# against it. Gitea delivers to the test's listener on this machine through
# host.docker.internal, which ALLOWED_HOST_LIST admits the way the box's
# admits workspace-api.
#
# Usage: scripts/gitea-push-webhook-soak.sh [extra go-test args]
set -euo pipefail

# Keep the image in lockstep with the Gitea image the box deploys.
IMAGE="docker.gitea.com/gitea:1.27.3-rootless@sha256:1c17ecaead42eb3b5391553d8708103a4beb0e86edf5b9ebc1eb269c318845f2"
NAME="fairtier-gitea-push-soak"
PORT="${GITEA_SOAK_PORT:-3943}"
HOOK_PORT="${GITEA_SOAK_HOOK_PORT:-3944}"
URL="http://127.0.0.1:${PORT}"

cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup

docker run -d --name "$NAME" -p "127.0.0.1:${PORT}:3000" \
  --add-host host.docker.internal:host-gateway \
  -e GITEA__security__INSTALL_LOCK=true \
  -e GITEA__security__ALLOWED_HOST_LIST=external,host.docker.internal \
  -e GITEA__server__ROOT_URL="${URL}/" \
  "$IMAGE" >/dev/null

echo "waiting for gitea at ${URL} ..."
for _ in $(seq 1 60); do
  if curl -fsS "${URL}/api/healthz" >/dev/null 2>&1; then break; fi
  sleep 1
done
curl -fsS "${URL}/api/healthz" >/dev/null

# Ephemeral credentials for this run only — never persisted anywhere.
PASSWORD="$(head -c 24 /dev/urandom | base64 | tr -d '/+=')"
user() { # name scopes [--admin]
  docker exec "$NAME" gitea admin user create "${@:3}" --username "$1" --password "$PASSWORD" \
    --email "$1@soak.invalid" --must-change-password=false >/dev/null
  docker exec "$NAME" gitea admin user generate-access-token --username "$1" --token-name soak --scopes "$2" --raw
}
SITE="$(user site-admin all --admin)"
OWNER="$(user fairtier-admin all)"
# The scope of the box's platform-editor token (workspace-gitops
# charts/workspace-api/templates/gitea-user-job.yaml).
API="$(user workspace-api write:repository)"
PUSHER="$(user alice write:repository,write:user)"
# A second writer, who repeats a push alice made and undid.
SECOND="$(user bob write:repository)"
api() { curl -fsS -o /dev/null -H "Authorization: token $1" -H 'Content-Type: application/json' -X "$2" -d "$4" "${URL}/api/v1$3"; }
# workspace-api's own user is restricted on the box.
api "$SITE" PATCH /admin/users/workspace-api '{"login_name":"workspace-api","source_id":0,"restricted":true}'
api "$OWNER" POST /user/repos '{"name":"transformations","auto_init":true,"default_branch":"main"}'
api "$OWNER" PUT /repos/fairtier-admin/transformations/collaborators/workspace-api '{"permission":"admin"}'
api "$OWNER" PUT /repos/fairtier-admin/transformations/collaborators/alice '{"permission":"write"}'
api "$OWNER" PUT /repos/fairtier-admin/transformations/collaborators/bob '{"permission":"write"}'
# An empty repository, for the first push to a branch that is not the
# default it was made with.
api "$OWNER" POST /user/repos '{"name":"pipelines","auto_init":false,"default_branch":"main"}'
api "$OWNER" PUT /repos/fairtier-admin/pipelines/collaborators/workspace-api '{"permission":"admin"}'
api "$OWNER" PUT /repos/fairtier-admin/pipelines/collaborators/alice '{"permission":"write"}'

cd "$(dirname "$0")/.."
# The owner stands for the customer's repository admin, who can change the
# hook's secret on its settings page (signed in with the run's password).
GITEA_PUSH_SOAK_URL="$URL" GITEA_PUSH_SOAK_TOKEN="$API" GITEA_PUSH_SOAK_PUSHER_TOKEN="$PUSHER" \
GITEA_PUSH_SOAK_SECOND_TOKEN="$SECOND" \
GITEA_PUSH_SOAK_ADMIN_PASSWORD="$PASSWORD" \
GITEA_PUSH_SOAK_HOOK_URL="http://host.docker.internal:${HOOK_PORT}/webhooks/gitea/push" \
GITEA_PUSH_SOAK_LISTEN="0.0.0.0:${HOOK_PORT}" \
  go test ./gitea/ -run TestGiteaPushWebhookSoak -count=1 -v "$@"

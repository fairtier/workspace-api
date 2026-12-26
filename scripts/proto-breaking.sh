#!/usr/bin/env bash
# The wire-compatibility gate: `buf breaking` for the buf workspace in BUF_DIR
# (relative to the repository root), against
#   - pull_request: the merge base of the checked-out commit and the PR's base
#     branch, so only what the PR itself changes is judged;
#   - push:         the commit the branch pointed at before the push.
#
# A deliberate break is accepted only through the PR label
# `proto-break-accepted`. On a pull_request the label comes from the event
# (adding or removing it re-runs the workflow); on a push to master it is read
# from the merged PR the pushed commit belongs to, so merging an accepted break
# does not turn master red. An accepted break still prints every finding and a
# warning, and says so in the job summary.
#
# The base is always a full commit SHA, and the script refuses one equal to
# HEAD. Don't pass buf `ref=FETCH_HEAD`: buf clones .git into a scratch copy
# before resolving the ref, FETCH_HEAD is a file the clone doesn't carry, and
# there it names the commit under test, so buf compares the change with itself
# and passes every break. That happened in a sibling repository's gate.
#
# Needs the full history (checkout fetch-depth: 0), buf, curl and jq. Env:
#   BUF_DIR               buf workspace dir, default "."
#   GITHUB_EVENT_NAME     pull_request | push (set by Actions)
#   PR_BASE_SHA           pull_request: github.event.pull_request.base.sha
#   PR_LABELS             pull_request: toJSON(github.event.pull_request.labels.*.name)
#   PUSH_BEFORE           push: github.event.before
#   GITHUB_TOKEN          push: to look up the merged PR's labels
set -euo pipefail

label=proto-break-accepted
dir=${BUF_DIR:-.}
summary=${GITHUB_STEP_SUMMARY:-/dev/null}

case "${GITHUB_EVENT_NAME:-}" in
pull_request)
  : "${PR_BASE_SHA:?PR_BASE_SHA is required on pull_request}"
  base=$(git merge-base HEAD "$PR_BASE_SHA") || {
    echo "::error::no merge base between HEAD and $PR_BASE_SHA; is the checkout shallow? (needs fetch-depth: 0)"
    exit 1
  }
  ;;
push)
  : "${PUSH_BEFORE:?PUSH_BEFORE is required on push}"
  if [[ $PUSH_BEFORE =~ ^0+$ ]]; then
    echo "::notice::the push created the branch; there is no previous commit to compare with"
    exit 0
  fi
  base=$PUSH_BEFORE
  ;;
*)
  echo "::error::unsupported event '${GITHUB_EVENT_NAME:-}' (pull_request or push)"
  exit 1
  ;;
esac

git cat-file -e "$base^{commit}" 2>/dev/null || {
  echo "::error::base commit $base is not in this clone (force-push, or a shallow checkout)"
  exit 1
}
base=$(git rev-parse "$base^{commit}")
head=$(git rev-parse HEAD)
if [ "$base" = "$head" ]; then
  echo "::error::the comparison base resolved to HEAD itself ($head); the check would prove nothing"
  exit 1
fi

against=".git#ref=$base"
[ "$dir" = "." ] || against="$against,subdir=$dir"
echo "buf breaking $dir: $head against $base"

set +e
out=$(buf breaking "$dir" --against "$against" 2>&1)
rc=$?
set -e

if [ "$rc" -eq 0 ]; then
  echo "No breaking changes."
  exit 0
fi
printf '%s\n' "$out"
if [ "$rc" -ne 100 ]; then
  # 100 is buf's "found breaking changes"; anything else is buf failing to run.
  echo "::error::buf breaking failed to run (exit $rc)"
  exit "$rc"
fi

accepted=false
case "$GITHUB_EVENT_NAME" in
pull_request)
  jq -e --arg l "$label" 'index($l) != null' <<<"${PR_LABELS:-[]}" >/dev/null && accepted=true
  where="this PR"
  ;;
push)
  : "${GITHUB_TOKEN:?GITHUB_TOKEN is required on push}"
  prs=$(curl -fsSL \
    -H "Authorization: Bearer $GITHUB_TOKEN" \
    -H "Accept: application/vnd.github+json" \
    "${GITHUB_API_URL:-https://api.github.com}/repos/$GITHUB_REPOSITORY/commits/$head/pulls")
  jq -e --arg l "$label" 'any(.[]; .merged_at != null and any(.labels[]; .name == $l))' \
    <<<"$prs" >/dev/null && accepted=true
  where="the merged PR of $head"
  ;;
esac

{
  echo "### Breaking proto changes against \`${base:0:12}\`"
  echo
  echo '```'
  printf '%s\n' "$out"
  echo '```'
} >>"$summary"

if [ "$accepted" = true ]; then
  echo "::warning title=Breaking proto change accepted::$where carries the '$label' label; the breaks above are accepted"
  echo "Accepted: $where carries the \`$label\` label." >>"$summary"
  exit 0
fi
echo "::error title=Breaking proto change::the change breaks the wire contract (above). If the break is deliberate, add the '$label' label to the PR"
echo "Not accepted: add the \`$label\` label to the PR if the break is deliberate." >>"$summary"
exit 1

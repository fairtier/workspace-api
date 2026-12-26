#!/usr/bin/env bash
# The wire-compatibility gate: `buf breaking` for the buf workspace in BUF_DIR
# (relative to the repository root), against
#   - pull_request: the first parent of the checked-out merge commit
#     (refs/pull/N/merge), i.e. the base-branch commit the PR is merged into,
#     so only what the PR itself changes is judged;
#   - push:         the commit the branch pointed at before the push.
#
# A deliberate break is accepted only through the PR label
# `proto-break-accepted`. On a pull_request the PR's labels are read live from
# the API, not from the event, so re-running an old run can't replay a label
# since removed (adding or removing it re-runs the workflow); on a push to
# master they are read from the merged PR the pushed commit belongs to, so
# merging an accepted break does not turn master red. An accepted break still
# prints every finding and a warning, and says so in the job summary.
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
#   PR_NUMBER             pull_request: github.event.pull_request.number
#   PUSH_BEFORE           push: github.event.before
#   GITHUB_TOKEN          to read the labels
set -euo pipefail

label=proto-break-accepted
dir=${BUF_DIR:-.}
summary=${GITHUB_STEP_SUMMARY:-/dev/null}

case "${GITHUB_EVENT_NAME:-}" in
pull_request)
  : "${PR_NUMBER:?PR_NUMBER is required on pull_request}"
  # actions/checkout checks out the merge commit. Its first parent is the
  # base-branch commit it was built on, so the base always matches the commit
  # under test; the event's base.sha can differ from it (a labeled event) and
  # would blame the PR for master's own changes.
  if [ "$(git rev-list --parents -n1 HEAD | wc -w)" -ne 3 ]; then
    echo "::error::HEAD is not a two-parent merge commit; check out refs/pull/N/merge (the actions/checkout default)"
    exit 1
  fi
  base=$(git rev-parse HEAD^1)
  # After a change of base branch GitHub rebuilds the merge ref asynchronously;
  # a merge commit still built on the old base must not pass for the new one.
  if [ -n "${GITHUB_BASE_REF:-}" ] &&
    ! git merge-base --is-ancestor "$base" "refs/remotes/origin/$GITHUB_BASE_REF"; then
    echo "::error::the merge commit is not built on origin/$GITHUB_BASE_REF (stale merge ref after a base change?); re-run the check"
    exit 1
  fi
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

: "${GITHUB_TOKEN:?GITHUB_TOKEN is required to read the labels}"
api() {
  curl -fsSL \
    -H "Authorization: Bearer $GITHUB_TOKEN" \
    -H "Accept: application/vnd.github+json" \
    "${GITHUB_API_URL:-https://api.github.com}/repos/$GITHUB_REPOSITORY/$1" || {
    echo "::error::could not read $1 from the GitHub API, so the '$label' label could not be checked" >&2
    exit 1
  }
}
accepted=false
case "$GITHUB_EVENT_NAME" in
pull_request)
  labels=$(api "issues/$PR_NUMBER/labels?per_page=100")
  jq -e --arg l "$label" 'any(.[]; .name == $l)' <<<"$labels" >/dev/null && accepted=true
  where="this PR"
  ;;
push)
  prs=$(api "commits/$head/pulls")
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

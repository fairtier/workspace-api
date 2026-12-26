# Dashboards: does a save load?

A workspace's dashboards are a [Rill](https://www.rilldata.com) project kept in
the workspace's `rill` git repository. A save from the Console's editor is a
commit to that repo's default branch. An agent's `write_repo_file` is a
proposal: a commit to a branch `proposal/<name>` that Rill never reads, until
a person merges its pull request ([docs/mcp.md](./mcp.md#code-an-agent-writes-is-a-proposal));
the merged file is then a commit like the Console's. Rill runs on a
separate clone of it, which the Rill project's snapshot sidecar fast-forwards
every few seconds; Rill's file watcher then reparses the project and
reconciles what changed. So a successful commit says nothing yet about
whether Rill accepted the file.

`dashboard.v1.DashboardService.GetChangeStatus` asks Rill. The Console shows
the answer under the editor after every save to `rill`; the MCP
`get_repo_file_status` asks for a merged file (path and blob sha), and
`write_repo_file` would wait up to 20 s for it after a commit to the default
branch, which an agent's write no longer is.

Everything it talks to runs next to the API: Rill, the snapshot sidecar and
Gitea. It adds no process and reaches no FairTier service.

## Asking Rill

`WORKSPACE_RILL_RUNTIME_URL` is the editing instance's runtime API
(`rill start`, Rill Developer), e.g. `http://rill:9009` in-cluster. Rill
Developer has no authentication: a request without an `Authorization` header
gets its local-development claims, which can read everything, so the client
(`rillruntime/`) sends none and only reads. Unset, every answer is
`UNAVAILABLE` and saves work as before.

The REST calls, as of Rill v0.92.2 (`rillruntime/testdata/v0.92.2/` holds real
answers, recorded with `rillruntime/testdata/record.py`; re-record them on a
Rill upgrade):

| Call | Used for |
|---|---|
| `GET /v1/instances/default/files/entry?path=/<path>` | The file as on Rill's disk (`blob`) and its mtime (`updatedOn`). A missing file is a 500 with gRPC code 2, "no such file or directory". |
| `GET /v1/instances/default/resources` | Every resource (also read just before a save, below): `meta.filePaths`, `refs`, `version`, `reconcileStatus`, `reconcileError`; the `ProjectParser` with `parseErrors` (file, line, warning) and `meta.stateUpdatedOn`, which moves on every reparse; and `initializing` while Rill loads the project after a start. |

Rill's paths are rooted (`/metrics/orders.yaml`); the API's are repo-relative.
The project parser stays `RECONCILE_STATUS_RUNNING` for as long as Rill
watches the project, so it is never waited on.

## Correlating a save

A request names a change set — the commit and each file with the blob sha it
got — and a target (only `TARGET_EDITOR` is served; `TARGET_VIEWER` is reserved
for the published instance). Each file goes through four checks on every poll:

1. **Synced.** Rill's on-disk content hashes to the committed blob sha. If not:
   when the repo's current blob differs (or the file is gone) the save is
   `SUPERSEDED`; otherwise it is `PENDING_SYNC`, and the snapshot sidecar's
   `GET /debug/sync-status` says whether it can pull at all — `dirty` (edits
   made in Rill's own editor, not committed), `ahead` (committed, not pushed) or
   `diverged` make it `BLOCKED`.
2. **Parsed.** The parser's `stateUpdatedOn` is at or after the file's mtime.
   For a file that defines no resource, before the save or now, a 2 s old
   mtime also counts: Rill's watcher flushes after 250 ms, so such a file the
   parser has not reread by then is one Rill does not parse (an
   `ignore_paths` entry, a skill's support file, `/.github/`) — without the
   rule it would wait forever. A file that does define resources is waited
   for however long the parser lags, since judging its old resources would
   report a stale verdict. Whether a file is parsed is not decided by its
   extension: Rill parses `skills/<name>/SKILL.md`, for one.
3. **Settled.** Every *affected* resource is idle, with the same `version`
   in two observations at least a second apart; until then `RECONCILING`.
4. **Verdict.** `REJECTED` on a parse error for the file (warnings do not
   count), a reconcile error on a resource the file defines (now or before
   the save), or a reconcile error on a dependent that the save caused — one
   it did not have, word for word, before the save. A dependent's error it
   already had is listed with `pre_existing` and does not reject: people and
   agents read REJECTED as "my file is wrong". Then `NOT_LOADED` when no
   resource lists the file and there is no parse error; else `LOADED`.
   Without a record from before the save (the API restarted, or Rill could
   not be asked at save time) dependents' errors cannot be told apart: they
   do not reject, and the detail says their cause is unknown.
   `rill.yaml` configures the whole project: a save of it counts every
   resource as affected (none as its own, so every error is judged against
   the record), and while it does not parse, Rill v0.92.2 skips every reparse
   and keeps the resources it had, so its parse error is reported as a
   problem of every file asked about (all `REJECTED`).

**Affected resources** are the ones the file defines now, the ones it defined
*before* the save, and every resource depending on those, transitively by
`refs` (a canvas refers to its components, a component to a metrics view: two
hops; inline canvas components live under the canvas's path). The "before" set
is recorded, together with every resource's reconcile error at that moment,
by one full `/resources` listing started as the commit starts
(`BoxRepoService.WriteObserver`), because a parse error deletes the file's
resources, and their dependents are exactly what the save broke. The lookup
runs beside the commit, so a slow or absent Rill never delays a save; the
commit only reaches Rill's disk when its clone pulls, seconds later, so the
lookup almost always sees the state before it. If the pull and Rill's reparse
both beat the lookup (the parser's `stateUpdatedOn` is at or after the file's
`updatedOn`), the record is not used to excuse errors: the check proceeds as
without one, and only the dependents of a renamed resource go unlisted. A
status check waits up to 1.5 s for a lookup still under way. The record is in
memory (bounded, an hour); after an API restart a status check works from the
current resources alone, and says so when a dependent has an error.

A run of saves to one file is judged against the state before the first: each
new record keeps only the errors the previous record of the path also had, so
an error a failed fix left in place stays REJECTED rather than turning into
"already there". (If two saves of one path are seconds apart and their lookups
finish out of order, the narrowing can miss; the cost is one error excused.)
A record found to be taken late taints the records chained from it. Two limits
are accepted: when the first save of a run has no record at all (its lookup
timed out, Rill was starting, the API restarted, or an hour passed), the next
save's record is the start of the chain and an error the first save caused
reads as `pre_existing`; and within the hour, an error that appears on a
dependent for another reason (its own file was edited) is not excused, so a
save in that run reads `REJECTED` and names that resource.

Rill's messages are passed through as Rill wrote them, with the file and the
line where Rill gives one (parse errors); reconcile errors carry the resource
instead.

## Waiting

An `UNAVAILABLE` answer carries `unavailable_reason`: `NOT_CONFIGURED` and
`UNREACHABLE` will not change by asking again soon; `STARTING` (Rill is loading
the project) and `BUSY` (too many checks at once) will.

`wait_seconds` long-polls: 500 ms polls for the first 5 s, then 1 s, until every
file is final (`LOADED`, `REJECTED`, `SUPERSEDED`, `NOT_LOADED`) or the wait is
over; the server caps it at 25 s, and the calls of the last observation
are cut off a few seconds after that. A model refresh can take minutes, so a
client that wants the end calls again; an agent calls `get_repo_file_status`.
At most four checks run at once per API process; more wait for a slot within their own deadline, then answer `UNAVAILABLE`. The
snapshot sidecar is read at most once per observation, only when some file
has not reached Rill.

## What the viewer sees

The published dashboards are a second Rill instance (`rill start --preview`)
on its own clone. It runs with `rill.stage_changes=true` (set by the
workspace's deployment), Rill's production default: a metrics view that
fails validation keeps serving its last valid spec to viewers, an explore
keeps its own while its metrics view is valid, and a canvas is served
best-effort, where Rill Developer's default would blank them. The editing instance keeps
Rill Developer's behaviour, so the editor shows the error.

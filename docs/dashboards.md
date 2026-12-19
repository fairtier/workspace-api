# Dashboards: does a save load?

A workspace's dashboards are a [Rill](https://www.rilldata.com) project kept in
the workspace's `rill` git repository. A save from the Console's editor, or a
`write_repo_file` from an agent, is a commit to that repo. Rill runs on a
separate clone of it, which the Rill project's snapshot sidecar fast-forwards
every few seconds; Rill's file watcher then reparses the project and
reconciles what changed. So a successful commit says nothing yet about
whether Rill accepted the file.

`dashboard.v1.DashboardService.GetChangeStatus` asks Rill. The Console shows
the answer under the editor after every save to `rill`; the MCP
`write_repo_file` waits up to 20 s for it, and `get_repo_file_status` asks
again later.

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
| `GET /v1/instances/default/resources` | Every resource: `meta.filePaths`, `refs`, `version`, `reconcileStatus`, `reconcileError`; the `ProjectParser` with `parseErrors` (file, line, warning) and `meta.stateUpdatedOn`, which moves on every reparse; and `initializing` while Rill loads the project after a start. |
| `GET /v1/instances/default/resources?path=/<path>` | The resources one file defines; read just before a save (below). |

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
2. **Parsed.** The parser's `stateUpdatedOn` is at or after the file's mtime,
   or the mtime is 2 s old. Rill's watcher flushes after 250 ms, so a file the
   parser has not reread by then is one Rill does not parse (an
   `ignore_paths` entry, a skill's support file, `/.github/`) — without the 2 s
   rule it would wait forever. Whether a file is parsed is not decided by its
   extension: Rill parses `skills/<name>/SKILL.md`, for one.
3. **Settled.** Every *affected* resource is idle, with the same `version`
   in two observations at least a second apart; until then `RECONCILING`.
4. **Verdict.** `REJECTED` on a parse error for the file (warnings do not
   count) or a `reconcileError` on any affected resource; `NOT_LOADED` when
   no resource lists the file and there is no parse error; else `LOADED`.
   `rill.yaml` defines no resource and is `LOADED` when it parses.

**Affected resources** are the ones the file defines now, the ones it defined
*before* the save, and every resource depending on those, transitively by
`refs` (a canvas refers to its components, a component to a metrics view: two
hops; inline canvas components live under the canvas's path). The "before" set
is recorded with one `?path=` lookup just before the commit
(`BoxRepoService.WriteObserver`), because a parse error deletes the file's
resources, and their dependents are exactly what the save broke. The record
is in memory (bounded, an hour); after an API restart a status check works
from the current resources alone.

A dependent that was already broken before the save also makes it
`REJECTED`: the problem names that resource and its file, so it reads as
"also affected", not as an error in the saved file.

Rill's messages are passed through as Rill wrote them, with the file and the
line where Rill gives one (parse errors); reconcile errors carry the resource
instead.

## Waiting

`wait_seconds` long-polls: 500 ms polls for the first 5 s, then 1 s, until every
file is final (`LOADED`, `REJECTED`, `SUPERSEDED`, `NOT_LOADED`) or the wait is
over; the server caps it at 25 s. A model refresh can take minutes, so a
client that wants the end calls again. The Console re-polls with 20 s waits
for about three minutes; an agent calls `get_repo_file_status`.

## What the viewer sees

The published dashboards are a second Rill instance (`rill start --preview`)
on its own clone. It runs with `rill.stage_changes=true` (set by the
workspace's deployment), Rill's production default: a metrics view or
explore that fails validation keeps serving its last valid spec to viewers,
where Rill Developer's default would blank it. The editing instance keeps
Rill Developer's behaviour, so the editor shows the error.

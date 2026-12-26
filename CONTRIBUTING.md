# Contributing

Thanks for your interest in improving the FairTier workspace plane.

## Build, test, lint

```bash
make build   # go build ./...
make test    # go test ./...
make lint    # golangci-lint run
```

CI runs `go vet`, `golangci-lint`, `go test -race`, `buf lint`/`buf breaking`,
a generated-code drift check, `govulncheck`, and a Docker build on every pull
request — running `make test lint` locally first saves a round trip.

The `postgres` package's `*_db_test.go` files need a real Postgres and skip
without one. CI runs them against a `postgres:17` service; locally, point
`TEST_DATABASE_URL` at a scratch database (they migrate it and clean up the
rows they make):

```bash
docker run -d --rm -e POSTGRES_PASSWORD=test -e POSTGRES_DB=workspace -p 127.0.0.1:55432:5432 postgres:17-alpine
TEST_DATABASE_URL='postgres://postgres:test@127.0.0.1:55432/workspace?sslmode=disable' go test -race ./postgres/
```

## Proto changes

Generated stubs are committed; CI verifies they match the sources but does
not regenerate them:

1. Edit `proto/*.proto`.
2. Run `make proto` (needs `buf`, `protoc-gen-go`, `protoc-gen-connect-go` —
   install the plugins at the versions pinned in `go.mod`).
3. Commit the generated files together with the `.proto` change.

`buf breaking` (the `Proto breaking` workflow) compares the PR merged into
`master` with the `master` commit it merges into, and a push to `master` with the commit before it.
A wire break fails it. If the break is deliberate, say in the PR who it breaks
and how they move, and add the `proto-break-accepted` label: the check re-runs,
still lists every break, and passes with a warning. A break also needs a new
release before downstream clients can pick it up.

Comments in `.proto` files are copied verbatim into generated client stubs,
so keep them accurate and publishable.

## Architecture ground rules

- The workspace plane must stay deployable without any control plane.
  `workspace/` consumes infrastructure only through its own ports; new
  infrastructure means a new port in `workspace/` plus an adapter package,
  wired together in `cmd/workspace_api`. `depguard` (see `.golangci.yml`)
  fails the build on violations.
- This is a public repository: no secrets, no credentials, no internal
  hostnames, no customer names — in code, comments, tests, or docs.

## Reporting security issues

See [SECURITY.md](./SECURITY.md) — please do not open public issues for
vulnerabilities.

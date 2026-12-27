############################
# STEP 0 Go toolchain
############################
# The Go toolchain is written literally in the builder FROM below, not held in
# an ARG: Dependabot's docker ecosystem cannot bump a version interpolated from
# a build argument, and with the literal tag it proposes the newest Go release.
# Go 1.27.5 carries security fixes to encoding/json, mime/multipart and
# net/http, which this server uses. Keep it equal to `toolchain go1.27.5` in
# go.mod: Dependabot's gomod ecosystem does not bump `go`/`toolchain` on its
# own, so finish a Dependabot bump of this FROM by raising the toolchain line in
# the same PR (CI resolves its toolchain from go.mod; its Lint job fails until
# the two match). The `go 1.27.0` directive stays the minimum, so library
# consumers are not forced onto a patch release.

############################
# STEP 1 build the binary
############################
# Runs on the build platform: CGO is off, so Go cross-compiles for the target
# and no emulation is needed.
FROM --platform=$BUILDPLATFORM golang:1.27.5-trixie AS builder

WORKDIR /app

# Setup Go environment.
ENV GOOS=linux \
    CGO_ENABLED=0 \
    GOAMD64=v3
ARG TARGETARCH

# 1. Setup dependencies (cached independently of the source layer below)
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download && \
    go mod verify

# 2. Copy source code (generated proto stubs are committed)
COPY . .

# What the binary reports as its version. .dockerignore leaves .git out, so Go
# cannot find it by itself; unset, the binary says "dev".
ARG VERSION=""
ARG COMMIT=""

# 3. Build (cache mounts must match step 1 so modules aren't re-downloaded)
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOARCH=${TARGETARCH} go build \
        -ldflags="-X github.com/fairtier/workspace-api/version.release=${VERSION} -X github.com/fairtier/workspace-api/version.commit=${COMMIT}" \
        -o /app/ ./cmd/workspace_api ./cmd/r2_sts

############################
# STEP 2 build a small image
############################
FROM gcr.io/distroless/static:nonroot

COPY --from=builder /app/workspace_api /app/r2_sts /bin/

# Use an unprivileged user.
USER nonroot:nonroot

EXPOSE 8080

CMD ["/bin/workspace_api"]

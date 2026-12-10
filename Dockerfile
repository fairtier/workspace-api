############################
# STEP 0 build arguments
############################
# Go 1.27.5 — the current stable patch release (1.27.5 carries security fixes
# to encoding/json, mime/multipart and net/http, which this server uses).
# Matches the
# `toolchain go1.27.5` in go.mod — move the two together (CI resolves its
# toolchain from go.mod, this pin is the only hand-maintained copy;
# Dependabot's docker ecosystem watches it). The `go 1.27.0` directive stays
# the minimum, so library consumers are not forced onto a patch release.
ARG GO_VERSION=1.27.5
ARG BASE_VARIANT=trixie

############################
# STEP 1 build the binary
############################
# Runs on the build platform: CGO is off, so Go cross-compiles for the target
# and no emulation is needed.
FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-${BASE_VARIANT} AS builder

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

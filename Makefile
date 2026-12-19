.PHONY: default build test lint proto clean rest-api-schema

default: build test

build:
	go build ./...

test:
	go test ./...

lint:
	golangci-lint run

# Regenerate the Go stubs from proto/*.proto. Requires buf, protoc-gen-go and
# protoc-gen-connect-go on PATH. The generated files are committed, so CI never
# runs codegen.
proto:
	buf generate

# The rest_api source_config schema and the test corpus it shares with
# dlt-worker, vendored at this dlt-worker release tag. Re-vendor with
# `make rest-api-schema` after moving the pin; CI re-fetches at the pin and
# fails on any difference. docs/pipeline-sources.md explains the split.
DLT_WORKER_VERSION := v0.25.0
DLT_WORKER_REPO := https://github.com/fairtier/dlt-worker

rest-api-schema:
	scripts/vendor-rest-api-schema.sh $(DLT_WORKER_REPO) $(DLT_WORKER_VERSION)

clean:
	rm -f proto/*/v1/*.pb.go
	rm -rf proto/*/v1/*connect

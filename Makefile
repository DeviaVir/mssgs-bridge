GO ?= go
BIN ?= ./mssgs-bridge
TAG ?= $(shell git describe --tags --exact-match 2>/dev/null || echo "")
COMMIT ?= $(shell git rev-parse HEAD 2>/dev/null || echo "unknown")
BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.Tag=$(TAG) -X main.Commit=$(COMMIT) -X main.BuildTime=$(BUILD_TIME)

.PHONY: build install vet test tidy

build:
	GOEXPERIMENT=jsonv2 $(GO) build -tags goolm -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/mssgs-bridge

install:
	GOEXPERIMENT=jsonv2 $(GO) build -tags goolm -ldflags "$(LDFLAGS)" -o $${HOME}/.local/bin/mssgs-bridge ./cmd/mssgs-bridge

vet:
	GOEXPERIMENT=jsonv2 $(GO) vet -tags goolm ./...

test:
	GOEXPERIMENT=jsonv2 $(GO) test -count=1 -race -tags goolm -v ./...

tidy:
	GOEXPERIMENT=jsonv2 $(GO) mod tidy

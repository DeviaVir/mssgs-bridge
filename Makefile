GO ?= go
BIN ?= ./mssgs-bridge

.PHONY: build install test tidy

build:
	GOEXPERIMENT=jsonv2 $(GO) build -tags goolm -o $(BIN) ./cmd/mssgs-bridge

install:
	GOEXPERIMENT=jsonv2 $(GO) build -tags goolm -o $${HOME}/.local/bin/mssgs-bridge ./cmd/mssgs-bridge

test:
	GOEXPERIMENT=jsonv2 $(GO) test -tags goolm -v ./...

tidy:
	GOEXPERIMENT=jsonv2 $(GO) mod tidy

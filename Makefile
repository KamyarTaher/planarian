# Everything here runs without Virtax. What needs it is in lab/.

VALKEY_SERVER ?= $(shell command -v valkey-server)
export VALKEY_SERVER

.PHONY: build test race fuzz check

build: ## planarian for this computer, and both programs for Virtax machines
	go build -trimpath -o bin/ ./cmd/planarian
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags '-s -w' -o bin/linux-amd64/ ./cmd/...
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags '-s -w' -o bin/linux-amd64/lab-registry ./lab/registry
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags '-s -w' -o bin/linux-arm64/ ./cmd/...

test: ## the shard tests are passed over where there is no valkey-server
	go vet ./...
	go test ./...

race:
	go test -race ./internal/agent ./internal/judge

fuzz:
	go test -run xxx -fuzz FuzzCopyIsParse -fuzztime 30s ./internal/resp

check: test race
	test -z "$$(gofmt -l cmd internal lab)"

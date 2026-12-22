.PHONY: all build build-linux build-codex-transportd build-codex-transportd-linux test-codex-transportd test-codex-e2e hive-image test test-race web-install web-build web-typecheck web-dist-seed clean

BIN_DIR := bin
LDFLAGS := -s -w
APIARY_HIVE_IMAGE ?= apiary-hive:local

all: web-build build

web-install:
	cd web && bun install --frozen-lockfile

web-typecheck:
	cd web && bun run typecheck

web-build:
	cd web && bun run build
	touch web/dist/.gitkeep

# Ensures `go:embed all:web/dist` always has at least .gitkeep on a clean checkout before `go test` runs.
web-dist-seed:
	mkdir -p web/dist
	touch web/dist/.gitkeep

build: web-build
	mkdir -p $(BIN_DIR)
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/apiary-server ./cmd/apiary-server
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/apiary-netd ./cmd/apiary-netd
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/apiary-egressd ./cmd/apiary-egressd
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/apiary-worker ./cmd/apiary-worker
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/apiary-mcp-helper ./cmd/apiary-mcp-helper

build-linux: web-build
	mkdir -p $(BIN_DIR)/linux-amd64
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/linux-amd64/apiary-server ./cmd/apiary-server
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/linux-amd64/apiary-netd ./cmd/apiary-netd
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/linux-amd64/apiary-egressd ./cmd/apiary-egressd
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/linux-amd64/apiary-init ./cmd/apiary-init
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/linux-amd64/apiary-worker ./cmd/apiary-worker
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/linux-amd64/apiary-mcp-helper ./cmd/apiary-mcp-helper

hive-image: build-linux
	docker build --platform linux/amd64 -f deploy/Dockerfile.hive -t "$(APIARY_HIVE_IMAGE)" $(BIN_DIR)/linux-amd64

test-codex-transportd:
	cd transport/codex-rs && cargo test --locked

test-codex-e2e:
	cd transport/codex-rs && cargo build --locked
	APIARY_REQUIRE_SIDECAR_E2E=1 APIARY_SIDECAR_BIN=$(CURDIR)/transport/codex-rs/target/debug/apiary-codex-transportd go test -race -count=1 ./internal/codexbridge -run 'TestSidecar.*RealRustBinary'

build-codex-transportd:
	cd transport/codex-rs && cargo build --release --locked
	mkdir -p $(BIN_DIR)
	cp transport/codex-rs/target/release/apiary-codex-transportd $(BIN_DIR)/apiary-codex-transportd

build-codex-transportd-linux:
	mkdir -p $(BIN_DIR)/linux-amd64
	docker build --platform linux/amd64 --target export --output type=local,dest=$(BIN_DIR)/linux-amd64 transport/codex-rs

test: web-dist-seed
	go test -count=1 ./...

test-race: web-dist-seed
	go test -race -count=1 ./...

clean:
	rm -rf $(BIN_DIR)

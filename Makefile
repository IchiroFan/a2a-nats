# a2a-nats Makefile
# Build targets for agent and client CLI tools.

BIN_DIR       := bin
AGENT_BIN     := $(BIN_DIR)/agent
CLIENT_BIN    := $(BIN_DIR)/client

GO            ?= go
GOFLAGS       := -ldflags="-s -w"
GOTEST        := $(GO) test -count=1 -race
GOLANGCILINT  ?= golangci-lint

# ── Build ────────────────────────────────────────────────────────────────────

.PHONY: all build build-agent build-client

all: build

build: build-agent build-client

build-agent: $(AGENT_BIN)

build-client: $(CLIENT_BIN)

$(AGENT_BIN): cmd/agent/main.go $(shell find . -path ./vendor -prune -o -name '*.go' -print)
	@mkdir -p $(BIN_DIR)
	$(GO) build $(GOFLAGS) -o $@ ./cmd/agent

$(CLIENT_BIN): cmd/client/main.go $(shell find . -path ./vendor -prune -o -name '*.go' -print)
	@mkdir -p $(BIN_DIR)
	$(GO) build $(GOFLAGS) -o $@ ./cmd/client

# ── Test ─────────────────────────────────────────────────────────────────────

.PHONY: test test-v test-race test-integration

test:
	$(GOTEST) ./...

test-v:
	$(GOTEST) -v ./...

test-race:
	$(GO) test -race ./...

# Integration test (requires a running NATS server on localhost:4222)
test-integration:
	$(GOTEST) -tags=integration -v .

# ── Lint ─────────────────────────────────────────────────────────────────────

.PHONY: lint

lint:
	@if command -v $(GOLANGCILINT) >/dev/null 2>&1; then \
		$(GOLANGCILINT) run ./...; \
	else \
		echo "golangci-lint not found — skipping lint"; \
	fi

# ── Vet & Format ─────────────────────────────────────────────────────────────

.PHONY: vet fmt tidy

vet:
	$(GO) vet ./...

fmt:
	$(GO) fmt ./...

tidy:
	$(GO) mod tidy

# ── Run helpers ──────────────────────────────────────────────────────────────

.PHONY: run-agent run-client

# Start an echo agent (requires a running NATS server)
# Supports NATS credentials via environment: NATS_CREDS, NATS_USER, NATS_PASS
run-agent:
	$(GO) run ./cmd/agent --agent-id my-agent --capability echo --version 1.0.0

# Discover all agents
# Supports NATS credentials via environment: NATS_CREDS, NATS_USER, NATS_PASS
run-client:
	$(GO) run ./cmd/client

# ── NATS Server (Docker) ────────────────────────────────────────────────────

.PHONY: nats-up nats-down nats-logs nats-restart

nats-up:  ## Start NATS server with JetStream via Docker
	@if docker compose version >/dev/null 2>&1; then \
		docker compose up -d; \
	elif docker-compose version >/dev/null 2>&1; then \
		docker-compose up -d; \
	else \
		echo "ERROR: docker compose not found — install Docker or run nats-server manually"; \
		exit 1; \
	fi
	@echo ""
	@echo "NATS server is running on nats://localhost:4222"
	@echo "  Monitoring: http://localhost:8222"
	@echo "  Run 'make nats-logs' to see logs"
	@echo "  Run 'make nats-down' to stop"

nats-down:  ## Stop NATS server
	@docker compose down 2>/dev/null || docker-compose down 2>/dev/null; \
	echo "NATS server stopped"

nats-logs:  ## Tail NATS server logs
	@docker compose logs -f 2>/dev/null || docker-compose logs -f 2>/dev/null || echo "NATS server is not running"

nats-restart: nats-down nats-up  ## Restart NATS server

# ── Clean ────────────────────────────────────────────────────────────────────

.PHONY: clean

clean:
	rm -rf $(BIN_DIR)

# ── Doctor ───────────────────────────────────────────────────────────────────

.PHONY: doctor

doctor:
	@echo "=== Go ==="
	@$(GO) version
	@echo "=== Module ==="
	@$(GO) list -m
	@echo "=== Tools ==="
	@command -v $(GOLANGCILINT) && $(GOLANGCILINT) version || echo "golangci-lint: not installed"
	@command -v nats-server || echo "nats-server: not installed"
	@echo "=== Docker ==="
	@docker compose version 2>/dev/null || docker-compose version 2>/dev/null || echo "docker compose: not installed"
	@echo "=== Binaries ==="
	@ls -la $(BIN_DIR) 2>/dev/null || echo "(none, run 'make build')"

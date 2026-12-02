# NDB workspace Makefile
#
#   make dev     — build + run ndb-server AND the UI dev server together
#   make server  — run ndb-server only (config: ndb.yaml, REST :8080, gRPC :9090)
#   make ui      — run the Vite dev server only (http://localhost:5173)
#   make build   — cargo build + UI production build (ui/dist)
#   make test    — full workspace test suite
#   make stress  — stress-run a RUNNING server over its own gRPC (:9090);
#                  polls to completion and prints per-op latency histograms
#                  (knobs: WORKERS=8 DURATION=15 SEED=500)
#   make stress-stop — cancel the in-flight run
#   make check   — clippy -D warnings + fmt --check
#   make fmt     — cargo fmt
#   make clean   — cargo clean + UI artifacts
#   make clean-data — also delete ./data (the database files)
#
# Auth: `security.authentication_enabled` in the YAML (dev default off).
# With it on, set NDB_ROOT_PASSWORD on first boot to seed 'root' (admin),
# then POST /api/v1/auth/login or issue API keys via /admin/users/*/keys.

CONFIG   ?= ndb.yaml
CARGO    ?= cargo
NPM      ?= npm
REST     ?= http://localhost:8080
WORKERS  ?= 8
DURATION ?= 15
SEED     ?= 500

.PHONY: help dev server ui build test bench bench-driver check fmt clean clean-data setup stress stress-stop

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "  make %-12s %s\n", $$1, $$2}'

ui/node_modules: ui/package.json ui/package-lock.json
	cd ui && $(NPM) install
	@touch $@

setup: ui/node_modules ## Install UI dependencies
	$(CARGO) fetch

build: ui/node_modules ## Build server + UI
	$(CARGO) build --workspace
	cd ui && $(NPM) run build

dev: ui/node_modules ## Run server + UI dev server together (Ctrl-C stops both)
	$(CARGO) build -p ndb-server
	@set -m; \
	  echo "ndb-server: REST http://localhost:8080/api/v1  gRPC :9090"; \
	  echo "ui:         http://localhost:5173"; \
	  ./target/debug/ndb-server --config $(CONFIG) & SRV=$$!; \
	  (cd ui && $(NPM) run dev) & UI=$$!; \
	  trap 'kill -TERM -- -$$SRV -$$UI 2>/dev/null; sleep 1; \
	        kill -KILL -- -$$SRV -$$UI 2>/dev/null' INT TERM EXIT; \
	  wait $$SRV $$UI

server: ## Run ndb-server only
	$(CARGO) run -p ndb-server -- --config $(CONFIG)

ui: ui/node_modules ## Run the UI dev server only
	cd ui && $(NPM) run dev

test: ## Run the full workspace test suite
	$(CARGO) test --workspace

bench: ## Criterion harnesses (storage / engine / search)
	$(CARGO) bench -p ndb-bench

bench-driver: ## Build the live-server workload driver (ndb-bench load|run)
	$(CARGO) build --release -p ndb-bench

stress: ## Stress-run a running server via its own gRPC (make dev/server first)
	@echo "stress: workers=$(WORKERS) duration=$(DURATION)s seed=$(SEED) → $(REST)/api/v1/admin/stress"
	@curl -sf -X POST "$(REST)/api/v1/admin/stress" \
	  -H 'content-type: application/json' \
	  -d '{"workers":$(WORKERS),"duration_secs":$(DURATION),"seed_docs":$(SEED)}' \
	  | python3 -c 'import json,sys; d=json.load(sys.stdin); print("phase:",d.get("phase"))' \
	  || { echo "stress: cannot reach $(REST) — is the server running?"; exit 1; }
	@while :; do \
	  ph=$$(curl -sf "$(REST)/api/v1/admin/stress" \
	    | python3 -c 'import json,sys; print(json.load(sys.stdin).get("phase",""))'); \
	  echo "  phase: $$ph"; \
	  case "$$ph" in done|failed) break ;; esac; \
	  sleep 2; \
	done
	@curl -sf "$(REST)/api/v1/admin/stress" | python3 -m json.tool

stress-stop: ## Cancel the in-flight stress run
	@curl -sf -X POST "$(REST)/api/v1/admin/stress/stop" | python3 -m json.tool

check: ## clippy -D warnings + fmt --check
	$(CARGO) clippy --workspace --all-targets -- -D warnings
	$(CARGO) fmt --all -- --check

fmt: ## Format the workspace
	$(CARGO) fmt --all

clean: ## Remove build artifacts
	$(CARGO) clean
	rm -rf ui/dist ui/node_modules ui/tsconfig.tsbuildinfo

clean-data: clean ## Also delete the database files in ./data
	rm -rf data

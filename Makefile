# Development tasks. Run make or make help to list them.
GO        ?= go
BENCH     ?= .
COUNT     ?= 6
COVER_MIN ?= 95
FUZZTIME  ?= 3s
MODULES   := . postgres examples/withsrv

# Exercise the dependencies consumers will resolve, including in a go.work checkout.
export GOWORK := off

define in_modules
	@set -e; for module in $(MODULES); do (cd "$$module" && $(1)); done
endef

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy build vet fix test race cover fuzz bench programs examples check integration clean

help: ## List the available targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-10s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

fmt: ## Format all Go files
	gofmt -w .

fmt-check: ## Fail if a Go file is not formatted
	@files="$$(gofmt -l .)" && { test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }; }

TIDY = GOWORK=off $(GO) mod tidy -diff

tidy: ## Check module metadata in all modules
	$(call in_modules,$(TIDY))

build: ## Build all modules
	$(call in_modules,$(GO) build -o /dev/null ./...)

vet: ## Run go vet
	$(call in_modules,$(GO) vet ./...)

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@test -f go.mod && find . -name go.mod -not -path './.git/*' -exec sh -c ' \
		status=0; for mod do \
			dir=$${mod%/*}; out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
			if [ -n "$$out" ]; then printf "%s\n" "$$out"; status=1; fi; \
		done; exit $$status' sh {} +

test: ## Run the tests including the cron reference suite
	$(call in_modules,$(GO) test -count=1 ./...)

race: ## Run shuffled tests with the race detector
	$(call in_modules,$(GO) test -race -count=1 -shuffle=on ./...)

cover: ## Run shuffled race tests and check library and store coverage against COVER_MIN
	@set -e; for module in . postgres; do (cd "$$module" && \
		$(GO) test -race -count=1 -shuffle=on -coverpkg=. -coverprofile=coverage.out ./... && \
		report=$$($(GO) tool cover -func=coverage.out) && \
		printf '%s\n' "$$report" | awk -v module="$$module" -v min="$(COVER_MIN)" '/^total:/ { print "coverage: " $$NF " of " module " (minimum " min "%)"; ok = ($$NF+0 >= min) } END { exit !ok }'); done

# Discover targets in the compiled test binary. Go only warns for unmatched -fuzz.
fuzz: export FUZZ_RUN = sh -ec 'names=$$("$$1" -test.list=^Fuzz); \
	[ -n "$$names" ] || { echo "No fuzz targets found" >&2; exit 1; }; \
	for name in $${FUZZ:-$$names}; do \
		echo "$$names" | grep -Fx -- "$$name" || { echo "Unknown fuzz target $$name" >&2; exit 1; }; \
		"$$@" -test.fuzz="^$$name$$"; \
	done' fuzz
fuzz: ## Fuzz the cron parser for FUZZTIME
	$(GO) test -exec="$$FUZZ_RUN" -run='^$$' -fuzz=. -fuzztime=$(FUZZTIME) .

bench: ## Run benchmarks (BENCH=regexp, COUNT=runs) and save them to bench.txt
	$(GO) test -run='^$$' -bench='$(BENCH)' -benchmem -count=$(COUNT) . > bench.txt && cat bench.txt

programs: ## Check the service lifecycle example and its output
	cd examples/withsrv && $(GO) test -count=1 -run '^Example' .

examples: programs ## Check all examples
	$(GO) test -count=1 -run '^Example' .

check: fmt-check tidy build vet fix cover fuzz programs ## Run the same checks as CI

integration: ## Test the PostgreSQL store against a disposable PostgreSQL 18.7 container
	GO="$(GO)" ./scripts/integration.sh

clean: ## Remove files created by cover and bench
	rm -f coverage.out postgres/coverage.out bench.txt

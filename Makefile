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
.PHONY: help fmt fmt-check tidy build vet fix test race cover fuzz bench programs check integration clean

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
	@status=0; for mod in $$(find . -name go.mod -not -path './.git/*' | sort); do \
		dir=$$(dirname "$$mod"); out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
		if [ -n "$$out" ]; then printf '%s\n' "$$out"; status=1; fi; \
	done; exit $$status

test: ## Run the tests including the cron reference suite
	$(call in_modules,$(GO) test -count=1 ./...)

race: ## Run shuffled tests with the race detector
	$(call in_modules,$(GO) test -race -count=1 -shuffle=on ./...)

cover: ## Run shuffled race tests and check library and store coverage against COVER_MIN
	@set -e; for module in . postgres; do (cd "$$module" && \
		$(GO) test -race -count=1 -shuffle=on -coverpkg=. -coverprofile=coverage.out ./... && \
		total=$$($(GO) tool cover -func=coverage.out | awk '/^total:/ { sub(/%/, "", $$NF); print $$NF }') && \
		echo "coverage: $$total% of $$module (minimum $(COVER_MIN)%)" && \
		awk -v total="$$total" -v min="$(COVER_MIN)" 'BEGIN { exit !(total >= min) }'); done

fuzz: ## Fuzz the cron parser for FUZZTIME
	$(GO) test -run='^$$' -fuzz='^FuzzParse$$' -fuzztime=$(FUZZTIME) .

bench: ## Run benchmarks (BENCH=regexp, COUNT=runs) and save them to bench.txt
	$(GO) test -run='^$$' -bench='$(BENCH)' -benchmem -count=$(COUNT) . > bench.txt && cat bench.txt

programs: ## Run the standalone example programs

check: fmt-check tidy build vet fix cover fuzz programs ## Run the same checks as CI

integration: ## Test the PostgreSQL store against a disposable PostgreSQL 18.7 container
	GO="$(GO)" ./scripts/integration.sh

clean: ## Remove files created by cover and bench
	rm -f coverage.out postgres/coverage.out bench.txt

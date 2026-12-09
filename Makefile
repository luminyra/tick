# Development tasks. Run make or make help to list them.
GO        ?= go
BENCH     ?= .
COUNT     ?= 6
COVER_MIN ?= 95
FUZZTIME  ?= 3s
MODULES   := . examples/withsrv

# Exercise the dependencies consumers will resolve, including in a go.work checkout.
export GOWORK := off

define in_modules
	@set -e; for module in $(MODULES); do (cd "$$module" && $(1)); done
endef

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy build vet fix test race cover fuzz bench examples check clean

help: ## List the available targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-10s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

fmt: ## Format all Go files
	gofmt -w .

fmt-check: ## Fail if a Go file is not formatted
	@files="$$(gofmt -l .)" && { test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }; }

ifeq ($(GOWORK),off)
TIDY = $(GO) mod tidy -diff
else
TIDY = python3 "$(CURDIR)/scripts/check-tidy.py" "$(GO)"
endif

tidy: ## Check module metadata in all modules
	$(call in_modules,$(TIDY))

build: ## Build all modules
	$(call in_modules,$(GO) build -o /dev/null ./...)

vet: ## Run go vet
	$(call in_modules,$(GO) vet ./...)

fix: ## Show the modernizations go fix would apply
	$(call in_modules,$(GO) fix -diff ./...)

test: ## Run the tests including the cron reference suite
	$(call in_modules,$(GO) test -count=1 ./...)

race: ## Run shuffled tests with the race detector
	$(call in_modules,$(GO) test -race -count=1 -shuffle=on ./...)

cover: ## Run shuffled race tests and check library coverage against COVER_MIN
	$(GO) test -race -count=1 -shuffle=on -coverpkg=. -coverprofile=coverage.out ./...
	@total=$$($(GO) tool cover -func=coverage.out | awk '/^total:/ { sub(/%/, "", $$NF); print $$NF }'); \
	echo "coverage: $$total% of the library package (minimum $(COVER_MIN)%)"; \
	awk -v total="$$total" -v min="$(COVER_MIN)" 'BEGIN { exit !(total >= min) }'

fuzz: ## Fuzz the cron parser for FUZZTIME
	$(GO) test -run='^$$' -fuzz='^FuzzParse$$' -fuzztime=$(FUZZTIME) .

bench: ## Run benchmarks (BENCH=regexp, COUNT=runs) and save them to bench.txt
	$(GO) test -run='^$$' -bench='$(BENCH)' -benchmem -count=$(COUNT) . > bench.txt && cat bench.txt

examples: ## Check example output and run the service lifecycle program
	$(GO) test -count=1 -run='^Example' ./...
	cd examples/withsrv && $(GO) test -count=1 -run='^Example' ./... && $(GO) run .

check: fmt-check tidy build vet cover fuzz examples ## Run the same checks as CI

clean: ## Remove files created by cover and bench
	rm -f coverage.out bench.txt

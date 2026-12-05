# strata — a Postgres 17 compatible distributed database: an aggregator over Postgres leaves,
# with a columnstore in S3.
#
#   make build      dev build of the aggregator (and leaf worker) binary
#   make test       unit tests and the vendored planner's tests
#   make check      lint and test; run before push or tag
#
# The SQL suite against Postgres 17 needs Docker: make test-sql.

SHELL   := /bin/bash
OUT     := build
VERSION ?=

# Local builds skip the shipping LTO; the release workflow turns it back on.
export CARGO_PROFILE_RELEASE_LTO        ?= false
export CARGO_PROFILE_RELEASE_CODEGEN_UNITS ?= 16

# The one pin for rustfmt and clippy. fmt/lint run locally (pre-push), not in CI. 1.97 is the
# toolchain the tree passes clippy -D warnings on (2026-11-28); bump on purpose, together with
# the fixes the new lints ask for.
LINT_RUST := 1.97

.DEFAULT_GOAL := help
.PHONY: help setup build test test-sql lint fmt check clean build-image test-image release

help: ## Show this help
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

setup: ## Install the git hooks
	git config core.hooksPath .githooks

build: ## Dev build of the strata binary
	cargo build --bin strata

# vendor/datafusion-sql is not a workspace member (its Cargo.toml [patch]es the other vendored
# crates), so cargo test at the root does not run upstream's tests of the vendored planner.
test: ## Unit tests and the vendored planner's tests
	cargo test --locked --bin strata --no-fail-fast
	cd vendor/datafusion-sql && cargo test --lib

test-sql: ## The SQL suite against Postgres 17 on a local Docker cluster
	bash scripts/verify-sql.sh </dev/null

# The last line lets .githooks/pre-push skip a tree that already passed.
lint: ## Format and lint checks (run here and in pre-push, not in CI)
	cargo +$(LINT_RUST) fmt --check
	CARGO_INCREMENTAL=0 cargo +$(LINT_RUST) clippy --all-targets -- -D warnings
	@git diff --quiet HEAD && git rev-parse 'HEAD^{tree}' >"$$(git rev-parse --git-path lint-ok)" || true

fmt: ## Format in place, with the same rustfmt lint checks against
	cargo +$(LINT_RUST) fmt

check: lint test ## Everything that gates a push or tag

clean: ## Remove build output
	rm -rf $(OUT) target

build-image: ## Docker image of this platform, from the sources (strata:dev)
	docker build -t strata:dev .

test-image: build-image ## Serve SQL from strata:dev against the compose cluster
	scripts/smoke-image.sh strata:dev </dev/null

# The release workflow (.github/workflows/release.yml) builds the binaries and the image from
# the tag; tags go one at a time, since GitHub drops the tag events of a push of more than three.
release: check ## Tag vVERSION and push the tag; needs VERSION=x.y.z matching Cargo.toml
	@test -n "$(VERSION)" || { echo "VERSION is required: make release VERSION=x.y.z" >&2; exit 2; }
	@v=$$(sed -n 's/^version = "\(.*\)"$$/\1/p' Cargo.toml | head -1); \
		test "$$v" = "$(VERSION)" || { echo "Cargo.toml has version $$v, not $(VERSION)" >&2; exit 2; }
	@git diff --quiet HEAD || { echo "the tree has uncommitted changes" >&2; exit 2; }
	git tag -a "v$(VERSION)" -m "v$(VERSION)"
	git push origin "refs/tags/v$(VERSION)"

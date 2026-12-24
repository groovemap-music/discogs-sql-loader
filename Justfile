set shell := ["bash", "-euo", "pipefail", "-c"]

# List the available recipes.
default:
    @just --list

# Fetch the verified hygiene script and sync the frozen development dependencies.
setup:
    just hygiene --fetch
    uv sync --dev --frozen

# Run formatting, lint, contract and publication-hygiene checks.
source-check: format-check lint contract-check docs-check (hygiene "--base" "origin/main")

# Fail if any file is not formatted by ruff.
format-check:
    uv run ruff format --check .

# Lint the repository with ruff.
lint:
    uv run ruff check .

# Verify the catalog-event and persistence contract pins.
contract-check:
    uv run python scripts/check-contracts.py

# Fail when README or docs/ use a private host name, tracker id or repository name.
docs-check:
    uv run python scripts/check_public_docs.py

# CI's required publication-hygiene step, at the release this repository pins reusable-ci.yml to.
# Run the pinned publication-hygiene check, or fetch its script with --fetch.
hygiene *args:
    #!/usr/bin/env bash
    set -euo pipefail
    set -- {{args}}
    verifier=(python3 -I -B scripts/verify_automation_pin.py)
    pin="$("${verifier[@]}" --offline --print-sha reusable-ci.yml)" || exit 2
    cache="$(git rev-parse --git-common-dir)/publication-hygiene/verified"
    script="$cache/$pin.py"
    if [[ "${1:-}" == --fetch ]]; then
      if [[ ! -s "$script" ]]; then
        # Only a script fetched after its pin was proven to be the commit its release tag names
        # lands in the verified cache, so nothing unverified is ever fetched or run.
        verified="$("${verifier[@]}" --print-sha reusable-ci.yml)" || exit 2
        if [[ "$verified" != "$pin" ]]; then
          echo "ERROR verified automation pin $verified differs from $pin" >&2
          exit 2
        fi
        mkdir -p "$cache"
        work="$(mktemp -d "$cache/fetch.XXXXXX")"
        trap 'rm -rf "$work"' EXIT
        git init --quiet --bare "$work/source"
        git --git-dir="$work/source" fetch --quiet --depth=1 --no-tags https://github.com/groovemap-music/automation.git "$verified"
        git --git-dir="$work/source" show "$verified:scripts/publication-hygiene.py" > "$work/script.py"
        mv "$work/script.py" "$script"
      fi
      exit 0
    fi
    if [[ ! -s "$script" ]]; then
      echo "ERROR publication hygiene for $pin is not fetched; run: just hygiene --fetch" >&2
      exit 2
    fi
    exec python3 -I -B "$script" "$@"

# Scan git history and the working tree for secrets with gitleaks.
secret-scan:
    gitleaks git --redact --no-banner
    gitleaks dir . --redact --no-banner

# Run every default validation lane.
check: source-check typecheck coverage secret-scan build install-check license-check bump-preview

# Format the repository and apply ruff's safe lint fixes.
format:
    uv run ruff format .
    uv run ruff check --fix .

# Type-check the package with mypy.
typecheck:
    uv run mypy

# Run the unit tests that need no external service, with coverage.
test:
    uv run pytest -m "not integration" --cov=tableinator --cov-report=term-missing --cov-report=xml

# Run the unit tests with coverage, the same as test.
coverage: test

# Starts a pinned disposable PostgreSQL container unless TEST_DATABASE_URL points
# at an existing disposable database. This lane is intentionally outside `check`.
# It deselects `parity`, which needs a second engine.
# PostgreSQL integration suites, in a disposable database, then the real-broker consumer lane
# and the shared-pool admission lane. CI runs this recipe, so every lane it names runs in CI.
# Run every real-service lane: PostgreSQL, consumer recovery and admission.
test-integration:
    bash scripts/test-integration.sh
    bash scripts/test-consumer-recovery.sh
    bash scripts/test-admission-integration.sh

# Consumer loss and recovery on the homelab smoke's RabbitMQ image, in an exclusively owned
# container. Needs no PostgreSQL. CI runs it through `test-integration`.
# Test consumer loss and recovery against a disposable RabbitMQ container.
test-consumer-recovery:
    bash scripts/test-consumer-recovery.sh

# Starts exclusively owned disposable PostgreSQL and RabbitMQ services; deprecated global QoS
# is disabled in RabbitMQ. Outside `check`; `test-integration` runs it, so CI does too.
# Test shared-pool admission against disposable PostgreSQL and RabbitMQ.
test-admission-integration:
    bash scripts/test-admission-integration.sh

# Write-path throughput on a disposable PostgreSQL: synthetic releases through the real batch
# writer, one JSON line out. Arguments pass through (--releases, --batch-size, --workers, --seed).
# Opt-in and outside `check`. Documented in docs/write-path-benchmark.md.
# Benchmark write-path throughput on a disposable PostgreSQL.
benchmark-write-path *args:
    bash scripts/benchmark-write-path.sh {{args}}

# First-load shaped run at scale (60k releases by default) with optional --defer-indexes and
# BENCHMARK_PG_ARGS server settings. Disposable PostgreSQL. Documented in docs/first-load-index-and-wal.md.
# Benchmark a first-load shaped run, optionally with deferred indexes.
benchmark-first-load *args:
    bash scripts/benchmark-first-load.sh {{args}}

# What one poison record costs per batch size: acked, dead-lettered, writer calls. Disposable
# PostgreSQL, same container recipe as benchmark-write-path. Documented in docs/write-path-benchmark.md.
# Measure what one poison record costs per batch size.
benchmark-poison *args:
    BENCHMARK_SCRIPT=scripts/benchmark-poison.py bash scripts/benchmark-write-path.sh {{args}}

# Cross-store parity against discogs-graph-enricher: the same fixture events into this
# loader's PostgreSQL and the enricher's Neo4j, then a per-label comparison of the two
# graphs. Starts both pinned containers and removes them, and their anonymous volumes,
# on the way out. Outside `check` because it is the one lane that needs Neo4j; CI runs it
# as the `parity` job in .github/workflows/ci.yml. Documented in docs/store-parity.md.
# Compare this loader's PostgreSQL with discogs-graph-enricher's Neo4j in disposable containers.
test-parity:
    bash scripts/test-parity.sh

# README "Run it locally": apply database-schema's PostgreSQL schema to the loopback database
# the README's exported POSTGRES_* variables name. Uses the pinned dev dependency; needs no Neo4j.
# Apply the PostgreSQL schema to the local database from the README.
local-schema:
    uv run python scripts/local-stack.py schema

# README "Run it locally": publish one sample artist to the running local loader's exchange.
# Publish one sample artist to the running local loader.
local-publish-sample:
    uv run python scripts/local-stack.py publish-sample

# Build the sdist and wheel into dist.
build:
    uv build --out-dir dist --clear

# Install the built wheel in a clean environment and check it imports.
install-check: build
    bash scripts/install-check.sh

# Fail on a disallowed dependency license.
license-check:
    uv run python scripts/check-license.py
    uv run pip-licenses --fail-on "GPL-2.0-only;GPL-3.0-only;AGPL-3.0-only"

# Audit the locked dependencies for known vulnerabilities.
audit:
    uv run pip-audit

# Build the pinned runtime wheel that the container image installs.
prepare-runtime-wheel:
    bash scripts/prepare-runtime-wheel.sh

# Build the container image and verify its dependencies, import and user.
image: prepare-runtime-wheel
    bash scripts/build-image.sh
    uv run python scripts/check-image-deps.py discogs-sql-loader:local
    docker run --rm --entrypoint /app/.venv/bin/python discogs-sql-loader:local -c 'import tableinator.tableinator'
    test "$(docker run --rm --entrypoint /usr/bin/id discogs-sql-loader:local -u):$(docker run --rm --entrypoint /usr/bin/id discogs-sql-loader:local -g)" = "1000:1000"

# Check that the version bump would apply cleanly.
bump-preview:
    uv run python scripts/check_bump_preview.py

# Update local version metadata and changelog only; do not commit, tag, push, or publish.
# Update local version metadata and changelog without committing or publishing.
bump:
    uv run python scripts/bump_keeping_release_notes.py
    uv lock

# Run check, then rehearse the release without publishing.
release-dry-run: check
    bash scripts/release-dry-run.sh

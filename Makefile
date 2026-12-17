# Jaffle Shop CDC -> trusted Finance models. Run from Git Bash (Windows) or any POSIX shell.
#
#   make all        setup -> batch-1 -> batch-2 -> prove   (start here)
#
# GNU make 3.81 compatible (no .SHELLFLAGS): each recipe line sets pipefail itself.

SHELL := bash

export DBT_PROJECT_DIR := transform/dbt
export DBT_PROFILES_DIR := transform
export PYTHONIOENCODING := utf-8
export DUCKDB_PATH ?= warehouse/jaffle_shop.duckdb

DBT  := uv run dbt --no-use-colors
LOAD := uv run python ingestion/load_raw.py

.DEFAULT_GOAL := help
.PHONY: help all setup batch-1 batch-2 prove lint docs clean

help:  ## Show this help
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-10s %s\n",$$1,$$2}'

all: setup batch-1 batch-2 prove  ## Everything: build on batch 1, then batch 2, then prove incremental == full refresh

setup:  ## Install Python deps (uv) and dbt packages
	uv sync
	$(DBT) deps

batch-1:  ## Fresh warehouse, load batch 1, dbt build (Finance recon = warn), save output
	rm -f $(DUCKDB_PATH) $(DUCKDB_PATH).wal
	mkdir -p outputs/batch_1
	set -o pipefail; $(LOAD) --batch 1 | tee outputs/batch_1/load_raw.log
	@# Unit tests in incremental mode need `this` to exist: create the CDC models empty first.
	$(DBT) run --empty --select +orders +payments
	set -o pipefail; $(DBT) build --vars '{finance_recon_severity: warn}' | tee outputs/batch_1/dbt_build.log
	uv run python scripts/summarise_build.py --out outputs/batch_1/summary.md --label "after batch 1"

batch-2:  ## Load batch 2 on top, incremental dbt build, save output
	mkdir -p outputs/batch_2
	set -o pipefail; $(LOAD) --batch 2 | tee outputs/batch_2/load_raw.log
	set -o pipefail; $(DBT) build | tee outputs/batch_2/dbt_build.log
	uv run python scripts/summarise_build.py --out outputs/batch_2/summary.md --label "after batch 2"

prove:  ## Rebuild incremental and full-refresh warehouses side by side and diff them
	uv run python scripts/prove_incremental.py --out outputs/incremental_proof.md

lint:  ## ruff (Python) + sqlfluff (dbt SQL)
	uv run ruff check ingestion scripts
	@# The dbt templater opens the DuckDB file; on a fresh clone its folder does not exist yet.
	mkdir -p $(dir $(DUCKDB_PATH))
	uv run sqlfluff lint transform/dbt/models transform/dbt/tests transform/dbt/analyses

docs:  ## Generate dbt docs (lineage graph) into transform/dbt/target
	$(DBT) docs generate

clean:  ## Remove warehouses and dbt build artifacts (keeps committed outputs/)
	rm -rf warehouse transform/dbt/target transform/dbt/logs

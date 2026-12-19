# CI in production: target design

> **Target design for a production warehouse (Snowflake or BigQuery). Not implemented in
> this project.** The take-home CI rebuilds everything on every push, because the whole
> build takes about a minute and there is no permanent warehouse to compare against.

## The problem with full CI

Rebuilding every model on every pull request is fine for 10 models and a 7 MB DuckDB
file. At production size it is slow and expensive, and most of the work rebuilds models
the pull request never touched.

## Slim CI: build only what changed

```mermaid
flowchart LR
  subgraph MAIN["merge to main (deploy)"]
    B[dbt build in prod] --> P[dbt parse] --> A[(artifact:<br/>manifest.json)]
  end
  subgraph PR["pull request"]
    D[download prod manifest] --> S["dbt build<br/>--select state:modified+<br/>--defer --state prod"]
  end
  A --> D
  S -. reads unchanged parents .-> W[(prod warehouse)]
```

| Trigger | What runs |
| --- | --- |
| Merge to `main` | Full deploy to prod, then save the prod **manifest** as a CI artifact |
| Pull request | Build only `state:modified+` (changed models and everything downstream) into a PR schema; read unchanged parents from prod with `--defer` |
| Path filter | Run only when `transform/**` changes; changes elsewhere don't touch the warehouse |
| Nightly | A scheduled job for slow tests (`tag:full_scan`) that PRs skip |

Measured on this project with a local trial: a change to `daily_revenue` builds 8 of 81
nodes; a change to the orders staging model builds 32 (`orders`, its unit tests and
everything downstream, but not `payments` or `customers`).

## Details that matter

- **Save a parse-only manifest.** The manifest written by `dbt build` contains the
  compiled SQL, and the compiled `stg_jaffle_shop__customers` contains the PII key. A
  manifest from `dbt parse` has no compiled SQL. `state:modified` only needs file
  checksums and configs, so nothing is lost. (Checked: the key appeared 3 times in a
  build manifest and 0 times in a parse manifest.)
- **Upload the manifest, never warehouse data.** With `--defer`, the PR reads unchanged
  models from prod, so the artifact needs no data. Copying a warehouse would copy `raw`,
  which holds plain PII.
- **Incremental models in a PR.** A PR schema starts empty, so an incremental model would
  rebuild in full. `dbt clone` copies the prod table into the PR schema first (a
  zero-copy clone on Snowflake and BigQuery), so the PR tests the real incremental path.
- **First run.** If no prod manifest exists yet (first deploy, or the artifact expired),
  fall back to a full build.
- **Pass `--state` as an absolute path.** dbt resolves a relative one from the dbt
  project folder, not the repo root.
- **Clean up.** Drop PR schemas when the PR closes.

## Why the take-home doesn't do this

CI here starts from an empty DuckDB file on every run. With no prod warehouse to defer to,
slim CI would have to ship the whole warehouse as an artifact, including raw PII. For a
one-minute build, a full rebuild is simpler and proves more: it also runs batch 1, batch 2
and the incremental-versus-full-refresh proof.

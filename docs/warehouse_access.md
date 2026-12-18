# Warehouse access: target design

> **Target design for Snowflake or BigQuery. Not implemented in this project.**
> The local warehouse is DuckDB, a single file with no users, roles or `GRANT`, so
> nothing here runs in `make`. This page shows how access would be set up on a real
> warehouse. The SQL is Snowflake; BigQuery uses IAM roles on datasets instead (see the
> end).

## Who does what

| Piece | Created by | Controls |
| --- | --- | --- |
| Roles and users | An admin, once (SQL below or Terraform) | Who exists in the warehouse |
| `role:` in `profiles.yml` | The dbt project | Which role dbt **builds** with |
| `+grants` in `dbt_project.yml` | dbt, after every build | Which roles may **read** each table or view |
| `groups` and `access` (`_groups.yml`) | dbt, when it parses the project | Which **models** may `ref()` which, plus ownership. Nothing in the warehouse |

dbt never creates roles. It only runs `grant select ... to role <x>` for roles that
already exist.

## Access by schema

| Schema | Written by | Read by | Holds |
| --- | --- | --- | --- |
| `raw` | `loader` | `transformer`, `pii_admin` | Plain PII (names, email, phone) |
| `staging`, `intermediate`, `snapshots`, `seeds` | `transformer` (dbt) | `analyst` | Hashed PII at most |
| `marts` | `transformer` (dbt) | `analyst`; `finance` on `daily_revenue` only | No PII |

## 1. Roles and users (admin, once)

```sql
use role securityadmin;

-- the role dbt BUILDS with
create role transformer;
grant usage on warehouse transforming to role transformer;
grant create schema on database analytics to role transformer;
grant usage on schema analytics.raw to role transformer;
grant select on all tables    in schema analytics.raw to role transformer;
grant select on future tables in schema analytics.raw to role transformer;

-- the roles that READ what dbt builds
create role analyst;          -- staging, intermediate, snapshots, seeds, marts
create role finance;          -- marts.daily_revenue only
create role pii_admin;        -- raw, for erasure requests and audits
grant usage on warehouse reporting to role analyst;
grant usage on warehouse reporting to role finance;

-- service users (key-pair auth)
create user svc_dbt            type = service default_role = transformer;
create user svc_finance_report type = service default_role = finance;
grant role transformer to user svc_dbt;
grant role finance     to user svc_finance_report;

-- people get roles, never direct grants
-- grant role analyst to user <analyst_login>;
```

Read roles also need `usage` on the database and schemas. dbt grants `select` on each
relation, but not `usage` on its schema.

## 2. dbt builds as `transformer` (`profiles.yml`)

```yaml
prod:
  type: snowflake
  account: "{{ env_var('SNOWFLAKE_ACCOUNT') }}"
  user: svc_dbt
  private_key_path: "{{ env_var('SNOWFLAKE_PRIVATE_KEY_PATH') }}"
  role: transformer
  warehouse: transforming
  database: analytics
  schema: main
```

## 3. dbt grants read access (`dbt_project.yml`)

```yaml
models:
  jaffle_shop:
    staging:
      +grants: { select: ["analyst"] }
    intermediate:
      +grants: { select: ["analyst"] }
    marts:
      +grants: { select: ["analyst"] }
snapshots:
  jaffle_shop:
    +grants: { select: ["analyst"] }
seeds:
  jaffle_shop:
    +grants: { select: ["analyst"] }
```

`daily_revenue` adds Finance without replacing the folder's grantees. The `+` before
`select` means "add to the list":

```sql
{{ config(group='finance', grants={'+select': ['finance']}) }}
```

After building `marts.daily_revenue`, dbt runs:

```sql
grant select on analytics.marts.daily_revenue to role analyst;
grant select on analytics.marts.daily_revenue to role finance;
```

`raw` is a dbt **source**, not a model, so dbt never grants on it. Only the admin SQL
above decides who reads raw PII.

## BigQuery

Same design, different mechanism: one dataset per schema, and IAM roles instead of SQL
roles. dbt runs as a service account with `roles/bigquery.dataEditor` on its datasets.
`+grants` uses IAM role names, for example
`+grants: { "roles/bigquery.dataViewer": ["group:analysts@example.com"] }`.

## Why it isn't wired in

dbt-duckdb accepts `+grants`, but only logs "Grants for relations are not supported by
DuckDB" and skips them. Adding them here would put a warning in every build log without
enforcing anything, so the design stays on this page.

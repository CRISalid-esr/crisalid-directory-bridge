# Design

## Context

See proposal.md for motivation, and `specs/` for the message contract and ingestion
behaviour. The design starting point is `docs/intents/oscar-projects-dag.md`, whose open
questions were settled before this change (see "Format decisions").

The existing load DAGs follow fetch → convert (parallel per-field tasks) → combine →
store (`update_database`, Redis sorted set per entity, scored by run timestamp) →
trigger `broadcast_entities`, which computes statuses and publishes. `load_pg_people`
already reads PostgreSQL through `PostgresHook`.

COA (schema `coa`, model 0.3.0): `project` (with `parent_key` tree), `funding`,
`participation`, `organisation_role`, `person`, `organisation`, `coa_meta`; every row has
`source_key` and `deleted_at`; identifiers and subjects are JSONB; descriptions are JSONB
language maps.

## Goals / Non-Goals

**Goals:**
- Reuse `update_database` and `broadcast_entities` as they are, apart from two
  backward-compatible extension points.
- One pure, Airflow-free conversion function, testable on synthetic table rows.

**Non-Goals:**
- Incremental reads through COA's `updated_at` (full read each run; ~600 projects).
- Deployer-replaceable conversion task through a `*_TASK` env var.
- Scheduling: like the other load DAGs, `schedule=None`; periodic triggering is a
  deployment concern.

## Decisions

### Layout: fetch → convert → store → broadcast, no combine step

```
check_coa_model_version -> fetch_coa_tables -> convert_coa_projects -> update_database -> trigger_broadcast
                                                (one task)              (identifier_type="oscar")
```

Deviation from the standard layout: one conversion task, no per-field tasks and no
`combine_batch_results`. The output is a tree (parts, contributions, fundings,
applications) built by joining six tables; per-field tasks each returning a flat
`{key: {field: value}}` would each need the whole join, and `combine_batch_results`
only merges flat dicts. One task also keeps the funding/application split and the
consortium-contribution rule in one place. The `*_TASK` env var indirection is dropped:
COA is the only source and its schema is a versioned contract.

### Fetch

- `check_coa_model_version`: `SELECT model_version FROM coa.coa_meta`; accepts `0.3.x`.
- `fetch_coa_tables`: one `SELECT` per table with explicit column lists (never `*`, so
  `file_version` and extraction bookkeeping are not even read), returning
  `{table: [row dicts]}`. Dates and amounts are cast to text in SQL (`start_date::text`,
  `amount::text`) so XCom carries plain JSON and the amount keeps its two decimals.
- Soft-delete filtering is done in SQL for project, funding, participation and
  organisation_role; person and organisation are read whole (contributions to a
  soft-deleted person are kept, IKG manages that lifecycle).
- The generic `fetch_from_postgresql` task is not reused: it runs every query twice
  (once for rows, once for column names) and takes no connection id from config.

### Convert

`tasks/oscar/convert_coa_projects.py`: a pure function `convert_coa_projects(tables) ->
{oscar_key: project_document}` plus a thin `@task` wrapper. Steps: index persons and
organisations by key; build the project tree from `parent_key`; attach fundings,
participations and organisation roles to the node of their `project_key`; derive
application status and providers from funding status; drop empty optional fields;
validate each document against the JSON Schema (fail the run on the first invalid one,
with the project key in the error). Rows pointing to an unknown live project (e.g. a
funding whose project is soft-deleted) are skipped with a warning. Organisation roles without a live
funding: funders are skipped with a warning (no application to attach them to), structure
and consortium roles become contributions without `funding`.

Empty source guard: zero top-level projects → the task raises, nothing is stored.

### Store and broadcast: two extension points in shared code

- `update_database(result, prefix, identifier_type="local")`: the Redis key uses the
  identifier of the given type. Default keeps existing DAGs unchanged. Key:
  `projects:oscar:oscar:project:1042`.
- `send_status_messages.PREFIXES["projects"] = "AMQP_PROJECTS_MESSAGE_PREFIX"`. The
  envelope key `projects_event` and exchange `directory` follow from the existing code.
- Deleted projects need no code: a project left out of the run has no state at the
  current timestamp, and `compute_status` yields `deleted`.

### Contract artefacts

`contracts/projects_event/schema.json` (JSON Schema 2020-12, `$id` carries the format
version `0.1.0`), `contracts/projects_event/examples/*.json` (synthetic, the TIDES
example among them). Tests validate both the examples and the converter output with the
`jsonschema` package already pinned. The schema is copied into the Airflow image with the
DAGs (same folder tree; `contracts/` is whitelisted in `.dockerignore`).

### Format decisions (open questions of the intent, settled)

| # | Decision |
|---|---|
| 1 | `application.status` ∈ `in_preparation`, `submitted`, `rejected`, `accepted`, from funding status only. Project `aborted` is independent of it. |
| 2 | Consortium organisations of effective fundings also become contributions. |
| 3 | Project name → `names: [{value, language: "und"}]`, same shape as structure names. |
| 4 | Oscar `description` dropped. The three descriptions use the literal list shape `[{value, language}]`. |
| 5 | `source_status_label`, `source_role_label` dropped. |
| 6 | One contribution per COA row. |
| 7 | Persons and organisations embedded in each message. |
| 8 | No extraction provenance. |
| 9 | `planned_hours` dropped. |
| 10 | Person login stays `local`; COA `eppn` passes through as `eppn`. |
| 11 | `oscar` values carry no instance; they are unique per source only, like `local`. |
| 12 | `vat`, `duns` passed through; IKG adds the types. |
| — | Organisation `country_code` emitted; `parent_key` not emitted. Exchange `directory`. |

Collections (`identifiers`, `subjects`, `parts`, `contributions`, `fundings`,
`providers`, `addressees`, `requesters`) are always present, possibly empty; scalar and
description fields with no value are omitted.

### New environment variables

| Variable | Example | Use |
|---|---|---|
| `COA_POSTGRES_CONN_ID` | `coa_database` | Airflow connection id of the COA database |
| `AIRFLOW_CONN_COA_DATABASE` | `postgresql://user:pass@coa-host:5432/coa` | the connection itself (read-only role recommended) |
| `AMQP_PROJECTS_MESSAGE_PREFIX` | `event.projects.project.` | routing key prefix |

## Risks / Trade-offs

- [Format still unvalidated by a consumer] → schema version 0.1.0, examples shared with
  IKG; any change bumps the version.
- [An organisation rename re-emits every project embedding it] → accepted (decision 7);
  volume is ~600 messages at most.
- [`deleted` is re-emitted on every run after a deletion] → existing behaviour of
  `broadcast_entities` for all entity types; not changed here.
- [XCom size: whole COA tables in one XCom] → a few MB for ~600 projects; fine on the
  default backend, revisit with `updated_at` incremental reads if volume grows.
- [COA model bump breaks the DAG] → explicit version check fails fast with a clear
  error instead of producing wrong messages.

## Migration Plan

New DAG, nothing to migrate. Deploy with the three env vars; first run publishes
`created` for every project. Rollback: pause the DAG and delete `projects:oscar:*` keys.

# Proposal

## Why

crisalid-oscar-adapter (COA) fills an intermediate PostgreSQL database (schema `coa`,
target model 0.3.0) with Oscar research project data, but nothing carries that data to
the CRISalid knowledge graph (IKG). The message format IKG will consume does not exist
yet either: this change defines it.

## What Changes

- New Airflow DAG `load_oscar_projects`: reads schema `coa` read-only, converts each
  top-level project and its subgraph (parts, contributions, fundings, applications) into
  one `projects_event` message, versions it in Redis and triggers `broadcast_entities`.
- New message contract `projects_event`, published as a versioned JSON Schema (format
  version 0.1.0) with synthetic example messages, reusable by IKG as consumer fixtures.
- COA's merged `funding` row is split into a funding and a funding application;
  application status is derived from the funding status.
- Shared tasks extended, without behaviour change for the existing DAGs:
  `update_database` can build the Redis key from an identifier type other than `local`;
  `send_status_messages` knows the `projects` entity type.
- Documentation of the DAG and the contract in AGENTS.md and README.

## Capabilities

### New Capabilities

- `projects-event-format`: the JSON contract of `projects_event` messages: envelope,
  routing key, identifiers, project tree, contributions, fundings and applications, and
  the field-by-field mapping rules from COA.
- `oscar-projects-ingestion`: how the bridge reads COA (version check, soft deletes,
  failure cases), detects created / updated / unchanged / deleted projects and
  broadcasts them.

### Modified Capabilities

None (no spec exists yet for the existing DAGs).

## Impact

- New files: `load_oscar_projects.py`, fetch and conversion tasks, JSON Schema and
  example messages, tests with synthetic fixtures.
- Modified shared code: `tasks/database.py` (`update_database`),
  `tasks/broadcast/send_status_messages.py` (`PREFIXES`). Defaults keep the people and
  structures DAGs unchanged.
- New environment variables (Airflow connection to COA, AMQP prefix for projects),
  added to `.env.example`, `.env.template`, `.env.test`.
- Downstream: IKG needs a consumer, the `oscar`, `vat` and `duns` identifier types,
  and attributes for the three project descriptions. Out of this change.
- No dependency added: `jsonschema` and the Postgres provider are already in
  `requirements.txt`.

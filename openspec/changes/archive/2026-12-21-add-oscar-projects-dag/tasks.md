# Tasks

## 1. Contract

- [x] 1.1 Write `contracts/projects_event/schema.json` (format version 0.1.0) covering every requirement of `specs/projects-event-format`; verify with a `jsonschema` meta-schema check in a test
- [x] 1.2 Add synthetic example messages in `contracts/projects_event/examples/` (TIDES project, project with work packages, requested funding, aborted project with completed funding, deleted event); verify a pytest test validates every example against the schema
- [x] 1.3 Add negative tests (missing `oscar` identifier, unknown application status, forbidden field such as `description`) and verify they are rejected

## 2. Shared code extension points

- [x] 2.1 Add `identifier_type="local"` parameter to `update_database`; verify with a test storing a document keyed by its `oscar` identifier, and that existing Redis tests still pass
- [x] 2.2 Add `projects` to `send_status_messages.PREFIXES`; verify with a test that a projects message is published on exchange `directory` with routing key `event.projects.project.created.batch` and envelope `projects_event`
- [x] 2.3 Add `COA_POSTGRES_CONN_ID`, `AIRFLOW_CONN_COA_DATABASE`, `AMQP_PROJECTS_MESSAGE_PREFIX` to `.env.example`, `.env.template` and `.env.test` (placeholder credentials only); verify `tests/test_config.py` passes

## 3. Fetch

- [x] 3.1 Implement `check_coa_model_version` (accepts `0.3.x`); verify with tests for `0.3.0`, `0.3.2`, `0.4.0` and unreachable database (mocked hook)
- [x] 3.2 Implement `fetch_coa_tables` with explicit column lists, text casts for dates and amounts, and `deleted_at IS NULL` on project, funding, participation, organisation_role; verify with a test on a mocked hook asserting the issued SQL never names `file_version`, `coa_internal`, `description` or `extraction_` columns

## 4. Convert

- [x] 4.1 Create synthetic COA table fixtures in `tests/data/oscar/` (TIDES project with work package, three fundings in `requested`, `ongoing`, `not_granted`, requester differing from current PI, soft-deleted person, host structure on two fundings, vat identifier)
- [x] 4.2 Implement the project tree and node attachment by `project_key` in `tasks/oscar/convert_coa_projects.py` (pure function, no Airflow import); verify tests for nesting and for rows pointing to a soft-deleted project
- [x] 4.3 Implement project fields (`names` with `und`, descriptions as literal lists, omitted empties, dropped fields); verify tests per scenario of the corresponding requirements
- [x] 4.4 Implement contributions, embedded persons/organisations (with `country_code`), and identifier passthrough; verify tests for the person, organisation, host-structure and soft-deleted-contributor scenarios
- [x] 4.5 Implement fundings, applications (status mapping, addressees, requesters, providers) and consortium contributions of effective fundings; verify one test per status row and the aborted-project scenario
- [x] 4.6 Validate each document against the schema inside the task and raise on zero top-level projects; verify tests for invalid output and empty source
- [x] 4.7 Handle blank COA values (name fallback to acronym, code, then key; blank strings omitted), keeping the run failing on any invalid document; verify tests for the fallback chain and blank fields

## 5. DAG

- [x] 5.1 Write `load_oscar_projects.py` (check → fetch → convert → `update_database(prefix="projects:oscar:", identifier_type="oscar")` → trigger `broadcast_entities` with `entity_type=projects`, `entity_source=oscar`); verify a DAG import test (no import errors, expected task ids and dependencies)
- [x] 5.2 Test status computation over two runs with fakeredis or the test Redis: created, unchanged, updated (renamed organisation), deleted (project soft-deleted); verify all four statuses
- [x] 5.3 Document the DAG, its env vars and the contract location in AGENTS.md (DAG overview table) and README; verify the env var names match `.env.example`

## 6. Integration check

- [x] 6.1 Run the full test suite as described in AGENTS.md and verify it passes; run `openspec validate add-oscar-projects-dag --strict` and verify it passes

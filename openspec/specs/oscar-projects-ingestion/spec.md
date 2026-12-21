# oscar-projects-ingestion Specification

## Purpose

Describes how the bridge reads research projects from the COA database, detects which
projects were created, updated, left unchanged or deleted, and broadcasts them to IKG.

## Requirements

### Requirement: Read-only access to schema coa
The bridge SHALL only read from the COA database, only from schema `coa`, and SHALL
never read table `file_version` nor any table of schema `coa_internal`.

#### Scenario: Run against a COA database
- **WHEN** the DAG runs
- **THEN** it issues only `SELECT` statements on tables of schema `coa` other than `file_version`

### Requirement: Target model version check
Before reading any data, the bridge SHALL read `coa.coa_meta.model_version` and fail the
run, without storing or broadcasting anything, when the version is not `0.3.x`.

#### Scenario: Supported version
- **GIVEN** `model_version` is `0.3.0`
- **WHEN** the DAG runs
- **THEN** the run proceeds to fetch the data

#### Scenario: Unsupported version
- **GIVEN** `model_version` is `0.4.0`
- **WHEN** the DAG runs
- **THEN** the run fails with an error naming the found and the expected versions, and no Redis state is written

### Requirement: Unreachable COA database
When the COA database cannot be reached, the run SHALL fail without writing any Redis
state and without triggering the broadcast.

#### Scenario: Database down
- **GIVEN** the COA connection refuses connections
- **WHEN** the DAG runs
- **THEN** the run fails and no project is reported as deleted

### Requirement: Empty COA database
When COA holds no live top-level project, the run SHALL fail without writing any Redis
state, so that an emptied source never turns every known project into a `deleted` event.

#### Scenario: No live project
- **GIVEN** every top-level project row has `deleted_at` set, or table `project` is empty
- **WHEN** the DAG runs
- **THEN** the run fails with an explicit error and no `deleted` message is published

### Requirement: Soft-deleted rows
Project, part, funding, participation and organisation role rows with `deleted_at` set
SHALL be excluded from the project documents. Person and organisation rows SHALL be
embedded whatever their `deleted_at`.

#### Scenario: Deleted participation
- **GIVEN** a participation with `deleted_at` set
- **WHEN** its project is converted
- **THEN** no contribution is emitted for it

### Requirement: Deleted project
A top-level project previously broadcast and now absent or soft-deleted in COA SHALL
be broadcast with a `deleted` event carrying its last known state.

#### Scenario: Project soft-deleted in COA
- **GIVEN** project `oscar:project:1042` broadcast by a previous run
- **WHEN** it has `deleted_at` set at the next run
- **THEN** a `deleted` message is published with the previously stored project document

### Requirement: Change detection per project
Each top-level project SHALL be versioned in Redis under key
`projects:oscar:<oscar identifier>`, and its status SHALL be `created`, `updated` or
`unchanged` by comparing the current document with the previous stored state.

#### Scenario: No change between runs
- **GIVEN** a project whose COA rows did not change since the previous run
- **WHEN** the DAG runs
- **THEN** an `unchanged` message is published for it

#### Scenario: Renamed organisation
- **GIVEN** an organisation embedded in projects A and B is renamed in COA
- **WHEN** the DAG runs
- **THEN** `updated` messages are published for A and B

### Requirement: Valid output
Every project document produced by the conversion SHALL validate against the
`projects_event` JSON Schema; a document that does not SHALL fail the run before
anything is stored.

#### Scenario: Converter output checked in tests
- **WHEN** the conversion runs on the synthetic fixtures
- **THEN** every produced message validates against the schema

### Requirement: Broadcast
After storing the project documents, the DAG SHALL trigger `broadcast_entities` with
entity type `projects` and entity source `oscar`.

#### Scenario: Successful run
- **WHEN** the DAG run stores the project documents
- **THEN** a `broadcast_entities` run is triggered with `entity_type` `projects`, `entity_source` `oscar` and the run timestamp

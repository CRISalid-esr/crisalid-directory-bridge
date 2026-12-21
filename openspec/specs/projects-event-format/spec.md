# projects-event-format Specification

## Purpose

Defines the `projects_event` JSON message that the bridge broadcasts to IKG for each
research project: the contract a future IKG consumer relies on, and how it is derived
from the COA target model.

## Requirements

### Requirement: Message envelope and routing
Each message SHALL be a JSON object `{"projects_event": {"type": <status>, "data": <project>}}`,
where status is `created`, `updated`, `unchanged` or `deleted`. It SHALL be published on
exchange `directory` with routing key `<AMQP_PROJECTS_MESSAGE_PREFIX><status>.batch`.

#### Scenario: Created project
- **WHEN** a top-level project is seen for the first time
- **THEN** a message `{"projects_event": {"type": "created", "data": {...}}}` is published on exchange `directory` with routing key `event.projects.project.created.batch` (default prefix)

### Requirement: One message per top-level project
The bridge SHALL emit one message per COA project of kind `project`, carrying its whole
subgraph. Work packages and tasks SHALL never be emitted as messages of their own.

#### Scenario: Project with work packages
- **GIVEN** project `oscar:project:1042` with work packages `oscar:project:1043` and `oscar:project:1044`
- **WHEN** the project is broadcast
- **THEN** exactly one message is published, and both work packages appear in its `parts[]`

### Requirement: Full state per message
Each message SHALL carry the full current state of the project subgraph. A nested
entity absent from an `updated` message SHALL be understood as removed at the source.

#### Scenario: Funding removed at the source
- **GIVEN** a previously broadcast project with two fundings
- **WHEN** one funding gets `deleted_at` set in COA
- **THEN** an `updated` message is published whose `fundings[]` contains only the remaining funding

### Requirement: Identifiers on every entity
Every emitted entity (project, part, contribution, funding, application, person,
organisation) SHALL carry an `identifiers` list of `{type, value}` objects, including one
of type `oscar` whose value is the COA `source_key`. COA's `id` and `source_system` SHALL
NOT be emitted.

#### Scenario: Project identity
- **GIVEN** a COA project with `source_key` `oscar:project:1042` and `source_system` `oscar-example`
- **WHEN** it is converted
- **THEN** `data.identifiers` contains `{"type": "oscar", "value": "oscar:project:1042"}` and no field holds `oscar-example`

### Requirement: COA identifiers passed through unchanged
The identifiers held by COA in the `identifiers` column of funding, person and
organisation rows SHALL be emitted unchanged, with their COA type, after the `oscar`
identifier. Types unknown to IKG today (`vat`, `duns`) SHALL be emitted as they are.

#### Scenario: Person with login and eppn
- **GIVEN** a COA person `oscar:person:9311` with identifiers `local` = `ckervella` and `eppn` = `ckervella@univ-example.fr`
- **WHEN** the person is embedded
- **THEN** its identifiers are `oscar` = `oscar:person:9311`, `local` = `ckervella`, `eppn` = `ckervella@univ-example.fr`

#### Scenario: Organisation with a VAT number
- **GIVEN** a COA organisation whose identifiers contain `{"type": "vat", "value": "FR00123456789"}`
- **WHEN** the organisation is embedded
- **THEN** that identifier is present unchanged

### Requirement: Project and part fields
A project or part SHALL carry `kind`, `names`, `subjects`, `parts`, `contributions`,
`fundings`, and when set `status`, `code`, `acronym`, `start_date`, `end_date`.
`names` SHALL be a list with one literal `{value, language: "und"}` built from COA `name`,
or, when it is blank, from the acronym, the code, then the `oscar` key.

#### Scenario: Project name tagged as undetermined
- **GIVEN** a COA project named `Trade, Identity and Exchange on the Southern Shores`
- **WHEN** it is converted
- **THEN** `names` is `[{"value": "Trade, Identity and Exchange on the Southern Shores", "language": "und"}]`

#### Scenario: Project with a blank name
- **GIVEN** a COA project with name `''` and acronym `SYNX`
- **WHEN** it is converted
- **THEN** `names` is `[{"value": "SYNX", "language": "und"}]`

#### Scenario: Blank text values
- **GIVEN** an organisation whose `city` is `''` and one of whose identifiers has a blank value
- **WHEN** it is embedded
- **THEN** it has no `city` key and that identifier is not emitted

#### Scenario: Project without acronym
- **GIVEN** a COA project whose `acronym` is null
- **WHEN** it is converted
- **THEN** the `acronym` key is absent from the message

### Requirement: Project descriptions
The non-empty COA descriptions SHALL be emitted as `public_description`,
`internal_description` and `generated_description`, each a list of literals
`{value, language}` built from the COA language map. An empty map SHALL omit the field.

#### Scenario: Generated description in two languages
- **GIVEN** a COA project with `generated_description` `{"fr": "Le projet étudie…", "en": "The project studies…"}` and `internal_description` `{}`
- **WHEN** it is converted
- **THEN** `generated_description` holds a `fr` and an `en` literal, and `internal_description` is absent

### Requirement: Fields not emitted
The message SHALL NOT contain COA `description`, `source_status_label`,
`source_role_label`, `planned_hours`, organisation `parent_key`, any `extraction_*`
column, nor anything read from `file_version`.

#### Scenario: Project with Oscar description and extraction metadata
- **GIVEN** a COA project with a non-empty `description`, an `extraction_model` and `extraction_source_keys`
- **WHEN** it is converted
- **THEN** none of these values appears anywhere in the message

### Requirement: Nesting follows the project key
Parts SHALL be nested recursively under their `parent_key` project. Every funding,
participation and organisation role SHALL be attached to the node (project or part)
its `project_key` points to.

#### Scenario: Participation on a work package
- **GIVEN** a participation whose `project_key` is work package `oscar:project:1043`
- **WHEN** the project is converted
- **THEN** the contribution appears in `contributions[]` of that part, not of the top-level project

### Requirement: Embedded persons and organisations
A contributor, requester, addressee or provider SHALL be embedded with `entity`
(`person` or `organisation`) and its descriptive fields: `given_name`, `family_name`
for a person; `name`, `short_name`, `type_label`, `country_code`, `city`, `url` for an
organisation, each omitted when null.

#### Scenario: Organisation contributor with country
- **GIVEN** organisation `oscar:organization:6410` with `country_code` `FR` and no `url`
- **WHEN** it is embedded
- **THEN** it carries `"entity": "organisation"` and `"country_code": "FR"`, and no `url` key

#### Scenario: Contributor soft-deleted in COA
- **GIVEN** a live participation whose person has `deleted_at` set
- **WHEN** the project is converted
- **THEN** the contribution is emitted with the person embedded

### Requirement: Person participations
Participations with role `principal_investigator`, `project_member` or `project_manager`
SHALL become `contributions[]` with `role`, `start_date`, `end_date`. Participations
with role `requester` SHALL become person `requesters[]` of their funding's application,
with position `principal_investigator`, and SHALL NOT become contributions.

#### Scenario: Requester differs from the current principal investigator
- **GIVEN** a funding with a `requester` participation for person 9311 and a project `principal_investigator` participation for person 9412
- **WHEN** the project is converted
- **THEN** the application lists person 9311 as requester with position `principal_investigator`, and the project contributions list person 9412 with role `principal_investigator`

### Requirement: Organisation roles
Each COA organisation role row SHALL be mapped by role: `funder`, `co_funder` to
application `addressees[]`, and to funding `providers[]` when the funding is effective;
`coordinator`, `beneficiary`, `associated_partner`, `affiliated_entity`, `subcontractor`
to application `requesters[]`; `host_structure`, `managing_structure` to `contributions[]`.

#### Scenario: Funder of a requested funding
- **GIVEN** a `funder` row on a funding with status `requested`
- **WHEN** the project is converted
- **THEN** the organisation is an addressee with position `funder`, and the funding has no provider

#### Scenario: Host structure
- **GIVEN** a `host_structure` row with funding `oscar:activity:2087`
- **WHEN** the project is converted
- **THEN** a contribution with role `host_structure` and `"funding": "oscar:activity:2087"` is emitted

### Requirement: Consortium organisations of effective fundings
When a funding is effective (`granted`, `ongoing`, `completed`, `terminated`), each
`coordinator`, `beneficiary`, `associated_partner`, `affiliated_entity` and
`subcontractor` row SHALL also become a contribution with role = the COA role and
`funding` = the funding's `oscar` identifier.

#### Scenario: Beneficiary of an ongoing funding
- **GIVEN** a `beneficiary` row on a funding with status `ongoing`
- **WHEN** the project is converted
- **THEN** the organisation is an application requester with position `beneficiary` and a project contribution with role `beneficiary`

#### Scenario: Beneficiary of a not granted funding
- **GIVEN** a `beneficiary` row on a funding with status `not_granted`
- **WHEN** the project is converted
- **THEN** the organisation is an application requester only

### Requirement: One contribution per COA row
Each participation and organisation role row SHALL yield its own contribution, whose
`oscar` identifier is the row's `source_key`, even when the same agent and role
already appear through another row.

#### Scenario: Same host structure on two fundings
- **GIVEN** two `host_structure` rows for the same organisation on two fundings
- **WHEN** the project is converted
- **THEN** two contributions are emitted, each with its own `oscar` identifier and `funding`

### Requirement: Funding fields
A funding SHALL carry `identifiers`, `providers`, `application`, and when set `status`
(COA `FundingStatus` unchanged), `name`, `start_date`, `end_date`, and
`monetary_amount` `{value, currency}` with `value` as a decimal string.

#### Scenario: Funding amount
- **GIVEN** a COA funding with `amount` 184300 and `currency` `EUR`
- **WHEN** it is converted
- **THEN** it carries `"monetary_amount": {"value": "184300.00", "currency": "EUR"}`

### Requirement: Funding application
Every funding SHALL carry one `application` with identifier `oscar` =
`<funding source_key>:application`, `addressees`, `requesters`, and `status` derived
from the funding status: `planned` → `in_preparation`, `requested` → `submitted`,
`not_granted` → `rejected`, `granted`, `ongoing`, `completed`, `terminated` → `accepted`;
no `status` when the funding has none.

#### Scenario: Application of a granted funding
- **GIVEN** a funding `oscar:activity:2087` with status `granted`
- **WHEN** it is converted
- **THEN** its application has identifier `oscar:activity:2087:application` and status `accepted`

#### Scenario: Aborted project with accepted funding
- **GIVEN** a project with status `aborted` and a funding with status `completed`
- **WHEN** it is converted
- **THEN** the project status is `aborted` and the application status is `accepted`

#### Scenario: Application without person requester
- **GIVEN** a funding without any `requester` participation
- **WHEN** it is converted
- **THEN** its application is emitted with no person in `requesters[]`

### Requirement: Versioned JSON Schema
The contract SHALL be published in this repository as a JSON Schema carrying a format
version (0.1.0 for this change), with synthetic example messages that validate against
it. Any breaking change to the format SHALL bump the version.

#### Scenario: Example messages are valid
- **WHEN** the example messages are validated against the schema
- **THEN** all of them pass

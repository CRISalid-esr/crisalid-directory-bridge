# Intent: Oscar projects DAG

## Why
crisalid-oscar-adapter (COA) feeds an intermediate database with research
project data. Nothing yet carries that data to the CRISalid knowledge graph (IKG).

## What
A new Airflow DAG in this repo that periodically reads the COA database and
broadcasts its entities to IKG as JSON messages over RabbitMQ.

## Scope
- In: definition of the JSON message format (the contract for the future IKG
  consumer), read-only access to the COA database, change detection
  (created / updated / unchanged / deleted), broadcast.
- Out: the IKG consumer itself, any change to COA or to its schema, any change
  to existing DAGs.

## Inputs
- Source: COA database, schema `coa`, target model version 0.3.0, as documented
  in `docs/coa-target-model.md` of the COA repo (tables in
  `src/coa/target/tables.py`, vocabularies in `src/coa/target/vocab.py`).
- Target: no consumer exists yet. The message format is designed in this change,
  anchored on:
  - the IKG graph model for projects (https://www.esup-portail.org/wiki/spaces/ESUPCRISalid/pages/1676804099/Mod%C3%A9lisation+des+projets);
  - the conventions of the existing structures/people messages (envelope,
    identifiers, language-tagged labels), as shown in the message catalog
    (https://crisalid-esr.github.io/crisalid-deployment/map/message_catalog.html).
- The field-by-field mapping from the COA schema is a required output of the design.

## Constraints
- Follow AGENTS.md conventions.
- All examples and fixtures are synthetic.
- Redis versioning for change detection
- fetch → convert → store → broadcast. One conversion task (not one per field)

## Target JSON (draft, to be discussed before any implementation)

Everything in this section is a proposal. Field names follow the IKG graph
model where it has an attribute, and the COA column name otherwise.

### Principles

1. **The message is already in the target shape.** COA merges funding and
   funding application in one `funding` row; the DAG splits them. IKG never
   sees the merged COA form.
2. **One message per top-level project** (`kind = project`, no `parent_key`),
   carrying the whole project subgraph: parts (work packages, tasks),
   contributions, fundings and their applications. Change detection stays per
   project in Redis.
3. **Full state, not deltas.** An `updated` message replaces the previous state
   of the project subgraph. A nested entity absent from the new message has
   been removed at the source; the consumer is expected to remove it.
4. **Identity is an identifier, as in the existing messages.** No
   `source_system` or `source_key` field: every entity carries an `identifiers`
   list of `{type, value}`. Every COA `source_key` becomes an identifier of
   type `oscar`. See "Identifiers" below. COA's `id` is never emitted.
5. **Persons and organisations are embedded as source entities**: their
   identifiers and their descriptive fields. Matching them to authority
   entities of the graph is IKG's job.
6. **The link to the project is carried by nesting.** A funding nested under a
   project means "this project has this funding, whatever its status". Whether
   the funding is effective is read from `status`, never from its presence.
7. **No document ever leaves the Oscar server.** `file_version` rows are not
   read by the DAG and nothing about them is emitted, including
   `extraction_source_keys`.
8. **Optional fields with no value are omitted** (to be aligned with the
   existing messages).

### Envelope

Same envelope as the existing messages, with a new key:

```json
{
  "projects_event": {
    "type": "created|updated|unchanged|deleted",
    "data": { }
  }
}
```

Routing key, by analogy with the existing directory messages:
`event.projects.project.<action>.batch`.

### Identifiers

Same convention as the people and structures messages: a list of
`{type, value}`.

- **Every COA `source_key` is emitted as an identifier of type `oscar`**, on
  every entity: project, part, funding, contribution, person, organisation.
  It is the stable identity across runs.
- **COA's own `identifiers` are emitted unchanged**, with their COA type:
  `local` where COA says `local`, plus `orcid`, `uai`, `nns`, `siret`,
  `grant_number`, etc.

| Entity | `oscar` identifier | Other identifiers (from COA, unchanged) |
|---|---|---|
| project, part | `oscar:project:1042` | none |
| funding | `oscar:activity:2087` | `local` (the Oscar number, `2025DRI01234`), `grant_number` |
| application | derived: `<funding source_key>:application` | none |
| contribution | `source_key` of the participation or organisation role row | none |
| person (embedded) | `oscar:person:9311` | `local` (institution login), `orcid`, … |
| organisation (embedded) | `oscar:organization:6410` | `uai`, `nns`, `siret`, `local`, … |

`source_system` (`oscar-paris1`) is not emitted.

### Draft message

Values are the invented TIDES example of `coa-target-model.md`.

```json
{
  "projects_event": {
    "type": "created",
    "data": {
      "identifiers": [
        {
          "type": "oscar",
          "value": "oscar:project:1042"
        }
      ],
      "kind": "project",
      "name": "Trade, Identity and Exchange on the Southern Shores. Coastal Communities in Late Antique Gaul",
      "acronym": "TIDES",
      "status": "ongoing",
      "start_date": "2026-01-01",
      "end_date": "2028-12-31",
      "subjects": [
        {
          "scheme": "erc",
          "code": "SH6_3",
          "label": "Archéologie générale, archéométrie, archéologie des paysages"
        }
      ],
      "public_description": {
        "en": "Between the 3rd and 7th c. CE, the harbours of southern Gaul…"
      },
      "internal_description": {},
      "generated_description": {
        "fr": "Le projet TIDES étudie…",
        "en": "The TIDES project studies…"
      },
      "parts": [],
      "contributions": [
        {
          "identifiers": [
            {
              "type": "oscar",
              "value": "oscar:participation:1042:9311:principal_investigator"
            }
          ],
          "contributor": {
            "entity": "person",
            "given_name": "Claire",
            "family_name": "Kervella",
            "identifiers": [
              {
                "type": "oscar",
                "value": "oscar:person:9311"
              },
              {
                "type": "local",
                "value": "ckervella"
              }
            ]
          },
          "role": "principal_investigator",
          "start_date": "2026-01-01",
          "end_date": "2028-12-31"
        },
        {
          "identifiers": [
            {
              "type": "oscar",
              "value": "oscar:activityorganization:5521"
            }
          ],
          "contributor": {
            "entity": "organisation",
            "name": "LARIV : Laboratoire des rivages antiques (UMR 9990)",
            "short_name": "UMR 9990 - LARIV",
            "type_label": "Laboratoire",
            "city": "ARLES",
            "url": "https://lariv.example.org/",
            "identifiers": [
              {
                "type": "oscar",
                "value": "oscar:organization:6410"
              },
              {
                "type": "nns",
                "value": "200012345X"
              },
              {
                "type": "uai",
                "value": "U990"
              }
            ]
          },
          "role": "host_structure",
          "funding": "oscar:activity:2087"
        }
      ],
      "fundings": [
        {
          "identifiers": [
            {
              "type": "oscar",
              "value": "oscar:activity:2087"
            },
            {
              "type": "local",
              "value": "2025DRI01234"
            }
          ],
          "name": "SUBVENTION – TIDES",
          "status": "ongoing",
          "start_date": "2026-01-01",
          "end_date": "2028-12-31",
          "monetary_amount": {
            "value": "184300.00",
            "currency": "EUR"
          },
          "providers": [
            {
              "organisation": {
                "entity": "organisation",
                "name": "Fondation Exemple",
                "identifiers": [
                  {
                    "type": "oscar",
                    "value": "oscar:organization:6415"
                  }
                ]
              },
              "position": "funder"
            }
          ],
          "application": {
            "identifiers": [
              {
                "type": "oscar",
                "value": "oscar:activity:2087:application"
              }
            ],
            "status": "accepted",
            "addressees": [
              {
                "organisation": {
                  "entity": "organisation",
                  "name": "Fondation Exemple",
                  "identifiers": [
                    {
                      "type": "oscar",
                      "value": "oscar:organization:6415"
                    }
                  ]
                },
                "position": "funder"
              }
            ],
            "requesters": [
              {
                "agent": {
                  "entity": "person",
                  "given_name": "Claire",
                  "family_name": "Kervella",
                  "identifiers": [
                    {
                      "type": "oscar",
                      "value": "oscar:person:9311"
                    },
                    {
                      "type": "local",
                      "value": "ckervella"
                    }
                  ]
                },
                "position": "principal_investigator"
              },
              {
                "agent": {
                  "entity": "person",
                  "given_name": "Luca",
                  "family_name": "Ferrandi",
                  "identifiers": [
                    {
                      "type": "oscar",
                      "value": "oscar:person:9412"
                    }
                  ]
                },
                "position": "principal_investigator"
              },
              {
                "agent": {
                  "entity": "organisation",
                  "name": "Université Exemple",
                  "short_name": "Univ. Exemple",
                  "city": "LYON",
                  "identifiers": [
                    {
                      "type": "oscar",
                      "value": "oscar:organization:6412"
                    },
                    {
                      "type": "siret",
                      "value": "12345678900011"
                    },
                    {
                      "type": "uai",
                      "value": "0999999X"
                    }
                  ]
                },
                "position": "coordinator"
              }
            ]
          }
        }
      ]
    }
  }
}
```

### Mapping from COA

**`project`**

| COA column | Message | Note |
|---|---|---|
| `source_key` | `identifiers[]`, type `oscar` | identity |
| `source_system` | not emitted | |
| `parent_key` | nesting under `parts[]` (recursive) | not emitted as a field |
| `kind`, `code`, `name`, `acronym` | same | `name` is a plain string in COA, language unknown |
| `status` | `status` | COA `ProjectStatus`, unchanged |
| `start_date`, `end_date` | same | |
| `subjects` | `subjects[]` | `{scheme, code, label}`; schemes `erc`, `local`, `keyword` |
| `public_description` | `public_description` | language map; displayable |
| `internal_description` | `internal_description` | language map; never for public display |
| `generated_description` | `generated_description` | language map; LLM summary |
| `description` | not emitted | Oscar's own text, often empty (open question 4) |
| `source_status_label` | not emitted | open question 5 |
| `extraction_*` | not emitted | open question 8 for model and date |

**`funding`** (always one project: `project_key` is not null)

| COA column | Message | Note |
|---|---|---|
| `source_key` | `fundings[].identifiers[]`, type `oscar` | identity |
| `name`, `start_date`, `end_date` | same | |
| `status` | `fundings[].status` | COA `FundingStatus`, unchanged |
| `amount`, `currency` | `monetary_amount {value, currency}` | `value` as a decimal string |
| `identifiers` | `fundings[].identifiers[]` | unchanged: `local` (the Oscar number), `grant_number` |

**`participation`**

| COA rows | Message |
|---|---|
| project-level (`principal_investigator`, `project_member`, `project_manager`) | `contributions[]` of the project, with `role`, `start_date`, `end_date` |
| work package rows | `contributions[]` of the part |
| `requester` (the only rows with a `funding_key`) | `fundings[].application.requesters[]`, position `principal_investigator` |

A `requester` row is the principal investigator as COA first saw them on the
funding. It stays when the project's principal investigator changes later, so
the requester and the current `principal_investigator` contribution can be two
different persons. The position is the one held in the application, not a
current role.

**`organisation_role`**

| COA role | Message |
|---|---|
| `funder`, `co_funder` | `application.addressees[]` always; `fundings[].providers[]` when the funding is effective; `position` = the COA role |
| `coordinator`, `beneficiary`, `associated_partner`, `affiliated_entity`, `subcontractor` | `application.requesters[]`, `position` = the COA role |
| `host_structure`, `managing_structure` | `contributions[]` of the project, `role` = the COA role, with `funding` (the funding's `oscar` identifier) kept for traceability |

**Not read at all:** `file_version`, and everything in schema `coa_internal`.

### Funding status: what the DAG emits

`funding.status` is the COA `FundingStatus`, passed through unchanged.
`application.status` is derived from it, so that COA stays the single source
of truth.

| COA status | `funding.status` | `application.status` | `providers[]` |
|---|---|---|---|
| `planned` | `planned` | `in_preparation` | no |
| `requested` | `requested` | `submitted` | no |
| `not_granted` | `not_granted` | `rejected` | no |
| `granted` | `granted` | `accepted` | yes |
| `ongoing` | `ongoing` | `accepted` | yes |
| `completed` | `completed` | `accepted` | yes |
| `terminated` | `terminated` | `accepted` | yes |

**An application is emitted for every funding**, whatever its status. It is
where the funders (addressees) and the consortium organisations (requesters)
are attached.

- Person requesters are optional: they are present only when COA holds
  `requester` rows for the funding. An application without any person
  requester is valid.
- COA holds no request date, so `application.date` of the graph model cannot be
  fed from this source.

### Reading COA

- Read-only, schema `coa` only.
- Check `coa.coa_meta.model_version` at fetch and fail the run on a version the
  DAG was not written for.
- Rows with `deleted_at` set are excluded from the project document. A
  top-level project with `deleted_at` set yields a `deleted` event.
- Proposed: full read at each run (about 600 projects, 625 fundings, 1800
  organisation roles), change detection left to Redis versioning. COA's
  `updated_at` cursor stays available as a later optimisation; it would need
  resolving which projects a changed funding, person or organisation affects.

### Expected mapping to the graph (informative, normative version belongs to IKG)

| JSON path | Graph |
|---|---|
| `data` | `(:Project)` |
| `data.subjects[]` (scheme `erc`) | `-[:HAS_SUBJECT]->(:Concept:ErcDiscipline)` |
| `parts[]` (recursive) | `(:Project:WorkPackage\|Task)-[:IS_PART_OF]->(:Project)` |
| `contributions[]` | `(agent)-[:HAS_CONTRIBUTION]->(:Contribution:ProjectContribution)-[:HAS_TARGET]->(project or part)` |
| `fundings[]` | `(:Project)-[:FUNDED_BY]->(:Funding)` |
| `fundings[].providers[]` | `(:Organisation)-[:PROVIDES]->(:Funding)` |
| `fundings[].application` | `(:FundingApplication)-[:REQUESTS]->(:Funding)` |
| `application.requesters[]` | `(agent)-[:IS_REQUESTER_IN {position}]->(:FundingApplication)` |
| `application.addressees[]` | `(:Organisation)-[:IS_ADDRESSEE_OF {position}]->(:FundingApplication)` |

The graph model has no attribute yet for the three descriptions, and `oscar`
is a new identifier type for IKG (projects, fundings, persons, organisations);
both are changes on the IKG side. Calls and call axes are not in COA and are out of this
change.

### Contract artefacts

- A JSON Schema for `projects_event`, versioned in this repo, with synthetic
  example messages. DAG tests validate the conversion output against it; IKG
  can reuse the same files as consumer fixtures.
- A format version, carried by the schema, bumped on any breaking change.

### Open questions (to settle in the format discussion)

1. **`application.status` values.** `in_preparation`, `submitted`, `rejected`,
   `accepted` are a proposal; the wiki also mentions "abandoned".
2. **Consortium organisations.** Coordinators, beneficiaries, partners and
   subcontractors are application requesters. Should they also become project
   contributions once the funding is effective?
3. **Project `name`.** Plain string as in COA, or language-tagged like the
   existing labels (and then with which language)?
4. **Descriptions.** Language maps as in COA, or the list shape of the existing
   language-tagged literals? Is Oscar's own `description` emitted as a fourth
   field or dropped?
5. **Oscar labels.** Are `source_status_label` and `source_role_label` emitted
   for display, or kept out?
6. **Organisation roles per funding.** One contribution per COA row (as
   drafted, stable keys, possible repeats when a project has several fundings),
   or one per organisation and role at project level?
7. **Persons and organisations.** Embedded in each project message (as
   drafted, self-contained, a renamed organisation re-emits its projects), or
   their own message types referenced by key?
8. **Generated description provenance.** Emit `extraction_model` and
   `extracted_at` beside `generated_description`?
9. **`planned_hours`** on work package participations has no place in the
    graph model: drop it, or carry it?
10. **Person `local` value.** The catalog example uses an eppn
    (`mlefebvre@univ-example.fr`); COA holds a login (`ckervella`). Matching
    with the people already in the graph needs the same value on both sides.
11. **Uniqueness without `source_system`.** An `oscar` value such as
    `oscar:project:1042` is unique for one Oscar instance. If two instances
    ever feed the same graph, the value needs the instance in it.
12. **Other identifier types.** COA allows `vat` and `duns` for organisations,
    which IKG's `OrganizationIdentifierType` does not know.

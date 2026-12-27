# Working in this repository

Read [`.github/AGENTS.md`](.github/AGENTS.md) first. It is the authority on standards and workflow, and it
links the technical conventions. [`docs/CONVENTIONS.md`](docs/CONVENTIONS.md) has the patterns this code
holds. This page only says where the documentation lives and what to keep in step with a change.

## Where documentation lives

| Kind | Where |
|---|---|
| Overview, features, quick start, guide list | [`README.md`](README.md) |
| Index of every page | [`docs/README.md`](docs/README.md) |
| How to do one task | [`docs/guides/`](docs/guides/), one page per topic |
| Guarantees and their limits | [`docs/CONTRACT.md`](docs/CONTRACT.md) |
| Executors, transactions, the schema files | [`docs/DATABASE.md`](docs/DATABASE.md) |
| Enqueue recipes | [`docs/COOKBOOK.md`](docs/COOKBOOK.md) |
| Read APIs, direct SQL, the operator API's routes, database upgrades | [`docs/INTEGRATING.md`](docs/INTEGRATING.md) |
| Symptoms and incident procedures | [`docs/RUNBOOK.md`](docs/RUNBOOK.md) |
| Sizing, and the measurements behind it | [`docs/TUNING.md`](docs/TUNING.md), [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) |
| Release changes, compatibility policy | [`docs/UPGRADING.md`](docs/UPGRADING.md), [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md) |
| Building, testing and releasing this repository | [`docs/DEVELOPING.md`](docs/DEVELOPING.md) |
| CLI and config file | [`cmd/flywheel/README.md`](cmd/flywheel/README.md) |
| OpenTelemetry package | [`flywheelotel/README.md`](flywheelotel/README.md) |
| API reference | godoc on the exported symbols: [`flywheel.go`](flywheel.go) forwards to `internal/core` and `internal/node` |

Most files under `.github/`, `CONTRIBUTING.md` and `tech-conventions/` among them, are synced from another repository, and
a sync replaces an edit made here. What is specific to this project goes in `docs/`.

## When you change X, update Y

| Change | Update |
|---|---|
| Public API or behavior | Its page in `docs/guides/`; `docs/UPGRADING.md` if a caller must act; `docs/COMPATIBILITY.md` if the policy or what it covers changes; `docs/CONTRACT.md` if a guarantee moves |
| A config key or CLI flag | `cmd/flywheel/README.md`, `cmd/flywheel/flywheel.example.yaml`, and [`docs/guides/local-daemon.md`](docs/guides/local-daemon.md) |
| The schema or an index | `docs/DATABASE.md` and [`docs/guides/schema-setup.md`](docs/guides/schema-setup.md); follow [Changing the schema](docs/CONVENTIONS.md#changing-the-schema) |
| An `opsapi` route or type | `opsapi/openapi.json` by its generator (below), never by hand; [`docs/guides/operator-api.md`](docs/guides/operator-api.md) and the routes in `docs/INTEGRATING.md` |
| A metric or log line | [`docs/guides/observability.md`](docs/guides/observability.md), `docs/RUNBOOK.md`, and the dashboard in `docs/dashboards/`; `flywheelotel/README.md` for its metrics |
| A feature | The feature list in `README.md` |
| An example program | The Examples list in `docs/README.md`, and the count in both READMEs |
| A logo, diagram or icon | `internal/brand`, which draws `.github/IMAGES/`: see [Brand](docs/CONVENTIONS.md#brand) |
| A README figure, or the benchmark behind it | Both: `internal/docstest/readme_test.go` compares them |
| A job state, or how a lease, a group's end, an election or a transaction works | The Mermaid diagram on its page, which no test checks |
| A new, renamed or deleted page | `docs/README.md`; for a guide, also the guide list in `README.md` |
| The order of the guides | The list in `README.md`, and each guide's "Next" link, which follow the same order |

Regenerate the operator API's document, then read the diff:

```bash
FLYWHEEL_UPDATE_GOLDEN=1 go test -run TestOpenAPIDocumentIsCurrent ./opsapi/
```

Every page opens with the logo, linked to `README.md`: copy the header of a page in the same folder. A page a tool
writes is listed in `generatedPages` in `internal/docstest/docs_index_test.go` instead.

## Checking the docs

```bash
COHESION_SKIP_LINT=1 ./scripts/cohesion-check.sh             # links and anchors, voice, hygiene, godoc, examples
go test ./internal/docstest/                                 # index, guide order, headers, quick start, marked Go blocks
go test -run 'SchemaGuide' ./internal/core/                  # table and index counts in the schema guide
go test -run 'TestDocumentedConfigsLoad' ./cmd/flywheel/     # yaml blocks in the docs
```

To have a guide's Go block compiled, put `<!-- snippet:NAME -->` on the line before it and the same code
between `// snippet:NAME` and `// end snippet` in the page's test file, in [`internal/docstest/`](internal/docstest/), named `guide_some_page_test.go` for
`docs/guides/some-page.md`. `contract_test.go`, `cookbook_test.go`, `database_test.go`, `integrating_test.go`,
`runbook_test.go` and `upgrading_test.go` do the same for the pages directly under `docs/`. `readme_test.go` does it for the README, whose quick start it also builds and runs. Indent a
marked block with four spaces.

## Building, testing, linting

```bash
go build ./...
magex format:fix
magex lint
magex vet
magex test
magex test:race
```

PostgreSQL tests need the `integration` build tag and a database; the load harness needs `loadtest`.
[Verifying cohesion](docs/CONVENTIONS.md#verifying-cohesion) has those commands and the full gate.

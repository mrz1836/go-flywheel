<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Working on the repository

How to build, test and release go-flywheel itself. [Contributing](../.github/CONTRIBUTING.md) says how to propose a
change, and [Conventions](CONVENTIONS.md) has the patterns the code holds.

<br>

## Build commands

The project builds with [MAGE-X](https://github.com/mrz1836/mage-x). Install it, then list its
commands:

```bash
go install github.com/mrz1836/mage-x/cmd/magex@latest
magex help
```

The ones you need most:

```bash
magex format:fix
magex lint
magex test         # fast
magex test:race    # slower, with the race detector
magex bench
magex deps:update  # Go modules, linters and related tools
```

[Verifying cohesion](CONVENTIONS.md#verifying-cohesion) has the full gate, to run before a pull request.

### What CI runs

[GitHub Actions](https://github.com/mrz1836/go-flywheel/actions) runs the tests of every pull request in three jobs,
side by side and with the race detector:

| Job | What it runs | Workflow |
|---|---|---|
| `Test (Linux)` | Every test that needs no PostgreSQL | [`fortress.yml`](../.github/workflows/fortress.yml) |
| `PostgreSQL 18` | Every test that needs PostgreSQL, chosen by `Postgres` or `PG` in its name | [`integration-postgres.yml`](../.github/workflows/integration-postgres.yml) |
| `Outages and load` | The tests that stop the server or kill workers, and the load harness's own | [`integration-postgres.yml`](../.github/workflows/integration-postgres.yml) |

On a pull request from a fork, the first job doesn't run, and `PostgreSQL 18` runs its tests too.

To run the PostgreSQL tests yourself, on any PostgreSQL 18 you can create schemas in:

```bash
docker run -d --name flywheel-test -e POSTGRES_PASSWORD=flywheel -p 5432:5432 postgres:18-alpine
export FLYWHEEL_TEST_DATABASE_URL="postgres://postgres:flywheel@localhost:5432/postgres?sslmode=disable"
go test -tags=integration -race -run 'Postgres|PG' ./...
```

Without `FLYWHEEL_TEST_DATABASE_URL` they skip themselves. To make that a failure, set `FLYWHEEL_REQUIRE_POSTGRES=1`.

### Where a test goes

- **Beside the code it tests,** for anything in a package of its own.
- **[`internal/apitest`](../internal/apitest)** for the runtime as a program sees it, through the root package's API:
  crashes, outages, the election, wake-ups.
- **[`internal/docstest`](../internal/docstest)** for what holds the documentation to the code.

The root keeps only the package's examples, which Go's documentation needs beside it, and the tests of its exports and
its imports.

<br>

## Load harness

[`loadtest/`](../loadtest/) measures the hot paths on a real PostgreSQL. It has its own build tag, so
an ordinary `go test ./...` leaves it out:

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"
go test -tags=loadtest -run='^$' -bench='BenchmarkClaim100k|BenchmarkEnqueue100k' -benchtime=1x ./loadtest/
```

<br>

## Pre-commit hooks

The hooks run the formatting, linting and tests [AGENTS.md](../.github/AGENTS.md) defines before every commit. Their
settings are the env files in [`.github/env/`](../.github/env/README.md):

```bash
go install github.com/mrz1836/go-pre-commit/cmd/go-pre-commit@latest
go-pre-commit install
```

<br>

## Workflows

The workflows are driven by the same env files, with no YAML to edit.
[All workflows](../.github/docs/workflows.md) lists them, and [Repository features](../.github/docs/repository-features.md) lists the rest of the tooling.

<br>

## Releases

Releases are built by [goreleaser](https://github.com/goreleaser/goreleaser) from [.goreleaser.yml](../.goreleaser.yml).
A maintainer creates and pushes the tag, and the release workflow publishes the binaries with their checksums:

```bash
magex version:bump bump=patch branch=master push
```

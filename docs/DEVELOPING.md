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

[GitHub Actions](https://github.com/mrz1836/go-flywheel/actions) runs the tests of every pull request that changes more
than documentation. Three jobs share them, side by side and with the race detector:

| Job | What it runs | Workflow |
|---|---|---|
| `Test (Linux …)` | Every test that needs no PostgreSQL | [`fortress.yml`](../.github/workflows/fortress.yml) |
| `PostgreSQL 18` | Every test that needs PostgreSQL, chosen by `Postgres` or `PG` in its name | [`integration-postgres.yml`](../.github/workflows/integration-postgres.yml) |
| `Outages and load (PostgreSQL 18)` | The tests that restart, stop or pause the server, and the load harness's | [`integration-postgres.yml`](../.github/workflows/integration-postgres.yml) |

One PostgreSQL test runs in no job, because it needs a connection pooler. To run it, set `FLYWHEEL_TEST_POOLER_URL`
([what it takes](CONVENTIONS.md#crash-and-outage-tests-kill-a-real-process-not-a-context)).

On a pull request from a fork, `Test (Linux …)` is skipped, and `PostgreSQL 18` runs its tests as well as its own.

To run the PostgreSQL tests yourself, use any PostgreSQL 18 server where you can create schemas, such as this one:

```bash
docker run -d --name flywheel-test -e POSTGRES_PASSWORD=flywheel -p 5432:5432 postgres:18-alpine
export FLYWHEEL_TEST_DATABASE_URL="postgres://postgres:flywheel@localhost:5432/postgres?sslmode=disable"
go test -tags=integration -race -count=1 -run 'Postgres|PG' ./...
```

Without `FLYWHEEL_TEST_DATABASE_URL` they skip themselves, and `go test` still prints `ok`. To make that a failure, set
`FLYWHEEL_REQUIRE_POSTGRES=1`.

### Where a test goes

- **Beside the code it tests,** for anything in a package of its own.
- **[`internal/apitest`](../internal/apitest)** for the runtime as a program sees it, through the root package's API:
  crashes, clean stops, outages, the election, wake-ups.
- **In a `*_pg_test.go` file** in either place, if it needs PostgreSQL, under a name that ends in `Postgres`
  ([why](CONVENTIONS.md#the-postgres-test-mirror-_pg_testgo-testpostgres)).
- **[`internal/docstest`](../internal/docstest)** for what holds the documentation to the code.

A helper that the tests of several packages share goes in [`internal/testkit`](../internal/testkit). One that helps a
program test its own jobs goes in [`flywheeltest`](../flywheeltest), which is public.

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

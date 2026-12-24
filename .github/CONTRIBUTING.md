# 🤝 Contributing Guide

Thanks for taking the time to contribute! This project thrives on clear, well-tested, idiomatic Go code. Here's how you can help:

<br/>

## 📦 How to Contribute

1. Fork the repo.
2. Create a new branch.
3. Install the [pre-commit hooks](https://github.com/mrz1836/go-pre-commit).
4. Commit *one feature per commit*.
5. Write tests.
6. Open a pull request with a clear list of changes.

More info on [pull requests](http://help.github.com/pull-requests/).

<br/>

## 🧪 Testing

All tests follow standard Go patterns. We love:

* ✅ [Go Tests](https://golang.org/pkg/testing/)
* 📘 [Go Examples](https://golang.org/pkg/testing/#hdr-Examples)
* ⚡ [Go Benchmarks](https://golang.org/pkg/testing/#hdr-Benchmarks)

Tests should be:

* Easy to understand
* Focused on one behavior
* Fast

This project aims for >= **90% code coverage**. Every code path must be tested to
keep the Codecov badge green and CI passing.

<br/>

## 🧹 Coding Conventions

We follow [Effective Go](https://golang.org/doc/effective_go.html), plus:

* 📖 [godoc](https://godoc.org/golang.org/x/tools/cmd/godoc)
* 🧼 [golangci-lint](https://golangci-lint.run/)

Format your code with `gofmt`, lint with `golangci-lint`, and keep your diffs minimal.

<br/>

## 🛠️ Working on the Repository

**Build commands.** The project builds with [MAGE-X](https://github.com/mrz1836/mage-x). Install it, then list its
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

The tests run on [GitHub Actions](https://github.com/mrz1836/go-flywheel/actions)
([configuration](workflows/fortress.yml)), and the integration suite runs there on PostgreSQL 18
([configuration](workflows/integration-postgres.yml)). [Verifying cohesion](../docs/CONVENTIONS.md#verifying-cohesion)
has the commands to run that suite, and the full gate, yourself.

**Load harness.** [`loadtest/`](../loadtest/) measures the hot paths on a real PostgreSQL. It has its own build tag, so
an ordinary `go test ./...` leaves it out:

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"
go test -tags=loadtest -run='^$' -bench='BenchmarkClaim100k|BenchmarkEnqueue100k' -benchtime=1x ./loadtest/
```

**Pre-commit hooks** run the formatting, linting and tests [AGENTS.md](AGENTS.md) defines before every commit. Their
settings are the env files in [`.github/env/`](env/README.md):

```bash
go install github.com/mrz1836/go-pre-commit/cmd/go-pre-commit@latest
go-pre-commit install
```

**Workflows** are driven by the same env files, with no YAML to edit. [All workflows](docs/workflows.md) lists them, and
[Repository features](docs/repository-features.md) lists the rest of the tooling.

**Releases** are built by [goreleaser](https://github.com/goreleaser/goreleaser) from [.goreleaser.yml](../.goreleaser.yml).
A maintainer creates and pushes the tag, and the release workflow publishes the binaries with their checksums:

```bash
magex version:bump bump=patch branch=master push
```

<br/>

## 📚 More Guidance

[Code standards](CODE_STANDARDS.md) and [the patterns this library holds](../docs/CONVENTIONS.md) say how the code is
written.

For detailed workflows, commit standards, branch naming, PR templates, and more—read [AGENTS.md](./AGENTS.md). It’s the rulebook.

<br/>

Let’s build something great. 💪

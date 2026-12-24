<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# The local daemon

How to run your scripts, build tasks and HTTP calls as durable scheduled jobs from a config file, with no Go of
your own.

<br>

## Running the daemon

The [`flywheel` CLI](../../cmd/flywheel/README.md) runs the runtime as a local daemon over a SQLite file or a
PostgreSQL database. [Install it](../../cmd/flywheel/README.md#install), write a `flywheel.yaml` with the
schedules you want ([below](#declaring-schedules)), and run it from the file's directory:

```bash
flywheel doctor    # validate the config and create or upgrade the schema
flywheel serve     # run the runners and the scheduler until Ctrl+C
```

In a terminal, `serve` starts with a short banner and logs in a format made for reading, `log.format: pretty`. As a
service, or with its output in a file, it logs plain `text`; set `log.format` to `text` or `json` to choose one
everywhere ([In a terminal](../../cmd/flywheel/README.md#in-a-terminal)).

From another terminal, inspect it:

```bash
flywheel status    # queue health, schedules, recent failures
flywheel jobs ls   # the jobs, newest first
```

With no config, `flywheel` uses a SQLite file in your user config directory and no schedules.

<br>

## Declaring schedules

Declare your jobs in `flywheel.yaml`. Each run is retried on failure and recorded with its output. Pick the
worker that matches what you run: `shell` (a script file or an inline snippet), `python` (a script, a `-m`
module, or a `-c` snippet), `mage` (magex/mage build targets), `exec` (any command), or `http` (a URL):

```yaml
db:
  sqlite: ~/.local/state/flywheel/flywheel.db

schedules:
  - slug: nightly-maintenance      # a shell script; it needs no executable bit
    every: 24h
    worker: shell
    shell:
      script: /usr/local/bin/maintenance.sh
      args: ["--verbose"]
      timeout_seconds: 600

  - slug: hourly-sync              # a Python script, run with python3, or python
    cron: "0 * * * *"
    worker: python
    python:
      script: /opt/scripts/sync.py
      args: ["--since=1h"]

  - slug: repo-deps-update         # magex/mage build targets
    every: 24h
    worker: mage
    mage:
      targets: ["deps:update"]     # e.g. ["test"], ["lint"], ["version:bump", "push=true"]
      dir: /Users/me/projects/my-repo

  - slug: gateway-healthcheck      # call a URL
    cron: "*/5 * * * *"
    worker: http
    http:
      url: https://gateway.internal/healthz
    overlap: skip                  # hold a check back while the last one is still running
    catch_up: latest               # after downtime, run one check, not every missed one
```

The file is the source of truth: `serve` applies it on every start, disables the schedules it does
not name, and re-creates a declared schedule deleted while it runs. To stop one until further notice, use
`flywheel schedule pause`, which survives a restart.

Each command's stdout, stderr and exit code are stored with its run: `flywheel jobs inspect <id>` shows them.

The [CLI README](../../cmd/flywheel/README.md) has every command, [every setting](../../cmd/flywheel/README.md#configuration),
timeouts, stopping, and the macOS launchd setup. To do the same from Go,
[examples/local-tasks](../../examples/local-tasks) registers the shell, python and mage workers and schedules
the shell one.

<br>

---

**Next: [Enqueueing](enqueueing.md)** · [All documentation](../README.md) · Related: [Periodic jobs](periodic-jobs.md), [Schema setup](schema-setup.md)

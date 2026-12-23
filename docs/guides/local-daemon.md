# The local daemon

How to run your scripts, build tasks and HTTP calls as durable scheduled jobs from a config file, with no Go of
your own.

<br>

## Running the daemon

The [`flywheel` CLI](../../cmd/flywheel/README.md) runs the runtime as a local daemon over a SQLite file
(zero-ops) or Postgres, and replaces cron with durable scheduled jobs — no custom Go required.
Grab the prebuilt binary for your platform from the
[releases page](https://github.com/mrz1836/go-flywheel/releases) and install it to `~/.local/bin`
so `flywheel update` can keep it current (see [Install](../../cmd/flywheel/README.md#install)):

```bash
flywheel migrate   # stand up the schema
flywheel serve     # run runner + scheduler until Ctrl+C
flywheel jobs ls   # inspect the queue
```

<br>

## Declaring schedules

Declare your jobs in `flywheel.yaml` — each run is retried, audited, and overlap-protected,
strictly better than a crontab line. Pick the worker that matches what you run locally: `shell`
(a `.sh` file or inline snippet), `python` (a script, `-m` module, or `-c` snippet), `mage`
(magex/mage build targets), `exec` (any binary), or `http` (call a URL):

```yaml
schedules:
  - slug: nightly-maintenance      # a shell script — file or inline, no +x needed
    every: 24h
    worker: shell
    shell:
      script: /usr/local/bin/maintenance.sh
      args: ["--verbose"]
      timeout_seconds: 600

  - slug: hourly-sync              # a Python script — resolves python3, then python
    cron: "0 * * * *"
    worker: python
    python:
      script: /opt/hermes/sync.py
      args: ["--since=1h"]

  - slug: repo-deps-update         # magex/mage targets — the Go-native task runner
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
```

The file is the source of truth: `serve` applies it on every start, disables the schedules it does
not name, and re-creates a declared schedule deleted while it runs. Every run's stdout, stderr, and
exit code are captured to the `job_runs` audit trail — inspect them with `flywheel jobs inspect <id>`. Prefer to wire it from Go? The
[examples/local-tasks](../../examples/local-tasks) program registers the shell, python, and mage
workers and schedules one of each. See the [CLI README](../../cmd/flywheel/README.md) for every
command, the config reference, and the macOS launchd setup.

<br>

---

[All documentation](../README.md) · Related: [Periodic jobs](periodic-jobs.md), [Schema setup](schema-setup.md)

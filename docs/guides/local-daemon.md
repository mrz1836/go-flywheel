<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# The local daemon

How to run your scripts, build tasks and HTTP calls as durable scheduled jobs from a config file, with no Go of
your own, and how to give them a password or a token.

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

## Secrets

A schedule's settings are stored in the job database, once with the schedule and again with each job. So a password or
a token goes under `secrets:`, and the schedule names it as `${secret:NAME}`:

```yaml
secrets:
  api_token: {env: API_TOKEN}
  db_password: {file: /run/secrets/db_password}

schedules:
  - slug: hourly-sync
    every: 1h
    worker: shell
    shell:
      script: /opt/sync.sh           # reads "$DB_PASSWORD"
      env: {DB_PASSWORD: "${secret:db_password}"}

  - slug: push-report
    every: 24h
    worker: http
    http:
      url: https://reports.example.com/push
      headers: {Authorization: "Bearer ${secret:api_token}"}
```

The database, the logs and the operator API hold the name. The worker reads the value when an attempt starts, so an
attempt uses a file as it is then, and a retry or a replay uses today's value.

**Where the value is.** Set exactly one of these. A name is 1 to 64 letters, digits, `_` or `-`.

| Key | The value is |
|---|---|
| `env` | In a variable of the daemon's own environment, which is fixed while the daemon runs |
| `file` | In a file: an absolute path, or one that starts with `~/`, which is the daemon's `$HOME`. It must be a regular file of at most 64 KiB |
| `value` | The text itself, for a config file that is already private |

One newline at the end of a value is dropped, wherever it comes from.

A service inherits almost no environment, so under launchd or systemd a `file` is simpler than an `env`.

**Where a reference works:** in the values of `env`, in `stdin`, and in an `http` schedule's `url`, `headers` and `body`.
It can be a part of a longer text, as above. It doesn't work in `args`, `command`, `script`, `inline` or `targets`,
because every user of the machine can read a command line: pass the secret through `env`, and use the variable in the
script. Nor is `runtime.env_allowlist` a way to pass one, since every command of every schedule gets what it names.

- **Put it in quotes in the one-line `{…}` style,** as above. There, a `{` without quotes starts a map of its own, and
  YAML's error names the line above.
- **A value goes in as it is written.** For a `url`, store it percent-encoded: a `/`, `#`, `?` or `@` as it is can change
  where the request goes. In a JSON `body`, it needs JSON's escapes.
- **A whole URL can be a secret:** `url: "${secret:webhook_url}"`. When only its last part is secret, declare that part
  alone, as in `url: "https://hooks.example.com/${secret:webhook_key}"`. An error then shows the rest of the address, and
  [the masking](run-output-and-logs.md#masking-secrets) finds the key wherever it is printed.
- **HTTP Basic needs the encoded text.** Store what `printf '%s' 'user:password' | base64 | tr -d '\n'` prints, and
  write `Authorization: "Basic ${secret:reports_login}"`.
- **`$${secret:` writes `${secret:` itself,** in a field where a reference works.

**What is refused.** `serve` doesn't start, and `doctor` fails, when a schedule:

- names a secret the file doesn't declare, in a field where a reference works;
- names one the file does declare, in a field where a reference doesn't work;
- has a plain `Authorization`, `Proxy-Authorization` or `Cookie` header;
- has a plain `env` value under a name that ends in `TOKEN`, `SECRET`, `PASSWORD`, `PASSWD`, `API_KEY`, `SECRET_KEY` or
  `SECRET_ACCESS_KEY`;
- has a password in its `url`, as in `https://user:password@host`;
- has a header or a variable with its value stuck to its name, as `{DB_PASSWORD text}` and `{DB_PASSWORD:text}` do. A
  colon and a space go between the two.

Upper and lower case are the same, an empty value passes, and so does a text with a reference in it. If one of those
names holds no secret, declare it with `value` all the same. `doctor` also prints a note for a place that only seems to
hold one, such as an `X-Api-Key` header, a `DATABASE_URL` with a password in it, or `--token=` in `args`.

Every other command works on a file with a schedule that `serve` refuses, so you can still cancel a job with it. A
mistake in the `secrets:` key itself, such as a `file` that is no absolute path, stops them all.

`flywheel enqueue` and `flywheel schedule add` check none of this. They store what you write, so use a reference there
too:

```bash
flywheel enqueue http '{"url": "https://reports.example.com/push", "headers": {"Authorization": "Bearer ${secret:api_token}"}}'
```

**When a value can't be read,** `serve` starts and logs a warning. A job that needs the value fails that attempt with the
reason, `shell: secret "db_password": file not found`, and is retried
([what to do](../RUNBOOK.md#symptom-a-secret-cant-be-read)).

**Who can use a secret.** Whoever may enqueue a job may use every declared secret, and an `http` job can send it
anywhere. Declare only what the daemon's jobs need.

**With several processes,** each one that runs jobs needs the `secrets:` key and the values. One that runs only the
scheduler needs the key alone.

A value that a command prints or a server sends back is replaced with `[secret:NAME]` before it is stored.
[Masking secrets](run-output-and-logs.md#masking-secrets) has the forms it finds, and its limits.

<br>

---

**Next: [Enqueueing](enqueueing.md)** · [All documentation](../README.md) · Related: [Periodic jobs](periodic-jobs.md), [Schema setup](schema-setup.md)

<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# The local daemon

How to run your scripts, build tasks and HTTP calls as durable scheduled jobs from a config file, with no Go of
your own, how to give them a password or a token, and how to change them while the daemon runs.

<br>

## Contents

- [Running the daemon](#running-the-daemon)
- [Declaring schedules](#declaring-schedules)
- [Secrets](#secrets)
- [Reloading](#reloading)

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

**Up to four jobs run at once,** or four of each queue on PostgreSQL, so a nightly backup doesn't hold up a health check.
`runtime.concurrency` sets another number, and 1 runs them one after another ([Runners and
queues](../../cmd/flywheel/README.md#runners-and-queues)).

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
    cron: "0 2 * * *"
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
    catch_up: none                 # after downtime, wait for the next check
```

A schedule sets either `cron` or `every`. A `cron` first runs at its next time, in `serve`'s local zone unless it names
another, as in `cron: "CRON_TZ=America/New_York 0 2 * * *"`
([Time zones and clock changes](periodic-jobs.md#time-zones-and-clock-changes)). An `every` is a second or longer, and
first runs one interval after it is added. To try a schedule right away, run `flywheel schedule trigger <slug>` once
`serve` has read the file.

**A schedule never runs beside itself.** A run that comes due while the last one is still waiting, running or being
retried is left out, and `flywheel schedule trigger` is refused meanwhile. After downtime a schedule that missed runs does
one. When each run is work of its own, such as one import for each hour, set `max_catch_up` to the most you want made up
for: those runs may then go side by side. `overlap` and `catch_up` say the rest
([Slow runs and downtime](../../cmd/flywheel/README.md#slow-runs-and-downtime)). No schedule in the file can have [an
expiry](expiring-jobs.md): a run that waits for a free slot starts however late it is.

**To keep jobs that you enqueue by hand from running all at once,** put them under a [limit](limits-and-admission.md): give it a
rule with `flywheel limits set uploads --max-concurrent 2`, and name it with `flywheel enqueue … --limit-key uploads`. No
schedule in the file can name one.

The file is the source of truth: `serve` applies it on every start and [reload](#reloading), disables the schedules it
does not name, and re-creates a declared schedule deleted while it runs. To stop one until further notice, use
`flywheel schedule pause`, which outlasts both. To remove one for good, take it out of the file and reload first, then
delete its row with `flywheel schedule rm <slug>`.

Each command's stdout, stderr and exit code are stored with its run: `flywheel jobs inspect <id>` shows them.

The [CLI README](../../cmd/flywheel/README.md) has every command, [every setting](../../cmd/flywheel/README.md#configuration),
timeouts, stopping, and how to run the daemon under launchd or systemd. To do the same from Go,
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
      method: POST
      url: https://reports.example.com/push
      headers: {Authorization: "Bearer ${secret:api_token}"}
```

The database, the logs and the operator API hold the name. The worker reads the value when an attempt starts, so an
attempt uses a file as it is then, and a retry or a replay uses today's value.

**Where the value is.** Set exactly one of these. A name is 1 to 64 letters, digits, `_` or `-`.

| Key | The value is |
|---|---|
| `env` | In a variable of the daemon's own environment, which is fixed while the daemon runs |
| `file` | In a file: an absolute path, or one that starts with `~/`, which is the daemon's `$HOME`. It must be a regular file of at most 64 KiB. Only the daemon's user should be able to read it |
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
- **A request that holds a secret follows no redirect to another scheme, host or port,** `http` to `https` on the same
  host included. The attempt fails, and its error names the origin to put in the `url`, unless the `url` takes its host
  from a secret.
- **`$${secret:` writes `${secret:` itself,** in a field where a reference works.

**When a value can't be read,** `serve` starts and logs a warning. A job that needs the value fails that attempt with the
reason, `shell: secret "db_password": file not found`, and is retried
([what to do](../RUNBOOK.md#symptom-a-secret-cant-be-read)).

**Who can use a secret.** Whoever may enqueue a job may use every declared secret, and an `http` job can send it
anywhere. Declare only what the daemon's jobs need.

**With several processes,** each one that runs jobs needs the `secrets:` key and the values. One that runs only the
scheduler needs the key alone.

A value that a command prints or a server sends back is replaced with `[secret:NAME]` before it is stored.
[Masking secrets](run-output-and-logs.md#masking-secrets) has what it finds, and its limits.

### What is refused

`serve` doesn't start, and `doctor` fails, when a schedule:

- names a secret the file doesn't declare, in a field where a reference works;
- names one the file does declare, in a field where a reference doesn't work;
- has a reference that is written wrong: `${secret:}`, say, or `${secrets:NAME}` for a secret the file declares;
- has a plain `Authorization`, `Proxy-Authorization` or `Cookie` header;
- has a plain `env` value under a name that ends in `TOKEN`, `SECRET`, `PASSWORD`, `PASSWD`, `API_KEY`, `SECRET_KEY` or
  `SECRET_ACCESS_KEY`;
- has a password in its `url`, as in `https://user:password@host`;
- has a header or a variable with its value stuck to its name, as `{DB_PASSWORD text}` and `{DB_PASSWORD:text}` do. A
  colon and a space go between the two.

Upper and lower case are the same, an empty value passes, and so does a text with a reference in it. If one of those
names holds no secret, declare it with `value` all the same. Once nothing is refused, `doctor` also prints a note for each
place that only seems to hold a secret, such as an `X-Api-Key` header, a `DATABASE_URL` with a password in it, or
`--token=` in `args`.

Only `serve` and `doctor` refuse these, so `flywheel jobs cancel`, say, still works with the file. A mistake in the
`secrets:` key itself, such as a `file` that is no absolute path, stops every command.

`flywheel enqueue` and `flywheel schedule add` check nothing. They store what you write, so use a reference there too:

```bash
flywheel enqueue http '{"url": "https://reports.example.com/push", "method": "POST", "headers": {"Authorization": "Bearer ${secret:api_token}"}}'
```

<br>

## Reloading

A daemon that a service manager runs takes a changed `flywheel.yaml` without a restart. Send it a SIGHUP: it reads the
file again, checks all of it, and applies it. A file that `serve` would not start with changes nothing.

**Don't send one to a `serve` in a terminal.** There a SIGHUP means that the terminal has closed, so `serve` stops. To try
a reload without a service manager, start `serve` in a session of its own. This line does it on macOS, and on Linux where
Perl is installed, and prints the process id:

```bash
perl -MPOSIX -e 'if ($p = fork) { print "$p\n"; exit } setsid; exec @ARGV' flywheel serve 2>serve.log
kill -HUP <pid>    # reload; kill <pid> stops it
```

| The daemon runs under | Reload it with |
|---|---|
| launchd | `launchctl kill HUP gui/$(id -u)/com.mrz1836.flywheel` |
| systemd | `systemctl reload flywheel`, with a [unit like this one](../../cmd/flywheel/README.md#run-as-a-background-daemon-linux-systemd) |
| Docker | `docker kill --signal=HUP <container>`. Mount the config's directory, not the file: an editor that replaces a file leaves the mounted one as it was |

The log says what came of it:

```text
time=2026-12-24T21:08:45.874-05:00 level=INFO msg="flywheel serve: config reloaded" added=1 changed=2 disabled=1 restart_needed=[runtime.concurrency]
time=2026-12-24T21:09:04.928-05:00 level=ERROR msg="flywheel serve: config reload refused, still running the previous config" error="config: duplicate schedule slug \"nightly\""
```

| Applied at once | Needs a restart |
|---|---|
| `schedules`, `secrets`, `log.level` | `db`, every `runtime` key, `log.format` |

A file that changes keys of both kinds is applied in part, and `restart_needed` names the ones that wait. The schedules
are checked against the settings that still run.

**A reload switches on every schedule in the file, and switches off every other one,** as a restart does. That undoes a
`flywheel schedule disable`, and switches off what `flywheel schedule add` wrote and the file doesn't name.

- **An unchanged schedule** keeps its next run.
- **A changed one** uses its new settings from its next run on. If its `cron` or `every` changed, its next run is the
  first new time after the reload.
- **A paused one** takes its new settings too, and stays paused.
- **A removed one** keeps its row and its history. Put back later, it catches up on the runs it missed, as its `catch_up`
  says. To drop them, run `flywheel schedule skip <slug>` **before** you put it back: after the reload they have run.

**Jobs are left alone.** A running one finishes with the settings and secrets it started with. A queued one keeps its
settings, and reads its secrets from the new file. If one isn't declared there, the job fails. It is retried while it has
attempts left, and then discarded, so keep an old secret in the file until the jobs that name it have run.

**A new `env` secret** needs its variable in the daemon's environment already, so set it and restart, or use a `file`. A
secret file with a new value needs no reload.

**With several processes,** each reads its own file. Change every file, then signal the runners, and the schedulers last,
so that no job names a secret its runner has not read about. A scheduler that restarts with an old file brings the old
schedules back.

**What a SIGHUP will do** is settled when `serve` starts, and `sighup` in its `flywheel serve: started` line says it:
`reload`; `stop` in a terminal, which `docker run -t` gives a container too; `ignored` under `nohup`, where nothing
happens; or `unsupported` on Windows, where you restart `serve` instead.

<br>

---

**Next: [Enqueueing](enqueueing.md)** · [All documentation](../README.md) · Related: [Periodic jobs](periodic-jobs.md), [Schema setup](schema-setup.md)

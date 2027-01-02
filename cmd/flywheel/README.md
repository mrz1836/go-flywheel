<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# flywheel CLI & daemon

Durable background jobs for Go, in the database you already run. No Go needed here.

`flywheel` is the local daemon and operator CLI for the
[go-flywheel](../../README.md) job runtime. It runs a runner + scheduler over
SQLite or PostgreSQL from a `flywheel.yaml` file, turns declarative schedules into
durable jobs in place of cron, and inspects and operates the queue.

The command and the library are one Go module and share a version.

## Install

This installs the latest release for macOS or Linux (arm64 or amd64) into `~/.local/bin`, a directory you can
write to, so `flywheel update` can replace it later without `sudo`. It checks the download against the release's
published SHA-256 checksums first. Make sure `~/.local/bin` is on your `PATH`.

```bash
# Install the latest flywheel release into ~/.local/bin, verified against checksums.txt
VER=$(curl -fsSLI -o /dev/null -w '%{url_effective}' https://github.com/mrz1836/go-flywheel/releases/latest | sed 's#.*/v##')
OS=$(uname -s | tr '[:upper:]' '[:lower:]'); ARCH=$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
F="go-flywheel_${VER}_${OS}_${ARCH}.tar.gz"; U="https://github.com/mrz1836/go-flywheel/releases/download/v${VER}"
mkdir -p ~/.local/bin && cd "$(mktemp -d)" && curl -fsSLO "$U/$F" \
  && WANT=$(curl -fsSL "$U/go-flywheel_${VER}_checksums.txt" | awk -v f="$F" '$2==f{print $1}') \
  && GOT=$( { command -v sha256sum >/dev/null && sha256sum "$F" || shasum -a 256 "$F"; } | awk '{print $1}') \
  && [ -n "$WANT" ] && [ "$WANT" = "$GOT" ] \
  && tar -xzf "$F" -C ~/.local/bin flywheel
flywheel version
```

To choose a build yourself, download it from the [releases page][releases], and verify it against that release's
`go-flywheel_<version>_checksums.txt` with `shasum -a 256 --ignore-missing -c`.

With Go 1.26 or later, you can build it instead. It needs no C toolchain: the SQLite driver is pure Go. The
binary lands in the Go bin directory, where `flywheel update` refuses to replace it, so update it with the same
command:

```bash
go install github.com/mrz1836/go-flywheel/cmd/flywheel@latest
```

[releases]: https://github.com/mrz1836/go-flywheel/releases

## Updating

Self-update is provided by [go-selfupdate](https://github.com/mrz1836/go-selfupdate).
`flywheel update` (alias `flywheel upgrade`) downloads the latest release, verifies its
SHA-256 checksum against the published `go-flywheel_<ver>_checksums.txt`, and atomically
replaces the running binary. Nothing is written until the download has been verified.

| Flag | Effect |
|---|---|
| `--check`, `-c` | Report whether a newer release is available without installing |
| `--force`, `-f` | Reinstall the latest release even when it is not newer than the running build |
| `--verbose`, `-v` | Narrate each step (and print the release notes with `--check`) |

`flywheel update` replaces the binary in place, so two conditions have to hold. When one does not, the command
fails with a message that names the fix:

- **You can write to the install directory.** A binary in a root-owned directory such as `/usr/local/bin` fails
  with `install dir not writable`. Install into a directory of your own, such as `~/.local/bin`.
- **No other installer owns the binary.** One that `go install` or Homebrew put there is refused, not
  overwritten. Update it with the installer it came from.

Every other command runs a passive, cached (24h) background check and prints a one-line
"a new version is available" notice. It never blocks or fails a command. The check is
skipped for a development build and can be silenced with `FLYWHEEL_NO_UPDATE_CHECK=1`
(or the shared `NO_UPDATE_CHECK` / `CI`). When a GitHub token is needed for rate limits
it is read from `FLYWHEEL_GITHUB_TOKEN`, then `GITHUB_TOKEN`, then `GH_TOKEN`.

## Quick start

Write a config, check it, and start the daemon:

```bash
mkdir -p ~/flywheel && cd ~/flywheel
cat > flywheel.yaml <<'EOF'
db:
  sqlite: ~/flywheel/flywheel.db
schedules:
  - slug: hello
    every: 1m
    worker: shell
    shell:
      inline: echo "hello from flywheel"
EOF

flywheel doctor                       # validate the config, create the schema
flywheel serve                        # run until Ctrl+C
```

In another terminal, in the same directory, look at what ran:

```bash
flywheel jobs ls                      # the first run comes within a minute
flywheel jobs inspect <job-id>        # its output, exit code and attempts
```

[`flywheel.example.yaml`](flywheel.example.yaml) shows every worker and most settings.
[Configuration](#configuration) lists the settings and where the file is looked for.

## Commands

| Command | Purpose |
|---|---|
| `flywheel serve` | Validate the config (a malformed schedule, or a secret in plain text in one, is refused before the database is touched), migrate (concurrent index builds on PostgreSQL; an up-to-date schema issues no DDL; a database that [an older release has migrated since](../../docs/RUNBOOK.md#symptom-an-older-release-has-migrated-the-database-since) is refused), disable the schedules the config does not name, then run the runners + scheduler until SIGINT/SIGTERM (drains in-flight work), applying the config's `schedules:` on start and re-creating a declared schedule deleted while it runs. SIGHUP makes it read the config again ([Reloading](../../docs/guides/local-daemon.md#reloading)). `--role runner\|scheduler\|all` (or `runtime.role`) runs the runners alone or the scheduler alone instead; a runner process skips the schedules ([Several processes](#several-processes)) |
| `flywheel migrate` | Create or upgrade the schema, reporting what it added (`--concurrently --lock-timeout 5s` for a live PostgreSQL database). It also converts what v0.50.0 or an older release wrote when that one has migrated the database since, and says so: stop every process of that release first |
| `flywheel enqueue <kind> <json>` | Enqueue one job and print its id (`--queue --unique --priority --at`). `--expires-at` (RFC 3339) or `--expires-in` (such as `10m`, counted from when the job is due) says how late it may start: one that still waits then is [dropped](../../docs/guides/expiring-jobs.md). `--limit-key customer=42` puts it under a [limit](../../docs/guides/limits-and-admission.md), counted for that key, and a name alone under one without keys: it then starts when there is room. The command doesn't know what a kind's worker declares, so the job has none of the kind's defaults but its limit, and never expires without `--expires-at` or `--expires-in`. A `--unique` collision fails with the id of the job holding the key. A kind no runner registers, a typo included, waits as `scheduled` for the runner's unknown-kind grace (15 minutes) before it is discarded |
| `flywheel jobs ls` | List jobs matching a filter, a page at a time: repeat `--state`, `--kind`, `--queue`, or `--tag` for any of several; `--parent <id>` for a job's children, and `--source <id>` for the jobs that follow a job or the end of its children, whatever became of them; `--limit-name <name>` for the jobs under a [limit](../../docs/guides/limits-and-admission.md), whatever their key, and `--limit-key name=key` for those of one key, or a name alone for those without a key (repeat either); `--hold limit\|due` for the held jobs, by whether they wait for their limit or for their time; `--created-after` and `--created-before` (RFC 3339); `--deleted` for the deleted jobs alone, which are otherwise left out; filters on each job's latest attempt: `--error-class` (repeat for any of several), `--fingerprint` (an error group's, as `flywheel errors` prints it), and `--error-contains` (text in the error message, any case; PostgreSQL, with a `--created-after` at most 7 days back); `--sort newest\|oldest\|finished\|scheduled` (newest by default; `finished` takes terminal `--state`s, `scheduled` waiting ones); `--limit` (50, at most 200). A page with another after it ends with `next: --cursor <cursor>`, which `--cursor` reads; `--json` prints the page (`items`, `next_cursor`) |
| `flywheel jobs count` | Count the jobs the same filter flags match, exactly up to `--cap` (10,000 by default, at most 100,000): it prints the count, the cap with a plus past it (`10000+`), and on PostgreSQL the planner's estimate beside it (`10000+ (estimate 1234567)`); `--json` prints `n`, `capped`, and `estimate` |
| `flywheel jobs running` | List running jobs, longest-running first, flagging any far slower than their kind's baseline (`--kind --queue --limit --json`) |
| `flywheel jobs inspect <id>` | Show a job in full (args bounded by `--max-args-bytes`, 64 KiB by default; metadata, keys, timeout, expiry, what follows it and what it follows, its limit and why it is held, cancel pending) and its run history, in local time (`--json`). A job past its [expiry](../../docs/guides/expiring-jobs.md) that the scheduler hasn't ended yet says so beside its state |
| `flywheel jobs tree <id>` | Show a job and what came of it, one line per job indented by its depth: under each job first the ones that follow it, whose lines end in `follows <id>`, and then its children, newest first. Each line has the job's id, kind, state, and child count. `--depth` (5 levels by default, at most 10) and `--nodes` (500 by default, at most 2,000) bound the walk, and a cut walk ends with a `truncated:` line; `--json` prints the tree (`root`, `nodes`, `truncated`) |
| `flywheel jobs history <id>` | Show who changed a job, and why, newest first: when (UTC), the action, the actor, the source, and the reason (`--limit` (50, at most 200); a page with another after it ends with `next: --cursor <cursor>`, which `--cursor` reads; `--json` prints the page) |
| `flywheel jobs logs <run-id>` | Show the lines one attempt's worker logged, as a Runner with `CaptureLogs` kept them, in order: each line's sequence number, when it was logged (UTC), its level, its message, and its attributes as JSON (`-` with none). The run id is one `jobs inspect` lists. `--after <seq>` reads the lines after a sequence number, so a page continues from the last one printed; `--level debug\|info\|warn\|error` keeps the lines at or above a level; `--limit` (200, at most 200); `--json` prints the lines. An attempt with no captured lines prints the header alone |
| `flywheel jobs retry <id>` | Return a job to available so it runs again (`--force` for a terminal job; `--allow-running` re-queues a running one, whose current attempt keeps running; `--reason`, recorded in its history). Without them, a running job is refused (`flywheel: job is running`), so its work never runs twice at once, and so is a terminal one (`flywheel: job has already reached a terminal state`). An [expiry](../../docs/guides/expiring-jobs.md#bringing-a-job-back) that has passed is cleared, so the job can run |
| `flywheel jobs cancel <id>` | Move a job to cancelled (refused once a job is terminal; `--reason`, recorded in its history). What [follows a failure of it](../../docs/guides/what-runs-next.md), such as an undo, is enqueued. The id of a whole batch is refused: [cancel its items](../../docs/RUNBOOK.md#giving-up-on-a-batch) |
| `flywheel jobs reschedule <id>` | Move a waiting job (available, retryable, scheduled, paused, or held) to another time: `--at` (RFC 3339, required; a time in the past makes it due now) and `--reason`, recorded in its history. A paused job stays paused, and any other under a limit is held until its time, and then until the limit has room. An [expiry](../../docs/guides/expiring-jobs.md#bringing-a-job-back) that the new time reaches, or that has passed, is cleared. A running job is refused (`flywheel: job is running`), and so is a finished one (`flywheel: job has already reached a terminal state`) |
| `flywheel jobs priority <id> <priority>` | Give a waiting job another priority, at least 1; lower runs first (`--reason`, recorded in its history). The priority it already has changes nothing. Refused for a running or finished job, as `reschedule` is |
| `flywheel jobs pause <id>` | Pause an available, retryable, scheduled, or held job so no runner claims it until it is resumed; a paused job is left as it is (`--reason`, recorded in its history). One with an [expiry](../../docs/guides/expiring-jobs.md#pausing-and-keeping-a-job) still ends when that passes. Refused for a running or finished job, as `reschedule` is |
| `flywheel jobs resume <id>` | Return a paused job to available, keeping its scheduled time; any other waiting job is left as it is (`--reason`, recorded in its history). Refused for a running or finished job, as `reschedule` is |
| `flywheel jobs delete <id>` | Delete a finished job (succeeded, cancelled, discarded, or expired): it leaves every list and count of jobs, frees its unique keys, and `jobs restore` brings it back. **Its data stays in the database**, args included, until `prune` or retention removes it; `--purge` erases the job and its runs at once, for good, deleted before or not. Its history stays, with the delete in it (`--reason`); **a plain delete's entry keeps the unique keys it freed, even after a later `--purge`**, so when a key holds data to erase, purge without deleting first. A job that followed it keeps the start of its error, and may keep its args: [purge those jobs too](../../docs/guides/job-controls.md#copies-of-a-purged-job). A job that hasn't finished is refused (`flywheel: job has not reached a terminal state`): cancel it first. So is one that its group or what follows it still needs (`flywheel: job is still needed by its group or by what follows it`), until the jobs of its group and what follows them have finished or been cancelled ([how to find them](../../docs/RUNBOOK.md#symptom-a-job-cant-be-deleted)) |
| `flywheel jobs restore <id>` | Bring a deleted job back in the state it was deleted in, without its unique keys, which the delete freed; a job that isn't deleted is left as it is (`--reason`, recorded in its history). A purged or pruned job is not found (`flywheel: job not found`) |
| `flywheel schedule ls` | List periodic schedules, with whether each is active, whether it is paused and by whom (`yes (user:alice)`), and its source: `declared` when `serve` applied it from the file, `upserted` when `schedule add` wrote it (`--json`, which adds the pause's reason, the last job, the cron's zone, and the `overlap`, `catch_up`, and `max_catch_up` policies) |
| `flywheel schedule add <slug> <kind>` | Add/update a schedule (`--cron \| --every`, `--args`), until the next start or reload of `serve`, which switches it off unless the file names it. A `--cron` that names no zone runs in the daemon's local zone, except its first run, which is in this shell's. Prefix it with `CRON_TZ=<zone>` to pin one, for example `--cron "CRON_TZ=UTC 0 9 * * *"` ([Time zones and clock changes](../../docs/guides/periodic-jobs.md#time-zones-and-clock-changes)). `--overlap skip` leaves out a fire while the schedule's previous one is live; without it the schedule may run beside itself, which one in the file does not ([Slow runs and downtime](#slow-runs-and-downtime)). `--catch-up latest\|none` runs only the newest missed fire after downtime, or none unless it is barely late; `--max-catch-up` caps the default `--catch-up missed` (1 to 1000; 10 when unset). Each add writes all three, so an add without them puts a schedule back on the defaults |
| `flywheel schedule rm <slug>` | Remove a schedule (warns when the config declares it: `serve` re-creates it; `--reason`, recorded in its history) |
| `flywheel schedule enable <slug>` / `disable <slug>` | Reactivate or deactivate a schedule, keeping its row (`--reason`, recorded in its history). This is the config's own switch: for a schedule the file declares, the next `serve` start or reload re-applies the file's setting |
| `flywheel schedule pause <slug>` / `resume <slug>` | Hold a schedule through every `serve` start and reload until it is resumed; a resume keeps a next fire still ahead, and never runs the fires it missed (`--reason`, recorded with the pause and in its history). Pausing a paused schedule, or resuming one that isn't paused, changes nothing |
| `flywheel schedule trigger <slug>` | Run a schedule now, paused or disabled too, and print `triggered <slug>: job <id>`: one job of its kind, args, and queue, due at once, as a manual run. Its pause and next fire stay as they are (`--reason`, recorded in its history). A schedule with `overlap: skip`, as one in the file has unless it says otherwise, refuses it while an earlier job of it has not finished, names that job, and says what to do about it |
| `flywheel schedule skip <slug>` | Move a schedule's next fire to its first fire time after now, so the fires it missed never run, and print `skipped missed fires of <slug>; next fire <time>` (UTC). Jobs already enqueued stay; a paused schedule stays paused (`--reason`, recorded in its history). A schedule with nothing to skip changes nothing |
| `flywheel schedule history <slug>` | List a schedule's latest fires, newest first, at most 20: each fire's job, when it fired (UTC), whether it was a manual run, and the job's state, its latest run's outcome, and when that run finished (`--json`) |
| `flywheel kinds` | List the kind catalog a host's processes published with `PublishKinds`, sorted by kind: each kind's default queue, priority, attempts, and timeout, how long after it is due a job may still start (`EXPIRES`), the limit its jobs are under, what follows them when they end (`-` for none of these), and when it was last published (local time; `--json` prints the records, with each kind's description, args schema and example, and publisher). The CLI publishes no catalog of its own |
| `flywheel queues` | List every queue that holds an unfinished job or was ever paused or capped: its ready, scheduled-ahead, running, paused, and held jobs, and whether the queue itself is paused, by whom, and why (`--json`) |
| `flywheel queues pause <queue>` / `resume <queue>` | Stop every runner from claiming a queue's jobs, or let them claim again, within one `QueueStateRefresh` (five seconds by default); jobs already running finish, and a queue no job has used can be paused (`--reason`, recorded in its history). Pausing a paused queue, or resuming one that isn't paused, changes nothing |
| `flywheel queues concurrency <queue> <n>` | Cap how many of a queue's jobs each runner serving it runs at once, from its next `QueueStateRefresh`; `n` is a positive integer, or `none` to clear the cap (`--reason`, recorded in its history). Running jobs finish; the cap is per runner, and a runner serving several queues runs at most the smallest of their caps. `queues --json` reports each queue's cap as `max_concurrency` |
| `flywheel limits` | List every [limit](../../docs/guides/limits-and-admission.md) that has a rule or is in use: the rule in force, where it comes from (`declared` by a program, or an operator's `override`), the rule that an override holds in place of (`REPLACES`), how many keys have a rule of their own, which holds over this one (`KEY-OVERRIDES`), and when it was last changed (`--json`). `no limit` holds nothing back: an override lifted the limit, or jobs give a name that no rule has, which is often a misspelling. A name that only jobs give which are due later, or paused, isn't listed |
| `flywheel limits set <name>` | Override the rule of a limit without a deploy, in every process, for every key or with `--key` for one: `--max-concurrent <n>`, and `--rate <n>` with `--interval <duration>` and `--burst <n>`. The flags are the whole rule: what you leave out is no cap and no rate, and is not taken over from the rule in force. `--max-concurrent 0` alone lifts the limit, and `--clear` removes the override, so that the rule beneath holds again. It prints the rule and what it replaces (`--reason`, recorded in its history), with a note when keys have a rule of their own, which holds over this one, or when no rule, unfinished job or published kind has the name. It takes nothing back from the jobs that have a place |
| `flywheel limits keys <name>` | List the keys of a limit that are in use, and who waits, by key: how many jobs of each run or are ready to (`IN-USE`), how many wait for the limit (`HELD`), the rule that the key goes by, where it comes from, and when its rate lets the next job start (`NEXT-START`, `-` for at once). `--key` shows one key alone, and `--overridden` lists those that have a rule of their own (`key_override`), both in use or not. `--limit` (50, at most 200); a page with another after it ends with `next: --cursor <cursor>`, which `--cursor` reads; `--json` prints the page |
| `flywheel nodes` | List the nodes a host's processes registered (`RegistryInterval`), those that have not stopped first, newest first: each node's id, host, version, release of go-flywheel (`-` for an older one that doesn't say), start and last heartbeat (local time), state (`live`, `stale`, `draining`, `drained`, or `stopped`, followed by `,leader` for the node whose scheduler leads), and runners, each as its queues and its jobs in flight of its slots (`--stopped-since 24h` also lists those that stopped within that long; `--json`). The CLI registers no node of its own |
| `flywheel nodes drain <id>` | Ask a node to stop taking work: within one heartbeat it stops its runners' claims and reports `draining`, then `drained` once its jobs in flight finish, and keeps running until it is stopped (`--reason`, recorded in its history). A stopped or unknown node is refused (`flywheel: node not found`) |
| `flywheel prune` | Delete finished jobs, with their runs and captured log lines, older than a cutoff, holding for the stats rollup when it is on (`--older-than 14d --ignore-stats-rollup`). `--rule kind=<kind>,state=<state>,keep=<duration>` (repeatable; `keep` and a kind or a state required, the state `succeeded`, `cancelled`, `discarded`, or `expired`) keeps the finished jobs a rule matches for its own age instead, the most specific matching rule deciding — kind and state, then kind, then state — and the report lists the rules it applied; a malformed rule, or an age that is not positive, is refused before anything is deleted. A job that its group or what follows it still needs stays, whatever its age, and so does the row of a batch while any item of it is there ([what is kept](../../docs/guides/what-runs-next.md#what-is-kept)) |
| `flywheel retention` | Show what retention keeps and what is due, without deleting anything: one row per `--rule` (as `prune` takes them), in the order given, then the default's, each with the kind and state it matches (`-` for any), how long it keeps them, the cutoff a prune would use now (held for the stats rollup once it has counted any hour), the oldest finished job it keeps, and how many jobs are due (`10000+` past ten thousand). Each job counts once, under the rule that decides it. The default age is `--older-than`, else the config's `runtime.retention`, else 14 days (`--json`) |
| `flywheel status` | Show queue health, the scheduler's leader, schedules, and recent failures (`--json`; `--watch` redraws it every `--interval`, 2 seconds by default) |
| `flywheel stats` | Outcomes, jobs enqueued, success rate, duration percentiles, and queue wait, per kind, per queue, or per kind and queue (`--since 24h --kind --queue --by queue --json`) |
| `flywheel errors` | Error groups over a recent window, the most failures first: each group's fingerprint, kind, error class, failures, retried, discarded, first and last seen (UTC), and its normalized message cut to 60 characters, then the coverage line `flywheel stats` prints (`--since 24h --kind --fingerprint --limit 50 --json`; `--hourly` adds each group's failures hour by hour, over a window of at most 7 days) |
| `flywheel stats rebuild` | Backfill the finish log for runs an older release finalized, then recompute the hourly stats rollups for a range, rolling any hours between it and the rollup's progress too (`--from --to [--force]`) |
| `flywheel doctor` | Validate the config as `serve` does (failing on anything `serve` would refuse, such as a malformed schedule or a secret in plain text), migrate (as `serve` does; on SQLite, only when the schema is out of date), print effective settings, compare the declared schedules with the database (missing, inactive, differing, undeclared), note each secret that can't be read from this shell and each field that seems to hold one in plain text, name the limits that jobs use and no rule has (jobs due later, or paused, are not looked at), say when the limiter of v0.53.1 or older has [left its tables](../../docs/UPGRADING.md#replace-a-dblimiter), warn of a registered node that runs an older release beside this one, and fail for it when jobs are under limits, which such a release gets wrong, and report the stats rollup's lag |
| `flywheel schema export` | Write the schema files `migrate` applies into a directory, for your own migration tool: `--format plain` (`NNNN_slug.sql`), `goose` (`-- +goose Up`) or `golang-migrate` (`NNNN_slug.up.sql`), no down files (`--dialect postgres\|sqlite --dir <path>`). A file already there is left alone when it matches and stops the export when it doesn't. Needs no config or database |
| `flywheel schema sql` | Print the whole schema as one SQL script: the schema files, then the storage parameters, then the indexes (`--dialect postgres\|sqlite`). A desired state for a tool that compares one with a database. Needs no config or database |
| `flywheel schema diff` | Print, as SQL, the `CREATE TABLE` and `ALTER TABLE … ADD COLUMN` statements that bring the configured database's tables to the first schema file, without running them, or `nothing to add`: the route onto the schema files for a database your own migration tool built before they existed. Fails, naming every column, on a difference no statement fixes, and on the columns that an older release has put back |
| `flywheel update` (or `upgrade`) | Replace the binary with the latest release ([Updating](#updating)) |
| `flywheel version` | Print the version, commit, build date, Go version, and platform (`--json`) |
| `flywheel completion <shell>` | Print the completion script for `bash`, `zsh`, `fish`, or `powershell` |

Every command that uses a config or database takes `--config <path>`. Without it, a command reads
`./flywheel.yaml` when there is one, else `flywheel/flywheel.yaml` in your user config directory:
`~/Library/Application Support` on macOS, and `$XDG_CONFIG_HOME` or `~/.config` on Linux.

`serve`, `doctor` and `migrate` migrate the database, so point them only at a database the runtime installs
itself. If your own migration tool owns the schema, vendor the files with `flywheel schema export` and apply
them with the tool, then install the indexes and storage parameters from your deploy path
([Upgrading an existing database](../../docs/INTEGRATING.md#host-owned-install-your-migration-tool)).

**Upgrading a SQLite file: stop the older `flywheel` first.** An earlier release stored most times in the
host's zone; this one stores them in UTC, and `serve`, `migrate`, `prune` and `stats rebuild` rewrite the stored
ones before they act. `doctor` does so only when it has a schema to migrate, and every other command leaves
them as they are. An older `serve` still running on the file would misread the rewritten times and could reclaim
a job that is running. Until they are rewritten, the commands that only read can sort or count jobs by a time
hours off.

The control commands (`jobs retry`, `cancel`, `reschedule`, `priority`, `pause`, `resume`, `delete`, and `restore`,
`schedule rm`, `enable`, `disable`, `pause`, `resume`, `trigger`, and `skip`, `queues pause`, `resume`, and
`concurrency`, `limits set`, and `nodes drain`) run as the operating-system user (its name, else `$USER`)
with the source `cli`, so `flywheel jobs history` and `ListAudit` show who ran each one and the
`--reason` they gave.

## Configuration

With no file at the default path, a command runs on the defaults below. A `--config` that names no file is an
error, and so is a key the config does not define, which stops the command and is named. A top-level key that
starts with `x-` is allowed, to hold a YAML anchor that several schedules share.

A duration is a Go duration such as `30s` or `1h30m`, or a number of days or weeks, such as `14d` or `2w`.

| Key | Default | What it sets |
|---|---|---|
| `db.sqlite` | `flywheel/flywheel.db` in your user config directory | The SQLite file |
| `db.postgres` | unset | The PostgreSQL DSN. When set, it wins over `db.sqlite` |
| `runtime.queues` | `[default, periodic]` | The queues `serve` claims from |
| `runtime.concurrency` | `4` | Jobs each runner runs at once ([Runners and queues](#runners-and-queues)) |
| `runtime.runner_per_queue` | `true` on PostgreSQL, `false` on SQLite | One runner for each queue, or one for all ([Runners and queues](#runners-and-queues)) |
| `runtime.role` | `all` | What `serve` runs: `all`, `runner`, or `scheduler` ([Several processes](#several-processes)) |
| `runtime.lease` | `30s` | How long a claim lasts without a heartbeat |
| `runtime.poll_interval` | `250ms` | The pause between polls that find no work |
| `runtime.retry_backoff_base` | `1s` | The first retry's delay, doubled for each later one, up to a minute |
| `runtime.default_timeout` | none | The limit on each attempt of a job with no timeout of its own ([Replacing cron](#replacing-cron)) |
| `runtime.drain_timeout` | none | How long a stopping `serve` waits for running jobs ([Stopping `serve`](#stopping-serve)) |
| `runtime.retention` | unset: jobs are kept | The age at which `serve` prunes a finished job and its runs |
| `runtime.stats_rollup` | `1m` | The cadence of the hourly statistics; negative turns them off ([Job statistics](#job-statistics)) |
| `runtime.schedule_reconcile` | `1m` | How often a deleted declared schedule is re-created; negative turns it off |
| `runtime.metrics_addr` | unset: off | The address of `/healthz`, `/readyz` and `/metrics` ([Metrics & status](#metrics--status)) |
| `runtime.health_sample_interval` | unset: off | The cadence of the queue-health log line |
| `runtime.env_allowlist` | `PATH`, `HOME`, `SHELL`, `LANG`, `TMPDIR` | The environment variables every command inherits. A password goes in `secrets` instead |
| `log.level` | `info` | `debug`, `info`, `warn`, or `error` |
| `log.format` | `pretty` on a terminal, `text` everywhere else | `text`, `json`, or `pretty` ([In a terminal](#in-a-terminal)) |
| `schedules` | none | The schedules `serve` applies ([Replacing cron](#replacing-cron)) |
| `secrets` | none | Where each secret is that a schedule or a job names as `${secret:NAME}`: `env`, `file` or `value`, without one newline at its end ([Secrets](../../docs/guides/local-daemon.md#secrets)) |

## Replacing cron

Declare your jobs in `flywheel.yaml`. Each run is durable, retried with
backoff, and recorded with its output. Choose the worker that matches what you run:

| `worker:` | Runs | Key fields |
|---|---|---|
| `shell` | a shell script file, or an inline snippet | `script` \| `inline`, `args`, `shell` (default `sh`) |
| `python` | a `.py` script, a `-m` module, or a `-c` snippet | `script` \| `module` \| `inline`, `args`, `interpreter` (default `python3`→`python`) |
| `mage` | magex / mage build targets | `targets` (required), `binary` (default `magex`), `dir` |
| `exec` | any binary or command | `command` (required), `args` |
| `http` | an HTTP request | `url` (required), `method` (default `GET`), `headers`, `body`, `success_status` (default any 2xx) |

Every worker accepts `timeout_seconds`. The command workers (`shell`, `python`,
`mage`, `exec`) also accept `env` and `dir`, and inherit the host env named in `runtime.env_allowlist`;
all but `mage` accept `stdin`. A schedule also takes a `queue`, `periodic` by default, which must be one
that `runtime.queues` names or another process serves.

The job database stores all of these fields, so a password or a token goes under `secrets:`, and the schedule names it
as `${secret:NAME}` in `env`, `stdin`, `url`, `headers` or `body`. `serve` refuses a schedule with one written in plain
text, such as an `Authorization` header or a `DB_PASSWORD` variable. [Secrets](../../docs/guides/local-daemon.md#secrets)
has an example and the rules.

`runtime.default_timeout` bounds every attempt of a job that was enqueued with no
timeout of its own, whatever its worker. It runs around `timeout_seconds`, so the
shorter of the two ends the attempt, and a schedule whose `timeout_seconds` is
longer than it is refused rather than cut short. Unset, a command with no
`timeout_seconds` runs as long as it needs, and an `http` request gets five
minutes; a longer `timeout_seconds` on the request is honored:

```yaml
runtime:
  default_timeout: 1h            # unset = none
```

On macOS and Linux each command runs in a process group of its own. When it runs
past its timeout, is cancelled, or exits non-zero, everything still in that group
is killed, so it doesn't run on beside the retry; on Windows a timeout kills only
the command itself. A command that exits 0 succeeds even when it
left a process in the background. That process keeps running, but five seconds
later it loses the command's output, so redirect its output if it is meant to
stay up.

A process that moves to a session of its own leaves the group, so it survives the
kill. The command itself cannot do that, because it leads the group: Python's
`os.setsid()` raises `PermissionError`, and `setsid cmd` forks and exits 0 at
once, which records a success while `cmd` still runs. Use `setsid --wait cmd`, or
start the child in its own session (`subprocess.Popen(..., start_new_session=True)`).

A job no retry can fix is discarded on its first attempt: its command is missing
or not executable, or its fields are invalid, such as `script` and `inline` both
set (`serve` refuses a schedule like that at startup). A missing `dir` is retried.

Each entry of `schedules:` has a `slug`, a `worker` with its fields, and either a
`cron`, which runs in `serve`'s local zone unless it names another, or an `every`.
[Declaring schedules](../../docs/guides/local-daemon.md#declaring-schedules) has
examples and says when each first runs, and
[`flywheel.example.yaml`](flywheel.example.yaml) shows every worker.

**The file is the source of truth.** On every start and
[reload](../../docs/guides/local-daemon.md#reloading), `serve` applies the
`schedules:` list and disables every active schedule the list does not name. To
remove one for good, take it out of the file and reload `serve` first, then delete
its row with `flywheel schedule rm`. Until the reload, `serve` re-creates it. To
stop one until further notice, use `flywheel schedule pause`: a `disable` holds
only until the next start or reload.
[Declaring schedules](../../docs/guides/local-daemon.md#declaring-schedules) has
the rest, and [the runbook](../../docs/RUNBOOK.md#declared-periodics-come-back)
explains what `flywheel doctor` says when the file and the database differ.

### Slow runs and downtime

A schedule never runs beside itself: a run that comes due while the last one is
still waiting, running or being retried is left out. After downtime, a schedule
that missed runs does one. Three optional keys on an entry change that:

| The entry sets | A run due while the last one goes on | After downtime |
|---|---|---|
| none of them | is left out | one run |
| `catch_up: latest` | is left out | one run, the newest that was missed |
| `catch_up: none` | is left out | nothing, unless the newest is barely late: a minute, by default |
| `catch_up: missed`, `max_catch_up: 24` or `overlap: allow` | starts beside it | the most recent missed runs, up to `max_catch_up`, or 10 |

An `overlap` set beside one of the others decides the second column. Then
`allow` with `catch_up: latest` or `none` makes up for no more than that one run,
and `skip` with `catch_up: missed` does one run too, the first of those it would
have made up for. `max_catch_up: 1` asks for one run, so it changes nothing.

So a report that is useless in the afternoon asks for no catch-up:

```yaml
  - slug: morning-report
    cron: "CRON_TZ=UTC 0 9 * * *"
    worker: shell
    catch_up: none
    shell:
      script: /usr/local/bin/report.sh
```

That covers the time without `serve`. A run that is due and waits for a free slot
still starts late: a schedule in the file can't have
[an expiry](../../docs/guides/expiring-jobs.md).

With `log.level: debug`, `serve` logs each run it leaves out, as `jobs: periodic
fire skipped`. A command that hangs holds its schedule for good, so give it a
`timeout_seconds`, or set `runtime.default_timeout`: without either, a command has
no limit, and only an `http` request ends by itself, after five minutes.

`flywheel schedule skip <slug>` drops a schedule's missed runs once, by hand.
[Overlap and catch-up](../../docs/guides/periodic-jobs.md#overlap-and-catch-up)
has the details.

## Runners and queues

A runner of `serve` runs up to four jobs at once, so one long command doesn't
hold up the rest. `runtime.concurrency` changes that: a job that runs a command
or calls a URL costs `serve` little, so the limit is what the commands themselves
take from the machine. Set it to 1 to have a runner do one job after another.

On SQLite one runner serves every queue in `runtime.queues`, and its slots are
shared among them. On PostgreSQL each queue has a runner, so a busy queue holds
back no other, and each claim reads its queue in order however deep the backlog.
`runtime.runner_per_queue` overrides either:

```yaml
db:
  postgres: postgres://flywheel:flywheel@localhost:5432/flywheel
runtime:
  queues: [default, periodic]
  concurrency: 8                 # per runner; unset = 4
  runner_per_queue: false        # unset = true on PostgreSQL, false on SQLite
```

`runtime.concurrency` is each runner's own. The example runs up to eight jobs at
once. Without its last line there is a runner per queue, so it runs up to eight
`default` jobs and eight `periodic` ones. The start log's `runners` and
`concurrency` fields, and the lines of the same names in `flywheel doctor`, show
the layout.

## Several processes

Run as many `serve` processes on one database as you like: their schedulers
elect a leader, and only the leader fires the schedules, runs the sweep, ends the
jobs that [expired](../../docs/guides/expiring-jobs.md) and does the maintenance,
while the others stand by and take over within about twenty seconds if it dies,
or five if it stops cleanly. `flywheel status` names the leader:

```text
  leader:       web-2:41377, fence 3, expires in 12s
```

`runtime.role` (or `serve --role`, which overrides it) separates the load:

```yaml
runtime:
  role: all          # all (default): the runners and the scheduler; runner; scheduler
```

- `runner` claims and runs jobs, and runs no scheduler: it does not apply the
  `schedules:` list, and does not disable the schedules its file leaves out, so
  a runner's config need not repeat them.
- `scheduler` fires the schedules, runs the sweep, ends the jobs that expired and
  does the maintenance, and claims no job.

Every role migrates on start. A fleet of `all` processes is correct; roles keep
the scheduling off the processes that run jobs.

## In a terminal

In a terminal, a command colors its table headers, job states and run outcomes, and `serve` starts with a short
banner and logs in the `pretty` format. The state is always written out too, so nothing depends on the color.

A pipe or a file gets plain text with none of this, and `--json` is the same everywhere. In a script, read `--json`:
the text layout may change between releases.

- **Color** is off when `NO_COLOR` is set and not empty, or `TERM` is `dumb`.
- **Control characters** in a table's text, such as a newline or an escape sequence in a job's log line, show in a
  terminal as `\n` or `\x1b`. Text outside a table, such as the error and output `jobs inspect` prints, shows as it
  is stored.
- **`pretty` logs** are for reading. Each record is one line: the local time without the date, the level, the message,
  then the attributes as `text` writes them:

  ```text
  15:04:05.000 INFO  jobs: queue health  ready=3 inflight=1
  ```

  When `log.format` is unset, `serve` picks `pretty` only if stderr is a terminal. A service, a pipe or a file gets
  `text`, with the full timestamp. A format you set applies everywhere, `pretty` included, which has no color outside
  a terminal:

  ```yaml
  log:
    format: text                 # text, json, or pretty; unset = pretty on a terminal, text elsewhere
  ```

## Metrics & status

`flywheel status` reports queue health (ready, in flight, and lag, the age of the
oldest job waiting to run), the scheduler's leader, per-state counts, schedules, and
the last day's failures. It reads the database, so it works whether or not a daemon
is running:

```bash
flywheel status            # text report
flywheel status --json     # the same report as JSON
flywheel status --watch    # redraw on an interval until Ctrl+C
```

`serve` exposes telemetry when `runtime.metrics_addr` is set. The daemon then
serves Prometheus text at `/metrics` (per-attempt counters plus queue-health
gauges sampled per scrape) alongside `/healthz` and `/readyz`, and an optional
`runtime.health_sample_interval` logs a queue-health heartbeat on a cadence:

```yaml
runtime:
  metrics_addr: ":9090"          # expose /healthz, /readyz, /metrics; unset = off
  health_sample_interval: 30s    # log a queue-health heartbeat on this cadence; unset = off
```

```bash
curl localhost:9090/metrics      # flywheel_jobs_* counters + flywheel_queue_* and flywheel_jobs_held gauges
```

Each heartbeat is one `jobs: queue health` log line with `ready`, `inflight`,
`scheduled_ahead`, `held` (jobs that wait for their limit, or for their time under
one), `oldest_ready` (the lag as a duration string, e.g. `1m30.5s`),
`oldest_ready_seconds` (the same lag as a number, `0` when nothing is ready),
`discarded`, and — with the stats rollup on — `slow_running`, the number of
running jobs far slower than their kind's baseline. Alarm on
`oldest_ready_seconds` when you derive metrics from logs rather than scraping
`/metrics`. The heartbeat logs at info through `serve`'s logger, like every
scheduler line, so it follows `log.level` and `log.format`: `log.level: warn`
hides it.

## Job statistics

`serve` rolls finished runs into hourly statistics on the `runtime.stats_rollup`
cadence (on by default, every minute), so `flywheel stats` answers for any window
quickly and trends survive `runtime.retention`:

```yaml
runtime:
  stats_rollup: 1m               # unset = 1m; negative (e.g. -1s) = off
```

```bash
flywheel stats                   # last 24h: per-kind attempts, jobs enqueued, success rate, p50/p95/p99, queue wait
flywheel stats --by queue        # one row per queue; --by kind_queue for one per kind on each queue
flywheel stats --since 7d --kind exec
flywheel stats --json            # the full result, including the slowest run per kind
flywheel jobs running            # what is running now, and whether it is far slower than usual
flywheel stats rebuild --from 2026-06-01 --to 2026-06-08   # backfill or repair a range
```

With the rollup on, `serve` also logs one `jobs: stats anomaly` warning the hour
a kind's successful runs become markedly slower than its 7-day baseline, or its
jobs start failing at markedly more than their usual rate, and one warning the
first time a running job crosses its kind's slow line. Without the rollup,
`flywheel stats` reads raw runs and refuses windows longer than 7 days.
`flywheel doctor` reports how far the rollup trails now.

## Stopping `serve`

On the first SIGINT or SIGTERM (Ctrl+C, or a supervisor's stop) `serve` starts no
new job and waits for the running ones, logging that it does. Ctrl+C doesn't
reach a running command, which has a process group of its own. The wait ends in
one of three ways:

- the jobs finish;
- `runtime.drain_timeout` (or `serve --drain-timeout`, which overrides it) passes;
- a second SIGINT or SIGTERM arrives.

In the last two `serve` interrupts the jobs still running, which kills their
commands, and exits within ten seconds at most. **An interrupted job has not
failed.** It goes back to the queue at once, with its attempts intact, for another
`serve`, or for this one when it starts again, and its run reads `interrupted`.
The command starts from the beginning then, so it must stand being
stopped halfway. After [the first
ten](../../docs/guides/workers-and-concurrency.md#how-often-an-interruption-is-free)
each interruption spends an attempt, so a job longer than your `serve` ever runs
still ends:

```yaml
runtime:
  drain_timeout: 15s             # unset = wait for the running jobs, however long
```

Under a supervisor that kills a slow stop, always set it, and keep it more than
ten seconds below the supervisor's limit (launchd's `ExitTimeOut`, systemd's
`TimeoutStopSec`, a container's stop grace period). **A `serve` that is itself
killed with SIGKILL, or crashes, can leave its commands running**, and once their
leases expire their retries run beside them. launchd does not clean them up;
systemd does with `KillMode=mixed`, or its default, `control-group`, as does a
container that stops with `serve`.

A `serve` started from a terminal stops in the same way when the terminal closes.
For any other, SIGHUP means [a reload](../../docs/guides/local-daemon.md#reloading),
and nothing once a stop has begun.

## Run as a background daemon (macOS, launchd)

A per-user LaunchAgent template lives in [`dist/com.mrz1836.flywheel.plist`](dist/com.mrz1836.flywheel.plist).
It expects the binary in `/usr/local/bin` and the config in `~/.config/flywheel`; the install above puts the
binary in `~/.local/bin`:

```bash
mkdir -p ~/.local/state/flywheel     # the template logs here
cp dist/com.mrz1836.flywheel.plist ~/Library/LaunchAgents/
# edit the copy: your user name, and the paths of the binary and the config, then:
launchctl load ~/Library/LaunchAgents/com.mrz1836.flywheel.plist
```

`serve` traps SIGTERM (launchctl's stop signal). The template gives it
`--drain-timeout 15s` and an `ExitTimeOut` of 30 seconds, so it has stopped by
itself before launchd kills it; `KeepAlive` restarts it on crash. After a change to
the config, `launchctl kill HUP gui/$(id -u)/com.mrz1836.flywheel` reloads it.

## Run as a background daemon (Linux, systemd)

Save this as `/etc/systemd/system/flywheel.service`, with your own user and paths:

```ini
[Unit]
Description=flywheel job runtime
Wants=network-online.target
After=network-online.target

[Service]
User=flywheel
StateDirectory=flywheel
ExecStart=/usr/local/bin/flywheel serve --config /etc/flywheel/flywheel.yaml --drain-timeout 60s
ExecReload=/bin/kill -HUP $MAINPID
KillMode=mixed
TimeoutStopSec=75
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable --now flywheel
sudo systemctl reload flywheel       # after a change to the config
```

- `StateDirectory` makes `/var/lib/flywheel`, a place for the SQLite file that the user can write to.
- `KillMode=mixed` sends the stop to `serve` alone, so the running commands can finish. systemd's default sends it
  to them too. A command that ends on it by itself has then failed its attempt, or succeeded if it exits 0, and isn't
  put back.
- `TimeoutStopSec` is more than ten seconds above the drain timeout ([Stopping `serve`](#stopping-serve)).
- The config, and each file that a secret names, belongs to the `flywheel` user, with mode `0600`.

## SQLite hardening

The daemon opens SQLite in WAL mode with `busy_timeout=5000`,
`synchronous=NORMAL`, `foreign_keys=on` and `_txlock=immediate`, so `flywheel jobs ls`
can read while the daemon writes, and a write of one process waits for another's.
It has at most four connections, however many jobs run: its writes take turns, and
the jobs' commands need none. If something else holds the file for long, see
[`database is locked`](../../docs/RUNBOOK.md#symptom-database-is-locked).

## The PostgreSQL pool

On PostgreSQL every command opens a pgx pool (`pgxpool`). It holds at least one
connection per worker and one per runner for its claim loop, plus one for the
scheduler (`runners × (runtime.concurrency + 1) + 1`: 11 by default, for two
queues with four jobs each), so `serve`'s workers never wait for a connection;
pgx's default size, or a `pool_max_conns` in the DSN, wins when it is larger.
Count that pool for every `serve` process against the server's `max_connections`.
Every other pgx DSN parameter (`search_path`, `sslmode`, `pool_max_conn_lifetime`,
…) applies as written. A database that can't be reached fails the command at
open.

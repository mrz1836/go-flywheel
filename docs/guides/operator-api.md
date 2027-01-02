<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Operator API

How to serve the runtime's reads, and its controls when you turn them on, as JSON over HTTP from your own
service, behind your own sign-in.

<br>

## Mounting the handler

The [`opsapi`](../../opsapi) package serves the reads of [Finding jobs](finding-jobs.md) and
[Observability](observability.md) as versioned JSON, and, when you turn them on, the
controls: an `http.Handler` you mount under your own mux, behind your own sign-in. There is no web UI: build or
generate one from the OpenAPI 3.1 document it serves at `/v1/openapi.json`
([`opsapi/openapi.json`](../../opsapi/openapi.json)).

<!-- snippet:mount -->
```go
api, err := opsapi.New(opsapi.Config{
    DB:       db,
    BasePath: "/ops",
    Authorize: func(r *http.Request, act opsapi.Action, t opsapi.Target) (flywheel.Actor, error) {
        user, ok := signedIn(r) // your sign-in: go-flywheel authenticates no one
        if !ok {
            return flywheel.Actor{}, opsapi.ErrUnauthenticated // 401
        }
        if !user.may(act, t) { // act.IsRead() tells a read from a write
            return flywheel.Actor{}, errors.New("not allowed") // 403
        }
        return flywheel.Actor{Type: flywheel.ActorUser, ID: user.id}, nil
    },
})
if err != nil {
    return err
}
mux.Handle("/ops/", api)
```

`Authorize` runs before any parameter is checked or any statement runs, with the route's action (`jobs.read`,
`stats.read`, …; every read's ends in `.read`) and what the request names: a job, a run, a schedule, a
limit, and the kinds and queues it filters by. `New` refuses a config without it, so the API is never served open.
Parameters are the read functions' fields in snake_case
(`/v1/jobs?kinds=email.send&states=discarded&created_from=…`), limits clamp at 200, and cursors pass
through. A job's `expires_at` is there when it has [an expiry](expiring-jobs.md), and `states=expired` lists the jobs that
ended so. `limit_names=customer` lists the jobs under a [limit](limits-and-admission.md), `limit_keys=customer=42` those of one
key, and `hold_reasons=limit` those that wait for room. `/v1/limits` has the rules, `/v1/limits/customer/keys` who waits, and
`/v1/limits/customer/keys/42` one customer. Errors carry a stable `code` (`job_not_found`, `invalid_request`,
`job_still_needed` for a delete of a [job that something still needs](job-controls.md#a-job-that-is-still-needed), …), and a
5xx never carries its cause, which `OnError` receives. Set `ReadDB` to serve every read from a replica. A read is cut off after `ReadTimeout`
(10 seconds by default) and a write after `WriteTimeout` (30 seconds), each with a 504.

<br>

## Turning on writes

**Writes are off until `Config.Writes` turns them on;** until then each write route answers 403. On, every
control has a route and an action of its own (`jobs.retry`, `jobs.cancel`, `bulk.retry`, `bulk.preview`,
`queues.pause`, `limits.set`, `nodes.drain`, …), so `Authorize` decides each write as it decides a read. Two routes need a
setting more: triggering a schedule needs `Config.Client`, which inserts the job, and re-queueing a job whose
attempt still runs needs `AllowRunningRetry`.

```bash
curl -X POST https://ops.example.com/ops/v1/jobs/$JOB/cancel -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $TOKEN" -d '{"reason": "the customer asked us to stop"}'   # 204
```

A write takes a strict JSON body (`Content-Type: application/json`, which a browser form can't send), runs
on `DB` to its end even if the client disconnects, and records your actor and its reason in the control
history; a state change needs a reason unless you set `ReasonOptional`. Bulk actions and replays have
previews that change nothing. Set `AuditHook` to mirror each change into your own log in the control's
transaction.

[`docs/INTEGRATING.md`](../INTEGRATING.md#the-operator-http-api) has the routes, their actions, the request
bodies, the error codes, what a repeat of each write does, and the deadline;
[`examples/dashboard-api`](../../examples/dashboard-api/main.go) runs the API behind a bearer token.

<br>

---

**Next: [Operational runbook](../RUNBOOK.md)** · [All documentation](../README.md) · Related: [Job controls](job-controls.md), [Observability](observability.md), [Finding jobs](finding-jobs.md)

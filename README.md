# Minikestra

Minikestra is a small distributed workflow engine. You describe a DAG in YAML. A Spring Boot API stores it, and two or more worker processes claim ready tasks from Postgres. The Next.js dashboard shows the run updating live.

It is a portfolio project: one jar, one database, no extra broker.

## Architecture

```mermaid
flowchart LR
  UI["Next.js dashboard"] -->|"REST + SSE"| API["Spring Boot API"]
  API --> PG[("Postgres")]
  API -->|"cron tick, FOR UPDATE"| PG
  WA["Worker A"] -->|"claim SKIP LOCKED"| PG
  WB["Worker B"] -->|"claim SKIP LOCKED"| PG
  WA -->|"status, logs, heartbeats"| PG
  WB -->|"status, logs, heartbeats"| PG
  PG -->|"NOTIFY minikestra"| API
```

An execution is a row plus one row per task. A task stays `CREATED` until every dependency is `SUCCESS`. The claim statement is a single `UPDATE … FROM (SELECT … FOR UPDATE SKIP LOCKED)`, so two workers cannot take the same task. Independent tasks are both visible to the queue and run at the same time, on one worker or across workers.

Workers do not talk to the API to report progress. They write to Postgres. A trigger does `NOTIFY`, and the API process holds a `LISTEN` connection that pushes server-sent events to the dashboard.

## Run it

Docker is the path that matches the diagram: Postgres, the API, two workers, and the dashboard.

```bash
docker compose up --build
```

- Dashboard: http://localhost:4180
- API: http://localhost:8091/api/health
- Postgres: `localhost:54329` (user, password, and database are all `minikestra`)

Open **hello-pipeline** and press **Trigger**. The graph should move from created, through running, to success in a few seconds. **parallel-fanout** shows three branches claimed at once. **resilient-fetch** calls the API health endpoint from a worker (`http://api:8080/api/health`) with a timeout and exponential backoff, then logs the status code. Its cron is `15 * * * *` UTC, so it also fires on its own at minute 15.

If you trigger **resilient-fetch** outside Compose, change the `url` input to `http://localhost:8091/api/health`. The hostname `api` only exists on the Compose network.

## Example

```yaml
id: hello-pipeline
description: Greets an input, waits long enough to watch the run, then confirms.
inputs:
  name:
    type: string
    default: Minikestra
tasks:
  - id: greet
    type: log
    message: "Hello, {{ inputs.name }}"
  - id: pause
    type: delay
    duration: 2s
    dependsOn: [greet]
  - id: confirm
    type: log
    message: "Pipeline finished for {{ inputs.name }}. Greeting was {{ tasks.greet.output }}"
    dependsOn: [pause]
```

Task types are `log`, `delay`, `shell`, and `http`. `dependsOn` is the edge list. Templates are `{{ inputs.name }}` and `{{ tasks.task_id.field }}` (task ids may contain hyphens; the longest known id wins).

Optional pieces:

```yaml
timeout: 30s
retry:
  maxAttempts: 3   # total tries, including the first
  delay: 1s        # wait after attempt 1
  multiplier: 2    # attempt n waits delay * multiplier^(n-1)
  maxDelay: 8s
schedule: "15 * * * *"   # 5-field cron, evaluated in UTC
```

`maxAttempts: 1` means no retry. Delays look like `500ms`, `30s`, `5m`, or `1h`. A retry delay is capped at 10 minutes. A task timeout is capped at 1 hour.

## Design decisions

**Why `SKIP LOCKED`.** A separate queue would mean another process to run and another failure mode to explain. Postgres is already the source of truth for execution state. `SELECT … FOR UPDATE SKIP LOCKED` lets each worker lock one ready row and skip rows another transaction is locking, instead of blocking on them. The claim is one statement, so the lock lasts only for that update (or until the surrounding transaction commits). The integration test starts two threads against one ready task and asserts a single `RUNNING` row.

Readiness is part of the claim, not a second queue. A task is claimable when its status is `CREATED` or `RETRYING`, its `next_attempt_at` is due, and no dependency is in a status other than `SUCCESS`. When a task succeeds, dependents become visible to the next poll without anyone enqueueing them.

**Retries.** `maxAttempts` counts the first try. After a retryable failure the row becomes `RETRYING` and `next_attempt_at` is `now + delay * multiplier^(attempt-1)`, capped by `maxDelay`. The same claim query picks it up later. Timeouts, shell crashes, HTTP 5xx, 408, and 429 retry. Bad templates and most HTTP 4xx do not, because repeating them will fail the same way. The attempt budget is stored on the task row, copied from the YAML at trigger time, so editing the workflow does not change a run that is already going.

**Heartbeats.** A worker updates `heartbeat_at` every few seconds for the tasks it is actually running. The API reaper looks for `RUNNING` rows whose heartbeat is older than 15 seconds. If attempts remain, the row goes back to `RETRYING` and another worker can take it. If the budget is spent, the task fails and downstream tasks are marked `SKIPPED`. A graceful shutdown is different: the worker returns its in-flight rows to `CREATED` and gives the attempt back, because the process chose to stop and the work may not have had a side effect yet. A lost heartbeat counts as a failed attempt, because the process may have died halfway through a shell command or an HTTP call. Execution is at-least-once.

**Execution status** is derived from the task rows, not stored as an independent story:

| Tasks | Execution |
| --- | --- |
| all `CREATED` | `CREATED` |
| any `RUNNING`, or a mix of `CREATED` and progress | `RUNNING` |
| nothing running, at least one `RETRYING` | `RETRYING` |
| all `SUCCESS` | `SUCCESS` |
| a `FAILED` or `SKIPPED` task and nothing left to run | `FAILED` |

**Schedules.** Cron is the five-field form, evaluated in UTC. The scheduler locks a due row with `FOR UPDATE`, inserts one execution, and moves `next_fire_at` forward in the same transaction. A second API would not double-fire. Missed ticks are not replayed as a burst: each tick fires at most once, then computes the next time from now.

**Live updates.** Task, execution, and log writes `NOTIFY` on channel `minikestra`. Heartbeat-only updates are filtered out in the trigger so a 3-second pulse does not redraw the graph. The dashboard also refetches every few seconds, so a dropped SSE connection still converges.

## Local development

Run Postgres with Compose, then the API and a worker in one process, and the dashboard separately:

```bash
docker compose up postgres -d
cd backend && mvn spring-boot:run
cd frontend && npm install && npm run dev
```

`MINIKESTRA_ROLE` defaults to `all` (API, scheduler, reaper, and one worker). A second worker:

```bash
MINIKESTRA_ROLE=worker WORKER_ID=worker-b SERVER_PORT=8092 mvn spring-boot:run
```

The dashboard dev server is http://localhost:4180 and expects the API at http://localhost:8091.

## Tests

```bash
cd backend && mvn test
cd frontend && npm run lint && npm run typecheck && npm run build
```

Unit tests cover DAG cycles and the ready/skip rules, exponential backoff, duration parsing, and YAML validation (including the three examples). `TaskClaimConcurrencyTest` uses Testcontainers and Postgres 16. It checks that two workers cannot claim one task, that a dependency stays unclaimed until its parent succeeds, that a terminal failure skips descendants, and that a retry waits out its backoff.

GitHub Actions runs the backend suite and the dashboard lint, typecheck, and build.

## Resume bullets

- Built a Postgres-backed workflow queue with `SELECT … FOR UPDATE SKIP LOCKED`, so multiple worker processes claim DAG tasks exactly once without Redis or Kafka.
- Implemented execution state (`CREATED`, `RUNNING`, `RETRYING`, `SUCCESS`, `FAILED`) with exponential-backoff retries, per-task timeouts, and heartbeat recovery that requeues work from dead workers.
- Shipped a Spring Boot control plane (REST, UTC cron, `LISTEN/NOTIFY` to SSE) and a Next.js dashboard with a live task graph and per-task logs.
- Tested the scheduler with unit tests for DAG resolution, retry math, and YAML parsing, plus a Testcontainers test that two workers cannot double-claim a task.

## Limitations

- Task execution is at-least-once. A worker that dies after a side effect, or a graceful shutdown that races a completion, can run a task twice.
- Shell tasks run as `sh -c` on the worker, unsandboxed. Only run YAML you trust.
- There is no authentication. CORS on `/api/**` allows any origin so the dashboard can call the API directly.
- One Postgres database. No multi-tenant quotas, pause, or cancel.
- Cron does not catch up a backlog of missed fires.
- The template language is only `inputs.*` and `tasks.<id>.<field>`. Outputs and log lines are truncated.
- The listener uses one non-pooled connection. A brief reconnect can drop a notification; the dashboard's poll fills that gap.
- `resilient-fetch` depends on the Compose DNS name `api` unless you override `url`.

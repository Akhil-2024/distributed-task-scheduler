# Distributed Task Scheduler & Fault-Tolerant Job Processing Platform

A Go-based asynchronous background-job platform using **PostgreSQL, Apache Kafka, Redis, REST APIs, and Docker**. The project explores durable scheduling, concurrent workers, transactional messaging, retries, and failure recovery.

> **Status — 21 Nov 2026:** The complete Docker-hosted **REST API → PostgreSQL transactional outbox → Kafka → Kafka worker → PostgreSQL** path has been verified locally. **Important:** the latest application source currently lives in the developer's local workspace and may not yet be reflected by this GitHub branch. This README tracks both locally verified features and remaining work; it does not imply all listed files have already been pushed.

## Architecture

```text
Postman / Client
      |
      v
Go REST API (Docker, host port 8081)
      |
      v
PostgreSQL (Windows host; durable source of truth)
      |                  |
      | jobs             | job_outbox
      ^                  v
      |             Outbox Publisher (Docker)
      |                  |
      |                  v
      |            Apache Kafka: jobs topic
      |                  |
      |                  v
      +------------ Kafka Worker (Docker)
                     claim specific job_id,
                     execute and update results

Redis (Docker): client connection and short-lived lock utility
tested separately; not yet wired into the job execution path.
```

The job record and Kafka outbox event are created in **one PostgreSQL transaction**. The publisher sends pending outbox events and records publication after Kafka acknowledgment. This pattern enables **at-least-once delivery**, not exactly-once execution.

## What's implemented and verified locally

| Component / capability | Status |
| --- | --- |
| REST: `POST /jobs`, `GET /jobs`, `GET /jobs/{id}` | Verified |
| REST: `POST /jobs/{id}/retry` (DEAD only) | Verified |
| REST: `DELETE /jobs/{id}` (QUEUED only) | Verified |
| PostgreSQL job persistence, result JSON, timestamps | Verified |
| Priority scheduling using `priority DESC, created_at ASC` | Implemented |
| Worker goroutine pool and `FOR UPDATE SKIP LOCKED` | Verified |
| Claim tokens, lease heartbeat, timeout and recovery | Verified in PostgreSQL worker |
| Exponential backoff, retries, and DEAD state | Verified in PostgreSQL worker |
| Kafka broker, producer, consumer group, explicit offset commits | Verified |
| Transactional `job_outbox` and publisher | Verified |
| Kafka event → specific job claim → successful execution | Verified |
| Redis connectivity and `SET NX` lock + owner-safe unlock | Verified separately |
| Docker images for API, Kafka worker, outbox publisher | Built |
| Docker Compose: API, worker, publisher, Kafka, Redis | Verified running |
| Idempotency table, service/repository and HTTP handler | Implemented locally; final 201/200/409 test **pending** |
| Kubernetes cluster and workload deployment | **Not yet working** |
| gRPC, Prometheus/Grafana, CI/CD, automated tests | **Pending** |

### Verified end-to-end job

A `sum` job submitted through the Docker API returned:

```json
{
  "id": "c36711977a7d8292",
  "status": "SUCCESS",
  "retry_count": 0,
  "result": { "sum": 600 }
}
```

Input payload: `{"numbers":[100,200,300]}`. The API connected to PostgreSQL, the outbox publisher delivered to Kafka, and the Kafka worker updated the result.

## REST API

| Method | Route | Purpose |
| --- | --- | --- |
| POST | `/jobs` | Submit job |
| GET | `/jobs` | List jobs |
| GET | `/jobs/{id}` | Retrieve job and status |
| POST | `/jobs/{id}/retry` | Requeue a DEAD job |
| DELETE | `/jobs/{id}` | Cancel a QUEUED job |

Example submission:

```json
{
  "type": "sum",
  "payload": { "numbers": [100, 200, 300] },
  "priority": 10,
  "max_retries": 3
}
```

The local HTTP handler also supports an optional `Idempotency-Key` header. The intended behavior is first submission `201`, repeated identical submission `200` with the same ID, and reuse of the key for different content `409`. These cases still require complete end-to-end verification.

## How jobs are processed

```text
QUEUED --claim--> PROCESSING --success--> SUCCESS
  ^                    |
  |                    +--failure--> QUEUED (retry/backoff) or DEAD
  +--expired lease-----+

QUEUED --cancel--> CANCELLED
DEAD --manual retry--> QUEUED
```

- PostgreSQL row locks and claim tokens prevent concurrent database ownership of the same queued job.
- The polling worker renews leases and can recover abandoned jobs; a forced-crash recovery test was completed.
- The Kafka worker consumes events and claims the referenced job ID directly.
- Duplicate notifications, retries after a Kafka worker crash, and external side-effect idempotency require more work. The present proof of concept must **not** be described as exactly-once or production-grade.

## Project layout (latest local working tree)

```text
cmd/
  api/
  worker/
  kafka-test/
  kafka-consumer/
  kafka-worker/
  outbox-publisher/
  redis-test/
  redis-lock-test/
internal/
  database/
  handler/
  kafka/
  model/
  redisclient/
  repository/
  service/
  worker/
Dockerfile
compose.kafka.yml
compose.redis.yml
compose.apps.yml
go.mod
go.sum
README.md
```

Some paths may not appear on GitHub until the updated local code is pushed.

## Running locally

### Prerequisites

- Go, Git, Docker Desktop with Linux containers
- PostgreSQL running locally with a `task_scheduler` database and the required `jobs`, `job_outbox`, and `job_idempotency` schema
- Optional Postman or cURL for API verification

**Database migrations are still TODO**; the development schema was assembled manually.

### Native Go (Windows CMD)

Set your own URL-encoded PostgreSQL password (do not commit or share it):

```bat
set "DATABASE_URL=postgres://postgres:YOUR_URL_ENCODED_PASSWORD@localhost:5432/task_scheduler?sslmode=disable"
go run ./cmd/api
```

Additional processes may be started in separate CMD terminals with the required environment variables:

```bat
go run ./cmd/worker
go run ./cmd/outbox-publisher
go run ./cmd/kafka-worker
```

For isolated Kafka execution tests, stop the database-polling worker so it cannot claim the same queued job before the Kafka worker.

### Docker Compose (locally verified topology)

PostgreSQL stays on the **Windows host**. The Go services, Kafka, and Redis run in Docker.

```bat
set "DOCKER_DATABASE_URL=postgres://postgres:YOUR_URL_ENCODED_PASSWORD@host.docker.internal:5432/task_scheduler?sslmode=disable"
docker build --build-arg APP=api -t scheduler-api:local .
docker build --build-arg APP=kafka-worker -t scheduler-kafka-worker:local .
docker build --build-arg APP=outbox-publisher -t scheduler-outbox-publisher:local .
docker compose -f compose.kafka.yml -f compose.redis.yml -f compose.apps.yml up -d --no-build
docker compose -f compose.kafka.yml -f compose.redis.yml -f compose.apps.yml ps
```

The tested Docker API is at **`http://localhost:8081`**, mapped to container port 8080. Host port 8081 was chosen because port 8080 was occupied locally. Environment variables are set per CMD terminal.

Test:

1. POST the example JSON to `http://localhost:8081/jobs`.
2. Get the returned job ID.
3. GET `http://localhost:8081/jobs/{id}` and verify `SUCCESS` and `{"sum":600}`.

## Remaining development roadmap

### P0 — Correctness and test coverage

- [ ] Verify idempotency `201` / `200` / `409` cases, including concurrent submissions.
- [ ] Implement durable re-dispatch of retries for Kafka-driven execution; currently the polling worker handles retries separately.
- [ ] Handle failed Kafka callbacks, offset commit policy, rebalance, duplicate delivery and replay robustly.
- [ ] Integrate expired-lease recovery into the Kafka-driven architecture.
- [ ] Prevent duplicate external side effects, not only double database claims.
- [ ] Write versioned database migrations and schema setup instructions.
- [ ] Add unit and integration tests; `go test ./...` currently mostly reports **[no test files]**.
- [ ] Test failed workers, restarted API, lost Kafka/PostgreSQL connectivity, malformed payloads, and timeout behavior.

### P1 — Infrastructure and deployment

- [ ] Integrate Redis in actual scheduler code for caching, coordination or rate limiting; handle lock expiration and failures safely.
- [ ] Build a portable full-stack Compose setup including PostgreSQL, persistent volume, health checks, and safe startup ordering.
- [ ] Enable Docker Desktop Kubernetes and configure a valid `kubectl` context; at last check no contexts or reachable nodes were present.
- [ ] Add Kubernetes API/worker Deployments, Services, ConfigMaps, Secrets, probes, rollout and scaling tests.
- [ ] Improve Kafka availability and operational handling; current development uses a single broker.

### P2 — Production hardening and portfolio polish

- [ ] Add Prometheus metrics and Grafana dashboards for throughput, latency, errors and Kafka lag.
- [ ] Add gRPC/Protobuf internal API if justified.
- [ ] Add Kafka dead-letter queue and manual inspection/replay.
- [ ] Document Kafka-vs-priority scheduling trade-offs and fairness policy.
- [ ] Add authentication, authorization, rate limiting, input limits, TLS and secure secret management.
- [ ] Implement GitHub Actions for formatting, vetting, tests and Docker image builds.
- [ ] Perform load and fault-injection tests; publish only measured performance numbers.
- [ ] Add architecture diagrams, operational runbooks and a license.

## Engineering concepts demonstrated

Go concurrency, goroutines, database transactions and advisory locks, PostgreSQL `FOR UPDATE SKIP LOCKED`, leases and fencing via claim tokens, Kafka consumer groups and offsets, transactional outbox, at-least-once delivery, Redis locking, multi-stage Docker builds, and Docker Compose integration.

**Security:** Do not commit plaintext passwords, `.env` secrets, compiled executables or private keys. Rotate credentials that have been accidentally exposed. This repository is a **development portfolio project**, not a production deployment.

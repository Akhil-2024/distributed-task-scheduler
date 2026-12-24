# Distributed Task Scheduler & Fault-Tolerant Job Processing Platform

A **Python 3.12 / FastAPI** port of the original Go project. It demonstrates priority scheduling, concurrent background workers, PostgreSQL transactions, Redis coordination, Kafka event delivery, retry handling and recovery. The original implementation remains in repository history.

## Architecture

```text
REST / gRPC -> Python API -> PostgreSQL (jobs + idempotency + outbox)
                                  |
                                  +-> publisher -> Kafka jobs topic
                                                         |
Redis short recovery-leader lease -> worker pool <-------+
                                  -> priority claim in PostgreSQL
                                  -> execute / retry / finalize
```

PostgreSQL is the authoritative priority queue: workers receive Kafka wake-up notifications and independently poll claimable rows, ordered by priority descending then creation time. Kafka is not a strict priority queue. Multiple worker threads/processes use `FOR UPDATE SKIP LOCKED`; a UUID claim token and 60-second lease fence stale completion writes. The built-in operations take at most 30 seconds. Recovery moves expired claims to QUEUED or DEAD and counts crashes toward the retry budget. Redis coordinates recovery scans, but PostgreSQL correctness does not depend on Redis.

The API creates both the job and outbox row in one transaction. Publisher marks an outbox row delivered only after Kafka acknowledgment. Duplicate notifications are safe because job claims are atomic. Delivery is **at least once**; arbitrary external side effects are not exactly-once. Email is simulated. Outbox notifications for delayed retries may precede their eligibility; DB polling guarantees eligible work can still be found.

## Run locally

Install Docker Desktop (Linux containers); use a new database volume for this Python schema. Back up an old Go database before attempting a separate migration; this port does not migrate its old schema/data.

```bash
docker compose up -d --build
docker compose ps
docker compose logs -f api worker publisher
```

REST API and Swagger: http://localhost:8081/docs  
gRPC: localhost:50051, service contract in `app/scheduler.proto`. gRPC is development-only, insecure transport; use TLS and authentication before exposure.

```bash
curl -X POST http://localhost:8081/jobs -H "Content-Type: application/json" -H "Idempotency-Key: example-1" -d '{"type":"sum","payload":{"numbers":[100,200,300]},"priority":10,"max_retries":3}'
```

Copy the returned job ID and call `GET /jobs/{id}`. Expected final result: `{"sum":600}` with SUCCESS status. Repeat the identical request and key for 200 with the same ID; a different request using the key returns 409.

| Method | Endpoint | Function |
|---|---|---|
| POST | /jobs | Create job (optional Idempotency-Key) |
| GET | /jobs | Paginated list |
| GET | /jobs/{id} | Status/result |
| POST | /jobs/{id}/retry | Requeue DEAD job |
| DELETE | /jobs/{id} | Cancel QUEUED job |
| GET | /health | PostgreSQL readiness |
| GET | /metrics | Prometheus text-format state and outbox counts |

gRPC methods: SubmitJob and GetJob. Generate Python stubs locally with `python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. app/scheduler.proto`. Supported task types: sum, sleep, noop, send_email (simulated), fail, fail_email. The fail tasks intentionally demonstrate exponential retry and DEAD handling.

## Tests

```bash
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m unittest discover -s tests
# with compose running:
python tests/smoke.py
```

Optional PostgreSQL integration tests: point DATABASE_URL at a **fresh isolated disposable PostgreSQL database**, set RUN_DB_TESTS=1, install httpx and run unittest discovery without running worker processes. CI runs the unit tests and Compose smoke tests. Do not set RUN_DB_TESTS on a shared or production database.

## Kubernetes templates

`k8s/workloads.yaml` contains API/worker/publisher deployments and an API service. Provision PostgreSQL, Redis and Kafka separately; build/push or load the image `scheduler-python:local` into your cluster and create a Secret named scheduler-config containing DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS. Apply the manifests then port-forward the service. The gRPC service is available in Compose; Kubernetes gRPC service, TLS and cluster deployment validation remain future work.

```bash
docker build -t scheduler-python:local .
kubectl apply -f k8s/workloads.yaml
kubectl port-forward svc/scheduler-api 8081:8080
```

## Repository layout

- app/api.py — FastAPI request handling and job lifecycle
- app/db.py, schema.sql — transactional state, priority claims, leases and recovery
- app/tasks.py — bounded task handlers and exponential backoff
- app/worker.py, publisher.py — concurrent workers and Kafka publication
- app/rpc.py, scheduler.proto — gRPC service
- compose.yaml, Dockerfile, k8s/ — local stack and deployment templates
- tests/ — unit, PostgreSQL integration and end-to-end smoke tests

## Verification status

Python unit tests and API import/schema checks passed during the port. Full Docker/Kafka, Redis, PostgreSQL integration, failure-injection and Kubernetes execution require an environment with network sockets and container services; no new production throughput or cloud deployment is claimed. This is a portfolio implementation, not a hardened production service. Add authentication, resource quotas, managed secrets, TLS, HA brokers, durable external effect idempotency, dashboards and measured load tests before production use.

**Resume-safe description (after you run and understand the implementation):** Python/FastAPI distributed job scheduler with PostgreSQL priority claims, concurrent workers, retries and lease recovery, transactional Kafka outbox, Redis coordination, REST/gRPC, Docker, Kubernetes manifests and monitoring endpoint.

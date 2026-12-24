"""PostgreSQL owns all state transitions; Redis and Kafka are advisory."""
import os
import uuid
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


def connect():
    return psycopg.connect(os.getenv("DATABASE_URL", "postgresql://scheduler:scheduler_dev@localhost:5432/scheduler"),
                           row_factory=dict_row, connect_timeout=5)


def migrate():
    with connect() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(9032026)")
        conn.execute(Path(__file__).with_name("schema.sql").read_text())


def event(conn, job_id):
    conn.execute("INSERT INTO job_outbox(job_id) VALUES (%s)", (job_id,))


def claim(worker_id):
    token = str(uuid.uuid4())
    with connect() as conn:
        return conn.execute("""
            WITH next_job AS (
              SELECT id FROM jobs WHERE status='QUEUED' AND available_at<=now()
              ORDER BY priority DESC, created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE jobs j SET status='PROCESSING', claim_token=%s, worker_id=%s,
              lease_until=now()+interval '60 seconds', started_at=now(), updated_at=now()
            FROM next_job WHERE j.id=next_job.id RETURNING j.*
        """, (token, worker_id)).fetchone()


def finish(job, result=None, error=None):
    from .tasks import backoff
    with connect() as conn:
        if error is None:
            return conn.execute("""
                UPDATE jobs SET status='SUCCESS', result=%s, last_error=NULL,
                  finished_at=now(), updated_at=now(), lease_until=NULL, claim_token=NULL
                WHERE id=%s AND claim_token=%s AND status='PROCESSING' AND lease_until>now()
            """, (Jsonb(result), job["id"], job["claim_token"])).rowcount == 1
        attempts = job["retry_count"] + 1
        state = "QUEUED" if attempts <= job["max_retries"] else "DEAD"
        row = conn.execute("""
            UPDATE jobs SET status=%s, retry_count=%s, last_error=%s,
              available_at=now()+make_interval(secs=>%s), updated_at=now(),
              finished_at=CASE WHEN %s='DEAD' THEN now() ELSE NULL END,
              lease_until=NULL, claim_token=NULL, worker_id=NULL
            WHERE id=%s AND claim_token=%s AND status='PROCESSING' AND lease_until>now()
            RETURNING id
        """, (state, attempts, str(error)[:1000], backoff(attempts), state,
              job["id"], job["claim_token"])).fetchone()
        if row and state == "QUEUED":
            event(conn, row["id"])
        return bool(row)


def recover():
    """Expire leases atomically; count crash attempts against the retry budget."""
    with connect() as conn:
        rows = conn.execute("""
            UPDATE jobs SET status=CASE WHEN retry_count<max_retries THEN 'QUEUED' ELSE 'DEAD' END,
              retry_count=retry_count+1, last_error='worker lease expired', available_at=now(),
              updated_at=now(), finished_at=CASE WHEN retry_count>=max_retries THEN now() ELSE NULL END,
              worker_id=NULL, claim_token=NULL, lease_until=NULL
            WHERE status='PROCESSING' AND lease_until<=now() RETURNING id,status
        """).fetchall()
        for row in rows:
            if row["status"] == "QUEUED":
                event(conn, row["id"])
        return len(rows)

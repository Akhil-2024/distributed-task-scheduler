import uuid
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, Header, HTTPException, Query, Response
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field
from psycopg.types.json import Jsonb

from .db import connect, event, migrate
from .tasks import fingerprint


@asynccontextmanager
async def lifespan(app):
    migrate()
    yield


app = FastAPI(title="Distributed Task Scheduler", lifespan=lifespan)


class JobRequest(BaseModel):
    type: str = Field(min_length=1, max_length=64)
    payload: dict = Field(default_factory=dict)
    priority: int = Field(default=0, ge=-100, le=100)
    max_retries: int = Field(default=3, ge=0, le=10)


def public(row):
    return {k: v for k, v in row.items() if k != "claim_token"}


@app.post("/jobs", status_code=201)
def create_job(body: JobRequest, response: Response,
               idempotency_key: Annotated[str | None, Header(max_length=255)] = None):
    data = body.model_dump()
    try:
        digest = fingerprint(data)
    except (ValueError, TypeError):
        raise HTTPException(422, "payload must be finite JSON")
    key = (idempotency_key or "").strip()
    with connect() as conn:
        if key:
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (key,))
            old = conn.execute("SELECT * FROM job_idempotency WHERE key=%s", (key,)).fetchone()
            if old:
                if old["fingerprint"] != digest:
                    raise HTTPException(409, "idempotency key reused with different request")
                response.status_code = 200
                return public(conn.execute("SELECT * FROM jobs WHERE id=%s", (old["job_id"],)).fetchone())
        job_id = uuid.uuid4()
        row = conn.execute("""
            INSERT INTO jobs(id,type,payload,status,priority,max_retries)
            VALUES (%s,%s,%s,'QUEUED',%s,%s) RETURNING *
        """, (job_id, body.type, Jsonb(body.payload), body.priority, body.max_retries)).fetchone()
        if key:
            conn.execute("INSERT INTO job_idempotency VALUES (%s,%s,%s)", (key,digest,job_id))
        event(conn, job_id)
    return public(row)


@app.get("/jobs")
def list_jobs(limit: int = Query(50,ge=1,le=200), offset: int = Query(0,ge=0)):
    with connect() as conn:
        return [public(r) for r in conn.execute("SELECT * FROM jobs ORDER BY created_at DESC,id LIMIT %s OFFSET %s",(limit,offset)).fetchall()]


@app.get("/jobs/{job_id}")
def get_job(job_id: uuid.UUID):
    with connect() as conn:
        row = conn.execute("SELECT * FROM jobs WHERE id=%s",(job_id,)).fetchone()
        if not row:
            raise HTTPException(404,"job not found")
        return public(row)


def transition(job_id, old, new):
    with connect() as conn:
        row = conn.execute("""
            UPDATE jobs SET status=%s, updated_at=now(), available_at=now(),
              retry_count=CASE WHEN %s='QUEUED' THEN 0 ELSE retry_count END,
              last_error=CASE WHEN %s='QUEUED' THEN NULL ELSE last_error END,
              finished_at=CASE WHEN %s='CANCELLED' THEN now() ELSE NULL END
            WHERE id=%s AND status=%s RETURNING *
        """,(new,new,new,new,job_id,old)).fetchone()
        if not row:
            if not conn.execute("SELECT 1 FROM jobs WHERE id=%s",(job_id,)).fetchone():
                raise HTTPException(404,"job not found")
            raise HTTPException(409,f"job must be {old}")
        if new=="QUEUED":
            event(conn,job_id)
        return public(row)


@app.post("/jobs/{job_id}/retry")
def retry_job(job_id: uuid.UUID):
    return transition(job_id,"DEAD","QUEUED")


@app.delete("/jobs/{job_id}")
def cancel_job(job_id: uuid.UUID):
    return transition(job_id,"QUEUED","CANCELLED")


@app.get("/health")
def health():
    with connect() as conn:
        conn.execute("SELECT 1")
    return {"status":"ok"}


@app.get("/metrics",response_class=PlainTextResponse)
def metrics():
    with connect() as conn:
        rows=conn.execute("SELECT status,count(*) AS n FROM jobs GROUP BY status").fetchall()
        pending=conn.execute("SELECT count(*) AS n FROM job_outbox WHERE published_at IS NULL").fetchone()["n"]
    counts={r["status"]:r["n"] for r in rows}
    return "# TYPE scheduler_jobs gauge\n"+"".join(f'scheduler_jobs{{status="{s}"}} {counts.get(s,0)}\n' for s in ("QUEUED","PROCESSING","SUCCESS","DEAD","CANCELLED"))+f"# TYPE scheduler_outbox_pending gauge\nscheduler_outbox_pending {pending}\n"

CREATE TABLE IF NOT EXISTS jobs (
 id UUID PRIMARY KEY, type TEXT NOT NULL, payload JSONB NOT NULL,
 status TEXT NOT NULL CHECK (status IN ('QUEUED','PROCESSING','SUCCESS','DEAD','CANCELLED')),
 priority INTEGER NOT NULL DEFAULT 0,
 retry_count INTEGER NOT NULL DEFAULT 0, max_retries INTEGER NOT NULL,
 result JSONB, last_error TEXT, worker_id TEXT, claim_token UUID,
 available_at TIMESTAMPTZ NOT NULL DEFAULT now(), lease_until TIMESTAMPTZ,
 started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS jobs_ready_idx ON jobs(priority DESC,created_at,id) WHERE status='QUEUED';
CREATE INDEX IF NOT EXISTS jobs_lease_idx ON jobs(lease_until) WHERE status='PROCESSING';
CREATE TABLE IF NOT EXISTS job_idempotency (
 key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, job_id UUID NOT NULL REFERENCES jobs(id)
);
CREATE TABLE IF NOT EXISTS job_outbox (
 id BIGSERIAL PRIMARY KEY, job_id UUID NOT NULL REFERENCES jobs(id),
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_pending_idx ON job_outbox(id) WHERE published_at IS NULL;

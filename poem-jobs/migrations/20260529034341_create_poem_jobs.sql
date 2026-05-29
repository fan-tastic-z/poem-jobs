-- Add migration script here
CREATE TABLE IF NOT EXISTS poem_jobs (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  queue TEXT NOT NULL DEFAULT 'default',
  payload TEXT NOT NULL,
  status TEXT NOT NULL,

  run_at TEXT NOT NULL,
  locked_at TEXT,
  locked_by TEXT,

  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  last_error TEXT,

  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_poem_jobs_dequeue
ON poem_jobs (queue, status, run_at, created_at);
CREATE INDEX IF NOT EXISTS idx_poem_jobs_status
ON poem_jobs (status);

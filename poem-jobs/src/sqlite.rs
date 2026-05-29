use crate::{
    PoemJobsError, Result,
    backend::{Backend, DequeueOptions},
    stored_job::{JobStatus, NewJob, StoredJob},
};
use async_trait::async_trait;
use exn::ResultExt;
use jiff::Timestamp;
use sqlx::{Executor, Row, SqlitePool, sqlite::SqlitePoolOptions};
use uuid::Uuid;

const MIGRATION_0001: &str = include_str!("../migrations//20260529034341_create_poem_jobs.sql");
const SELECT_JOB_COLUMNS: &str = r#"
    SELECT
        id, name, queue, payload, status,
        run_at, locked_at, locked_by,
        attempts, max_attempts, last_error,
        created_at, updated_at
    FROM poem_jobs
"#;

#[derive(Debug, Clone)]
pub struct SqliteBackend {
    pool: SqlitePool,
}

impl SqliteBackend {
    pub async fn connect(database_url: &str) -> Result<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect(database_url)
            .await
            .or_raise(|| PoemJobsError::new("failed to connect sqlite"))?;

        Ok(Self { pool })
    }

    #[must_use]
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }

    #[must_use]
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn migrate(&self) -> Result<()> {
        self.pool
            .execute(MIGRATION_0001)
            .await
            .or_raise(|| PoemJobsError::new("failed to execute migrate"))?;

        Ok(())
    }
}

#[async_trait]
impl Backend for SqliteBackend {
    async fn enqueue(&self, job: NewJob) -> Result<String> {
        let now = Timestamp::now();
        let id = Uuid::now_v7().to_string();
        let payload = serde_json::to_string(&job.payload).or_raise(|| {
            PoemJobsError::new(format!(
                "faild to serde json to string payload {:?}",
                &job.payload
            ))
        })?;
        sqlx::query(
            r#"
            INSERT INTO poem_jobs (
                id, name, queue, payload, status,
                run_at, locked_at, locked_by,
                attempts, max_attempts, last_error,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, 0, ?, NULL, ?, ?)
            "#,
        )
        .bind(&id)
        .bind(&job.name)
        .bind(&job.queue)
        .bind(payload)
        .bind(JobStatus::Queued.as_str())
        .bind(timestamp_to_text(job.run_at))
        .bind(i64::from(job.max_attempts))
        .bind(timestamp_to_text(now))
        .bind(timestamp_to_text(now))
        .execute(&self.pool)
        .await
        .or_raise(|| PoemJobsError::new("failed to add data to sqlite"))?;

        Ok(id)
    }

    async fn dequeue(&self, opts: DequeueOptions) -> Result<Option<StoredJob>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .or_raise(|| PoemJobsError::new("failed to start sqlite tx"))?;

        let job_id: Option<String> = sqlx::query_scalar(
            r#"
            SELECT id
            FROM poem_jobs
            WHERE status = ?
              AND queue = ?
              AND run_at <= ?
            ORDER BY run_at ASC, created_at ASC
            LIMIT 1
            "#,
        )
        .bind(JobStatus::Queued.as_str())
        .bind(&opts.queue)
        .bind(timestamp_to_text(opts.now))
        .fetch_optional(&mut *tx)
        .await
        .or_raise(|| PoemJobsError::new("failed to query sqliate"))?;

        let Some(job_id) = job_id else {
            tx.commit()
                .await
                .or_raise(|| PoemJobsError::new("failed to commit sqliate"))?;
            return Ok(None);
        };

        sqlx::query(
            r#"
            UPDATE poem_jobs
            SET status = ?,
                locked_at = ?,
                locked_by = ?,
                attempts = attempts + 1,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(JobStatus::Processing.as_str())
        .bind(timestamp_to_text(opts.now))
        .bind(&opts.worker_id)
        .bind(timestamp_to_text(opts.now))
        .bind(&job_id)
        .execute(&mut *tx)
        .await
        .or_raise(|| PoemJobsError::new(""))?;

        let query = format!("{SELECT_JOB_COLUMNS} WHERE id = ?");
        let row = sqlx::query(&query)
            .bind(&job_id)
            .fetch_one(&mut *tx)
            .await
            .or_raise(|| PoemJobsError::new("failed to fetch one data from sqlite"))?;

        tx.commit()
            .await
            .or_raise(|| PoemJobsError::new("failed to tx commit sqlite"))?;

        row_to_stored_job(row).map(Some)
    }

    async fn complete(&self, job_id: &str) -> Result<()> {
        let now = Timestamp::now();
        let result = sqlx::query(
            r#"
            UPDATE poem_jobs
            SET status = ?,
                locked_at = NULL,
                locked_by = NULL,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(JobStatus::Completed.as_str())
        .bind(timestamp_to_text(now))
        .bind(job_id)
        .execute(&self.pool)
        .await
        .or_raise(|| PoemJobsError::new("failed to update jobs to completed"))?;

        ensure_job_updated(job_id, result.rows_affected())
    }

    async fn retry(&self, job_id: &str, error: String, run_at: Timestamp) -> Result<()> {
        let now = Timestamp::now();
        let result = sqlx::query(
            r#"
            UPDATE poem_jobs
            SET status = ?,
                run_at = ?,
                locked_at = NULL,
                locked_by = NULL,
                last_error = ?,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(JobStatus::Queued.as_str())
        .bind(timestamp_to_text(run_at))
        .bind(error)
        .bind(timestamp_to_text(now))
        .bind(job_id)
        .execute(&self.pool)
        .await
        .or_raise(|| PoemJobsError::new("failed to retry job"))?;

        ensure_job_updated(job_id, result.rows_affected())
    }

    async fn mark_dead(&self, job_id: &str, error: String) -> Result<()> {
        let now = Timestamp::now();
        let result = sqlx::query(
            r#"
            UPDATE poem_jobs
            SET status = ?,
                locked_at = NULL,
                locked_by = NULL,
                last_error = ?,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(JobStatus::Dead.as_str())
        .bind(error)
        .bind(timestamp_to_text(now))
        .bind(job_id)
        .execute(&self.pool)
        .await
        .or_raise(|| PoemJobsError::new("failed to mark dead job"))?;

        ensure_job_updated(job_id, result.rows_affected())
    }

    async fn cancel(&self, job_id: &str) -> Result<()> {
        let now = Timestamp::now();
        let result = sqlx::query(
            r#"
            UPDATE poem_jobs
            SET status = ?,
                locked_at = NULL,
                locked_by = NULL,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(JobStatus::Cancelled.as_str())
        .bind(timestamp_to_text(now))
        .bind(job_id)
        .execute(&self.pool)
        .await
        .or_raise(|| PoemJobsError::new("failed to cancel job"))?;

        ensure_job_updated(job_id, result.rows_affected())
    }

    async fn requeue(&self, job_id: &str, run_at: Timestamp) -> Result<()> {
        let now = Timestamp::now();
        let result = sqlx::query(
            r#"
            UPDATE poem_jobs
            SET status = ?,
                run_at = ?,
                locked_at = NULL,
                locked_by = NULL,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(JobStatus::Queued.as_str())
        .bind(timestamp_to_text(run_at))
        .bind(timestamp_to_text(now))
        .bind(job_id)
        .execute(&self.pool)
        .await
        .or_raise(|| PoemJobsError::new("failed to requeue job"))?;

        ensure_job_updated(job_id, result.rows_affected())
    }

    async fn get(&self, job_id: &str) -> Result<Option<StoredJob>> {
        let query = format!("{SELECT_JOB_COLUMNS} WHERE id = ?");
        let row = sqlx::query(&query)
            .bind(job_id)
            .fetch_optional(&self.pool)
            .await
            .or_raise(|| PoemJobsError::new("failed to fetch from sqlite"))?;

        row.map(row_to_stored_job).transpose()
    }

    async fn list(&self) -> Result<Vec<StoredJob>> {
        let query = format!("{SELECT_JOB_COLUMNS} ORDER BY created_at ASC");
        let rows = sqlx::query(&query)
            .fetch_all(&self.pool)
            .await
            .or_raise(|| PoemJobsError::new("failed to query data from sqlite"))?;

        rows.into_iter().map(row_to_stored_job).collect()
    }
}

fn ensure_job_updated(job_id: &str, rows_affected: u64) -> Result<()> {
    if rows_affected == 0 {
        return Err(PoemJobsError::new(format!("job id {:?} not found", job_id)).into());
    }

    Ok(())
}

fn timestamp_to_text(timestamp: Timestamp) -> String {
    timestamp.to_string()
}

fn parse_timestamp(value: String) -> Result<Timestamp> {
    value
        .parse::<Timestamp>()
        .or_raise(|| PoemJobsError::new(format!("failed to parse timestamp {:?}", value)))
}

fn parse_optional_timestamp(value: Option<String>) -> Result<Option<Timestamp>> {
    value.map(parse_timestamp).transpose()
}

fn row_to_stored_job(row: sqlx::sqlite::SqliteRow) -> Result<StoredJob> {
    let payload: String = row.get("payload");
    let payload = serde_json::from_str(&payload).or_raise(|| {
        PoemJobsError::new(format!("failed to serde json from payload {:?}", payload))
    })?;

    let status: String = row.get("status");
    let status = status
        .parse::<JobStatus>()
        .or_raise(|| PoemJobsError::new(format!("failed to parse status {:?}", status)))?;

    let attempts: i64 = row.get("attempts");
    let max_attempts: i64 = row.get("max_attempts");

    Ok(StoredJob {
        id: row.get("id"),
        name: row.get("name"),
        queue: row.get("queue"),
        payload,
        status,
        run_at: parse_timestamp(row.get("run_at"))?,
        locked_at: parse_optional_timestamp(row.get("locked_at"))?,
        locked_by: row.get("locked_by"),
        attempts: u32::try_from(attempts)
            .or_raise(|| PoemJobsError::new(format!("attempts value is invalid {}", attempts)))?,
        max_attempts: u32::try_from(max_attempts).or_raise(|| {
            PoemJobsError::new(format!("max_attempts value is invalid {:?}", max_attempts))
        })?,
        last_error: row.get("last_error"),
        created_at: parse_timestamp(row.get("created_at"))?,
        updated_at: parse_timestamp(row.get("updated_at"))?,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    async fn setup_backend() -> SqliteBackend {
        let backend = SqliteBackend::connect("sqlite::memory:").await.unwrap();
        backend.migrate().await.unwrap();
        backend
    }

    async fn enqueue_ready_job(backend: &SqliteBackend) -> String {
        enqueue_job_at(backend, Timestamp::now()).await
    }

    async fn enqueue_job_at(backend: &SqliteBackend, run_at: Timestamp) -> String {
        backend
            .enqueue(NewJob {
                name: "hello".to_string(),
                queue: "default".to_string(),
                payload: json!({ "name": "doyoudo" }),
                run_at,
                max_attempts: 3,
            })
            .await
            .unwrap()
    }

    fn assert_job_not_found(result: Result<()>, job_id: &str) {
        let err = result.unwrap_err();
        let job_err = PoemJobsError::new(format!("job id {:?} not found", job_id));
        assert_eq!(err.0, job_err.0);
    }

    #[tokio::test]
    async fn migrate_creates_poem_jobs_table() {
        let backend = setup_backend().await;

        let table_name: Option<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'poem_jobs'",
        )
        .fetch_optional(backend.pool())
        .await
        .unwrap();

        assert_eq!(table_name.as_deref(), Some("poem_jobs"));
    }

    #[tokio::test]
    async fn enqueue_and_list_jobs() {
        let backend = setup_backend().await;

        let run_at = Timestamp::now();
        let id = backend
            .enqueue(NewJob {
                name: "hello".to_string(),
                queue: "default".to_string(),
                payload: json!({ "name": "doyoudo" }),
                run_at,
                max_attempts: 3,
            })
            .await
            .unwrap();

        let jobs = backend.list().await.unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].id, id);
        assert_eq!(jobs[0].name, "hello");
        assert_eq!(jobs[0].queue, "default");
        assert_eq!(jobs[0].payload, json!({ "name": "doyoudo" }));
        assert_eq!(jobs[0].status, JobStatus::Queued);
        assert_eq!(jobs[0].run_at, run_at);
        assert_eq!(jobs[0].attempts, 0);
        assert_eq!(jobs[0].max_attempts, 3);
        assert!(jobs[0].locked_at.is_none());
        assert!(jobs[0].locked_by.is_none());
        assert!(jobs[0].last_error.is_none());
    }

    #[tokio::test]
    async fn get_job_by_id() {
        let backend = setup_backend().await;
        let id = enqueue_ready_job(&backend).await;

        let job = backend.get(&id).await.unwrap().unwrap();
        assert_eq!(job.id, id);
        assert_eq!(job.name, "hello");
        assert_eq!(job.status, JobStatus::Queued);
    }

    #[tokio::test]
    async fn get_missing_job_returns_none() {
        let backend = setup_backend().await;

        let job = backend.get("missing").await.unwrap();
        assert!(job.is_none());
    }

    #[tokio::test]
    async fn dequeue_returns_none_when_empty() {
        let backend = setup_backend().await;

        let job = backend
            .dequeue(DequeueOptions {
                queue: "default".to_string(),
                worker_id: "worker-1".to_string(),
                now: Timestamp::now(),
            })
            .await
            .unwrap();

        assert!(job.is_none());
    }

    #[tokio::test]
    async fn dequeue_returns_ready_job_and_marks_processing() {
        let backend = setup_backend().await;

        let now = Timestamp::now();
        let id = backend
            .enqueue(NewJob {
                name: "hello".to_string(),
                queue: "default".to_string(),
                payload: json!({ "name": "doyoudo" }),
                run_at: now,
                max_attempts: 3,
            })
            .await
            .unwrap();

        let job = backend
            .dequeue(DequeueOptions {
                queue: "default".to_string(),
                worker_id: "worker-1".to_string(),
                now,
            })
            .await
            .unwrap()
            .unwrap();

        assert_eq!(job.id, id);
        assert_eq!(job.status, JobStatus::Processing);
        assert_eq!(job.attempts, 1);
        assert_eq!(job.locked_at, Some(now));
        assert_eq!(job.locked_by.as_deref(), Some("worker-1"));

        let stored = backend.get(&id).await.unwrap().unwrap();
        assert_eq!(stored.status, JobStatus::Processing);
        assert_eq!(stored.attempts, 1);
    }

    #[tokio::test]
    async fn dequeue_skips_future_job() {
        let backend = setup_backend().await;

        let now = Timestamp::now();
        let future = now
            .checked_add(jiff::SignedDuration::from_secs(60))
            .unwrap();
        backend
            .enqueue(NewJob {
                name: "hello".to_string(),
                queue: "default".to_string(),
                payload: json!({ "name": "doyoudo" }),
                run_at: future,
                max_attempts: 3,
            })
            .await
            .unwrap();

        let job = backend
            .dequeue(DequeueOptions {
                queue: "default".to_string(),
                worker_id: "worker-1".to_string(),
                now,
            })
            .await
            .unwrap();

        assert!(job.is_none());
    }

    #[tokio::test]
    async fn dequeue_uses_queue_filter() {
        let backend = setup_backend().await;

        let now = Timestamp::now();
        backend
            .enqueue(NewJob {
                name: "hello".to_string(),
                queue: "emails".to_string(),
                payload: json!({ "name": "doyoudo" }),
                run_at: now,
                max_attempts: 3,
            })
            .await
            .unwrap();

        let job = backend
            .dequeue(DequeueOptions {
                queue: "default".to_string(),
                worker_id: "worker-1".to_string(),
                now,
            })
            .await
            .unwrap();

        assert!(job.is_none());
    }

    #[tokio::test]
    async fn complete_marks_job_completed() {
        let backend = setup_backend().await;
        let now = Timestamp::now();
        let id = enqueue_job_at(&backend, now).await;
        let job = backend
            .dequeue(DequeueOptions {
                queue: "default".to_string(),
                worker_id: "worker-1".to_string(),
                now,
            })
            .await
            .unwrap()
            .unwrap();

        backend.complete(&job.id).await.unwrap();

        let stored = backend.get(&id).await.unwrap().unwrap();
        assert_eq!(stored.status, JobStatus::Completed);
        assert!(stored.locked_at.is_none());
        assert!(stored.locked_by.is_none());
    }

    #[tokio::test]
    async fn retry_requeues_job_with_error() {
        let backend = setup_backend().await;
        let now = Timestamp::now();
        let id = enqueue_job_at(&backend, now).await;
        let job = backend
            .dequeue(DequeueOptions {
                queue: "default".to_string(),
                worker_id: "worker-1".to_string(),
                now,
            })
            .await
            .unwrap()
            .unwrap();
        let retry_at = now
            .checked_add(jiff::SignedDuration::from_secs(30))
            .unwrap();

        backend
            .retry(&job.id, "temporary failure".to_string(), retry_at)
            .await
            .unwrap();

        let stored = backend.get(&id).await.unwrap().unwrap();
        assert_eq!(stored.status, JobStatus::Queued);
        assert_eq!(stored.run_at, retry_at);
        assert!(stored.locked_at.is_none());
        assert!(stored.locked_by.is_none());
        assert_eq!(stored.last_error.as_deref(), Some("temporary failure"));
    }

    #[tokio::test]
    async fn mark_dead_marks_job_dead_with_error() {
        let backend = setup_backend().await;
        let now = Timestamp::now();
        let id = enqueue_job_at(&backend, now).await;
        let job = backend
            .dequeue(DequeueOptions {
                queue: "default".to_string(),
                worker_id: "worker-1".to_string(),
                now,
            })
            .await
            .unwrap()
            .unwrap();

        backend
            .mark_dead(&job.id, "fatal failure".to_string())
            .await
            .unwrap();

        let stored = backend.get(&id).await.unwrap().unwrap();
        assert_eq!(stored.status, JobStatus::Dead);
        assert!(stored.locked_at.is_none());
        assert!(stored.locked_by.is_none());
        assert_eq!(stored.last_error.as_deref(), Some("fatal failure"));
    }

    #[tokio::test]
    async fn cancel_marks_job_cancelled_and_clears_lock() {
        let backend = setup_backend().await;
        let now = Timestamp::now();
        let id = enqueue_job_at(&backend, now).await;
        backend
            .dequeue(DequeueOptions {
                queue: "default".to_string(),
                worker_id: "worker-1".to_string(),
                now,
            })
            .await
            .unwrap();

        backend.cancel(&id).await.unwrap();

        let stored = backend.get(&id).await.unwrap().unwrap();
        assert_eq!(stored.status, JobStatus::Cancelled);
        assert!(stored.locked_at.is_none());
        assert!(stored.locked_by.is_none());
    }

    #[tokio::test]
    async fn requeue_marks_job_queued_at_run_at_and_clears_lock() {
        let backend = setup_backend().await;
        let now = Timestamp::now();
        let id = enqueue_job_at(&backend, now).await;
        backend
            .dequeue(DequeueOptions {
                queue: "default".to_string(),
                worker_id: "worker-1".to_string(),
                now,
            })
            .await
            .unwrap();
        backend
            .mark_dead(&id, "previous failure".to_string())
            .await
            .unwrap();
        let run_at = now
            .checked_add(jiff::SignedDuration::from_secs(60))
            .unwrap();

        backend.requeue(&id, run_at).await.unwrap();

        let stored = backend.get(&id).await.unwrap().unwrap();
        assert_eq!(stored.status, JobStatus::Queued);
        assert_eq!(stored.run_at, run_at);
        assert!(stored.locked_at.is_none());
        assert!(stored.locked_by.is_none());
        assert_eq!(stored.last_error.as_deref(), Some("previous failure"));
    }

    #[tokio::test]
    async fn update_operations_return_job_not_found_for_missing_job() {
        let backend = setup_backend().await;
        let run_at = Timestamp::now();

        assert_job_not_found(backend.complete("missing").await, "missing");
        assert_job_not_found(
            backend
                .retry("missing", "temporary failure".to_string(), run_at)
                .await,
            "missing",
        );
        assert_job_not_found(
            backend
                .mark_dead("missing", "fatal failure".to_string())
                .await,
            "missing",
        );
        assert_job_not_found(backend.cancel("missing").await, "missing");
        assert_job_not_found(backend.requeue("missing", run_at).await, "missing");
    }
}

use std::sync::Arc;

use crate::{PoemJobsError, Result, backend::DequeueOptions, stored_job::JobStatus};
use async_trait::async_trait;
use jiff::Timestamp;
use mea::mutex::Mutex;
use uuid::Uuid;

use crate::{
    backend::Backend,
    stored_job::{NewJob, StoredJob},
};

#[derive(Debug, Default, Clone)]
pub struct MemoryBackend {
    jobs: Arc<Mutex<Vec<StoredJob>>>,
}

impl MemoryBackend {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl Backend for MemoryBackend {
    async fn enqueue(&self, job: NewJob) -> Result<String> {
        let now = Timestamp::now();
        let id = Uuid::now_v7().to_string();
        let stored = StoredJob {
            id: id.clone(),
            name: job.name,
            queue: job.queue,
            payload: job.payload,
            status: JobStatus::Queued,
            run_at: job.run_at,
            locked_at: None,
            locked_by: None,
            attempts: 0,
            max_attempts: job.max_attempts,
            last_error: None,
            created_at: now,
            updated_at: now,
        };
        self.jobs.lock().await.push(stored);
        Ok(id)
    }

    async fn dequeue(&self, opts: DequeueOptions) -> Result<Option<StoredJob>> {
        let mut jobs = self.jobs.lock().await;

        let Some(job) = jobs
            .iter_mut()
            .filter(|job| {
                job.status == JobStatus::Queued && job.queue == opts.queue && job.run_at <= opts.now
            })
            .min_by_key(|job| (job.run_at, job.created_at))
        else {
            return Ok(None);
        };

        job.status = JobStatus::Processing;
        job.locked_at = Some(opts.now);
        job.locked_by = Some(opts.worker_id);
        job.attempts += 1;
        job.updated_at = opts.now;

        Ok(Some(job.clone()))
    }

    async fn complete(&self, job_id: &str) -> Result<()> {
        update_job(&self.jobs, job_id, |job| {
            job.status = JobStatus::Completed;
            job.locked_at = None;
            job.locked_by = None;
            job.updated_at = Timestamp::now();
        })
        .await
    }

    async fn retry(&self, job_id: &str, error: String, run_at: Timestamp) -> Result<()> {
        update_job(&self.jobs, job_id, |job| {
            job.status = JobStatus::Queued;
            job.run_at = run_at;
            job.locked_at = None;
            job.locked_by = None;
            job.last_error = Some(error);
            job.updated_at = Timestamp::now();
        })
        .await
    }

    async fn mark_dead(&self, job_id: &str, error: String) -> Result<()> {
        update_job(&self.jobs, job_id, |job| {
            job.status = JobStatus::Dead;
            job.locked_at = None;
            job.locked_by = None;
            job.last_error = Some(error);
            job.updated_at = Timestamp::now();
        })
        .await
    }

    async fn cancel(&self, job_id: &str) -> Result<()> {
        update_job(&self.jobs, job_id, |job| {
            job.status = JobStatus::Cancelled;
            job.locked_at = None;
            job.locked_by = None;
            job.updated_at = Timestamp::now();
        })
        .await
    }

    async fn requeue(&self, job_id: &str, run_at: Timestamp) -> Result<()> {
        update_job(&self.jobs, job_id, |job| {
            job.status = JobStatus::Queued;
            job.run_at = run_at;
            job.locked_at = None;
            job.locked_by = None;
            job.updated_at = Timestamp::now();
        })
        .await
    }

    async fn get(&self, job_id: &str) -> Result<Option<StoredJob>> {
        Ok(self
            .jobs
            .lock()
            .await
            .iter()
            .find(|job| job.id == job_id)
            .cloned())
    }

    async fn list(&self) -> Result<Vec<StoredJob>> {
        Ok(self.jobs.lock().await.clone())
    }
}

async fn update_job(
    jobs: &Arc<Mutex<Vec<StoredJob>>>,
    job_id: &str,
    update: impl FnOnce(&mut StoredJob),
) -> Result<()> {
    let mut jobs = jobs.lock().await;
    let Some(job) = jobs.iter_mut().find(|job| job.id == job_id) else {
        return Err(PoemJobsError::new(format!("job id {:?} not found", job_id)).into());
    };

    update(job);
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    async fn enqueue_ready_job(backend: &MemoryBackend) -> String {
        backend
            .enqueue(NewJob {
                name: "hello".to_string(),
                queue: "default".to_string(),
                payload: json!({ "name": "doyoudo" }),
                run_at: Timestamp::now(),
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
    async fn cancel_marks_job_cancelled_and_clears_lock() {
        let backend = MemoryBackend::new();
        let now = Timestamp::now();
        let id = enqueue_ready_job(&backend).await;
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
        let backend = MemoryBackend::new();
        let now = Timestamp::now();
        let id = enqueue_ready_job(&backend).await;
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
        let backend = MemoryBackend::new();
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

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

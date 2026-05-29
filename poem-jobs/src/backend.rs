use crate::Result;
use async_trait::async_trait;
use jiff::Timestamp;

use crate::stored_job::{NewJob, StoredJob};

pub struct DequeueOptions {
    pub queue: String,
    pub worker_id: String,
    pub now: Timestamp,
}

#[async_trait]
pub trait Backend: Send + Sync + 'static {
    async fn enqueue(&self, job: NewJob) -> Result<String>;

    async fn dequeue(&self, opts: DequeueOptions) -> Result<Option<StoredJob>>;

    async fn complete(&self, job_id: &str) -> Result<()>;

    async fn retry(&self, job_id: &str, error: String, run_at: Timestamp) -> Result<()>;

    async fn mark_dead(&self, job_id: &str, error: String) -> Result<()>;

    async fn cancel(&self, job_id: &str) -> Result<()>;

    async fn requeue(&self, job_id: &str, run_at: Timestamp) -> Result<()>;

    async fn get(&self, job_id: &str) -> Result<Option<StoredJob>>;

    async fn list(&self) -> Result<Vec<StoredJob>>;
}

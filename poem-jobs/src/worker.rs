use std::time::Duration;

use exn::ResultExt;
use jiff::{SignedDuration, Timestamp};
use uuid::Uuid;

use crate::backend::DequeueOptions;
use crate::jobs::Jobs;
use crate::{PoemJobsError, Result};

pub struct Worker<State>
where
    State: Send + Sync + 'static,
{
    jobs: Jobs<State>,
    queue: String,
    worker_id: String,
    poll_interval: Duration,
}

impl<State> Worker<State>
where
    State: Send + Sync + 'static,
{
    #[must_use]
    pub(crate) fn new(jobs: Jobs<State>) -> Self {
        Self {
            jobs,
            queue: "default".to_string(),
            worker_id: Uuid::now_v7().to_string(),
            poll_interval: Duration::from_millis(500),
        }
    }

    #[must_use]
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
        self
    }

    #[must_use]
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    pub async fn run_once(&self) -> Result<bool> {
        self.run_once_at(Timestamp::now()).await
    }

    pub async fn run_once_at(&self, now: Timestamp) -> Result<bool> {
        let Some(job) = self
            .jobs
            .backend
            .dequeue(DequeueOptions {
                queue: self.queue.clone(),
                worker_id: self.worker_id.clone(),
                now,
            })
            .await?
        else {
            return Ok(false);
        };

        let result = self.jobs.registry.run(self.jobs.state.clone(), &job).await;

        match result {
            Ok(()) => {
                self.jobs.backend.complete(&job.id).await?;
            }
            Err(err) => {
                let error = format!("{err:?}");
                if job.attempts >= job.max_attempts {
                    self.jobs.backend.mark_dead(&job.id, error).await?;
                } else {
                    let retry_at = Timestamp::now()
                        .checked_add(SignedDuration::from_secs(backoff_seconds(job.attempts)))
                        .or_raise(|| PoemJobsError::new("failed to timestamp checked add"))?;
                    self.jobs.backend.retry(&job.id, error, retry_at).await?;
                }
            }
        }

        Ok(true)
    }

    pub async fn run(&self) -> Result<()> {
        loop {
            if !self.run_once().await? {
                tokio::time::sleep(self.poll_interval).await;
            }
        }
    }
}

fn backoff_seconds(attempt: u32) -> i64 {
    match attempt {
        0 | 1 => 5,
        2 => 10,
        3 => 20,
        n => 30.min(5 * i64::from(n)),
    }
}

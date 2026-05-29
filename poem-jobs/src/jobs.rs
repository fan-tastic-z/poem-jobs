use std::sync::Arc;

use crate::{PoemJobsError, Result, stored_job::StoredJob, worker::Worker};
use exn::ResultExt;
use jiff::{SignedDuration, Timestamp};

use crate::{
    backend::Backend, job::Job, memory::MemoryBackend, registry::JobRegistry, stored_job::NewJob,
};

pub struct Jobs<State>
where
    State: Send + Sync + 'static,
{
    pub(crate) state: Arc<State>,
    pub(crate) backend: Arc<dyn Backend>,
    pub(crate) registry: Arc<JobRegistry<State>>,
}

impl<State> Clone for Jobs<State>
where
    State: Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            backend: self.backend.clone(),
            registry: self.registry.clone(),
        }
    }
}

impl<State> Jobs<State>
where
    State: Send + Sync + 'static,
{
    #[must_use]
    pub fn with_backend(state: State, backend: impl Backend) -> Self {
        Self {
            state: Arc::new(state),
            backend: Arc::new(backend),
            registry: Arc::new(JobRegistry::default()),
        }
    }

    #[must_use]
    pub fn memory(state: State) -> Self {
        Self::with_backend(state, MemoryBackend::new())
    }

    #[must_use]
    pub fn register<J>(self) -> Self
    where
        J: Job<State>,
    {
        let mut registry = Arc::try_unwrap(self.registry)
            .unwrap_or_else(|_| panic!("cannot register jobs after cloning Jobs"));
        registry.register::<J>();

        Self {
            state: self.state,
            backend: self.backend,
            registry: Arc::new(registry),
        }
    }

    pub async fn dispatch<J>(&self, job: J) -> Result<String>
    where
        J: Job<State>,
    {
        self.dispatch_at(job, Timestamp::now()).await
    }

    pub async fn dispatch_in<J>(&self, job: J, delay: SignedDuration) -> Result<String>
    where
        J: Job<State>,
    {
        let run_at = Timestamp::now()
            .checked_add(delay)
            .or_raise(|| PoemJobsError::new("failed to timestamp checked add"))?;
        self.dispatch_at(job, run_at).await
    }

    pub async fn dispatch_at<J>(&self, job: J, run_at: Timestamp) -> Result<String>
    where
        J: Job<State>,
    {
        let new_job = NewJob {
            name: J::NAME.to_string(),
            queue: job.queue().to_string(),
            payload: serde_json::to_value(&job)
                .or_raise(|| PoemJobsError::new(format!("invalid job")))?,
            run_at,
            max_attempts: job.max_attempts(),
        };

        self.backend.enqueue(new_job).await
    }

    pub async fn list(&self) -> Result<Vec<StoredJob>> {
        self.backend.list().await
    }

    #[must_use]
    pub fn worker(&self) -> Worker<State> {
        Worker::new(self.clone())
    }
}

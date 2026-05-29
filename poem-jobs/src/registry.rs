use exn::{OptionExt, ResultExt};

use crate::{PoemJobsError, Result, context::JobContext, job::Job, stored_job::StoredJob};
use std::{collections::HashMap, pin::Pin, sync::Arc};

type BoxFutureResult = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

type Handler<State> =
    Box<dyn Fn(JobContext<State>, serde_json::Value) -> BoxFutureResult + Send + Sync>;

pub struct JobRegistry<State>
where
    State: Send + Sync + 'static,
{
    handlers: HashMap<String, Handler<State>>,
}

impl<State> Default for JobRegistry<State>
where
    State: Send + Sync + 'static,
{
    fn default() -> Self {
        Self {
            handlers: HashMap::new(),
        }
    }
}

impl<State> JobRegistry<State>
where
    State: Send + Sync + 'static,
{
    pub fn register<J>(&mut self)
    where
        J: Job<State>,
    {
        self.handlers.insert(
            J::NAME.to_string(),
            Box::new(|ctx, payload| {
                Box::pin(async move {
                    let job = serde_json::from_value::<J>(payload).or_raise(|| {
                        PoemJobsError::new("payload deserialization faile".to_string())
                    })?;
                    job.run(ctx).await
                })
            }),
        );
    }

    pub fn contains(&self, name: &str) -> bool {
        self.handlers.contains_key(name)
    }

    pub async fn run(&self, state: Arc<State>, job: &StoredJob) -> Result<()> {
        let handler = self
            .handlers
            .get(&job.name)
            .ok_or_raise(|| PoemJobsError::new(format!("{:?} not registered", job.name)))?;
        let ctx = JobContext {
            state,
            job_id: job.id.clone(),
            attempt: job.attempts,
            queue: job.queue.clone(),
        };
        handler(ctx, job.payload.clone()).await
    }
}

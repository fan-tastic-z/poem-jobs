pub mod backend;
pub mod context;
pub mod job;
pub mod jobs;
pub mod memory;
pub mod registry;
pub mod stored_job;
pub mod worker;

pub type Result<T, E = PoemJobsError> = exn::Result<T, E>;

#[derive(Debug, parse_display::Display)]
pub struct PoemJobsError(String);

impl PoemJobsError {
    pub fn new(msg: impl Into<String>) -> Self {
        Self(msg.into())
    }
}

impl std::error::Error for PoemJobsError {}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use async_trait::async_trait;
    use serde::{Deserialize, Serialize};

    use crate::{context::JobContext, job::Job, jobs::Jobs, stored_job::JobStatus};

    use super::*;

    #[derive(Clone, Default)]
    struct AppState {
        runs: Arc<AtomicUsize>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct HelloJob {
        name: String,
    }

    #[async_trait]
    impl Job<AppState> for HelloJob {
        const NAME: &'static str = "hello";

        async fn run(&self, ctx: JobContext<AppState>) -> Result<()> {
            assert_eq!(self.name, "poem jobs");
            ctx.state.runs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn dispatch_and_run_one_job() {
        let state = AppState::default();
        let runs = state.runs.clone();

        let jobs = Jobs::memory(state).register::<HelloJob>();

        jobs.dispatch(HelloJob {
            name: "Alma".to_string(),
        })
        .await
        .unwrap();

        let did_work = jobs.worker().run_once().await.unwrap();
        assert!(did_work);
        assert_eq!(runs.load(Ordering::SeqCst), 1);

        let all = jobs.list().await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].status, JobStatus::Completed);
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct FailingJob;

    #[async_trait]
    impl Job<AppState> for FailingJob {
        const NAME: &'static str = "failing";

        fn max_attempts(&self) -> u32 {
            1
        }

        async fn run(&self, _ctx: JobContext<AppState>) -> Result<()> {
            Err(PoemJobsError::new("boom").into())
        }
    }

    #[tokio::test]
    async fn failed_job_goes_dead_after_max_attempts() {
        let jobs = Jobs::memory(AppState::default()).register::<FailingJob>();

        jobs.dispatch(FailingJob).await.unwrap();
        jobs.worker().run_once().await.unwrap();

        let all = jobs.list().await.unwrap();
        assert_eq!(all[0].status, JobStatus::Dead);
        assert_eq!(all[0].attempts, 1);
        assert!(
            all[0]
                .last_error
                .as_deref()
                .is_some_and(|error| error.contains("boom"))
        );
    }
}

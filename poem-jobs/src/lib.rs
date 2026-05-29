pub mod backend;
pub mod context;
pub mod job;
pub mod jobs;
pub mod memory;
pub mod registry;
pub mod retry;
pub mod sqlite;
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
    use jiff::{SignedDuration, Timestamp};
    use serde::{Deserialize, Serialize};

    use crate::{
        context::JobContext, job::Job, jobs::Jobs, retry::RetryPolicy, sqlite::SqliteBackend,
        stored_job::JobStatus,
    };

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
            assert_eq!(self.name, "doyoudo");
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
            name: "doyoudo".to_string(),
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

    #[tokio::test]
    async fn delayed_job_is_not_run_before_run_at() {
        let state = AppState::default();
        let runs = state.runs.clone();
        let jobs = Jobs::memory(state).register::<HelloJob>();

        let run_at = Timestamp::now()
            .checked_add(SignedDuration::from_secs(60))
            .unwrap();

        jobs.dispatch_at(
            HelloJob {
                name: "doyoudo".to_string(),
            },
            run_at,
        )
        .await
        .unwrap();

        let did_work = jobs.worker().run_once().await.unwrap();

        assert!(!did_work);
        assert_eq!(runs.load(Ordering::SeqCst), 0);

        let all = jobs.list().await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].status, JobStatus::Queued);
    }

    #[tokio::test]
    async fn delayed_job_runs_when_time_arrives() {
        let state = AppState::default();
        let runs = state.runs.clone();
        let jobs = Jobs::memory(state).register::<HelloJob>();

        let run_at = Timestamp::now()
            .checked_add(SignedDuration::from_secs(60))
            .unwrap();

        jobs.dispatch_at(
            HelloJob {
                name: "doyoudo".to_string(),
            },
            run_at,
        )
        .await
        .unwrap();

        let did_work = jobs.worker().run_once_at(run_at).await.unwrap();

        assert!(did_work);
        assert_eq!(runs.load(Ordering::SeqCst), 1);

        let all = jobs.list().await.unwrap();
        assert_eq!(all[0].status, JobStatus::Completed);
    }

    #[tokio::test]
    async fn dispatch_in_schedules_job_in_the_future() {
        let state = AppState::default();
        let runs = state.runs.clone();
        let jobs = Jobs::memory(state).register::<HelloJob>();

        jobs.dispatch_in(
            HelloJob {
                name: "doyoudo".to_string(),
            },
            SignedDuration::from_secs(60),
        )
        .await
        .unwrap();

        let did_work = jobs.worker().run_once().await.unwrap();

        assert!(!did_work);
        assert_eq!(runs.load(Ordering::SeqCst), 0);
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

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct RetryingJob;

    #[async_trait]
    impl Job<AppState> for RetryingJob {
        const NAME: &'static str = "retrying";

        fn max_attempts(&self) -> u32 {
            3
        }

        async fn run(&self, _ctx: JobContext<AppState>) -> Result<()> {
            Err(PoemJobsError::new("retry me").into())
        }
    }

    #[tokio::test]
    async fn retry_policy_computes_exponential_backoff() {
        let policy = RetryPolicy::default();
        let now = Timestamp::now();

        assert_eq!(
            policy.delay_for_attempt(1).unwrap(),
            SignedDuration::from_secs(5)
        );
        assert_eq!(
            policy.delay_for_attempt(2).unwrap(),
            SignedDuration::from_secs(10)
        );
        assert_eq!(
            policy.delay_for_attempt(3).unwrap(),
            SignedDuration::from_secs(20)
        );

        let next = policy.next_run_at(2, now).unwrap();
        assert_eq!(
            next,
            now.checked_add(SignedDuration::from_secs(10)).unwrap()
        );
    }

    #[tokio::test]
    async fn worker_uses_custom_retry_policy() {
        let jobs = Jobs::memory(AppState::default()).register::<RetryingJob>();
        let policy = RetryPolicy::new(SignedDuration::from_secs(30), SignedDuration::from_secs(30));
        let now = Timestamp::now();

        jobs.dispatch_at(RetryingJob, now).await.unwrap();
        jobs.worker()
            .retry_policy(policy)
            .run_once_at(now)
            .await
            .unwrap();

        let all = jobs.list().await.unwrap();
        assert_eq!(all[0].status, JobStatus::Queued);
        assert_eq!(
            all[0].run_at,
            now.checked_add(SignedDuration::from_secs(30)).unwrap()
        );
    }

    #[tokio::test]
    async fn sqlite_backend_runs_job_end_to_end() {
        let state = AppState::default();
        let runs = state.runs.clone();
        let backend = SqliteBackend::connect("sqlite::memory:").await.unwrap();
        backend.migrate().await.unwrap();

        let jobs = Jobs::with_backend(state, backend).register::<HelloJob>();

        jobs.dispatch(HelloJob {
            name: "doyoudo".to_string(),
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
}

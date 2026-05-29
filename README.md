# poem-jobs

`poem-jobs` is a small async job runner for Rust services. It provides typed job definitions, JSON payload serialization, delayed dispatch, queue workers, retry backoff, and a pluggable storage backend interface.

The crate currently ships with an in-memory backend that is useful for tests, examples, and local development. Durable backends can be added by implementing the `Backend` trait.

## Status

This project is still early. The public API is usable, but the storage story is intentionally minimal today:

- `MemoryBackend` keeps jobs in process memory and is not durable.
- Workers poll queues and execute one due job at a time.
- Failed jobs are retried until `max_attempts` is reached, then marked dead.
- Job payloads are serialized with `serde_json`.

## Installation

```toml
[dependencies]
poem-jobs = { path = "poem-jobs" }
async-trait = "0.1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Quick start

Define an application state type, implement `Job<State>` for each job payload, register the job type, then dispatch and run workers.

```rust
use async_trait::async_trait;
use poem_jobs::{
    Result,
    context::JobContext,
    job::Job,
    jobs::Jobs,
};
use serde::{Deserialize, Serialize};

#[derive(Clone)]
struct AppState {
    app_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SendEmail {
    user_id: u64,
}

#[async_trait]
impl Job<AppState> for SendEmail {
    const NAME: &'static str = "send_email";

    async fn run(&self, ctx: JobContext<AppState>) -> Result<()> {
        println!(
            "sending email to user {} from {}",
            self.user_id,
            ctx.state.app_name,
        );

        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let jobs = Jobs::memory(AppState {
        app_name: "example".to_string(),
    })
    .register::<SendEmail>();

    jobs.dispatch(SendEmail { user_id: 42 }).await?;

    jobs.worker().run_once().await?;

    Ok(())
}
```

## Delayed jobs

Jobs can be scheduled for a relative delay or an absolute timestamp.

```rust
use jiff::{SignedDuration, Timestamp};

# use poem_jobs::{Result, jobs::Jobs};
# use serde::{Deserialize, Serialize};
# use async_trait::async_trait;
# use poem_jobs::{context::JobContext, job::Job};
# #[derive(Clone)] struct AppState;
# #[derive(Debug, Clone, Serialize, Deserialize)] struct SendEmail { user_id: u64 }
# #[async_trait] impl Job<AppState> for SendEmail {
#     const NAME: &'static str = "send_email";
#     async fn run(&self, _ctx: JobContext<AppState>) -> Result<()> { Ok(()) }
# }
# async fn example(jobs: Jobs<AppState>) -> Result<()> {
jobs.dispatch_in(
    SendEmail { user_id: 42 },
    SignedDuration::from_secs(60),
).await?;

let run_at = Timestamp::now()
    .checked_add(SignedDuration::from_secs(300))
    .expect("valid timestamp");

jobs.dispatch_at(SendEmail { user_id: 7 }, run_at).await?;
# Ok(())
# }
```

## Queues and retries

Each job can choose its queue and maximum attempts. The default queue is `default`, and the default maximum attempt count is `3`.

```rust
# use async_trait::async_trait;
# use poem_jobs::{Result, context::JobContext, job::Job};
# use serde::{Deserialize, Serialize};
# #[derive(Clone)] struct AppState;
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RebuildSearchIndex;

#[async_trait]
impl Job<AppState> for RebuildSearchIndex {
    const NAME: &'static str = "rebuild_search_index";

    fn queue(&self) -> &'static str {
        "maintenance"
    }

    fn max_attempts(&self) -> u32 {
        5
    }

    async fn run(&self, _ctx: JobContext<AppState>) -> Result<()> {
        Ok(())
    }
}
```

Workers can be configured for a queue, poll interval, and retry policy.

```rust
use std::time::Duration;

use jiff::SignedDuration;
use poem_jobs::retry::RetryPolicy;

# use poem_jobs::{Result, jobs::Jobs};
# #[derive(Clone)] struct AppState;
# async fn example(jobs: Jobs<AppState>) -> Result<()> {
let retry_policy = RetryPolicy::new(
    SignedDuration::from_secs(5),
    SignedDuration::from_secs(300),
)
.with_factor(2.0)
.with_jitter();

jobs.worker()
    .queue("maintenance")
    .poll_interval(Duration::from_millis(250))
    .retry_policy(retry_policy)
    .run()
    .await?;
# Ok(())
# }
```

## Storage backends

The backend contract is defined by `backend::Backend`. A backend is responsible for enqueueing jobs, atomically dequeuing due work for a queue, completing jobs, retrying failed jobs, marking exhausted jobs dead, and listing stored jobs.

The in-memory backend is selected with `Jobs::memory(state)`:

```rust
# use poem_jobs::jobs::Jobs;
# #[derive(Clone)] struct AppState;
let jobs = Jobs::memory(AppState);
```

## Minimum Rust version

This crate's minimum supported `rustc` version is `1.85.0`.

The minimum Rust version may be increased in minor version updates.

## License

This project is licensed under [Apache License, Version 2.0](LICENSE).

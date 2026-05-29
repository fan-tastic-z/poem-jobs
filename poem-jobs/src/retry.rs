use std::time::Duration;

use crate::{PoemJobsError, Result};
use backon::{BackoffBuilder, ExponentialBuilder};
use exn::{OptionExt, ResultExt};
use jiff::{SignedDuration, Timestamp};

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    builder: ExponentialBuilder,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::exponential(SignedDuration::from_secs(5), SignedDuration::from_secs(300))
    }
}

impl RetryPolicy {
    #[must_use]
    pub fn new(min_delay: SignedDuration, max_delay: SignedDuration) -> Self {
        Self::exponential(min_delay, max_delay)
    }

    #[must_use]
    pub fn exponential(min_delay: SignedDuration, max_delay: SignedDuration) -> Self {
        Self {
            builder: ExponentialBuilder::default()
                .with_min_delay(signed_duration_to_std(min_delay))
                .with_max_delay(signed_duration_to_std(max_delay))
                .without_max_times(),
        }
    }

    #[must_use]
    pub fn with_jitter(mut self) -> Self {
        self.builder = self.builder.with_jitter();
        self
    }

    #[must_use]
    pub fn with_factor(mut self, factor: f32) -> Self {
        self.builder = self.builder.with_factor(factor);
        self
    }

    pub fn next_run_at(&self, attempt: u32, now: Timestamp) -> Result<Timestamp> {
        let delay = self.delay_for_attempt(attempt)?;
        now.checked_add(delay)
            .or_raise(|| PoemJobsError::new("failed to checked add"))
    }

    pub fn delay_for_attempt(&self, attempt: u32) -> Result<SignedDuration> {
        let attempt_index = attempt.saturating_sub(1) as usize;
        let delay = self
            .builder
            .build()
            .nth(attempt_index)
            .ok_or_raise(|| PoemJobsError::new("retry policy produced no delay"))?;

        std_duration_to_signed(delay)
    }
}

fn signed_duration_to_std(duration: SignedDuration) -> Duration {
    if duration.is_negative() {
        return Duration::ZERO;
    }

    Duration::new(
        duration.as_secs() as u64,
        u32::try_from(duration.subsec_nanos()).unwrap_or(0),
    )
}

fn std_duration_to_signed(duration: Duration) -> Result<SignedDuration> {
    let seconds = i64::try_from(duration.as_secs())
        .or_raise(|| PoemJobsError::new("retry delay is too large"))?;
    let nanos = i64::from(duration.subsec_nanos());

    SignedDuration::from_secs(seconds)
        .checked_add(SignedDuration::from_nanos(nanos))
        .ok_or_raise(|| PoemJobsError::new("retry delay overflow"))
}

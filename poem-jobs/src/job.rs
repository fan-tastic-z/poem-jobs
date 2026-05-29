use async_trait::async_trait;
use serde::{Serialize, de::DeserializeOwned};

use crate::Result;
use crate::context::JobContext;

#[async_trait]
pub trait Job<State>: Serialize + DeserializeOwned + Send + Sync + 'static
where
    State: Send + Sync + 'static,
{
    const NAME: &'static str;

    fn queue(&self) -> &'static str {
        "default"
    }

    fn max_attempts(&self) -> u32 {
        3
    }

    async fn run(&self, ctx: JobContext<State>) -> Result<()>;
}

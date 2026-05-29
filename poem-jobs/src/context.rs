use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct JobContext<State>
where
    State: Send + Sync + 'static,
{
    pub state: Arc<State>,
    pub job_id: String,
    pub attempt: u32,
    pub queue: String,
}

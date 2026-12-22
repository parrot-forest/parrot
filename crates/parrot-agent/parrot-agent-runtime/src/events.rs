use parrot_agent_core::AgentEvent;
use std::sync::Arc;
use tokio::sync::broadcast;

#[derive(Clone)]
pub struct EventBus {
    sender: Arc<broadcast::Sender<AgentEvent>>,
}
impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity.max(1));
        Self {
            sender: Arc::new(sender),
        }
    }
    pub fn publish(
        &self,
        event: AgentEvent,
    ) -> Result<usize, Box<broadcast::error::SendError<AgentEvent>>> {
        self.sender.send(event).map_err(Box::new)
    }
    pub fn subscribe(&self) -> broadcast::Receiver<AgentEvent> {
        self.sender.subscribe()
    }
}

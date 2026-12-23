use crate::{AgentValue, ChatMessage, MediaRef, Metadata};
use serde::{Deserialize, Serialize};

pub type EventId = String;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventKind {
    RunStarted,
    RunCompleted,
    RunFailed,
    NodeStarted,
    NodeCompleted,
    ToolCallRequested,
    ToolCallCompleted,
    ProviderDelta,
    TextDelta,
    Audio,
    Image,
    Video,
    File,
    Progress,
    Interrupt,
    Checkpoint,
    EdgeTaken,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum AgentEvent {
    RunStarted {
        event_id: EventId,
        run_id: String,
        input: AgentValue,
        metadata: Metadata,
    },
    RunCompleted {
        event_id: EventId,
        run_id: String,
        output: AgentValue,
    },
    RunFailed {
        event_id: EventId,
        run_id: String,
        error: String,
    },
    NodeStarted {
        event_id: EventId,
        run_id: String,
        node_id: String,
        step_id: String,
    },
    NodeCompleted {
        event_id: EventId,
        run_id: String,
        node_id: String,
        output: AgentValue,
    },
    ToolCallRequested {
        event_id: EventId,
        run_id: String,
        call_id: String,
        tool_name: String,
        input: AgentValue,
    },
    ToolCallCompleted {
        event_id: EventId,
        run_id: String,
        call_id: String,
        output: AgentValue,
    },
    ProviderDelta {
        event_id: EventId,
        run_id: String,
        request_id: String,
        text: String,
    },
    TextDelta {
        event_id: EventId,
        run_id: String,
        message: ChatMessage,
        text: String,
    },
    Media {
        event_id: EventId,
        run_id: String,
        kind: EventKind,
        media: MediaRef,
    },
    Progress {
        event_id: EventId,
        run_id: String,
        completed: u64,
        total: Option<u64>,
        message: Option<String>,
    },
    Interrupt {
        event_id: EventId,
        run_id: String,
        reason: String,
    },
    EdgeTaken {
        event_id: EventId,
        run_id: String,
        from: String,
        to: String,
        failed: bool,
    },
    Checkpoint {
        event_id: EventId,
        run_id: String,
        version: u64,
    },
}

impl AgentEvent {
    pub fn identity(&self) -> (&str, &str) {
        match self {
            Self::RunStarted {
                event_id, run_id, ..
            }
            | Self::RunCompleted {
                event_id, run_id, ..
            }
            | Self::RunFailed {
                event_id, run_id, ..
            }
            | Self::NodeStarted {
                event_id, run_id, ..
            }
            | Self::NodeCompleted {
                event_id, run_id, ..
            }
            | Self::ToolCallRequested {
                event_id, run_id, ..
            }
            | Self::ToolCallCompleted {
                event_id, run_id, ..
            }
            | Self::ProviderDelta {
                event_id, run_id, ..
            }
            | Self::TextDelta {
                event_id, run_id, ..
            }
            | Self::Media {
                event_id, run_id, ..
            }
            | Self::Progress {
                event_id, run_id, ..
            }
            | Self::Interrupt {
                event_id, run_id, ..
            }
            | Self::EdgeTaken {
                event_id, run_id, ..
            }
            | Self::Checkpoint {
                event_id, run_id, ..
            } => (run_id, event_id),
        }
    }
    pub fn kind(&self) -> EventKind {
        match self {
            Self::RunStarted { .. } => EventKind::RunStarted,
            Self::RunCompleted { .. } => EventKind::RunCompleted,
            Self::RunFailed { .. } => EventKind::RunFailed,
            Self::NodeStarted { .. } => EventKind::NodeStarted,
            Self::NodeCompleted { .. } => EventKind::NodeCompleted,
            Self::ToolCallRequested { .. } => EventKind::ToolCallRequested,
            Self::ToolCallCompleted { .. } => EventKind::ToolCallCompleted,
            Self::ProviderDelta { .. } => EventKind::ProviderDelta,
            Self::TextDelta { .. } => EventKind::TextDelta,
            Self::Media { kind, .. } => kind.clone(),
            Self::Progress { .. } => EventKind::Progress,
            Self::Interrupt { .. } => EventKind::Interrupt,
            Self::Checkpoint { .. } => EventKind::Checkpoint,
            Self::EdgeTaken { .. } => EventKind::EdgeTaken,
        }
    }
}

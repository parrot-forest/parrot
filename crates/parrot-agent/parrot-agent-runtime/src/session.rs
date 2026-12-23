use parrot_agent_core::{AgentValue, ChatMessage};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub type SessionId = String;
pub type TurnId = String;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Turn {
    pub id: TurnId,
    pub messages: Vec<ChatMessage>,
    pub input: Option<AgentValue>,
    pub output: Option<AgentValue>,
    pub completed: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Session {
    pub id: SessionId,
    pub version: u64,
    pub turns: Vec<Turn>,
    pub metadata: parrot_agent_core::Metadata,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SessionError {
    #[error("turn {0} is already completed")]
    CompletedTurn(String),
    #[error("turn {0} was not found")]
    MissingTurn(String),
}

impl Session {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            version: 0,
            turns: Vec::new(),
            metadata: Default::default(),
        }
    }
    pub fn begin_turn(&mut self, id: impl Into<String>) -> Result<&mut Turn, SessionError> {
        let id = id.into();
        if self.turns.iter().any(|turn| turn.id == id) {
            return Err(SessionError::CompletedTurn(id));
        }
        self.version += 1;
        self.turns.push(Turn {
            id,
            messages: Vec::new(),
            input: None,
            output: None,
            completed: false,
        });
        Ok(self.turns.last_mut().unwrap())
    }
    pub fn complete_turn(&mut self, id: &str, output: AgentValue) -> Result<(), SessionError> {
        let turn = self
            .turns
            .iter_mut()
            .find(|turn| turn.id == id)
            .ok_or_else(|| SessionError::MissingTurn(id.into()))?;
        if turn.completed {
            return Err(SessionError::CompletedTurn(id.into()));
        }
        turn.output = Some(output);
        turn.completed = true;
        self.version += 1;
        Ok(())
    }

    /// Keep the source turns intact and record a versioned audit receipt.
    pub fn compact(&mut self, compactor: &dyn ContextCompactor) -> Vec<ChatMessage> {
        let before: Vec<_> = self
            .turns
            .iter()
            .flat_map(|t| t.messages.iter().cloned())
            .collect();
        let after = compactor.compact(&before);
        self.version += 1;
        self.metadata.insert(
            format!("compaction:{}", self.version),
            AgentValue::Map(
                [
                    ("before".into(), AgentValue::Integer(before.len() as i64)),
                    ("after".into(), AgentValue::Integer(after.len() as i64)),
                ]
                .into(),
            ),
        );
        after
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_agent_core::MessageRole;
    #[test]
    fn compaction_preserves_audit_and_rejects_duplicate_turns() {
        let mut s = Session::new("s");
        let t = s.begin_turn("a").unwrap();
        t.messages.push(ChatMessage::text(MessageRole::User, "q"));
        t.messages
            .push(ChatMessage::text(MessageRole::Assistant, "a"));
        assert!(s.begin_turn("a").is_err());
        s.complete_turn("a", AgentValue::Null).unwrap();
        assert!(s.complete_turn("a", AgentValue::Null).is_err());
        assert_eq!(s.compact(&KeepLastMessages(1)).len(), 1);
        assert_eq!(s.turns[0].messages.len(), 2);
        assert!(s.metadata.contains_key("compaction:3"));
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InterruptRequest {
    pub run_id: String,
    pub interrupt_id: String,
    pub reason: String,
    pub approval_required: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ApprovalDecision {
    Approve,
    Reject,
    Defer,
}

pub trait ContextCompactor: Send + Sync {
    fn compact(&self, messages: &[ChatMessage]) -> Vec<ChatMessage>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeepLastMessages(pub usize);
impl ContextCompactor for KeepLastMessages {
    fn compact(&self, messages: &[ChatMessage]) -> Vec<ChatMessage> {
        let keep = self.0.min(messages.len());
        messages[messages.len() - keep..].to_vec()
    }
}

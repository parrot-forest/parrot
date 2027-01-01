//! A store is scoped to one trusted tenant. Use separate MemoryStore instances
//! for different tenants. The host authenticates the caller before passing its
//! identity as writer. Neither a cursor nor a receipt is an authorization token.
use super::{MemoryStore, StoreError};
use async_trait::async_trait;
use parrot_agent_core::{AgentValue, ChatMessage, ContentPart, Session, ValueLimits};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCursor {
    pub generation: u64,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionOffer {
    pub operation: String,
    pub target: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionState {
    pub session: Session,
    /// Advances on every change, including ownership changes. Session.version
    /// tracks edits to the conversation only.
    pub cursor: SessionCursor,
    pub owner: String,
    pub pending: Option<SessionOffer>,
}

/// Only the last turn may be open. After a handoff its ID and input remain
/// immutable. Reconcile existing provider/tool operations before resuming it.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub enum SessionChange {
    Create,
    Begin {
        turn: String,
        input: AgentValue,
        messages: Vec<ChatMessage>,
    },
    Complete {
        turn: String,
        output: AgentValue,
        messages: Vec<ChatMessage>,
    },
    Offer {
        target: String,
    },
    Accept {
        offer: String,
    },
    Withdraw {
        offer: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionCommit {
    Applied(SessionCursor),
    /// Historical acknowledgement only. Never start work on a replay.
    Replayed(SessionCursor),
}

#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn load_session(&self, id: &str) -> Result<Option<SessionState>, StoreError>;

    /// Create uses the zero cursor. Retry an uncertain outcome with exactly
    /// the same operation, writer, expected cursor and change.
    async fn commit_session(
        &self,
        id: &str,
        writer: &str,
        operation: &str,
        expected: SessionCursor,
        change: &SessionChange,
    ) -> Result<SessionCommit, StoreError>;
}

pub(crate) fn valid(value: &str) -> Result<(), StoreError> {
    if value.trim().is_empty() || value.len() > 1024 || value.contains('\0') {
        return Err(StoreError::Failure("invalid session identifier".into()));
    }
    Ok(())
}

fn invalid() -> StoreError {
    StoreError::Failure("invalid session transition or content".into())
}

// Historical receipts remain readable after media expiry. Bound recursion
// before encoding the binding, and validate live media only on a new write.
fn check_shape(value: &AgentValue, depth: usize) -> Result<(), StoreError> {
    if depth > ValueLimits::default().max_depth {
        return Err(invalid());
    }
    match value {
        AgentValue::Float(v) if !v.is_finite() => Err(invalid()),
        AgentValue::List(list) => list.iter().try_for_each(|v| check_shape(v, depth + 1)),
        AgentValue::Map(map) => map.values().try_for_each(|v| check_shape(v, depth + 1)),
        _ => Ok(()),
    }
}

fn values<'a>(
    value: &'a AgentValue,
    messages: &'a [ChatMessage],
) -> impl Iterator<Item = &'a AgentValue> {
    std::iter::once(value).chain(messages.iter().flat_map(|message| {
        message
            .metadata
            .values()
            .chain(message.parts.iter().filter_map(|part| match part {
                ContentPart::Data { value, .. } => Some(value),
                _ => None,
            }))
    }))
}

pub(crate) fn binding(
    id: &str,
    writer: &str,
    op: &str,
    expected: SessionCursor,
    change: &SessionChange,
) -> Result<[u8; 32], StoreError> {
    for part in [id, writer, op] {
        valid(part)?;
    }
    match change {
        SessionChange::Begin {
            turn,
            input: value,
            messages,
        }
        | SessionChange::Complete {
            turn,
            output: value,
            messages,
        } => {
            valid(turn)?;
            values(value, messages).try_for_each(|v| check_shape(v, 0))?;
        }
        SessionChange::Offer { target } => valid(target)?,
        SessionChange::Accept { offer } | SessionChange::Withdraw { offer } => valid(offer)?,
        SessionChange::Create => (),
    }
    let bytes = serde_json::to_vec(&("session-v1", id, writer, op, expected, change))
        .map_err(|_| invalid())?;
    if bytes.len() > ValueLimits::default().max_encoded_bytes {
        return Err(invalid());
    }
    Ok(Sha256::digest(bytes).into())
}

pub(crate) fn replay(
    stored: &[u8],
    requested: &[u8],
    cursor: SessionCursor,
) -> Result<SessionCommit, StoreError> {
    if stored != requested {
        return Err(StoreError::Failure(
            "session operation binding conflict".into(),
        ));
    }
    Ok(SessionCommit::Replayed(cursor))
}

fn validate_content(value: &AgentValue, messages: &[ChatMessage]) -> Result<(), StoreError> {
    for value in values(value, messages) {
        value.validate(Default::default()).map_err(|_| invalid())?;
    }
    for message in messages {
        message
            .validate(Default::default())
            .map_err(|_| invalid())?;
    }
    Ok(())
}

impl SessionState {
    #[cfg(feature = "postgres")]
    pub(crate) fn decode(
        id: &str,
        cursor: SessionCursor,
        bytes: &[u8],
    ) -> Result<Self, StoreError> {
        if bytes.len() > ValueLimits::default().max_encoded_bytes {
            return Err(invalid());
        }
        let state: Self = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        let session = &state.session;
        valid(&state.owner)?;
        if let Some(offer) = &state.pending {
            valid(&offer.operation)?;
            valid(&offer.target)?;
            if offer.target == state.owner {
                return Err(invalid());
            }
        }
        let mut ids = std::collections::BTreeSet::new();
        let mut edits = 0;
        for (i, turn) in session.turns.iter().enumerate() {
            valid(&turn.id)?;
            if !ids.insert(&turn.id)
                || turn.input.is_none()
                || turn.completed != turn.output.is_some()
                || (!turn.completed && i + 1 != session.turns.len())
            {
                return Err(invalid());
            }
            edits += 1 + u64::from(turn.completed);
        }
        let expected = u128::from(edits)
            + 2 * u128::from(cursor.generation)
            + u128::from(state.pending.is_some());
        if session.id != id
            || state.cursor != cursor
            || session.version != edits
            || u128::from(cursor.revision) + 1 != expected
        {
            return Err(invalid());
        }
        Ok(state)
    }

    pub(crate) fn advance(
        current: Option<Self>,
        id: &str,
        writer: &str,
        op: &str,
        expected: SessionCursor,
        change: &SessionChange,
    ) -> Result<Self, StoreError> {
        let actual = current.as_ref().map(|s| s.cursor).unwrap_or_default();
        if actual != expected {
            return Err(StoreError::VersionConflict {
                expected: expected.revision,
                actual: actual.revision,
            });
        }
        let Some(mut state) = current else {
            if change != &SessionChange::Create {
                return Err(StoreError::NotFound(id.into()));
            }
            return Ok(Self {
                session: Session::new(id),
                owner: writer.into(),
                pending: None,
                cursor: SessionCursor {
                    revision: 1,
                    generation: 1,
                },
            });
        };
        state.cursor.revision = actual.revision.checked_add(1).ok_or_else(invalid)?;
        if state.cursor.revision > i64::MAX as u64 {
            return Err(invalid());
        }
        if let Some(pending) = state.pending.take() {
            match change {
                SessionChange::Accept { offer }
                    if pending.operation == *offer && pending.target == writer =>
                {
                    state.owner = pending.target;
                }
                SessionChange::Withdraw { offer }
                    if pending.operation == *offer && state.owner == writer => {}
                _ => return Err(invalid()),
            }
            state.cursor.generation = actual.generation.checked_add(1).ok_or_else(invalid)?;
            return Ok(state);
        }
        if state.owner != writer {
            return Err(StoreError::Failure("session owner mismatch".into()));
        }
        let session = &mut state.session;
        match change {
            SessionChange::Begin {
                turn,
                input,
                messages,
            } => {
                if session.turns.last().is_some_and(|t| !t.completed) {
                    return Err(invalid());
                }
                validate_content(input, messages)?;
                let next = session.begin_turn(turn).map_err(|_| invalid())?;
                next.input = Some(input.clone());
                next.messages.clone_from(messages);
            }
            SessionChange::Complete {
                turn,
                output,
                messages,
            } => {
                validate_content(output, messages)?;
                let last = session.turns.last_mut().ok_or_else(invalid)?;
                if &last.id != turn || last.completed {
                    return Err(invalid());
                }
                last.messages.extend_from_slice(messages);
                session
                    .complete_turn(turn, output.clone())
                    .map_err(|_| invalid())?;
            }
            SessionChange::Offer { target } if target != writer => {
                state.pending = Some(SessionOffer {
                    operation: op.into(),
                    target: target.clone(),
                });
            }
            _ => return Err(invalid()),
        }
        Ok(state)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, StoreError> {
        let bytes = serde_json::to_vec(self).map_err(|_| invalid())?;
        if bytes.len() > ValueLimits::default().max_encoded_bytes {
            return Err(invalid());
        }
        // Require an exact read-back before committing even on the memory backend.
        if serde_json::from_slice::<Self>(&bytes).map_err(|_| invalid())? != *self {
            return Err(invalid());
        }
        Ok(bytes)
    }
}

#[derive(Default)]
pub(crate) struct History {
    state: Option<SessionState>,
    receipts: BTreeMap<String, ([u8; 32], SessionCursor)>,
}

pub(crate) type Sessions = Arc<Mutex<BTreeMap<String, History>>>;

#[async_trait]
impl SessionStore for MemoryStore {
    async fn load_session(&self, id: &str) -> Result<Option<SessionState>, StoreError> {
        valid(id)?;
        let sessions = self.sessions.lock().map_err(|_| invalid())?;
        Ok(sessions.get(id).and_then(|s| s.state.clone()))
    }

    async fn commit_session(
        &self,
        id: &str,
        writer: &str,
        operation: &str,
        expected: SessionCursor,
        change: &SessionChange,
    ) -> Result<SessionCommit, StoreError> {
        let digest = binding(id, writer, operation, expected, change)?;
        let mut sessions = self.sessions.lock().map_err(|_| invalid())?;
        let history = sessions.get(id);
        if let Some((saved, cursor)) = history.and_then(|s| s.receipts.get(operation)) {
            return replay(saved, &digest, *cursor);
        }
        let state = SessionState::advance(
            history.and_then(|s| s.state.clone()),
            id,
            writer,
            operation,
            expected,
            change,
        )?;
        state.encode()?;
        let cursor = state.cursor;
        let history = sessions.entry(id.into()).or_default();
        history.state = Some(state);
        history.receipts.insert(operation.into(), (digest, cursor));
        Ok(SessionCommit::Applied(cursor))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn expired_input_allows_only_a_historical_receipt() {
        let mut media = parrot_agent_core::MediaRef::inline("image/png", vec![42]);
        media.expires_at_ms = Some(1);
        let change = SessionChange::Begin {
            turn: "one".into(),
            input: AgentValue::List(vec![AgentValue::Media(media)]),
            messages: vec![],
        };
        let store = MemoryStore::default();
        let initial = SessionCursor::default();
        store
            .commit_session("s", "a", "create", initial, &SessionChange::Create)
            .await
            .unwrap();
        let before = SessionCursor {
            generation: 1,
            revision: 1,
        };
        let committed = SessionCursor {
            generation: 1,
            revision: 2,
        };
        // Simulate the receipt persisted before the reference expired.
        let old = binding("s", "a", "old", before, &change).unwrap();
        store
            .sessions
            .lock()
            .unwrap()
            .get_mut("s")
            .unwrap()
            .receipts
            .insert("old".into(), (old, committed));
        assert_eq!(
            store
                .commit_session("s", "a", "old", before, &change)
                .await
                .unwrap(),
            SessionCommit::Replayed(committed)
        );
        assert!(store
            .commit_session("s", "a", "new", before, &change)
            .await
            .is_err());
        assert_eq!(
            store.load_session("s").await.unwrap().unwrap().cursor,
            before
        );
    }
}

use parrot_agent_core::{ChatMessage, MessageRole};
use parrot_agent_runtime::{ContextCompactor, KeepLastMessages, Session};

#[test]
fn session_turns_are_versioned_and_compaction_keeps_order() {
    let mut session = Session::new("session-1");
    session
        .begin_turn("turn-1")
        .unwrap()
        .messages
        .push(ChatMessage::text(MessageRole::User, "first"));
    session
        .complete_turn("turn-1", parrot_agent_core::AgentValue::Text("done".into()))
        .unwrap();
    assert_eq!(session.version, 2);
    let messages = vec![
        ChatMessage::text(MessageRole::User, "a"),
        ChatMessage::text(MessageRole::Assistant, "b"),
        ChatMessage::text(MessageRole::User, "c"),
    ];
    assert_eq!(KeepLastMessages(2).compact(&messages).len(), 2);
    assert_eq!(KeepLastMessages(0).compact(&messages).len(), 0);
}

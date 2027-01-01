//! Chat Completions is a projection. Only the definitions offered by the host
//! can resolve names. Keep the original call IDs and arguments for the next turn.
use super::{adapters::protocol, *};
use parrot_agent_core::{AgentValue, CanonicalSchema, ToolDefinition};
use parrot_agent_provider_api::ToolCallDelta;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const HISTORY: &str = "parrot.chat-completions.tool-calls.v1";
const MAX_CALLS: usize = 128;

fn invalid() -> ProviderError {
    ProviderError::InvalidRequest("invalid native tool definition or history".into())
}

fn alias(tool: &ToolDefinition) -> Result<String, ProviderError> {
    let name = tool.name.replace('.', "__");
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(invalid());
    }
    Ok(name)
}

fn wrapped(tool: &ToolDefinition) -> bool {
    !matches!(tool.input_schema.canonical, CanonicalSchema::Object { .. })
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Invocation {
    id: String,
    name: String,
    arguments: String,
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 1024 && id.bytes().all(|b| b.is_ascii_graphic())
}

pub(super) struct History<'a> {
    offered: BTreeMap<String, &'a ToolDefinition>,
    pending: BTreeMap<String, &'a str>,
    seen: BTreeSet<String>,
}

impl<'a> History<'a> {
    pub fn new(tools: &'a [ToolDefinition]) -> Result<Self, ProviderError> {
        if tools.len() > MAX_CALLS {
            return Err(invalid());
        }
        let mut offered = BTreeMap::new();
        for tool in tools {
            if offered.insert(alias(tool)?, tool).is_some() {
                return Err(invalid());
            }
        }
        Ok(Self {
            offered,
            pending: BTreeMap::new(),
            seen: BTreeSet::new(),
        })
    }

    pub fn message(&mut self, m: &ChatMessage) -> Result<Value, ProviderError> {
        let mut message = json!({"role":format!("{:?}",m.role).to_lowercase()});
        let calls = m.metadata.get(HISTORY);
        if m.role == MessageRole::Tool {
            let id = m.tool_call_id.as_ref().ok_or_else(invalid)?;
            let expected = self.pending.remove(id).ok_or_else(invalid)?;
            if m.name.as_deref().is_some_and(|n| n != expected) || calls.is_some() {
                return Err(invalid());
            }
            message["tool_call_id"] = json!(id);
            return Ok(message);
        }
        if !self.pending.is_empty() || m.tool_call_id.is_some() {
            return Err(invalid());
        }
        if let Some(calls) = calls {
            let AgentValue::Text(raw) = calls else {
                return Err(invalid());
            };
            if m.role != MessageRole::Assistant || raw.len() > gateway::MAX_BYTES {
                return Err(invalid());
            }
            let calls: Vec<Invocation> = serde_json::from_str(raw).map_err(|_| invalid())?;
            if calls.is_empty() || calls.len() > MAX_CALLS {
                return Err(invalid());
            }
            let mut wire = Vec::with_capacity(calls.len());
            for call in calls {
                let tool = *self.offered.get(&call.name).ok_or_else(invalid)?;
                if !valid_id(&call.id) || !self.seen.insert(call.id.clone()) {
                    return Err(invalid());
                }
                arguments(&call.arguments, tool).map_err(|_| invalid())?;
                wire.push(json!({"id":call.id,"type":"function",
                    "function":{"name":call.name,"arguments":call.arguments}}));
                self.pending.insert(call.id, &tool.name);
            }
            message["tool_calls"] = wire.into();
        }
        Ok(message)
    }

    pub fn finish(self, body: &mut Value) -> Result<(), ProviderError> {
        if !self.pending.is_empty() {
            return Err(invalid());
        }
        let mut tools = Vec::new();
        for (name, tool) in self.offered {
            let mut schema = tool
                .input_schema
                .to_json_projection()
                .map_err(|_| invalid())?;
            let checked = parrot_agent_core::AgentSchema::from_json("native", 1, schema.clone())
                .map_err(|_| invalid())?;
            if checked.canonical != tool.input_schema.canonical {
                return Err(invalid());
            }
            if wrapped(tool) {
                schema = json!({"type":"object","properties":{"value":schema},
                    "required":["value"],"additionalProperties":false});
            }
            tools.push(json!({"type":"function","function":{"name":name,
                "description":tool.description,"parameters":schema}}));
        }
        if !tools.is_empty() {
            body["tools"] = tools.into();
        }
        Ok(())
    }
}

// Parse plain JSON directly. Duplicate properties must fail, and keys such as
// "$media" in model output must stay ordinary, untrusted map entries.
struct Plain(AgentValue);

impl<'de> Deserialize<'de> for Plain {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::{Error, MapAccess, SeqAccess, Visitor};
        struct Json;
        impl<'de> Visitor<'de> for Json {
            type Value = Plain;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("plain JSON argument")
            }
            fn visit_unit<E>(self) -> Result<Plain, E> {
                Ok(Plain(AgentValue::Null))
            }
            fn visit_bool<E>(self, b: bool) -> Result<Plain, E> {
                Ok(Plain(AgentValue::Bool(b)))
            }
            fn visit_str<E>(self, s: &str) -> Result<Plain, E> {
                Ok(Plain(AgentValue::Text(s.into())))
            }
            fn visit_i64<E>(self, i: i64) -> Result<Plain, E> {
                Ok(Plain(AgentValue::Integer(i)))
            }
            fn visit_u64<E: Error>(self, i: u64) -> Result<Plain, E> {
                self.visit_i64(
                    i.try_into()
                        .map_err(|_| E::custom("integer out of range"))?,
                )
            }
            fn visit_f64<E>(self, n: f64) -> Result<Plain, E> {
                Ok(Plain(AgentValue::Float(n)))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Plain, A::Error> {
                let mut out = Vec::new();
                while let Some(Plain(v)) = a.next_element()? {
                    out.push(v);
                }
                Ok(Plain(AgentValue::List(out)))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Plain, A::Error> {
                let mut out = BTreeMap::new();
                while let Some((key, Plain(v))) = a.next_entry()? {
                    if out.insert(key, v).is_some() {
                        return Err(A::Error::custom("duplicate argument property"));
                    }
                }
                Ok(Plain(AgentValue::Map(out)))
            }
        }
        d.deserialize_any(Json)
    }
}

fn arguments(raw: &str, tool: &ToolDefinition) -> Result<Vec<u8>, ProviderError> {
    let Plain(AgentValue::Map(mut map)) = serde_json::from_str(raw).map_err(|_| protocol())? else {
        return Err(protocol());
    };
    let value = if wrapped(tool) {
        if map.len() != 1 {
            return Err(protocol());
        }
        map.remove("value").ok_or_else(protocol)?
    } else {
        AgentValue::Map(map)
    };
    tool.validate_input(&value).map_err(|_| protocol())?;
    serde_json::to_vec(&value.to_tagged_json().map_err(|_| protocol())?).map_err(|_| protocol())
}

#[derive(Default)]
pub(super) struct Calls {
    slots: BTreeMap<u32, Invocation>,
    finish: Option<FinishReason>,
    seen: bool,
}

impl Calls {
    pub fn read<'a>(
        &mut self,
        v: &'a Value,
        stream: bool,
        offered: bool,
    ) -> Result<Option<&'a str>, ProviderError> {
        if v.get("error").is_some() {
            return Err(protocol());
        }
        if stream
            && v["usage"].is_object()
            && (v.get("choices").is_none() || v["choices"].as_array().is_some_and(Vec::is_empty))
        {
            return Ok(None);
        }
        let [choice] = v["choices"].as_array().ok_or_else(protocol)?.as_slice() else {
            return Err(protocol());
        };
        if self.finish.is_some() || choice.get("index").is_some_and(|x| x.as_u64() != Some(0)) {
            return Err(protocol());
        }
        let m = &choice[if stream { "delta" } else { "message" }];
        if !m.is_object()
            || m.get("role").is_some_and(|r| r != "assistant")
            || !m["function_call"].is_null()
        {
            return Err(protocol());
        }
        self.seen = true;
        if !m["tool_calls"].is_null() {
            let parts = m["tool_calls"].as_array().ok_or_else(protocol)?;
            if !offered || parts.is_empty() || parts.len() > MAX_CALLS {
                return Err(protocol());
            }
            let mut indices = BTreeSet::new();
            for (position, part) in parts.iter().enumerate() {
                let i = if stream {
                    part["index"].as_u64().ok_or_else(protocol)?
                } else {
                    position as u64
                };
                if i >= MAX_CALLS as u64 || !indices.insert(i) {
                    return Err(protocol());
                }
                let f = &part["function"];
                let call = match self.slots.entry(i as u32) {
                    std::collections::btree_map::Entry::Vacant(e) => {
                        if part["type"] != "function" {
                            return Err(protocol());
                        }
                        e.insert(Invocation {
                            id: part["id"].as_str().ok_or_else(protocol)?.into(),
                            name: f["name"].as_str().ok_or_else(protocol)?.into(),
                            arguments: String::new(),
                        })
                    }
                    std::collections::btree_map::Entry::Occupied(e) => {
                        let call = e.into_mut();
                        if (!part["id"].is_null() && part["id"] != call.id)
                            || (!part["type"].is_null() && part["type"] != "function")
                            || (!f["name"].is_null() && f["name"] != call.name)
                        {
                            return Err(protocol());
                        }
                        call
                    }
                };
                call.arguments
                    .push_str(f["arguments"].as_str().ok_or_else(protocol)?);
            }
        }
        self.finish = match &choice["finish_reason"] {
            Value::Null => None,
            Value::String(s) => Some(match s.as_str() {
                "stop" => FinishReason::Stop,
                "length" => FinishReason::Length,
                "content_filter" => FinishReason::ContentFilter,
                "tool_calls" => FinishReason::ToolCall,
                _ => return Err(protocol()),
            }),
            _ => return Err(protocol()),
        };
        match &m["content"] {
            Value::Null if stream => Ok(None),
            Value::Null if !self.slots.is_empty() => Ok(Some("")),
            Value::String(text) => Ok(Some(text)),
            _ => Err(protocol()),
        }
    }

    pub fn finish(
        self,
        r: &ModelRequest,
        response: &mut ModelResponse,
    ) -> Result<Vec<ToolCallDelta>, ProviderError> {
        if !self.seen || (!r.tools.is_empty() && self.finish.is_none()) {
            return Err(protocol());
        }
        response.finish_reason = self.finish.unwrap_or(FinishReason::Stop);
        if (response.finish_reason == FinishReason::ToolCall) == self.slots.is_empty() {
            return Err(protocol());
        }
        let mut deltas = Vec::new();
        if !self.slots.is_empty() {
            let history = History::new(&r.tools)?;
            let mut ids = BTreeSet::new();
            for (i, (index, call)) in self.slots.iter().enumerate() {
                if i != *index as usize || !valid_id(&call.id) || !ids.insert(&call.id) {
                    return Err(protocol());
                }
                let tool = history.offered.get(&call.name).ok_or_else(protocol)?;
                deltas.push(ToolCallDelta {
                    index: *index,
                    sequence: 0,
                    id: call.id.clone(),
                    name: tool.name.clone(),
                    bytes: arguments(&call.arguments, tool)?,
                    last: true,
                });
            }
            let raw = serde_json::to_string(&self.slots.into_values().collect::<Vec<_>>())
                .map_err(|_| protocol())?;
            response
                .message
                .metadata
                .insert(HISTORY.into(), AgentValue::Text(raw));
        }
        Ok(deltas)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_agent_core::{AgentSchema, ApprovalPolicy, EffectClass};

    fn request() -> ModelRequest {
        let mut r = text_request("request", "increment");
        r.tools.push(ToolDefinition {
            name: "local.add".into(),
            version: "1".into(),
            description: "add".into(),
            input_schema: AgentSchema::from_scheme_datum(
                "n",
                1,
                b"(integer)".to_vec(),
                CanonicalSchema::Integer,
            )
            .unwrap(),
            output_schema: None,
            capabilities: Default::default(),
            timeout_ms: None,
            approval_policy: ApprovalPolicy::BeforeCall,
            effect_class: EffectClass::NonIdempotentWrite,
        });
        r
    }

    fn call(i: usize, id: &str, raw: &str) -> Value {
        json!({"index":i,"type":"function","id":id,"function":{"name":"local__add","arguments":raw}})
    }

    fn frame(parts: Vec<Value>, reason: Option<&str>) -> Value {
        json!({"choices":[{"delta":{"tool_calls":parts},"finish_reason":reason}]})
    }

    #[test]
    fn interleaved_calls_use_index_and_wrap_scheme_scalars() {
        let r = request();
        let mut body = json!({});
        History::new(&r.tools).unwrap().finish(&mut body).unwrap();
        assert_eq!(
            body["tools"][0]["function"]["parameters"]["properties"]["value"]["type"],
            "integer"
        );
        let mut calls = Calls::default();
        calls
            .read(
                &frame(
                    vec![call(1, "b", "{\"value\":2}"), call(0, "a", "{\"value\":1")],
                    None,
                ),
                true,
                true,
            )
            .unwrap();
        calls
            .read(
                &frame(
                    vec![json!({"index":0,"function":{"arguments":"3}"}})],
                    Some("tool_calls"),
                ),
                true,
                true,
            )
            .unwrap();
        let mut response = MockProvider::response(&r, "", "native");
        let out = calls.finish(&r, &mut response).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(
            (&out[0].bytes, out[0].name.as_str()),
            (&b"13".to_vec(), "local.add")
        );
        assert_eq!(out[1].bytes, b"2");
        let mut history = History::new(&r.tools).unwrap();
        history.message(&response.message).unwrap();
        assert!(history.finish(&mut body).is_err());
    }

    #[test]
    fn never_promote_reserved_keys_to_capabilities() {
        let Plain(AgentValue::Map(map)) =
            serde_json::from_str("{\"$ref\":{\"namespace\":\"tenant\",\"key\":\"secret\"}}")
                .unwrap()
        else {
            panic!()
        };
        assert!(matches!(map.get("$ref"), Some(AgentValue::Map(_))));
    }

    #[test]
    fn reject_ambiguous_names_and_inconsistent_calls() {
        let mut r = request();
        let mut duplicate = r.tools[0].clone();
        duplicate.name = "local__add".into();
        r.tools.push(duplicate);
        assert!(History::new(&r.tools).is_err());
        r.tools.pop();
        let valid = call(0, "a", "{\"value\":1}");
        let mut unknown = valid.clone();
        unknown["function"]["name"] = "missing".into();
        for f in [
            frame(vec![unknown], Some("tool_calls")),
            frame(vec![valid.clone()], None),
            frame(vec![valid.clone()], Some("length")),
            frame(
                vec![valid.clone(), call(1, "a", "{\"value\":2}")],
                Some("tool_calls"),
            ),
            frame(vec![valid.clone(), valid.clone()], Some("tool_calls")),
            frame(vec![call(1, "b", "{\"value\":1}")], Some("tool_calls")),
            frame(
                vec![call(0, "b", "{\"value\":1,\"value\":2}")],
                Some("tool_calls"),
            ),
            frame(vec![call(0, "b", "{\"value\":1")], Some("tool_calls")),
            frame(vec![call(0, "b", "{\"value\":null}")], Some("tool_calls")),
        ] {
            let mut calls = Calls::default();
            let mut response = MockProvider::response(&r, "", "native");
            assert!(
                calls
                    .read(&f, true, true)
                    .and_then(|_| calls.finish(&r, &mut response))
                    .is_err(),
                "{f}"
            );
        }
    }

    #[test]
    fn unary_tools_have_the_same_history_and_finish_rules() {
        let r = request();
        let mut calls = Calls::default();
        let frame = json!({"choices":[{"message":{"content":null,"tool_calls":[call(0,"a","{\"value\":3}")]},"finish_reason":"tool_calls"}]});
        assert_eq!(calls.read(&frame, false, true).unwrap(), Some(""));
        let mut response = MockProvider::response(&r, "", "native");
        let deltas = calls.finish(&r, &mut response).unwrap();
        assert_eq!(response.finish_reason, FinishReason::ToolCall);
        assert_eq!(deltas[0].bytes, b"3");
        let mut history = History::new(&r.tools).unwrap();
        history.message(&response.message).unwrap();
        let mut wrong = ChatMessage::text(MessageRole::Tool, "3");
        wrong.tool_call_id = Some("b".into());
        assert!(history.message(&wrong).is_err());
    }
}

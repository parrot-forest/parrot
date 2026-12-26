use super::protocol;
use crate::{
    McpCapabilities, McpError, McpNotification, McpPrompt, McpRequest, McpResource, McpResponse,
    TaskStatus,
};
use base64::Engine;
use parrot_agent_core::{
    AgentSchema, AgentValue, ApprovalPolicy, ContentPart, EffectClass, MediaLimits, MediaRef,
    ToolCapabilities, ToolDefinition, ValueLimits,
};
use serde_json::{json, Value};

fn text<'a>(object: &'a Value, key: &str) -> Result<&'a str, McpError> {
    object
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| protocol("missing or invalid MCP string field"))
}

fn optional_text(object: &Value, key: &str) -> Result<Option<String>, McpError> {
    object
        .get(key)
        .map(|_| text(object, key).map(str::to_owned))
        .transpose()
}

fn list<T>(
    v: &Value,
    key: &str,
    decode: impl Fn(&Value) -> Result<T, McpError>,
) -> Result<Vec<T>, McpError> {
    v.get(key)
        .and_then(Value::as_array)
        .ok_or_else(|| protocol("missing or invalid MCP array"))?
        .iter()
        .map(decode)
        .collect()
}

// Standard JSON never grants authority to a $ref, $bytes or $media property.
fn from_json(v: &Value) -> Result<AgentValue, McpError> {
    Ok(match v {
        Value::Null => AgentValue::Null,
        Value::Bool(b) => AgentValue::Bool(*b),
        Value::String(s) => AgentValue::Text(s.clone()),
        Value::Number(n) if n.is_i64() => AgentValue::Integer(n.as_i64().unwrap()),
        Value::Number(n) if n.is_f64() => AgentValue::Float(n.as_f64().unwrap()),
        Value::Number(_) => return Err(protocol("MCP integer exceeds signed range")),
        Value::Array(items) => {
            AgentValue::List(items.iter().map(from_json).collect::<Result<_, _>>()?)
        }
        Value::Object(map) => AgentValue::Map(
            map.iter()
                .map(|(k, v)| Ok((k.clone(), from_json(v)?)))
                .collect::<Result<_, McpError>>()?,
        ),
    })
}

fn value(v: &Value) -> Result<AgentValue, McpError> {
    let result = from_json(v)?;
    result
        .validate(ValueLimits::default())
        .map_err(|_| protocol("MCP value exceeds limits"))?;
    Ok(result)
}

fn arguments(v: &AgentValue) -> Result<Value, McpError> {
    fn convert(v: &AgentValue) -> Result<Value, McpError> {
        Ok(match v {
            AgentValue::Null => Value::Null,
            AgentValue::Bool(b) => json!(b),
            AgentValue::Integer(i) => json!(i),
            AgentValue::Float(n) if n.is_finite() => json!(n),
            AgentValue::Text(t) => json!(t),
            AgentValue::List(items) => {
                Value::Array(items.iter().map(convert).collect::<Result<_, _>>()?)
            }
            AgentValue::Map(map) => Value::Object(
                map.iter()
                    .map(|(k, v)| Ok((k.clone(), convert(v)?)))
                    .collect::<Result<_, McpError>>()?,
            ),
            _ => {
                return Err(protocol(
                    "explicit JSON projection required for this MCP argument",
                ))
            }
        })
    }
    v.validate(ValueLimits::default())
        .map_err(|_| protocol("invalid MCP arguments"))?;
    if !matches!(v, AgentValue::Map(_)) {
        return Err(protocol("MCP arguments must be an object"));
    }
    convert(v)
}

pub(super) fn params(request: &McpRequest) -> Result<(&'static str, Value), McpError> {
    use McpRequest as Q;
    let page = |cursor: &Option<String>| {
        cursor
            .as_ref()
            .map_or_else(|| json!({}), |c| json!({"cursor": c}))
    };
    Ok(match request {
        Q::Initialize {
            protocol_version,
            capabilities,
        } => {
            let mut client = json!({});
            if capabilities.sampling {
                client["sampling"] = json!({});
            }
            if capabilities.elicitation {
                client["elicitation"] = json!({});
            }
            (
                "initialize",
                json!({"protocolVersion":protocol_version,"capabilities":client,
                "clientInfo":{"name":"parrot-agent","version":env!("CARGO_PKG_VERSION")}}),
            )
        }
        Q::ToolsList { cursor } => ("tools/list", page(cursor)),
        Q::ToolsCall {
            name,
            arguments: args,
        } => (
            "tools/call",
            json!({"name":name,"arguments":arguments(args)?}),
        ),
        Q::ResourcesList { cursor } => ("resources/list", page(cursor)),
        Q::ResourcesRead { uri } => ("resources/read", json!({"uri":uri})),
        Q::PromptsList { cursor } => ("prompts/list", page(cursor)),
        Q::PromptsGet {
            name,
            arguments: args,
        } => {
            let args = arguments(args)?;
            if !args.as_object().unwrap().values().all(Value::is_string) {
                return Err(protocol("prompt arguments must be strings"));
            }
            ("prompts/get", json!({"name":name,"arguments":args}))
        }
        Q::TasksGet { task_id } => ("tasks/get", json!({"taskId":task_id})),
        Q::TasksCancel { task_id } => ("tasks/cancel", json!({"taskId":task_id})),
        Q::CompletionComplete {
            reference,
            argument,
        } => {
            let (name, val) = argument
                .split_once('=')
                .filter(|(name, _)| !name.is_empty())
                .ok_or_else(|| protocol("expected name=value completion argument"))?;
            let target = if let Some(uri) = reference.strip_prefix("resource:") {
                json!({"type":"ref/resource","uri":uri})
            } else {
                json!({"type":"ref/prompt","name":reference})
            };
            (
                "completion/complete",
                json!({"ref":target,"argument":{"name":name,"value":val}}),
            )
        }
        Q::SamplingCreate { .. } | Q::ElicitationCreate { .. } => {
            return Err(McpError::Unsupported("server-to-client request".into()))
        }
    })
}

pub(super) fn notification(n: McpNotification) -> Result<Value, McpError> {
    let (method, params) = match n {
        McpNotification::Progress {
            token,
            completed,
            total,
        } => {
            let mut p = json!({"progressToken":token,"progress":completed});
            if let Some(total) = total {
                p["total"] = json!(total);
            }
            ("notifications/progress", p)
        }
        McpNotification::Cancelled { request_id } => {
            ("notifications/cancelled", json!({"requestId":request_id}))
        }
        McpNotification::ResourceUpdated { uri } => {
            ("notifications/resources/updated", json!({"uri":uri}))
        }
        McpNotification::Elicitation { .. } => {
            return Err(McpError::Unsupported(
                "elicitation is a server request".into(),
            ))
        }
    };
    Ok(json!({"jsonrpc":"2.0","method":method,"params":params}))
}

fn media(v: &Value, field: &str) -> Result<MediaRef, McpError> {
    let mime = text(v, "mimeType")?;
    if field == "data"
        && !mime.split_once('/').is_some_and(|(kind, subtype)| {
            !subtype.is_empty()
                && v["type"]
                    .as_str()
                    .is_some_and(|t| kind.eq_ignore_ascii_case(t))
        })
    {
        return Err(protocol("MCP content type and MIME type disagree"));
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(text(v, field)?)
        .map_err(|_| protocol("invalid base64 content"))?;
    let media = MediaRef::inline(mime, bytes);
    media
        .validate(MediaLimits::default())
        .map_err(|_| protocol("invalid MCP media"))?;
    Ok(media)
}

fn resource(v: &Value) -> Result<ContentPart, McpError> {
    text(v, "uri")?;
    if v.get("text").is_some() && v.get("blob").is_some() {
        return Err(protocol("ambiguous embedded resource"));
    }
    if let Some(s) = optional_text(v, "text")? {
        return Ok(ContentPart::Text { text: s });
    }
    Ok(ContentPart::File {
        media: media(v, "blob")?,
        filename: None,
    })
}

fn content(v: &Value) -> Result<ContentPart, McpError> {
    match text(v, "type")? {
        "text" => Ok(ContentPart::Text {
            text: text(v, "text")?.into(),
        }),
        "image" => Ok(ContentPart::Image {
            media: media(v, "data")?,
            alt: None,
        }),
        "audio" => Ok(ContentPart::Audio {
            media: media(v, "data")?,
            transcript: None,
        }),
        "resource" => resource(&v["resource"]),
        "resource_link" => Ok(ContentPart::Data {
            media_type: "application/json".into(),
            value: value(v)?,
        }),
        _ => Err(protocol("unsupported MCP content type")),
    }
}

fn tool(v: &Value) -> Result<ToolDefinition, McpError> {
    let name = text(v, "name")?.to_owned();
    if name.trim().is_empty() {
        return Err(protocol("empty tool name"));
    }
    let schema = |kind: &str| {
        if v[kind]["type"] != "object" {
            return Err(protocol("expected object tool schema"));
        }
        AgentSchema::from_json(format!("mcp:{name}:{kind}"), 1, v[kind].clone())
            .map_err(|_| protocol("unsupported MCP tool schema"))
    };
    Ok(ToolDefinition {
        input_schema: schema("inputSchema")?,
        output_schema: v
            .get("outputSchema")
            .map(|_| schema("outputSchema"))
            .transpose()?,
        name,
        version: "1".into(),
        description: optional_text(v, "description")?.unwrap_or_default(),
        capabilities: ToolCapabilities {
            network: true,
            ..Default::default()
        },
        timeout_ms: None,
        approval_policy: ApprovalPolicy::BeforeCall,
        effect_class: EffectClass::NonIdempotentWrite,
    })
}

pub(super) fn decode(request: &McpRequest, result: Value) -> Result<McpResponse, McpError> {
    use McpRequest as Q;
    use McpResponse as R;
    if !result.is_object() {
        return Err(protocol("expected MCP result object"));
    }
    let v = &result;
    let cursor = || optional_text(v, "nextCursor");
    Ok(match request {
        Q::Initialize {
            protocol_version,
            capabilities: wanted,
        } => {
            if text(v, "protocolVersion")? != protocol_version || !v["capabilities"].is_object() {
                return Err(protocol("invalid MCP protocol negotiation"));
            }
            text(&v["serverInfo"], "name")?;
            text(&v["serverInfo"], "version")?;
            let offered = |key: &str| v["capabilities"][key].is_object();
            R::Initialized {
                protocol_version: protocol_version.clone(),
                capabilities: McpCapabilities {
                    tools: wanted.tools && offered("tools"),
                    resources: wanted.resources && offered("resources"),
                    prompts: wanted.prompts && offered("prompts"),
                    tasks: wanted.tasks && offered("tasks"),
                    sampling: wanted.sampling,
                    elicitation: wanted.elicitation,
                },
            }
        }
        Q::ToolsList { .. } => R::Tools {
            tools: list(v, "tools", tool)?,
            next_cursor: cursor()?,
        },
        Q::ToolsCall { .. } => R::ToolResult {
            content: list(v, "content", content)?,
            structured: v
                .get("structuredContent")
                .map(|s| {
                    if s.is_object() {
                        value(s)
                    } else {
                        Err(protocol("expected object structuredContent"))
                    }
                })
                .transpose()?,
            is_error: v
                .get("isError")
                .map(|e| e.as_bool().ok_or_else(|| protocol("invalid isError")))
                .transpose()?
                .unwrap_or(false),
        },
        Q::ResourcesList { .. } => R::Resources {
            resources: list(v, "resources", |r| {
                Ok(McpResource {
                    uri: text(r, "uri")?.into(),
                    name: text(r, "name")?.into(),
                    description: optional_text(r, "description")?,
                    mime_type: optional_text(r, "mimeType")?,
                })
            })?,
            next_cursor: cursor()?,
        },
        Q::ResourcesRead { .. } => R::Resource {
            contents: list(v, "contents", resource)?,
        },
        Q::PromptsList { .. } => R::Prompts {
            prompts: list(v, "prompts", |p| {
                Ok(McpPrompt {
                    name: text(p, "name")?.into(),
                    description: optional_text(p, "description")?,
                })
            })?,
            next_cursor: cursor()?,
        },
        Q::PromptsGet { .. } => R::Prompt {
            messages: list(v, "messages", |p| content(&p["content"]))?,
        },
        Q::CompletionComplete { .. } => R::Completion {
            values: list(&v["completion"], "values", |v| {
                v.as_str()
                    .map(String::from)
                    .ok_or_else(|| protocol("invalid completion"))
            })?,
            total: v["completion"]
                .get("total")
                .map(|t| serde_json::from_value(t.clone()).map_err(|_| protocol("invalid total")))
                .transpose()?,
        },
        Q::TasksGet { task_id } | Q::TasksCancel { task_id } if text(v, "taskId")? != task_id => {
            return Err(protocol("task id mismatch"))
        }
        Q::TasksGet { .. } | Q::TasksCancel { .. } => R::Task {
            task_id: text(v, "taskId")?.into(),
            status: match text(v, "status")? {
                "working" => TaskStatus::Working,
                "input_required" => TaskStatus::InputRequired,
                "completed" => TaskStatus::Completed,
                "failed" => TaskStatus::Failed,
                "cancelled" => TaskStatus::Cancelled,
                _ => return Err(protocol("unknown task status")),
            },
            result: v.get("result").map(value).transpose()?,
        },
        _ => return Err(McpError::Unsupported("server-to-client request".into())),
    })
}

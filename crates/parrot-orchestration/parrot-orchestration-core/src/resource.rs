use crate::{FlowError, NodeSpec, OrchestrationValue as V};
use std::collections::BTreeMap;

const KEY: &str = "parrot.resource.v1";

/// Simultaneous units occupied by one dispatch in the host's resource class.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceRequest {
    pub class: String,
    pub units: u32,
}

impl ResourceRequest {
    pub fn valid_class(class: &str) -> bool {
        !class.is_empty()
            && class.len() <= 128
            && class
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    }
}

impl NodeSpec {
    pub fn with_resource(
        mut self,
        class: impl Into<String>,
        units: u32,
    ) -> Result<Self, FlowError> {
        self.metadata.insert(
            KEY.into(),
            V::Map(BTreeMap::from([
                ("class".into(), V::Text(class.into())),
                ("units".into(), V::Integer(units.into())),
            ])),
        );
        self.resource_request()?;
        Ok(self)
    }
    pub fn resource_request(&self) -> Result<Option<ResourceRequest>, FlowError> {
        let invalid = || FlowError::InvalidResource(self.id.clone());
        let Some(value) = self.metadata.get(KEY) else {
            return Ok(None);
        };
        let V::Map(fields) = value else {
            return Err(invalid());
        };
        let (Some(V::Text(class)), Some(V::Integer(units))) =
            (fields.get("class"), fields.get("units"))
        else {
            return Err(invalid());
        };
        if fields.len() != 2 || !ResourceRequest::valid_class(class) || *units <= 0 {
            return Err(invalid());
        }
        Ok(Some(ResourceRequest {
            class: class.clone(),
            units: u32::try_from(*units).map_err(|_| invalid())?,
        }))
    }
}

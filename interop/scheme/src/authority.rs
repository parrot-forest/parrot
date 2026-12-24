use crate::{Context, Error, Host, Result};
use std::{collections::BTreeMap, sync::Arc, time::Instant};

pub(super) struct Generation {
    pub tenant: String,
    pub counters: crate::metrics::Counters,
}

/// Only Host::issue constructs this token. It contains no registry or VM.
pub struct Grant {
    generation: Arc<Generation>,
    deadline: Instant,
    aliases: BTreeMap<String, String>,
}

impl Host {
    /// The caller must authenticate the tenant before choosing aliases.
    pub fn issue(
        &self,
        tenant: &str,
        aliases: &[(&str, &str)],
        deadline: Instant,
    ) -> Result<Grant> {
        if self.closed.is_cancelled() || self.usage().draining {
            return Err(Error::Revoked);
        }
        if tenant != self.generation.tenant {
            return Err(Error::Denied);
        }
        if deadline <= Instant::now() {
            return Err(Error::Deadline);
        }
        if aliases.len() > 4096 {
            return Err(Error::Limit);
        }
        let mut table = BTreeMap::new();
        for &(alias, key) in aliases {
            if !self.ops.contains_key(key) {
                return Err(Error::Denied);
            }
            if alias.is_empty()
                || alias.len() > 128
                || alias.chars().any(char::is_control)
                || (alias != key && self.ops.contains_key(alias))
            {
                return Err(Error::InvalidKey);
            }
            if let Some(prev) = table.insert(alias.to_owned(), key.to_owned())
                && prev != key
            {
                return Err(Error::Duplicate);
            }
        }
        Ok(Grant {
            generation: self.generation.clone(),
            deadline,
            aliases: table,
        })
    }

    /// Pointer identity is generation-local even when tenant and keys are reused.
    pub fn authorize(&self, grant: &Grant) -> Result<Context> {
        if !Arc::ptr_eq(&self.generation, &grant.generation) {
            return Err(Error::Denied);
        }
        if self.usage().draining {
            return Err(Error::Revoked);
        }
        let ctx = Context {
            usage: self.usage.clone(),
            trace: None,
            in_call: false,
            quota: None,
            ops: self.ops.clone(),
            runtime: self.runtime.clone(),
            closed: self.closed.child_token(),
            deadline: grant.deadline,
            allowed: grant.aliases.clone(),
            generation: self.generation.clone(),
            path: vec![],
        };
        ctx.remaining()?;
        Ok(ctx)
    }
}

impl Context {
    pub fn tenant(&self) -> &str {
        &self.generation.tenant
    }

    pub fn until(&self, deadline: Instant) -> Result<Self> {
        let mut ctx = self.clone();
        ctx.deadline = self.deadline.min(deadline);
        ctx.remaining()?;
        Ok(ctx)
    }
}

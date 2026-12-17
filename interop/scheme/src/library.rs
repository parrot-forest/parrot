use crate::{Binding, Datum, Error, Registry, Result};
use parrot_scheme_rust::{DatumReader, Limits};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, sync::Arc, time::Instant};

/// A single, trusted R6RS library with an exact major version and plain procedure exports.
pub struct AdmittedModule {
    name: String,
    major: u32,
    source: Arc<str>,
    exports: BTreeSet<String>,
    digest: [u8; 32],
}

fn identifier(name: &str) -> bool {
    name.len() <= 64
        && name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

impl AdmittedModule {
    /// expected must be obtained independently from the trusted release manifest.
    pub fn admit(
        name: &str,
        major: u32,
        exports: &[&str],
        source: &str,
        expected: [u8; 32],
    ) -> Result<Self> {
        if source.len() > 65536 || exports.len() > 128 {
            return Err(Error::Limit);
        }
        if <[u8; 32]>::from(Sha256::digest(source.as_bytes())) != expected {
            return Err(Error::Integrity);
        }
        if !identifier(name)
            || major == 0
            || exports.is_empty()
            || exports.iter().any(|s| !identifier(s))
        {
            return Err(Error::InvalidModule);
        }
        let requested: BTreeSet<_> = exports.iter().map(|s| s.to_string()).collect();
        if requested.len() != exports.len() {
            return Err(Error::Duplicate);
        }
        let forms = DatumReader::new(
            name,
            source,
            Limits {
                source_bytes: 65536,
                number_bits: 256,
                ..Default::default()
            },
        )?
        .read_all()?;
        let [form] = forms.as_slice() else {
            return Err(Error::InvalidModule);
        };
        let Datum::List(parts, None) = &form.value else {
            return Err(Error::InvalidModule);
        };
        let [
            Datum::Symbol(library),
            Datum::List(identity, None),
            Datum::List(public, None),
            ..,
        ] = parts.as_slice()
        else {
            return Err(Error::InvalidModule);
        };
        let expected_identity = [
            Datum::Symbol(name.into()),
            Datum::List(
                vec![Datum::Number(crate::Number::integer(major.into()))],
                None,
            ),
        ];
        if library != "library"
            || *identity != expected_identity
            || public.len() != exports.len() + 1
            || !matches!(&public[0], Datum::Symbol(s) if s=="export")
        {
            return Err(Error::InvalidModule);
        }
        // Accept only plain imports for portable modules. The VM is also
        // constructed without a filesystem and without network libraries.
        let Some(Datum::List(imports, None)) = parts.get(3) else {
            return Err(Error::InvalidModule);
        };
        if !matches!(imports.first(),Some(Datum::Symbol(tag)) if tag=="import") {
            return Err(Error::InvalidModule);
        }
        for spec in &imports[1..] {
            let Datum::List(path, None) = spec else {
                return Err(Error::Denied);
            };
            match path.as_slice() {
                [Datum::Symbol(lib)] if lib == "rnrs" => {}
                [Datum::Symbol(ns), Datum::Symbol(lib)]
                    if ns == "parrot" && (lib == "actor" || lib == "component") => {}
                _ => return Err(Error::Denied),
            }
        }
        let mut remaining = requested.clone();
        for export in &public[1..] {
            if !matches!(export, Datum::Symbol(key) if remaining.remove(key)) {
                return Err(Error::InvalidModule);
            }
        }
        Ok(Self {
            name: name.into(),
            major,
            source: source.into(),
            exports: requested,
            digest: expected,
        })
    }

    /// Initialize an isolated instance without any downstream authority before publication.
    pub async fn initialize(self, deadline: Instant) -> Result<ReadyModule> {
        let host = Registry::new().build();
        let ctx = host.scope(&[], deadline)?;
        let checks = self
            .exports
            .iter()
            .map(|key| format!("(procedure? lib-{key})"))
            .collect::<Vec<_>>()
            .join(" ");
        let probe = format!(
            "(import (rnrs) (prefix ({} ({})) lib-)) (and {checks})",
            self.name, self.major
        );
        let result = ctx
            .evaluate(
                &self.name,
                &probe,
                Datum::Boolean(false),
                Some(&self.source),
            )
            .await?;
        if !matches!(result, Datum::Boolean(true)) {
            return Err(Error::InvalidModule);
        }
        Ok(ReadyModule(Arc::new(self)))
    }
}

#[derive(Clone)]
pub struct ReadyModule(Arc<AdmittedModule>);

impl ReadyModule {
    pub fn digest(&self) -> [u8; 32] {
        self.0.digest
    }
}

impl Registry {
    /// Only explicitly bound exports are reachable. Each invocation owns its VM.
    pub fn procedure<'a>(
        &mut self,
        key: impl Into<Binding<'a>>,
        module: &ReadyModule,
        export: &str,
        grants: &[&str],
    ) -> Result<()> {
        let binding = key.into();
        let module = module.0.clone();
        if !module.exports.contains(export)
            || !binding.key.ends_with(&format!("/v{}", module.major))
        {
            return Err(Error::InvalidModule);
        }
        let entry:Arc<str> = format!("(import (rnrs) (only (parrot actor) request) (prefix ({} ({})) lib-)) (lib-{export} (request))", module.name,module.major).into();
        self.service_with(binding, grants, move |ctx, input| {
            let entry = entry.clone();
            let module = module.clone();
            async move {
                ctx.evaluate(&module.name, &entry, input, Some(&module.source))
                    .await
            }
        })
    }
}

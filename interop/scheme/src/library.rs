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
                &[(&self.name, &self.source)],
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
                ctx.evaluate(
                    &module.name,
                    &entry,
                    input,
                    &[(&module.name, &module.source)],
                )
                .await
            }
        })
    }

    /// Bind an export from a closed multi-library `ReadyLibrarySet` (single argument).
    pub fn procedure_from_set<'a>(
        &mut self,
        key: impl Into<Binding<'a>>,
        set: &ReadyLibrarySet,
        library: &str,
        export: &str,
        grants: &[&str],
    ) -> Result<()> {
        self.bind_set_procedure(key.into(), set, library, export, grants, false)
    }

    /// Bind a multi-argument export from a closed `ReadyLibrarySet` (`(apply fn (request))`).
    pub fn procedure_multi<'a>(
        &mut self,
        key: impl Into<Binding<'a>>,
        set: &ReadyLibrarySet,
        library: &str,
        export: &str,
        grants: &[&str],
    ) -> Result<()> {
        self.bind_set_procedure(key.into(), set, library, export, grants, true)
    }

    fn bind_set_procedure(
        &mut self,
        binding: Binding<'_>,
        set: &ReadyLibrarySet,
        library: &str,
        export: &str,
        grants: &[&str],
        multi_arg: bool,
    ) -> Result<()> {
        let target = set
            .0
            .libraries
            .iter()
            .find(|m| m.name == library)
            .ok_or(Error::InvalidModule)?;
        if !target.exports.contains(export)
            || !binding.key.ends_with(&format!("/v{}", target.major))
        {
            return Err(Error::InvalidModule);
        }
        let call_expr = if multi_arg {
            format!("(apply lib-{export} (request))")
        } else {
            format!("(lib-{export} (request))")
        };
        let entry: Arc<str> = format!(
            "(import (rnrs) (only (parrot actor) request) (prefix ({} ({})) lib-)) {call_expr}",
            target.name, target.major
        )
        .into();
        let set_arc = set.0.clone();
        let lib_name = target.name.clone();
        self.service_with(binding, grants, move |ctx, input| {
            let entry = entry.clone();
            let set_arc = set_arc.clone();
            let lib_name = lib_name.clone();
            async move {
                let extra: Vec<(&str, &str)> = set_arc
                    .libraries
                    .iter()
                    .map(|m| (m.name.as_str(), m.source.as_ref()))
                    .collect();
                ctx.evaluate(&lib_name, &entry, input, &extra).await
            }
        })
    }
}

/// Specification for one R6RS library member inside a closed `AdmittedLibrarySet`.
#[derive(Clone, Debug)]
pub struct LibraryMemberSpec<'a> {
    pub name: &'a str,
    pub major: u32,
    pub exports: &'a [&'a str],
    pub source: &'a str,
    pub expected_sha256: [u8; 32],
}

/// Closed multi-library R6RS composition unit (Mode B):
/// allows libraries within the set to import each other plus explicitly admitted domain
/// native libraries (e.g. `(merak graph)`, `(merak fsm)`), while blocking all unapproved imports.
pub struct AdmittedLibrarySet {
    libraries: Vec<AdmittedModule>,
    admitted_native_libs: BTreeSet<Vec<String>>,
}

impl AdmittedLibrarySet {
    pub fn admit(
        members: &[LibraryMemberSpec<'_>],
        extra_native_lib_names: &[&[&str]],
    ) -> Result<Self> {
        if members.is_empty() || members.len() > 64 {
            return Err(Error::Limit);
        }
        let mut names_seen = BTreeSet::new();
        for m in members {
            if !identifier(m.name)
                || m.major == 0
                || m.exports.is_empty()
                || m.exports.iter().any(|e| !identifier(e))
                || m.source.len() > 65536
                || m.exports.len() > 128
            {
                return Err(Error::InvalidModule);
            }
            if !names_seen.insert((m.name.to_string(), m.major)) {
                return Err(Error::Duplicate);
            }
            if <[u8; 32]>::from(Sha256::digest(m.source.as_bytes())) != m.expected_sha256 {
                return Err(Error::Integrity);
            }
        }
        let admitted_native_libs: BTreeSet<Vec<String>> = extra_native_lib_names
            .iter()
            .map(|parts| parts.iter().map(|s| (*s).to_string()).collect())
            .collect();

        let mut libraries = Vec::with_capacity(members.len());
        for m in members {
            let requested: BTreeSet<_> = m.exports.iter().map(|s| (*s).to_string()).collect();
            if requested.len() != m.exports.len() {
                return Err(Error::Duplicate);
            }
            let forms = DatumReader::new(
                m.name,
                m.source,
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
                Datum::Symbol(lib_kw),
                Datum::List(identity, None),
                Datum::List(public, None),
                ..,
            ] = parts.as_slice()
            else {
                return Err(Error::InvalidModule);
            };
            let expected_identity = [
                Datum::Symbol(m.name.into()),
                Datum::List(
                    vec![Datum::Number(crate::Number::integer(m.major.into()))],
                    None,
                ),
            ];
            if lib_kw != "library"
                || *identity != expected_identity
                || public.len() != m.exports.len() + 1
                || !matches!(&public[0], Datum::Symbol(s) if s == "export")
            {
                return Err(Error::InvalidModule);
            }
            let Some(Datum::List(imports, None)) = parts.get(3) else {
                return Err(Error::InvalidModule);
            };
            if !matches!(imports.first(), Some(Datum::Symbol(tag)) if tag == "import") {
                return Err(Error::InvalidModule);
            }
            for spec in &imports[1..] {
                let Datum::List(path, None) = spec else {
                    return Err(Error::Denied);
                };
                if !is_admitted_import(path, &names_seen, &admitted_native_libs) {
                    return Err(Error::Denied);
                }
            }
            let mut remaining = requested.clone();
            for export in &public[1..] {
                if !matches!(export, Datum::Symbol(key) if remaining.remove(key)) {
                    return Err(Error::InvalidModule);
                }
            }
            libraries.push(AdmittedModule {
                name: m.name.into(),
                major: m.major,
                source: m.source.into(),
                exports: requested,
                digest: m.expected_sha256,
            });
        }
        Ok(Self {
            libraries,
            admitted_native_libs,
        })
    }

    /// Initialize and verify all libraries and their exports together in an isolated probe.
    pub async fn initialize(
        self,
        extra_native_libraries: &[parrot_scheme_rust::NativeLibrary],
        deadline: Instant,
    ) -> Result<ReadyLibrarySet> {
        let mut opts = crate::HostOptions::default();
        for nlib in extra_native_libraries {
            opts.extra_native_libraries.push(nlib.clone());
        }
        let host = Registry::new().build_with_options(opts)?;
        let ctx = host.scope(&[], deadline)?;
        let extra: Vec<(&str, &str)> = self
            .libraries
            .iter()
            .map(|m| (m.name.as_str(), m.source.as_ref()))
            .collect();
        for lib in &self.libraries {
            let checks = lib
                .exports
                .iter()
                .map(|key| format!("(procedure? lib-{key})"))
                .collect::<Vec<_>>()
                .join(" ");
            let probe = format!(
                "(import (rnrs) (prefix ({} ({})) lib-)) (and {checks})",
                lib.name, lib.major
            );
            let result = ctx
                .evaluate(&lib.name, &probe, Datum::Boolean(false), &extra)
                .await?;
            if !matches!(result, Datum::Boolean(true)) {
                return Err(Error::InvalidModule);
            }
        }
        Ok(ReadyLibrarySet(Arc::new(self)))
    }
}

fn is_admitted_import(
    path: &[Datum],
    siblings: &BTreeSet<(String, u32)>,
    native_libs: &BTreeSet<Vec<String>>,
) -> bool {
    match path {
        [Datum::Symbol(lib)] if lib == "rnrs" => true,
        [Datum::Symbol(ns), Datum::Symbol(sub)] if ns == "rnrs" && !sub.is_empty() => true,
        [Datum::Symbol(ns), Datum::Symbol(lib)]
            if ns == "parrot" && (lib == "actor" || lib == "component") =>
        {
            true
        }
        [Datum::Symbol(name), Datum::List(ver, None)] => {
            if let [Datum::Number(n)] = ver.as_slice()
                && let Ok(v) = n.as_integer()
                && let Ok(major) = u32::try_from(v)
            {
                siblings.contains(&(name.clone(), major))
            } else {
                false
            }
        }
        _ => {
            let syms: Option<Vec<String>> = path
                .iter()
                .map(|d| match d {
                    Datum::Symbol(s) => Some(s.clone()),
                    _ => None,
                })
                .collect();
            syms.is_some_and(|parts| native_libs.contains(&parts))
        }
    }
}

#[derive(Clone)]
pub struct ReadyLibrarySet(Arc<AdmittedLibrarySet>);

impl ReadyLibrarySet {
    pub fn library_count(&self) -> usize {
        self.0.libraries.len()
    }

    pub fn admitted_native_count(&self) -> usize {
        self.0.admitted_native_libs.len()
    }
}

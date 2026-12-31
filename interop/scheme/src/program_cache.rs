// SPDX-License-Identifier: AGPL-3.0-only
//! Weighted LRU for native shareable programs. Cache only immutable compilation
//! results. A host owns its cache, even when it shares its VM template.
use parrot_scheme_rust::{
    CompiledCacheStats, CompiledProgram, Error, ErrorKind, Result, VmTemplate,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
};

pub(crate) const DEFAULT_CACHE_BYTES: usize = 16 << 20;

/// UTF-8 bytes of source, names and additional libraries represented by resident
/// entries. The VM does not expose the heap size of a CompiledProgram.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProgramCacheUsage {
    pub source_bytes: usize,
    pub max_source_bytes: usize,
    pub stats: CompiledCacheStats,
}

struct Entry {
    last_used: u64,
    bytes: usize,
    program: Arc<CompiledProgram>,
}

#[derive(Default)]
struct State {
    entries: BTreeMap<[u8; 32], Entry>,
    usage: ProgramCacheUsage,
    clock: u64,
}

/// Bounded compilation cache for one trust domain. Provide a new instance
/// when changing tenant or authorization generation.
pub struct ProgramCache {
    state: Mutex<State>,
    // Fixed-size locks keep simultaneous misses bounded without holding
    // the LRU lock across compilation or retaining failed keys.
    compilers: [Mutex<()>; 16],
}

pub(crate) fn check_source(source: &str, libs: &[(&str, &str)], limit: usize) -> Result<()> {
    let bytes = libs.iter().try_fold(source.len(), |n, (name, body)| {
        n.checked_add(name.len())?.checked_add(body.len())
    });
    if bytes.is_none_or(|n| n > limit) {
        return Err(Error::new(
            ErrorKind::Resource,
            "Scheme source budget exceeded",
        ));
    }
    Ok(())
}

impl ProgramCache {
    /// Zero for either limit disables retention.
    pub fn new(capacity: usize, max_source_bytes: usize) -> Self {
        let mut state = State::default();
        state.usage.stats.capacity = capacity;
        state.usage.max_source_bytes = max_source_bytes;
        Self {
            state: Mutex::new(state),
            compilers: Default::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn usage(&self) -> ProgramCacheUsage {
        self.state().usage
    }

    pub fn compile(
        &self,
        template: &VmTemplate,
        name: &str,
        source: &str,
        libraries: &[(&str, &str)],
        source_limit: usize,
    ) -> Result<Arc<CompiledProgram>> {
        check_source(source, libraries, source_limit)?;
        let mut hasher = Sha256::new();
        hasher.update(template.fingerprint());
        let mut bytes = 0usize;
        for part in [name, source]
            .into_iter()
            .chain(libraries.iter().flat_map(|&(n, s)| [n, s]))
        {
            bytes = bytes
                .checked_add(part.len())
                .ok_or_else(|| Error::new(ErrorKind::Resource, "Scheme cache size overflow"))?;
            hasher.update((part.len() as u64).to_be_bytes());
            hasher.update(part.as_bytes());
        }
        let key: [u8; 32] = hasher.finalize().into();
        let _flight = self.compilers[usize::from(key[0]) % self.compilers.len()]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        {
            let mut state = self.state();
            state.clock = state.clock.wrapping_add(1);
            let now = state.clock;
            if let Some(entry) = state.entries.get_mut(&key) {
                entry.last_used = now;
                let program = entry.program.clone();
                state.usage.stats.hits += 1;
                return Ok(program);
            }
            state.usage.stats.misses += 1;
        }
        let program = Arc::new(template.compile_with_libraries(name, source, libraries)?);
        let mut state = self.state();
        let capacity = state.usage.stats.capacity;
        let budget = state.usage.max_source_bytes;
        if !program.is_shareable() || capacity == 0 || budget == 0 || bytes > budget {
            return Ok(program);
        }
        while state.entries.len() >= capacity || state.usage.source_bytes > budget - bytes {
            let oldest = *state
                .entries
                .iter()
                .min_by_key(|(_, v)| v.last_used)
                .expect("a fitting entry always fits an empty cache")
                .0;
            let removed = state.entries.remove(&oldest).expect("selected entry");
            state.usage.source_bytes -= removed.bytes;
            state.usage.stats.evictions += 1;
        }
        state.clock = state.clock.wrapping_add(1);
        let last_used = state.clock;
        state.entries.insert(
            key,
            Entry {
                last_used,
                bytes,
                program: program.clone(),
            },
        );
        state.usage.source_bytes += bytes;
        state.usage.stats.entries = state.entries.len();
        Ok(program)
    }
}

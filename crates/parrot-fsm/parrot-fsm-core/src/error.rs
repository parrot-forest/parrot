use serde::{Deserialize, Serialize};
use std::fmt;
use thiserror::Error;

/// Non-fatal or fatal validation diagnostic produced when freezing a machine definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationIssue {
    pub code: String,
    pub path: String,
    pub message: String,
}

impl ValidationIssue {
    pub fn new(
        code: impl Into<String>,
        path: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            path: path.into(),
            message: message.into(),
        }
    }
}

/// Result of static definition validation at `.build()` time.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationReport {
    pub errors: Vec<ValidationIssue>,
    pub warnings: Vec<ValidationIssue>,
}

impl ValidationReport {
    pub fn is_valid(&self) -> bool {
        self.errors.is_empty()
    }

    pub fn push_error(
        &mut self,
        code: impl Into<String>,
        path: impl Into<String>,
        message: impl Into<String>,
    ) {
        self.errors.push(ValidationIssue::new(code, path, message));
    }

    pub fn push_warning(
        &mut self,
        code: impl Into<String>,
        path: impl Into<String>,
        message: impl Into<String>,
    ) {
        self.warnings
            .push(ValidationIssue::new(code, path, message));
    }
}

impl fmt::Display for ValidationReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "FSM validation failed ({} error(s), {} warning(s)):",
            self.errors.len(),
            self.warnings.len()
        )?;
        for err in &self.errors {
            writeln!(f, "  [ERROR {}] {}: {}", err.code, err.path, err.message)?;
        }
        for warn in &self.warnings {
            writeln!(f, "  [WARN  {}] {}: {}", warn.code, warn.path, warn.message)?;
        }
        Ok(())
    }
}

/// Unified error type for `parrot-fsm-core`.
#[derive(Debug, Error)]
pub enum FsmError {
    #[error("{0}")]
    Validation(ValidationReport),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("state not found: {0}")]
    StateNotFound(String),

    #[error("instance not found: {0}")]
    InstanceNotFound(String),

    #[error("instance already exists: {0}")]
    InstanceAlreadyExists(String),

    #[error("version conflict on instance {instance_id}: expected {expected}, actual {actual}")]
    VersionConflict {
        instance_id: String,
        expected: u64,
        actual: u64,
    },

    #[error("instance {instance_id} is in terminal state {state}; call reopen() first")]
    TerminalState { instance_id: String, state: String },

    #[error("instance {instance_id} is paused; call restore() first")]
    InstancePaused { instance_id: String },

    #[error("instance {instance_id} is in failed state; call reopen() first")]
    InstanceFailed { instance_id: String },

    #[error("re-entrant mutation of instance {instance_id} from callback/listener is forbidden")]
    ReentrantMutation { instance_id: String },

    #[error("action '{action}' failed in phase '{phase}': {message}")]
    ActionFailed {
        phase: String,
        action: String,
        message: String,
    },

    #[error("condition evaluator '{evaluator}' failed: {message}")]
    ConditionFailed { evaluator: String, message: String },

    #[error("distribution evaluator '{evaluator}' failed: {message}")]
    DistributionFailed { evaluator: String, message: String },

    #[error("max AUTO micro-steps ({limit}) exceeded on instance {instance_id}")]
    MaxAutoStepsExceeded { instance_id: String, limit: usize },

    #[error("stochastic branch group '{group_id}' failed: {message}")]
    StochasticFailure { group_id: String, message: String },

    #[error("exact inference budget exceeded: {0}")]
    InferenceBudgetExceeded(String),

    #[error("exact inference unsupported for this query: {0}")]
    InferenceUnsupported(String),

    #[error("replay mismatch: {0}")]
    ReplayMismatch(String),

    #[error("persistence error: {0}")]
    Persistence(String),

    #[error(
        "definition mismatch for instance {instance_id}: expected {expected}, actual {actual}"
    )]
    DefinitionMismatch {
        instance_id: String,
        expected: String,
        actual: String,
    },

    #[error("internal error: {0}")]
    Internal(String),
}

use parrot_scheme_rust::{CallTrace, Datum, Error as VmError, ErrorKind, SourceSpan};

/// 可安全跨 Actor / 线程边界传递的 Scheme 错误快照，不携带任何 VM 堆句柄。
#[derive(Clone, Debug)]
pub struct Failure {
    pub kind: ErrorKind,
    pub message: String,
    pub offset: Option<usize>,
    pub span: Option<SourceSpan>,
    pub incomplete: bool,
    pub raised: Option<Datum>,
    pub call_trace: CallTrace,
    pub has_host_cause: bool,
    pub suppressed: Vec<Failure>,
}

impl From<VmError> for Failure {
    fn from(error: VmError) -> Self {
        let call_trace = error.call_trace().clone();
        Self {
            kind: error.kind,
            message: error.message,
            offset: error.offset,
            span: error.span.map(|span| *span),
            incomplete: error.incomplete,
            raised: error.raised.map(|datum| *datum),
            call_trace,
            has_host_cause: error.cause.is_some(),
            suppressed: error.suppressed.into_iter().map(Self::from).collect(),
        }
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.kind, self.message)
    }
}

impl std::error::Error for Failure {}

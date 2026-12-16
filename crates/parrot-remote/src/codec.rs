//! Wire codec selection and checked readers for application payloads.
//! Registrations must provide the matching bincode or protobuf codec.

use crate::error::ErrCode;
use crate::sexpr::{self, SExpr, SExprError};

mod payload;
pub use payload::{PayloadError, PayloadReader};

/// 编码栈。type_key 前缀路由：bin: → Bin；pb: → Pb。
/// 支持 `+datum` 内容协商后缀（例如 `bin:merak.graph.Run#v1+datum`），路由至 `sexpr` L0 编解码管线。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecStack {
    /// bincode（serde 栈；Rust↔Rust 默认）
    Bin,
    /// protobuf（prost 编解码器或显式协议适配器）
    Pb,
}

impl CodecStack {
    /// type_key 前缀 → 栈。
    pub fn of_type_key(key: &str) -> Result<Self, ErrCode> {
        if key.len() > u16::MAX as usize || key.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(ErrCode::UnknownTypeKey);
        }
        if key
            .strip_prefix("bin:")
            .is_some_and(|name| !name.is_empty())
        {
            Ok(Self::Bin)
        } else if key.strip_prefix("pb:").is_some_and(|name| !name.is_empty()) {
            Ok(Self::Pb)
        } else {
            Err(ErrCode::UnknownTypeKey)
        }
    }

    /// 两种已实现的编码栈均可用；具体编解码函数由注册项提供。
    pub fn assert_available(&self) -> Result<(), ErrCode> {
        match self {
            Self::Bin | Self::Pb => Ok(()),
        }
    }

    /// 是否使用 Parrot S-Expr 1.0 (`+datum`) 内容协商编码。
    pub fn is_datum_type_key(key: &str) -> bool {
        sexpr::is_datum_type_key(key)
    }

    /// 剥离 `+datum` 后缀返回基础 TYPE_KEY。
    pub fn base_type_key(key: &str) -> &str {
        sexpr::strip_datum_suffix(key)
    }

    /// 构造带 `+datum` 内容协商后缀的 TYPE_KEY。
    pub fn with_datum_suffix(base_key: &str) -> String {
        if sexpr::is_datum_type_key(base_key) {
            base_key.to_string()
        } else {
            format!("{}{}", base_key, sexpr::DATUM_SUFFIX)
        }
    }

    /// 依据 TYPE_KEY 后缀解码 `+datum` 负载（L0 DATA_ONLY 严格模式，零 eval、限深限长）。
    pub fn decode_datum_payload(type_key: &str, payload: &[u8]) -> Result<SExpr, SExprError> {
        if !Self::is_datum_type_key(type_key) {
            return Err(SExprError(format!("type_key is not +datum: {type_key}")));
        }
        let text = std::str::from_utf8(payload)
            .map_err(|e| SExprError(format!("invalid UTF-8 datum: {e}")))?;
        sexpr::parse(text)
    }

    /// 将 SExpr 编码为 `+datum` Wire 负载字节，并强制校验 1 MiB - 28 B 预算。
    pub fn encode_datum_payload(value: &SExpr) -> Result<Vec<u8>, SExprError> {
        let rendered = sexpr::render(value);
        let bytes = rendered.into_bytes();
        if bytes.len() > sexpr::MAX_PAYLOAD_BYTES {
            return Err(SExprError(
                "datum payload exceeds Wire 1 MiB budget".to_string(),
            ));
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stack_routing() {
        for key in ["bin:", "pb:", "pb:x y", "bin:x\0y", "", "json:x"] {
            assert_eq!(CodecStack::of_type_key(key), Err(ErrCode::UnknownTypeKey));
        }
        assert_eq!(
            CodecStack::of_type_key(&format!("bin:{}", "x".repeat(65532))),
            Err(ErrCode::UnknownTypeKey)
        );
        assert_eq!(CodecStack::of_type_key("bin:x::M#v1"), Ok(CodecStack::Bin));
        assert_eq!(CodecStack::of_type_key("pb:pkg.Msg"), Ok(CodecStack::Pb));
        assert_eq!(
            CodecStack::of_type_key("json:x"),
            Err(ErrCode::UnknownTypeKey)
        );
        assert!(CodecStack::Bin.assert_available().is_ok());
        assert!(
            CodecStack::Pb.assert_available().is_ok(),
            "P2 起 pb 栈放行（K5）"
        );
        // +datum content-negotiation routing & round-trip
        let datum_key = CodecStack::with_datum_suffix("bin:merak.graph.Run#v1");
        assert_eq!(datum_key, "bin:merak.graph.Run#v1+datum");
        assert_eq!(CodecStack::of_type_key(&datum_key), Ok(CodecStack::Bin));
        assert!(CodecStack::is_datum_type_key(&datum_key));
        assert_eq!(
            CodecStack::base_type_key(&datum_key),
            "bin:merak.graph.Run#v1"
        );
        let expr = SExpr::List(vec![
            SExpr::Pair(
                Box::new(SExpr::Sym("graph".into())),
                Box::new(SExpr::Str("demo".into())),
            ),
            SExpr::Pair(
                Box::new(SExpr::Sym("ok".into())),
                Box::new(SExpr::Bool(true)),
            ),
        ]);
        let wire_bytes = CodecStack::encode_datum_payload(&expr).expect("encode datum");
        let decoded =
            CodecStack::decode_datum_payload(&datum_key, &wire_bytes).expect("decode datum");
        assert_eq!(decoded, expr);
    }
}

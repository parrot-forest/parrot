//! Business evidence for a signed external child. Never dispatches a payment.
use parrot_orchestration_core::OrchestrationValue as Value;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Pin the service, merchant account, operation and currency at registration.
/// The host chooses an allowed currency and its minor-unit convention.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaymentIntent {
    pub service: String,
    pub merchant: String,
    pub operation: String,
    pub currency: String,
    pub amount_minor: i64,
    pub action: PaymentAction,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PaymentAction {
    Capture,
    Refund { original_transaction: String },
}

fn identifier(value: &str) -> bool {
    (1..=256).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_graphic())
}

impl PaymentIntent {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !identifier(&self.service)
            || !identifier(&self.merchant)
            || !identifier(&self.operation)
            || self.currency.len() != 3
            || !self.currency.bytes().all(|b| b.is_ascii_uppercase())
            || self.amount_minor <= 0
            || matches!(&self.action, PaymentAction::Refund { original_transaction } if !identifier(original_transaction))
        {
            return Err("invalid payment intent");
        }
        Ok(())
    }

    /// Ledger-side projection. Sign this as the completed child output only
    /// after obtaining a terminal capture or refund from the original ledger.
    pub fn receipt(&self, transaction: &str) -> Result<Value, &'static str> {
        self.validate()?;
        if !identifier(transaction) {
            return Err("missing ledger transaction");
        }
        let mut fields = BTreeMap::from([
            ("protocol".into(), Value::text("parrot.payment.v1")),
            ("service".into(), Value::text(&self.service)),
            ("merchant".into(), Value::text(&self.merchant)),
            ("operation".into(), Value::text(&self.operation)),
            ("currency".into(), Value::text(&self.currency)),
            ("amount_minor".into(), Value::Integer(self.amount_minor)),
            ("transaction".into(), Value::text(transaction)),
        ]);
        let status = match &self.action {
            PaymentAction::Capture => "captured",
            PaymentAction::Refund {
                original_transaction,
            } => {
                if original_transaction == transaction {
                    return Err("refund reuses capture transaction");
                }
                fields.insert(
                    "original_transaction".into(),
                    Value::text(original_transaction),
                );
                "refunded"
            }
        };
        fields.insert("status".into(), Value::text(status));
        Ok(Value::Map(fields))
    }

    /// Check business fields after verifying the transport signature and
    /// workflow identity. Pending, contradictory or extra fields are rejected.
    pub fn verify<'a>(&self, output: &'a Value) -> Result<&'a str, &'static str> {
        if let Value::Map(fields) = output {
            if let Some(Value::Text(transaction)) = fields.get("transaction") {
                if &self.receipt(transaction)? == output {
                    return Ok(transaction);
                }
            }
        }
        Err("payment receipt does not match the registered intent")
    }

    /// Derive a full refund from a previously authenticated capture.
    pub fn full_refund(&self, output: &Value, operation: String) -> Result<Self, &'static str> {
        if self.action != PaymentAction::Capture || operation == self.operation {
            return Err("refund requires a distinct operation and an original capture");
        }
        let refund = Self {
            action: PaymentAction::Refund {
                original_transaction: self.verify(output)?.into(),
            },
            operation,
            ..self.clone()
        };
        refund.validate()?;
        Ok(refund)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn intent() -> PaymentIntent {
        PaymentIntent {
            service: "payments".into(),
            merchant: "shop".into(),
            operation: "order-101".into(),
            currency: "CNY".into(),
            amount_minor: i64::MAX,
            action: PaymentAction::Capture,
        }
    }

    #[test]
    fn payment_fields_have_exact_bounds_and_types() {
        let payment = intent();
        let output = payment.receipt("charge-101").unwrap();
        assert_eq!(payment.verify(&output), Ok("charge-101"));
        for amount_minor in [0, -1, i64::MIN] {
            assert!(PaymentIntent {
                amount_minor,
                ..intent()
            }
            .validate()
            .is_err());
        }
        for currency in ["", "cny", "C1Y", "USD "] {
            assert!(PaymentIntent {
                currency: currency.into(),
                ..intent()
            }
            .validate()
            .is_err());
        }
        for transaction in ["", " ", "bad\n", &"a".repeat(257)] {
            assert!(payment.receipt(transaction).is_err());
        }
        let Value::Map(mut fields) = output else {
            panic!()
        };
        fields.insert("amount_minor".into(), Value::Number(i64::MAX as f64));
        assert!(payment.verify(&Value::Map(fields)).is_err());
    }

    #[test]
    fn full_refund_preserves_capture_and_requires_a_distinct_transaction() {
        let payment = intent();
        let output = payment.receipt("charge-101").unwrap();
        assert!(payment
            .full_refund(&output, payment.operation.clone())
            .is_err());
        let refund = payment.full_refund(&output, "refund-101".into()).unwrap();
        assert!(refund.receipt("charge-101").is_err());
        let returned = refund.receipt("return-101").unwrap();
        assert!(refund.full_refund(&returned, "refund-102".into()).is_err());
        assert!(payment.verify(&returned).is_err());
        assert_eq!(refund.verify(&returned), Ok("return-101"));
    }
}

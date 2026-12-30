//! Optional read-only resolution for Scheme nodes that call business services.
use super::*;
use parrot_orchestration_runtime::{ResolutionProof, RuntimeError};

/// Trusted application lookup. Verify the full namespace, attempt, request intent
/// and caller authority. Return the final projected node output, never just the
/// result of an intermediate host call. Missing evidence must return None.
/// Lookups must be bounded and must never submit work.
#[async_trait]
pub trait SchemeReceiptSource: Send + Sync {
    async fn lookup(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
        operation: &str,
    ) -> Result<Option<OrchestrationValue>, RuntimeError>;
}

/// A Scheme executor that requires an application receipt for interrupted work.
/// The original attempt's resource reservation stays charged on recovery.
pub struct ReceiptBoundSchemeNode {
    node: Box<dyn NodeExecutor>,
    source: Arc<dyn SchemeReceiptSource>,
}

macro_rules! receipt_binding {
    ($node:ty) => {
        impl $node {
            /// Require read-only evidence for both InFlight and Unknown recovery.
            pub fn with_receipts(
                self,
                source: Arc<dyn SchemeReceiptSource>,
            ) -> ReceiptBoundSchemeNode {
                ReceiptBoundSchemeNode {
                    node: Box::new(self),
                    source,
                }
            }
        }
    };
}

receipt_binding!(SchemeNode);
receipt_binding!(ResidentSchemeNode);
receipt_binding!(RestartableSchemeNode);

#[async_trait]
impl NodeExecutor for ReceiptBoundSchemeNode {
    fn interrupted_operation_id(&self, node: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        self.node.interrupted_operation_id(node, ctx)
    }

    async fn execute(&self, node: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.node.execute(node, ctx).await
    }

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        ctx: NodeContext,
        cancel: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        self.node.execute_with_cancel(node, ctx, cancel).await
    }

    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        if ctx.node_id != node.id || ctx.attempt == 0 || operation != scheme_operation_id(ctx) {
            return Err(RuntimeError::InvalidInput(
                "Scheme receipt identity mismatch".into(),
            ));
        }
        Ok(match self.source.lookup(node, ctx, operation).await? {
            Some(value) => ResolutionProof::Ready(value),
            None => ResolutionProof::Pending,
        })
    }

    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        match self
            .resolution_proof(node, ctx, &scheme_operation_id(ctx))
            .await?
        {
            ResolutionProof::Ready(output) => Ok(Some(NodeOutcome::Completed {
                output,
                state_patch: None,
            })),
            _ => Ok(None),
        }
    }

    async fn confirm_resolution(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
        output: &OrchestrationValue,
    ) -> Result<(), RuntimeError> {
        match self.resolution_proof(node, ctx, operation).await? {
            ResolutionProof::Ready(value) if value == *output => Ok(()),
            _ => Err(RuntimeError::Unknown {
                node: node.id.clone(),
                operation_id: operation.into(),
                reason: "Scheme receipt no longer confirms this output".into(),
            }),
        }
    }
}

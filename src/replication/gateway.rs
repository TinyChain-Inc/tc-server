use async_trait::async_trait;
use tc_error::TCResult;

/// Replication preserves the active transaction's identity and deadline.
/// The explicit token may be a peer-issued bootstrap token rather than the
/// transaction's local authorization token.
#[async_trait]
pub trait ClusterGateway: Send + Sync + 'static {
    /// Deliver an ordinary PUT with a value or a DELETE with only its key.
    async fn write(
        &self,
        peer: &str,
        token: &str,
        txn: &crate::TxnHandle,
        target: &pathlink::Link,
        key: tc_ir::Scalar,
        value: Option<crate::State>,
    ) -> TCResult<()>;

    async fn decide_resource(
        &self,
        peer: &str,
        token: &str,
        txn: &crate::TxnHandle,
        resource: &pathlink::PathBuf,
        outcome: crate::TransactionOutcome,
    ) -> TCResult<()>;
}

impl dyn ClusterGateway {
    pub(crate) async fn deliver(
        &self,
        peer: &str,
        txn: &crate::TxnHandle,
        resource: &pathlink::PathBuf,
        outcome: crate::TransactionOutcome,
    ) -> TCResult<()> {
        let _permit = txn.admit_outbound().await?;
        txn.with_bearer(async |token| {
            self.decide_resource(peer, token, txn, resource, outcome)
                .await
        })
        .await
    }
}

#[async_trait]
impl ClusterGateway for crate::LocalGateway {
    async fn write(
        &self,
        _peer: &str,
        _token: &str,
        _txn: &crate::TxnHandle,
        _target: &pathlink::Link,
        _key: tc_ir::Scalar,
        _value: Option<crate::State>,
    ) -> TCResult<()> {
        Err(tc_error::TCError::bad_gateway("local cluster has no peers"))
    }

    async fn decide_resource(
        &self,
        _peer: &str,
        _token: &str,
        _txn: &crate::TxnHandle,
        _resource: &pathlink::PathBuf,
        _outcome: crate::TransactionOutcome,
    ) -> TCResult<()> {
        Err(tc_error::TCError::bad_gateway("local cluster has no peers"))
    }
}

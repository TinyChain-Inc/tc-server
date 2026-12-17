use futures::future::BoxFuture;
use pathlink::Link;
use tc_error::{TCError, TCResult};
use tc_ir::{Map, Scalar};

use crate::{State, txn::TxnHandle};

/// Preparing an RPC validates its inputs and returns an unsent operation.
/// Only polling the inner future may start delivery. The kernel enrolls the
/// destination between these two steps, even for custom transports.
pub type Prepared<T> = BoxFuture<'static, TCResult<BoxFuture<'static, TCResult<T>>>>;

/// The transport which starts a remote operation must also be able to
/// deliver the transaction decision to that resource.
pub trait RpcGateway: crate::replication::ClusterGateway {
    fn get(&self, target: Link, txn: TxnHandle, key: Scalar)
    -> BoxFuture<'static, TCResult<State>>;

    fn prepare_write(
        &self,
        target: Link,
        txn: TxnHandle,
        key: Scalar,
        value: Option<State>,
    ) -> Prepared<()>;

    fn prepare_post(&self, target: Link, txn: TxnHandle, params: Map<State>) -> Prepared<State>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LocalGateway;

fn local_only<T>() -> TCResult<T> {
    Err(TCError::bad_gateway("local host has no RPC transport"))
}

impl RpcGateway for LocalGateway {
    fn get(&self, _: Link, _: TxnHandle, _: Scalar) -> BoxFuture<'static, TCResult<State>> {
        Box::pin(async { local_only() })
    }

    fn prepare_write(&self, _: Link, _: TxnHandle, _: Scalar, _: Option<State>) -> Prepared<()> {
        Box::pin(async { local_only() })
    }

    fn prepare_post(&self, _: Link, _: TxnHandle, _: Map<State>) -> Prepared<State> {
        Box::pin(async { local_only() })
    }
}

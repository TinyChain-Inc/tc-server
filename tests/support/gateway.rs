// Fault-injection gateways override replication while preserving the host's
// ordinary RPC behavior, including the boundary before a request is sent.
macro_rules! delegate_rpc {
    ($host:ident, $gateway:ty, $rpc:expr) => {
        impl $host::gateway::RpcGateway for $gateway {
            fn get(
                &self,
                target: pathlink::Link,
                txn: $host::TxnHandle,
                key: tc_ir::Scalar,
            ) -> futures::future::BoxFuture<'static, tc_error::TCResult<$host::State>> {
                $rpc.get(target, txn, key)
            }

            fn prepare_write(
                &self,
                target: pathlink::Link,
                txn: $host::TxnHandle,
                key: tc_ir::Scalar,
                value: Option<$host::State>,
            ) -> $host::gateway::Prepared<()> {
                $rpc.prepare_write(target, txn, key, value)
            }

            fn prepare_post(
                &self,
                target: pathlink::Link,
                txn: $host::TxnHandle,
                params: tc_ir::Map<$host::State>,
            ) -> $host::gateway::Prepared<$host::State> {
                $rpc.prepare_post(target, txn, params)
            }
        }
    };
}

pub(crate) use delegate_rpc;

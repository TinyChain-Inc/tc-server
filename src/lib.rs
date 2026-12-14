#![deny(unsafe_code)]
#![warn(unreachable_pub)]

#[cfg(test)]
#[path = "../tests/support/runtime.rs"]
mod test_runtime;
#[cfg(test)]
#[path = "../tests/support/subprocess.rs"]
mod test_subprocess;

pub mod auth;
mod class;
mod cluster;
pub mod gateway;
mod host;
pub mod http;
#[cfg(any(feature = "http-client", feature = "http-server"))]
mod http_body;
#[cfg(feature = "http-client")]
pub mod http_client;
mod ir;
pub mod kernel;
mod library;
mod literal;
mod op_executor;
#[cfg(feature = "http-client")]
pub(crate) mod outbound_http;
pub mod replication;
pub mod resources;
mod service;
pub mod storage;
pub mod txn;
pub mod uri;
#[cfg(feature = "wasm")]
mod wasm;
pub mod workspace;

pub use tc_ir::{Handler, Route, Transaction};
pub use tc_value::Value;

pub use self::auth::Claim;
pub use self::gateway::LocalRpcGateway;
#[cfg(feature = "http-server")]
pub use self::http::HttpServer;
#[cfg(feature = "http-client")]
pub use self::http_client::HttpGateway;
pub use self::kernel::{
    BodyContract, BoundRequest, BoundResponse, HostServices, Kernel, KernelOptions, Method,
};
pub use self::literal::Definition;
pub(crate) use self::literal::wasm_installation;
pub use self::resources::{
    Deadline, ExecutionLimits, HostLimits, HostResources, IngressLimits, StorageLimits,
};
pub use self::storage::{ApplicationRoots, HostStorage};
pub use self::txn::{ProtocolAuthority, TransactionOutcome, TxnHandle};
pub use self::workspace::Workspace;

pub type State = tc_state::State<TxnHandle>;

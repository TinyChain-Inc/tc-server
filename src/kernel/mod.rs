mod drain;
#[allow(clippy::module_inception)]
mod kernel;
mod request;
mod response;

pub use tc_ir::Method;

#[cfg(all(test, feature = "http-client"))]
pub(crate) use kernel::tests::open_at_with_gateway;
pub use kernel::{HostServices, Kernel, KernelOptions};
pub(crate) use kernel::{KernelInner, invoke_handler};
#[cfg(test)]
pub(crate) use request::BoundRequest;
pub(crate) use response::{BoundResponse, ResponsePermit};
pub use response::{NativeResponse, ResponseDeadline, ResponseNode};

mod drain;
#[allow(clippy::module_inception)]
mod kernel;
mod request;
mod response;

pub use tc_ir::Method;

pub use kernel::{HostServices, Kernel, KernelOptions};
pub(crate) use kernel::{KernelInner, invoke_handler};
pub(crate) use request::ResponsePermit;
pub use request::{BodyContract, BoundRequest};
#[cfg(feature = "http-server")]
pub(crate) use response::guarded_stream;
pub use response::{BoundResponse, CollectionCursor, ResponseNode};

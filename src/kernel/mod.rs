mod drain;
#[allow(clippy::module_inception)]
mod kernel;
mod response;
mod types;

pub use tc_ir::Method;

pub use kernel::{HostServices, Kernel, KernelOptions};
pub(crate) use kernel::{KernelInner, invoke_handler};
pub use response::{BoundResponse, ResponseNode, ResponseView};
pub(crate) use types::ResponsePermit;
pub use types::{BodyContract, BoundRequest};

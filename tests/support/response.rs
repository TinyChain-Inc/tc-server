use std::{borrow::Cow, time::Duration};

use futures::{StreamExt, TryStreamExt, stream};
use tc_error::{ErrorKind, TCResult};
use tc_ir::Method;

use crate::{Deadline, State};

#[tokio::test]
async fn stalled_response_stream_releases_projection_at_deadline() {
    let name = "stalled-response-stream";
    let mut limits = crate::HostLimits::default();
    limits.ingress.in_flight_requests = 1;
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let deadline = Deadline::after(Duration::from_millis(500));
    let response = kernel
        .begin_request_at(deadline, Method::Get, "/state", true, None)
        .await
        .unwrap()
        .into_response(State::default());

    let (_, guard) = response
        .scope
        .open(Cow::Owned(response.state))
        .await
        .unwrap();

    let (_, mut response_stream) = guard.stream(stream::pending::<TCResult<()>>().boxed());
    let mut next = std::pin::pin!(response_stream.try_next());
    assert!(futures::poll!(&mut next).is_pending());
    let error = tokio::time::timeout(Duration::from_secs(2), next)
        .await
        .expect("pending stream must honor the response deadline")
        .expect_err("projection deadline");

    assert_eq!(error.code(), ErrorKind::Unavailable);
    drop(kernel.admit_projection(kernel.deadline()).await.unwrap());
    kernel.shutdown().await;
}

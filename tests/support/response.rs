use std::time::Duration;

use futures::{StreamExt, TryStreamExt, stream};
use tc_error::{ErrorKind, TCResult};
use tc_ir::Method;

use super::revocable_future;
use crate::{Deadline, State};

#[tokio::test]
async fn cancelled_request_preparation_releases_admission() {
    let name = "cancelled-request-preparation";
    let mut limits = crate::HostLimits::default();
    limits.ingress.in_flight_requests = 1;
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    {
        let (started, waiting) = tokio::sync::oneshot::channel();
        let request = kernel.request(
            kernel.deadline(),
            Method::Get,
            "/state",
            None,
            async move |_| {
                started.send(()).unwrap();
                std::future::pending::<TCResult<Option<((), Option<usize>)>>>().await
            },
            async |(), _, _, _| unreachable!(),
        );

        let mut request = std::pin::pin!(request);
        tokio::select! {
            _ = &mut request => panic!("preparation unexpectedly completed"),
            result = waiting => result.unwrap(),
        }
    }

    let permit = kernel.admit_projection(kernel.deadline()).await.unwrap();
    drop(permit);
    kernel.deadline().wait(kernel.shutdown()).await.unwrap();
}

#[tokio::test]
async fn cancelled_first_projection_leaves_waiters_to_share_the_next_outcome() {
    let name = "cancelled-first-projection";
    let mut limits = crate::HostLimits::default();
    limits.ingress.in_flight_requests = 1;
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let response = kernel
        .begin_request(Method::Get, "/state", None)
        .await
        .unwrap()
        .into_response(crate::State::default())
        .into_native();

    let held = kernel.admit_projection(kernel.deadline()).await.unwrap();
    let failed = || {
        response.project::<(), _>(|_| {
            Err(Box::new((
                tc_error::TCError::bad_request("projection failed"),
                (),
            )))
        })
    };

    let mut first = Box::pin(response.project::<_, ()>(|_| Ok(())));
    assert!(futures::poll!(&mut first).is_pending());
    let mut second = std::pin::pin!(failed());
    let mut third = std::pin::pin!(response.project::<_, ()>(|_| Ok(())));
    assert!(futures::poll!(&mut second).is_pending());
    assert!(futures::poll!(&mut third).is_pending());

    drop(first);
    assert!(futures::poll!(&mut second).is_pending());
    drop(held);

    assert!(second.await.unwrap().is_err());

    assert_eq!(third.await.unwrap_err().code(), ErrorKind::BadRequest);
    kernel.deadline().wait(kernel.shutdown()).await.unwrap();
}

#[tokio::test]
async fn stalled_response_stream_releases_projection_at_deadline() {
    let name = "stalled-response-stream";
    let mut limits = crate::HostLimits::default();
    limits.ingress.in_flight_requests = 1;
    limits.transaction_ttl = Duration::from_secs(1);
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let deadline = Deadline::after(Duration::from_millis(500));
    let response = kernel
        .begin_request_at(deadline, Method::Get, "/state", None)
        .await
        .unwrap()
        .into_response(State::default());

    let mut response_stream = response.permit.stream(
        stream::pending::<TCResult<()>>().boxed(),
        std::convert::identity,
    );

    let mut next = std::pin::pin!(response_stream.try_next());
    assert!(futures::poll!(&mut next).is_pending());
    let error = tokio::time::timeout(Duration::from_secs(2), next)
        .await
        .expect("pending stream must honor the response deadline")
        .expect_err("projection deadline");

    assert_eq!(error.code(), ErrorKind::Unavailable);
    let request = kernel
        .begin_request(Method::Get, "/state", None)
        .await
        .unwrap();

    let txn = request.txn().clone();
    drop(request);
    let deadline = Deadline::after(Duration::from_millis(100));
    let permit = kernel.admit_projection(deadline).await.unwrap();
    let expiry = txn.expiry_deadline();
    let mut parked = permit.stream(
        stream::pending::<TCResult<()>>().boxed(),
        std::convert::identity,
    );

    // No poll drives this cursor. The host must release its only request slot.
    let next = kernel.admit_projection(kernel.deadline()).await.unwrap();
    txn.check_active().unwrap();
    tokio::time::sleep_until(expiry.instant()).await;
    assert_eq!(
        parked.try_next().await.unwrap_err().code(),
        ErrorKind::Unavailable
    );

    assert!(parked.next().await.is_none());
    drop(next);
    kernel.shutdown().await;
}

#[tokio::test]
async fn shutdown_rejects_a_view_acquisition_that_just_became_ready() {
    let kernel = crate::txn::test_kernel("ready-view-shutdown").await;
    let permit = kernel.admit_projection(kernel.deadline()).await.unwrap();
    let shutdown = kernel.clone();
    let result = super::revocable_future(
        permit.server.clone(),
        permit.id,
        permit.deadline.clone(),
        None,
        async move {
            shutdown.begin_shutdown();
            Ok(permit)
        },
    )
    .await;

    assert_eq!(result.err().unwrap().code(), ErrorKind::Unavailable);
    kernel.deadline().wait(kernel.shutdown()).await.unwrap();
}

#[tokio::test]
async fn shutdown_wakes_a_pending_native_reader() {
    let kernel = crate::txn::test_kernel("pending-reader").await;
    let request = kernel
        .begin_request(Method::Get, "/state", None)
        .await
        .unwrap();

    let permit = request.into_response(State::default()).permit;
    let (started, waiting) = tokio::sync::oneshot::channel();
    let pending = stream::once(async move {
        started.send(()).unwrap();
        std::future::pending::<TCResult<()>>().await
    });

    let mut cursor = permit.stream(pending.boxed(), std::convert::identity);
    let reader = tokio::spawn(async move { cursor.try_next().await });
    waiting.await.unwrap();
    kernel.deadline().wait(kernel.shutdown()).await.unwrap();
    let error = kernel
        .deadline()
        .wait(reader)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();

    assert_eq!(error.code(), ErrorKind::Unavailable);
}

#[tokio::test]
async fn shutdown_releases_host_infrastructure_behind_a_retained_response() {
    let kernel = crate::txn::test_kernel("retained-response-after-shutdown").await;
    let response = kernel
        .begin_request(Method::Get, "/state", None)
        .await
        .unwrap()
        .into_response(State::default());

    let response = response.into_native();
    let registration = response.slot.registration.get().unwrap();
    let mut pending = std::pin::pin!(revocable_future(
        registration.server().unwrap(),
        None,
        response.slot.scope.deadline().unwrap(),
        None,
        std::future::pending::<TCResult<()>>(),
    ));

    assert!(futures::poll!(&mut pending).is_pending());

    kernel.shutdown().await;
    drop(kernel);
    assert!(registration.server().is_none());

    assert_eq!(
        response.inspect(|_| Ok(())).unwrap_err().code(),
        ErrorKind::Unavailable
    );
}

use super::*;

pub(crate) fn test_replica(name: &str) -> Replica {
    let actor = crate::auth::Actor::new(name.to_string(), rjwt::AlgKind::Falcon512).unwrap();
    Replica::new(
        "http://replica.invalid".into(),
        "/replica".parse().unwrap(),
        name.to_owned(),
        actor.verifying_key(),
    )
    .unwrap()
}

#[tokio::test]
async fn replica_writes_require_the_requested_votes_and_preserve_error_precedence() {
    let peers = BTreeSet::from(["a".to_string(), "b".to_string()]);
    let result = failed_writes(&peers, peers.len(), |peer| async move {
        if peer == "a" {
            tokio::task::yield_now().await;
        }

        Ok(Err(TCError::bad_gateway(peer)))
    })
    .await;

    assert_eq!(result.unwrap_err().message(), "a");

    let failed = failed_writes(&peers, 1, |peer| async move {
        Ok(if peer == "a" {
            Ok(())
        } else {
            Err(TCError::bad_gateway(peer))
        })
    })
    .await
    .unwrap();

    assert_eq!(failed, BTreeSet::from(["b"]));

    let peers = BTreeSet::from(["a".to_string(), "b".to_string(), "c".to_string()]);
    let tie = failed_writes(&peers, 2, |peer| async move {
        Ok(if peer == "a" {
            Ok(())
        } else {
            Err(TCError::bad_gateway(peer))
        })
    })
    .await;

    assert!(tie.is_err());

    let pressure = tc_error::Pressure::new(
        "/host/resource/request",
        tc_error::PressureReason::Saturated,
    );

    let busy = TCError::resource_unavailable("peer busy", pressure.clone());
    for failure in [busy, TCError::payload_too_large("too large", pressure)] {
        let failed = failed_writes(&peers, 2, |peer| {
            let failure = &failure;
            async move {
                Ok(if peer == "b" {
                    Err(failure.clone())
                } else {
                    Ok(())
                })
            }
        })
        .await
        .unwrap_err();

        assert_eq!(failed.code(), failure.code());
        assert_eq!(failed.pressure(), failure.pressure());
    }

    let conflict = failed_writes(&peers, 2, |peer| async move {
        Ok(Err(if peer == "c" {
            TCError::conflict("write conflict")
        } else {
            TCError::new(tc_error::ErrorKind::Unavailable, "busy")
        }))
    })
    .await
    .unwrap_err();

    assert_eq!(conflict.code(), tc_error::ErrorKind::Conflict);
}

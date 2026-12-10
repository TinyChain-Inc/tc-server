use super::*;

#[tokio::test]
async fn fanout_interprets_failures_in_endpoint_order() {
    let peers = std::collections::BTreeSet::from(["a".to_string(), "b".to_string()]);
    let result = fanout_attempt(&peers, |peer| async move {
        if peer == "a" {
            tokio::task::yield_now().await;
        }

        Ok(Err(TCError::bad_gateway(peer)))
    })
    .await
    .expect("fanout");

    assert_eq!(result.complete().expect_err("failure").message(), "a");
}

#[test]
fn fanout_derives_replica_evictions_only_from_a_strict_majority() {
    let majority = Fanout {
        outcomes: std::collections::BTreeMap::from([
            ("a".to_string(), Ok(())),
            ("b".to_string(), Err(TCError::bad_gateway("b"))),
        ]),
    }
    .strict_majority()
    .expect("local host and one peer form a strict majority of three");

    assert_eq!(
        majority.delivered(),
        &std::collections::BTreeSet::from(["a".to_string()])
    );

    assert_eq!(
        majority.failed(),
        &std::collections::BTreeSet::from(["b".to_string()])
    );

    let tie = Fanout {
        outcomes: std::collections::BTreeMap::from([
            ("a".to_string(), Ok(())),
            ("b".to_string(), Err(TCError::bad_gateway("b"))),
            ("c".to_string(), Err(TCError::bad_gateway("c"))),
        ]),
    };

    assert!(tie.strict_majority().is_err());

    let pressure = tc_error::Pressure::new(
        pathlink::path_label(&["host", "resource", "request"]).to_string(),
        tc_error::PressureReason::Saturated,
    );

    let busy = TCError::resource_unavailable("peer busy", pressure);
    for conflict in [false, true] {
        let mut outcomes = std::collections::BTreeMap::from([
            ("a".into(), Ok(())),
            ("b".into(), Err(busy.clone())),
        ]);

        if conflict {
            outcomes.insert("c".into(), Err(TCError::conflict("write conflict")));
        }

        let error = Fanout { outcomes }
            .strict_majority()
            .err()
            .expect("stop the write");

        if conflict {
            assert_eq!(error.code(), tc_error::ErrorKind::Conflict);
        } else {
            assert_eq!(error.code(), busy.code());
            assert_eq!(error.pressure(), busy.pressure());
        }
    }
}

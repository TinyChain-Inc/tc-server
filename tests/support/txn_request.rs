use tc_ir::{NetworkTime, TxnId};

use super::*;

const LIBRARY: pathlink::PathLabel = pathlink::path_label(&["lib", "demo"]);

#[test]
fn parses_full_transaction_id_with_trace() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;

    let txn_id = TxnId::from_parts(NetworkTime::from_nanos(now), 3).with_trace([4; 32]);
    assert_eq!(
        split_path_and_txn_id(&format!("{LIBRARY}?txn_id={txn_id}")).unwrap(),
        (LIBRARY.to_string().as_str(), Some(txn_id))
    );

    assert_eq!(
        split_path_and_txn_id(&LIBRARY.to_string()).unwrap(),
        (LIBRARY.to_string().as_str(), None)
    );
}

#[test]
fn rejects_invalid_transaction_ids() {
    let id = TxnId::from_parts(NetworkTime::from_nanos(1), 0).with_trace([1; 32]);
    assert_eq!(
        split_path_and_txn_id(&format!("{LIBRARY}?txn_id={id}"))
            .unwrap()
            .1,
        Some(id)
    );

    for query in ["txn_id=7-3".to_owned(), format!("txn_id={id}&TXN_ID={id}")] {
        let error = split_path_and_txn_id(&format!("{LIBRARY}?{query}")).unwrap_err();
        assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);
    }
}

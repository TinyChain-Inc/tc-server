use tc_error::{TCError, TCResult};
use tc_ir::TxnId;
use url::form_urlencoded;

fn parse_txn_id_query(query: &str) -> TCResult<Option<TxnId>> {
    let mut params = form_urlencoded::parse(query.as_bytes())
        .filter(|(key, _)| key.eq_ignore_ascii_case("txn_id"));

    let Some((_, value)) = params.next() else {
        return Ok(None);
    };

    if params.next().is_some() {
        return Err(TCError::bad_request("multiple transaction IDs"));
    }

    value
        .parse()
        .map(Some)
        .map_err(|_| TCError::bad_request("invalid transaction id"))
}

pub(crate) fn split_path_and_txn_id(raw: &str) -> TCResult<(String, Option<TxnId>)> {
    if let Some((path, query)) = raw.split_once('?') {
        Ok((path.to_string(), parse_txn_id_query(query)?))
    } else {
        Ok((raw.to_string(), None))
    }
}

#[cfg(test)]
#[path = "../../tests/support/txn_request.rs"]
mod tests;

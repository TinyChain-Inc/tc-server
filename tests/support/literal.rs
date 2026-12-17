use std::io;

use bytes::Bytes;
use futures::TryStreamExt;
use tc_value::Value;

use super::*;

#[tokio::test]
async fn definition_is_exactly_one_entry() {
    async fn encode<'en>(definition: impl en::IntoStream<'en> + 'en) -> Vec<u8> {
        destream_json::encode(definition)
            .unwrap()
            .try_fold(Vec::new(), |mut bytes, chunk| async move {
                bytes.extend_from_slice(&chunk);
                Ok(bytes)
            })
            .await
            .unwrap()
    }

    let identity: Link = "/service/example/catalog/1.0.0".parse().unwrap();
    let definition = Scalar::from(Value::String("catalog".into()));
    let original = Definition(identity.clone(), definition.clone());
    let size = original.0.get_size() + original.1.get_size();
    original.clone().into_state(size).unwrap();
    let error = original.clone().into_state(size - 1).unwrap_err();
    assert_eq!(error.code(), tc_error::ErrorKind::PayloadTooLarge);
    assert_eq!(
        error.pressure().unwrap().resource(),
        "/host/resource/request/body"
    );

    let borrowed = encode(&original).await;
    let owned = encode(original).await;

    assert_eq!(borrowed, owned);
    assert_eq!(owned, br#"{"/service/example/catalog/1.0.0":"catalog"}"#);

    let Definition(decoded_identity, decoded_definition) = destream_json::try_decode(
        (),
        futures::stream::iter([Ok::<_, io::Error>(owned.into())]),
    )
    .await
    .unwrap();

    assert_eq!(
        (decoded_identity, decoded_definition),
        (identity, definition)
    );
}

#[tokio::test]
async fn definition_rejects_empty_and_multiple_entries() {
    for invalid in [
        br#"{}"#.as_slice(),
        br#"{"/lib/example/a/1.0.0":{},"/lib/example/b/1.0.0":{}}"#.as_slice(),
    ] {
        let error = destream_json::try_decode::<_, _, Definition>(
            (),
            futures::stream::iter([Ok::<_, io::Error>(Bytes::copy_from_slice(invalid))]),
        )
        .await
        .unwrap_err();
        assert!(!error.to_string().is_empty());
    }
}

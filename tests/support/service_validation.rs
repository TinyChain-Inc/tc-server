use pathlink::{PathLabel, label, path_label};
use safecast::CastFrom;
use tc_collection::{BTreeType, TableType, TensorType};
use tc_ir::{Scalar, TCRef};
use tc_value::class::NativeClass;

use super::*;

#[test]
fn invalid_declarations_and_external_writes_fail_before_storage_allocation() {
    const IDENTITY: PathLabel = path_label(&["service", "test", "native", "1.0.0"]);

    const OTHER: PathLabel = path_label(&["service", "test", "other", "1.0.0"]);

    const UNSUPPORTED_CHAIN: PathLabel = path_label(&["state", "chain", "block"]);

    let identity = IDENTITY.into();
    let definition = |value| Scalar::Map([("data".parse().unwrap(), value)].into_iter().collect());
    let get = |link, key| Scalar::from(TCRef::Op(OpRef::Get((Subject::Link(link), key))));

    let column = || {
        Value::Tuple(vec![
            "id".into(),
            Value::cast_from(tc_value::ValueType::String),
        ])
    };

    let schema = Value::Tuple(vec![
        Value::Tuple(vec![
            Value::Tuple(vec![column()]),
            Value::Tuple(vec![column()]),
        ]),
        Value::None,
    ]);

    let table = get(
        tc_chain::SYNC_CHAIN.into(),
        get(TableType.path().into(), schema.into()),
    );

    let error = validate(&identity, &definition(table))
        .err()
        .expect("duplicate Table columns must reject during preparation");

    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);

    for value in [
        get(UNSUPPORTED_CHAIN.into(), Scalar::default()),
        get(
            tc_chain::SYNC_CHAIN.into(),
            get(TensorType.path().into(), Scalar::default()),
        ),
        get(
            tc_chain::SYNC_CHAIN.into(),
            get(
                BTreeType.path().into(),
                Value::from("invalid schema").into(),
            ),
        ),
        Scalar::Tuple(vec![get(OTHER.into(), Scalar::default())]),
    ] {
        assert!(validate(&identity, &definition(value)).is_err());
    }

    let target = Subject::Link(Link::from(OTHER).append(label("data")));
    for call in [
        OpRef::Put((target.clone(), Scalar::default(), Scalar::default())),
        OpRef::Post((target.clone(), Map::new())),
        OpRef::Delete((target, Scalar::default())),
    ] {
        let external = Scalar::from(OpDef::Put((
            "key".parse().unwrap(),
            "value".parse().unwrap(),
            vec![("write".parse().unwrap(), Scalar::from(TCRef::Op(call)))],
        )));

        assert!(validate(&identity, &definition(external)).is_err());
    }

    assert!(validate(&identity, &definition(Value::from("literal").into())).is_ok());
}

use super::*;

#[test]
fn resolves_nested_literal_members_without_a_second_directory_type() {
    let mut nested = Map::new();
    nested.insert(
        "answer".parse().unwrap(),
        Scalar::from(tc_value::Value::from(42_u64)),
    );
    let mut members = Map::new();
    members.insert("nested".parse().unwrap(), Scalar::Map(nested));
    let path = ["nested".parse().unwrap(), "answer".parse().unwrap()];
    assert!(member(&members, &path).is_some());
}

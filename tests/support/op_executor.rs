use futures::TryStreamExt;
use number_general::Number;
use safecast::{CastInto, TryCastFrom};
use tc_ir::{Cond, Map, OpDef, OpRef, Scalar, Subject, TCRef};
use tc_state::{Collection, OpExecutor, State, Tensor};
use tc_value::Value;

use super::*;

fn reference(name: &str) -> Scalar {
    Scalar::from(TCRef::Id(name.parse().unwrap()))
}

async fn dense_tensor(
    txn: &crate::TxnHandle,
    shape: &[u64],
    values: &[f64],
) -> Tensor<crate::TxnHandle> {
    let dtype = tc_value::number_type_path(&number_general::FloatType::F64.into());
    let encoded = destream_json::encode(((dtype, shape), values)).unwrap();
    destream_json::try_decode(txn.clone(), encoded)
        .await
        .unwrap()
}

async fn test_kernel(name: &str, limits: crate::HostLimits) -> crate::Kernel {
    crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await
}

#[tokio::test]
async fn nested_graph_resolution_inherits_admission() {
    let mut limits = crate::HostLimits::default();
    limits.execution.parallel_graph_ops = 1;
    limits.execution.request_deadline = std::time::Duration::from_millis(50);
    let kernel = test_kernel("nested-graph-admission", limits).await;
    let txn = kernel.test_txn().await;
    let _permit = txn.admit_graph_op().await.expect("outer graph admission");
    let txn = txn.with_graph_admission();
    let state = resolve_with_admission(
        Scalar::from(1_u64),
        &std::collections::HashMap::new(),
        &txn,
        None,
    )
    .await
    .expect("nested resolution must not reacquire the only permit");

    assert!(matches!(
        &state,
        State::Scalar(Scalar::Value(Value::Number(number))) if *number == Number::from(1_u64)
    ));
}

#[tokio::test]
async fn request_budget_is_shared_by_nested_handle_clones() {
    let mut limits = crate::HostLimits::default();
    limits.execution.max_op_invocations = 1;
    let kernel = test_kernel("operation-budget", limits).await;
    let txn = kernel.test_txn().await;
    let op = || OpDef::Post(vec![("result".parse().unwrap(), Scalar::from(1_u64))]);
    txn.execute_op(op(), State::Map(Map::new()), None)
        .await
        .expect("first invocation");

    let error = txn
        .clone()
        .execute_op(op(), State::Map(Map::new()), None)
        .await
        .expect_err("shared budget exhausted");

    assert_eq!(error.code(), tc_error::ErrorKind::Unavailable);
}

#[test]
fn schedule_orders_providers_and_releases_values_after_their_last_consumer() {
    let input: Id = "input".parse().unwrap();
    let left: Id = "left".parse().unwrap();
    let right: Id = "right".parse().unwrap();
    let capture: Id = "result".parse().unwrap();
    let mut resolved = HashMap::from([
        (input.clone(), State::default()),
        ("unused".parse().unwrap(), State::default()),
    ]);

    let next: Id = "next".parse().unwrap();
    let mut bindings = HashMap::from([
        ("unreachable".parse().unwrap(), Scalar::from(0_u64)),
        (left.clone(), reference("$input")),
        (right.clone(), reference("$input")),
        (
            next.clone(),
            Scalar::Tuple(vec![reference("$input"), reference("$left")]),
        ),
        (
            capture.clone(),
            Scalar::Tuple(vec![reference("$next"), reference("$right")]),
        ),
    ]);

    let (providers, release) = schedule(&capture, &mut bindings, &mut resolved, 10, 10).unwrap();
    assert_eq!(bindings.len(), 4);
    assert_eq!(resolved.len(), 1);

    assert!(resolved.contains_key(&input));

    assert_eq!(
        providers,
        [
            (0, left.clone()),
            (0, right.clone()),
            (1, next.clone()),
            (2, capture)
        ]
    );

    assert_eq!(release.len(), 4);

    assert!(release[..2].contains(&(1, input)));
    assert!(release[..2].contains(&(1, left)));
    assert!(release[2..].contains(&(2, right)));
    assert!(release[2..].contains(&(2, next)));
}

#[test]
fn scheduler_bounds_edges_and_handles_a_deep_chain_iteratively() {
    let mut fan_in = HashMap::from([
        (
            "result".parse().unwrap(),
            Scalar::Tuple(vec![reference("$left"), reference("$right")]),
        ),
        ("left".parse().unwrap(), Scalar::from(1_u64)),
        ("right".parse().unwrap(), Scalar::from(2_u64)),
    ]);

    let error = schedule(
        &"result".parse().unwrap(),
        &mut fan_in,
        &mut HashMap::new(),
        10,
        1,
    )
    .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);

    let mut chain = HashMap::new();
    chain.insert("n0000".parse().unwrap(), Scalar::from(0_u64));
    for index in 1..4_096 {
        let id: Id = format!("n{index:04}").parse().unwrap();
        chain.insert(id, reference(&format!("$n{:04}", index - 1)));
    }

    let (providers, _) = schedule(
        &"n4095".parse().unwrap(),
        &mut chain,
        &mut HashMap::new(),
        4_096,
        4_095,
    )
    .expect("iterative chain planning");

    assert!(providers.iter().map(|(level, _)| *level).eq(0..4_096));
}

#[tokio::test]
async fn graph_shape_limits_are_checked_before_provider_execution() {
    let mut limits = crate::HostLimits::default();
    limits.execution.max_graph_nodes = 1;
    let kernel = test_kernel("graph-shape-limit", limits).await;
    let txn = kernel.test_txn().await;
    let op = OpDef::Post(vec![
        ("first".parse().unwrap(), Scalar::from(1_u64)),
        (
            "result".parse().unwrap(),
            Scalar::from(TCRef::Id("$first".parse().unwrap())),
        ),
    ]);

    let error = txn
        .execute_op(op, State::Map(Map::new()), None)
        .await
        .expect_err("node limit");

    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);
    assert!(error.to_string().contains("provider limit"));
}

#[tokio::test]
async fn a_reachable_cycle_rejects_the_graph_before_ready_calls_run() {
    let txn = crate::txn::test_txn("cycle").await;
    let op = OpDef::Post(vec![
        ("a".parse().unwrap(), reference("$b")),
        ("b".parse().unwrap(), reference("$a")),
        (
            "ready".parse().unwrap(),
            TCRef::Op(OpRef::Get((
                Subject::Link("/state/missing".parse().unwrap()),
                Scalar::default(),
            )))
            .into(),
        ),
        (
            "result".parse().unwrap(),
            Scalar::Tuple(vec![reference("$ready"), reference("$a")]),
        ),
    ]);

    // Executing the ready provider first would return NotFound.
    let error = execute(&txn, op, State::Map(Map::new()), None)
        .await
        .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);
}

#[tokio::test]
async fn nested_depth_and_control_flow_share_the_request_budget() {
    let mut limits = crate::HostLimits::default();
    limits.execution.max_execution_depth = 1;
    let kernel = test_kernel("operation-depth", limits).await;
    let txn = kernel.test_txn().await;
    let nested = OpDef::Post(vec![(
        "nested_result".parse().unwrap(),
        Scalar::from(1_u64),
    )]);

    let outer = OpDef::Post(vec![(
        "result".parse().unwrap(),
        Scalar::from(TCRef::Cond(Box::new(Cond::new(
            TCRef::Id("$condition".parse().unwrap()),
            Scalar::from(nested),
            Scalar::from(0_u64),
        )))),
    )]);

    let mut args = Map::new();
    args.insert("condition".parse().unwrap(), State::from(Value::from(true)));
    let error = txn
        .execute_op(outer, State::from(args), None)
        .await
        .expect_err("nested depth limit");

    assert_eq!(error.code(), tc_error::ErrorKind::Unavailable);
    assert!(error.to_string().contains("nesting"));

    let mut limits = crate::HostLimits::default();
    limits.execution.max_op_invocations = 4;
    let kernel = test_kernel("while-budget", limits).await;
    let txn = kernel.test_txn().await;
    let cond = OpDef::Post(vec![(
        "continue".parse().unwrap(),
        Scalar::from(Value::from(true)),
    )]);

    let closure = OpDef::Post(vec![(
        "next".parse().unwrap(),
        Scalar::from(TCRef::Id("$state".parse().unwrap())),
    )]);

    let looping = OpDef::Post(vec![(
        "result".parse().unwrap(),
        Scalar::from(TCRef::While(Box::new(tc_ir::While::new(
            Scalar::from(cond),
            Scalar::from(closure),
            Scalar::from(0_u64),
        )))),
    )]);

    let error = txn
        .execute_op(looping, State::Map(Map::new()), None)
        .await
        .expect_err("While consumes the shared operation budget");

    assert_eq!(error.code(), tc_error::ErrorKind::Unavailable);
}

#[tokio::test]
async fn one_executor_accepts_each_opdef_argument_shape() {
    let txn = crate::txn::test_txn("opdef-argument-shapes").await;
    let key = Scalar::from(7_u64);
    let form = |reference: &str| {
        vec![(
            "result".parse().unwrap(),
            Scalar::from(TCRef::Id(reference.parse().unwrap())),
        )]
    };

    let get = OpDef::Get(("key".parse().unwrap(), form("$key")));
    execute(&txn, get, State::from(key.clone()), None)
        .await
        .expect("GET execution");

    let put = OpDef::Put((
        "key".parse().unwrap(),
        "value".parse().unwrap(),
        form("$value"),
    ));

    execute(
        &txn,
        put,
        State::from(vec![State::from(key.clone()), State::from(8_u64)]),
        None,
    )
    .await
    .expect("PUT execution");

    let post = OpDef::Post(form("$input"));
    execute(
        &txn,
        post,
        State::from(Map::from_iter([(
            "input".parse().unwrap(),
            State::from(9_u64),
        )])),
        None,
    )
    .await
    .expect("POST execution");

    let delete = OpDef::Delete(("key".parse().unwrap(), form("$key")));
    execute(&txn, delete, State::from(key), None)
        .await
        .expect("DELETE execution");
}

#[tokio::test]
async fn one_executor_rejects_malformed_opdef_arguments() {
    let txn = crate::txn::test_txn("malformed-opdef-arguments").await;
    let form = || vec![("result".parse().unwrap(), Scalar::from(1_u64))];
    let tensor = dense_tensor(&txn, &[1], &[1.0]).await;
    let nonscalar = || State::from(Collection::Tensor(tensor.clone()));

    let cases = [
        (
            OpDef::Get(("key".parse().unwrap(), form())),
            nonscalar(),
            "GET and DELETE OpDefs expect a scalar key",
        ),
        (
            OpDef::Put(("key".parse().unwrap(), "value".parse().unwrap(), form())),
            State::from(vec![State::from(1_u64)]),
            "PUT OpDef expects [key, value]",
        ),
        (
            OpDef::Post(form()),
            State::from(1_u64),
            "POST OpDef expects a parameter map",
        ),
        (
            OpDef::Delete(("key".parse().unwrap(), form())),
            nonscalar(),
            "GET and DELETE OpDefs expect a scalar key",
        ),
    ];

    for (definition, args, expected) in cases {
        let error = execute(&txn, definition, args, None)
            .await
            .expect_err("malformed arguments");

        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[tokio::test]
async fn post_resolution_ignores_extra_inputs_and_has_no_namespace_fallback() {
    let op = OpDef::Post(vec![(
        "result".parse().expect("Id"),
        Scalar::from(TCRef::Id("$input".parse().expect("IdRef"))),
    )]);

    let txn = crate::txn::test_txn("lexical-post-inputs").await;
    let mut params = Map::new();
    params.insert("input".parse().expect("Id"), State::from(1_u64));
    params.insert("extra".parse().expect("Id"), State::from(2_u64));
    let result = execute(&txn, op, State::from(params), None)
        .await
        .expect("resolve input");

    assert!(matches!(
        &result,
        State::Scalar(Scalar::Value(Value::Number(number))) if *number == Number::from(1_u64)
    ));

    let missing = OpDef::Post(vec![(
        "result".parse().expect("Id"),
        Scalar::from(TCRef::Id("$not_in_frame".parse().expect("IdRef"))),
    )]);

    let error = execute(&txn, missing, State::Map(Map::new()), None)
        .await
        .expect_err("missing lexical input");

    assert!(error.to_string().contains("missing input value"));
}

#[tokio::test]
async fn nested_opdef_cannot_shadow_parent_bindings() {
    let branch = OpDef::Post(vec![
        (
            "_tmp1".parse().expect("Id"),
            Scalar::Tuple(vec![Scalar::from(10_u64), Scalar::from(20_u64)]),
        ),
        (
            "result".parse().expect("Id"),
            Scalar::from(TCRef::Op(OpRef::Get((
                "$_tmp1".parse().expect("Subject"),
                Scalar::from(1_u64),
            )))),
        ),
    ]);

    let form = vec![
        ("cond".parse().expect("Id"), Scalar::from(Value::from(true))),
        ("_tmp1".parse().expect("Id"), Scalar::from(1_u64)),
        (
            "result".parse().expect("Id"),
            Scalar::from(TCRef::Cond(Box::new(Cond::new(
                TCRef::Id("$cond".parse().expect("IdRef")),
                Scalar::from(branch),
                Scalar::from(0_u64),
            )))),
        ),
    ];

    let op = OpDef::Post(form);
    let txn = crate::txn::test_txn("test-host").await;
    let error = execute(&txn, op, State::Map(Map::new()), None)
        .await
        .expect_err("reject nested shadowing");

    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);

    let op = OpDef::Post(vec![(
        "result".parse().unwrap(),
        TCRef::ForEach(Box::new(tc_ir::ForEach::new(
            Scalar::Tuple(Vec::new()),
            Scalar::Op(OpDef::Post(vec![(
                "each".parse().unwrap(),
                reference("$item"),
            )])),
            "item".parse().unwrap(),
        )))
        .into(),
    )]);

    for name in ["self", "item", "result"] {
        let params = Map::from_iter([(name.parse().unwrap(), State::default())]);
        let error = execute(&txn, op.clone(), State::Map(params), None)
            .await
            .unwrap_err();

        assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);
    }
}

#[tokio::test]
async fn executes_tensor_metadata_and_matmul_refs() {
    let form = vec![
        (
            "shape".parse().expect("Id"),
            Scalar::from(TCRef::Op(OpRef::Get((
                Subject::Ref("$x".parse().expect("IdRef"), "shape".parse().expect("Path")),
                Scalar::default(),
            )))),
        ),
        (
            "product".parse().expect("Id"),
            Scalar::from(TCRef::Op(OpRef::Post((
                Subject::Ref(
                    "$x".parse().expect("IdRef"),
                    "matmul".parse().expect("Path"),
                ),
                Map::from_iter([(
                    "r".parse().expect("Id"),
                    Scalar::from(TCRef::Id("$y".parse().expect("IdRef"))),
                )]),
            )))),
        ),
        (
            "result".parse().expect("Id"),
            Scalar::Tuple(
                ["$shape", "$product"]
                    .map(|id| Scalar::from(TCRef::Id(id.parse().expect("IdRef"))))
                    .into(),
            ),
        ),
    ];

    let txn = crate::txn::test_txn("test-host").await;
    let op = OpDef::Post(form);
    let mut params = Map::new();
    params.insert(
        "x".parse().expect("Id"),
        State::from(Collection::Tensor(
            dense_tensor(&txn, &[2, 2], &[1.0, 2.0, 3.0, 4.0]).await,
        )),
    );

    params.insert(
        "y".parse().expect("Id"),
        State::from(Collection::Tensor(
            dense_tensor(&txn, &[2, 2], &[5.0, 6.0, 7.0, 8.0]).await,
        )),
    );

    let result = execute(&txn, op, State::from(params), None)
        .await
        .expect("exec");

    let State::Tuple(result) = result else {
        panic!("expected shape and product")
    };

    let [shape, product]: [_; 2] = result.try_into().expect("shape and product");
    assert_eq!(
        Value::opt_cast_from(shape),
        Some(Value::Tuple(vec![2_u64.into(), 2_u64.into()]))
    );

    match product {
        State::Collection(Collection::Tensor(tensor)) => {
            assert_eq!(tensor.shape(), &[2, 2]);
            assert_eq!(
                tensor
                    .elements(txn.id())
                    .await
                    .unwrap()
                    .map_ok(|n| -> f64 { n.cast_into() })
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
                vec![19.0, 22.0, 43.0, 50.0]
            );
        }
        other => panic!("unexpected result {:?}", other),
    }
}

#[tokio::test]
async fn captured_operation_must_fit_before_a_dependent_can_read_it() {
    const REFLECT_CLASS: pathlink::PathLabel =
        pathlink::path_label(&["state", "scalar", "reflect", "class"]);

    let kernel = test_kernel("captured-operation-depth", crate::HostLimits::default()).await;
    let txn = kernel.test_txn().await;
    let op = OpDef::Post(vec![
        (
            "callback".parse().unwrap(),
            OpDef::Post(vec![("captured".parse().unwrap(), reference("$input"))]).into(),
        ),
        (
            "result".parse().unwrap(),
            TCRef::Op(OpRef::Post((
                Subject::Link(REFLECT_CLASS.into()),
                Map::from_iter([("scalar".parse().unwrap(), reference("$callback"))]),
            )))
            .into(),
        ),
    ]);

    let mut input = State::default();
    for _ in 0..tc_ir::MAX_SCALAR_DEPTH - 1 {
        input = State::Tuple(vec![input]);
    }

    let args = |input| State::Map(Map::from_iter([("input".parse().unwrap(), input)]));
    let error = execute(&txn, op.clone(), args(input.clone()), None)
        .await
        .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);

    let State::Tuple(mut tuple) = input else {
        unreachable!("nested input")
    };

    let result = execute(&txn, op, args(tuple.pop().unwrap()), None)
        .await
        .unwrap();

    assert!(matches!(
        result,
        State::Scalar(Scalar::Value(Value::Link(_)))
    ));

    drop(txn);
    kernel.shutdown().await;
}

#[tokio::test]
async fn graph_retains_repeated_inputs_and_moves_provider_results() {
    let kernel = test_kernel("borrowed-graph-inputs", crate::HostLimits::default()).await;
    let txn = kernel.test_txn().await;
    let op = OpDef::Post(vec![
        ("left".parse().unwrap(), reference("$input")),
        ("right".parse().unwrap(), reference("$input")),
        (
            "result".parse().unwrap(),
            Scalar::Tuple(vec![
                reference("$left"),
                reference("$right"),
                reference("$self"),
            ]),
        ),
    ]);

    let input = State::from(Value::from("retained input"));
    let args = State::Map(Map::from_iter([("input".parse().unwrap(), input.clone())]));
    let result = execute(&txn, op, args, Some(State::from(9_u64).into()))
        .await
        .unwrap();

    let State::Tuple(values) = result else {
        panic!("expected resolved tuple")
    };

    assert_eq!(values.len(), 3);
    for value in &values[..2] {
        assert_eq!(
            Value::opt_cast_from(value.clone()),
            Value::opt_cast_from(input.clone())
        );
    }

    assert_eq!(
        Value::opt_cast_from(values[2].clone()),
        Some(Value::from(9_u64))
    );

    drop(txn);
    kernel.shutdown().await;
}

#[tokio::test]
async fn ordinary_map_operations_are_data_and_fold_callbacks_bind_self() {
    use tc_ir::Public;

    let kernel = test_kernel("map-callback", Default::default()).await;
    let txn = kernel.test_txn().await.read_only();
    let callback = OpDef::Post(vec![(
        "result".parse().unwrap(),
        Scalar::from(TCRef::Op(tc_ir::OpRef::Post((
            tc_ir::Subject::Ref("$self".parse().unwrap(), "len".parse().unwrap()),
            Map::new(),
        )))),
    )]);

    let callback_path = ["callback".parse().unwrap()];
    let data = State::Map(
        [(
            "callback".parse().unwrap(),
            State::Scalar(Scalar::Op(callback.clone())),
        )]
        .into_iter()
        .collect(),
    );

    assert!(
        matches!(data.get(&txn, &callback_path, Scalar::default()).await.unwrap(), State::Scalar(Scalar::Op(op)) if op == callback)
    );

    let error = data
        .post(&txn, &callback_path, Map::new())
        .await
        .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::MethodNotAllowed);

    let items = State::Tuple(vec![State::from(4_u64), State::from(8_u64)]);
    let params = [
        (
            "item_name".parse().unwrap(),
            State::from(Value::from("item")),
        ),
        ("op".parse().unwrap(), State::Scalar(Scalar::Op(callback))),
        ("value".parse().unwrap(), State::from(0_u64)),
    ]
    .into_iter()
    .collect();

    let result = items
        .post(&txn, &["fold".parse().unwrap()], params)
        .await
        .unwrap();

    assert!(
        matches!(result, State::Scalar(Scalar::Value(Value::Number(number))) if number == Number::from(2_u64))
    );

    let write = OpDef::Post(vec![(
        "result".parse().unwrap(),
        Scalar::from(TCRef::Op(OpRef::Put((
            Subject::Ref("$self".parse().unwrap(), "value".parse().unwrap()),
            Scalar::default(),
            Scalar::from(1_u64),
        )))),
    )]);

    let params = [
        (
            "item_name".parse().unwrap(),
            State::from(Value::from("item")),
        ),
        ("op".parse().unwrap(), State::Scalar(Scalar::Op(write))),
        ("value".parse().unwrap(), State::from(0_u64)),
    ]
    .into_iter()
    .collect();

    let error = items
        .post(&txn, &["fold".parse().unwrap()], params)
        .await
        .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::Unauthorized);
}

#[tokio::test]
async fn native_composition_enforces_the_wire_depth() {
    let kernel = test_kernel("composition-depth", Default::default()).await;
    let txn = kernel.test_txn().await;
    let mut input = State::from(1_u64);
    for _ in 0..tc_ir::MAX_SCALAR_DEPTH - 1 {
        input = State::Tuple(vec![input]);
    }

    let op = OpDef::Post(vec![(
        "result".parse().unwrap(),
        Scalar::Tuple(vec![Scalar::from(TCRef::Id("$input".parse().unwrap()))]),
    )]);

    let args = |input| State::Map([("input".parse().unwrap(), input)].into_iter().collect());
    let state = txn
        .execute_op(op.clone(), args(input.clone()), None)
        .await
        .unwrap();

    let error = txn.execute_op(op, args(state), None).await.unwrap_err();
    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);
}

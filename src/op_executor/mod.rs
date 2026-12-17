use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

use futures::stream::{self, StreamExt};
use safecast::TryCastFrom;
use tc_error::{TCError, TCResult};
use tc_ir::{Id, OpDef, Scalar};
use tc_state::resolve;

use crate::{State, TxnHandle};

pub(crate) async fn execute(
    txn: &TxnHandle,
    op: OpDef,
    args: State,
    self_state: Option<Arc<State>>,
) -> TCResult<State> {
    match (&op, &args) {
        (OpDef::Post(_), State::Map(params)) => op.validate_with_params(params.keys())?,
        _ => op.validate()?,
    }

    let returns_value = matches!(&op, OpDef::Get(_) | OpDef::Post(_));
    let (mut resolved, form) = match op {
        OpDef::Get((key_name, form)) | OpDef::Delete((key_name, form)) => {
            let key = Scalar::try_cast_from(args, |_| {
                TCError::bad_request("GET and DELETE OpDefs expect a scalar key")
            })?;

            (HashMap::from([(key_name, State::from(key))]), form)
        }
        OpDef::Put((key_name, value_name, form)) => {
            let tc_state::State::Tuple(mut args) = args else {
                return Err(TCError::bad_request("PUT OpDef expects [key, value]"));
            };

            if args.len() != 2 {
                return Err(TCError::bad_request("PUT OpDef expects [key, value]"));
            }

            let value = args.pop().expect("PUT argument length checked");
            let key =
                Scalar::try_cast_from(args.pop().expect("PUT argument length checked"), |_| {
                    TCError::bad_request("PUT OpDef expects a scalar key")
                })?;

            (
                HashMap::from([(key_name, State::from(key)), (value_name, value)]),
                form,
            )
        }
        OpDef::Post(form) => {
            let tc_state::State::Map(params) = args else {
                return Err(TCError::bad_request("POST OpDef expects a parameter map"));
            };

            (params.into_iter().collect(), form)
        }
    };

    let capture = form.last().expect("validated nonempty OpDef").0.clone();
    let mut bindings = form.into_iter().collect::<HashMap<_, _>>();
    let limits = txn.execution_limits();
    let (providers, release) = schedule(
        &capture,
        &mut bindings,
        &mut resolved,
        limits.max_graph_nodes,
        limits.max_graph_edges,
    )?;

    let limit = if txn.graph_admitted() {
        1
    } else {
        limits.parallel_graph_ops
    };

    let mut providers = providers.into_iter();
    let mut release = release.into_iter().peekable();
    let mut results = Vec::new();
    while let Some(&(level, _)) = providers.as_slice().first() {
        let ready = providers
            .as_slice()
            .iter()
            .take_while(|(at, _)| *at == level)
            .count();

        let values = &resolved;
        let subject = self_state.as_ref();
        let tasks = providers.by_ref().take(ready).map(|(_, id)| {
            let provider = bindings.remove(&id).expect("scheduled provider exists");
            async move {
                let state = resolve_with_admission(provider, values, txn, subject).await?;
                state.check_depth()?;
                Ok::<_, TCError>((id, state))
            }
        });

        results.reserve(ready);
        if ready == 1 || limit == 1 {
            for task in tasks {
                results.push(task.await?);
            }
        } else {
            let mut tasks = stream::iter(tasks).buffered(limit);
            while let Some(result) = tasks.next().await {
                results.push(result?);
            }
        }

        // All consumers at this level have finished borrowing the same scope.
        while let Some((_, id)) = release.next_if(|(at, _)| *at == level) {
            resolved.remove(&id);
        }

        resolved.extend(results.drain(..));
    }

    Ok(if returns_value {
        resolved.remove(&capture).expect("scheduled capture")
    } else {
        State::default()
    })
}

async fn resolve_with_admission(
    provider: Scalar,
    values: &HashMap<Id, State>,
    txn: &TxnHandle,
    self_state: Option<&Arc<State>>,
) -> TCResult<State> {
    if txn.graph_admitted() {
        return resolve(provider, values, txn, self_state).await;
    }

    let _permit = txn.admit_graph_op().await?;
    let txn = txn.with_graph_admission();
    resolve(provider, values, &txn, self_state).await
}

type ByLevel = Vec<(usize, Id)>;

// Plan only the capture's dependency graph. Finish the entire walk before
// executing any provider, including independent calls with side effects.
fn schedule(
    capture: &Id,
    bindings: &mut HashMap<Id, Scalar>,
    inputs: &mut HashMap<Id, State>,
    max_nodes: usize,
    max_edges: usize,
) -> TCResult<(ByLevel, ByLevel)> {
    let mut pending = vec![(capture.clone(), None::<BTreeSet<Id>>)];
    let mut levels = HashMap::<Id, Option<usize>>::new();
    let mut last_use = HashMap::<Id, usize>::new();
    let mut edges = 0;

    while let Some((id, dependencies)) = pending.pop() {
        if let Some(dependencies) = dependencies {
            // Inputs are already available. Only providers add a dependency level.
            let level = dependencies
                .iter()
                .filter_map(|dep| levels.get(dep).copied().flatten())
                .max()
                .map_or(0, |level| level + 1);

            for dep in dependencies {
                let last = last_use.entry(dep).or_default();
                *last = (*last).max(level);
            }

            levels.insert(id, Some(level));
            continue;
        }

        match levels.get(&id) {
            Some(Some(_)) => continue,
            Some(None) => {
                return Err(TCError::bad_request(format!(
                    "cannot resolve cyclic dependencies of {capture}"
                )));
            }
            None => {}
        }

        if levels.len() >= max_nodes {
            return Err(TCError::bad_request(format!(
                "operation graph exceeds the {max_nodes}-provider limit"
            )));
        }

        let provider = bindings
            .get(&id)
            .ok_or_else(|| TCError::bad_request(format!("missing input value for id {id}")))?;

        let mut dependencies = BTreeSet::new();
        provider.requires(&mut dependencies);
        if dependencies.len() > max_edges - edges {
            return Err(TCError::bad_request(format!(
                "operation graph exceeds the {max_edges}-edge limit"
            )));
        }

        edges += dependencies.len();
        // A provider with no level is on the current DFS path. Encountering it
        // again before its exit frame is a cycle, even if other work is ready.
        levels.insert(id.clone(), None);
        let exit = pending.len();
        pending.push((id, None));
        pending.extend(
            dependencies
                .iter()
                .rev()
                .filter(|dep| !inputs.contains_key(*dep))
                .map(|dep| (dep.clone(), None)),
        );

        pending[exit].1 = Some(dependencies);
    }

    if levels.len() != bindings.len() {
        bindings.retain(|id, _| levels.contains_key(id));
    }

    inputs.retain(|id, _| last_use.contains_key(id));
    let mut providers: ByLevel = levels
        .into_iter()
        .map(|(id, level)| (level.expect("completed provider"), id))
        .collect();

    let mut release: ByLevel = last_use
        .into_iter()
        .map(|(id, level)| (level, id))
        .collect();

    // Break ties by provider name so concurrent errors surface in a fixed order.
    providers.sort_unstable();
    release.sort_unstable_by_key(|(level, _)| *level);
    Ok((providers, release))
}

#[cfg(test)]
#[path = "../../tests/support/op_executor.rs"]
mod tests;

use pathlink::{Link, PathSegment};
use tc_ir::{Handler, Map, Scalar};

use crate::State;

pub(crate) fn member<'a>(members: &'a Map<Scalar>, path: &[PathSegment]) -> Option<&'a Scalar> {
    let (name, suffix) = path.split_first()?;
    let mut member = members.get(name.as_str())?;
    for segment in suffix {
        let tc_ir::Scalar::Map(children) = &member else {
            return None;
        };

        member = children.get(segment.as_str())?;
    }

    Some(member)
}

pub(crate) fn route_member<'a>(
    identity: &'a Link,
    scalar: &'a Scalar,
    suffix: &[PathSegment],
) -> Option<Box<dyn Handler<'a, State> + 'a>> {
    let scalar = match (scalar, suffix) {
        (scalar, []) => scalar,
        (Scalar::Map(map), suffix) => member(map, suffix)?,
        _ => return None,
    };

    Some(tc_state::route_scalar(scalar, || {
        State::from(tc_value::Value::from(identity.clone()))
    }))
}

#[cfg(test)]
#[path = "../../tests/support/ir.rs"]
mod tests;

pub(crate) mod compiler;
mod value;

pub(crate) use value::{Library, Root};

pub(crate) fn members(definition: tc_ir::Scalar) -> tc_error::TCResult<tc_ir::Map<tc_ir::Scalar>> {
    match definition {
        tc_ir::Scalar::Map(members) => Ok(members),
        _ => Err(tc_error::TCError::bad_request(
            "a Library definition must be a map",
        )),
    }
}

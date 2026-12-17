use std::sync::Arc;

use async_hash::{Digest as _, Sha256};
use bytes::Bytes;
use futures::{StreamExt, stream};
use pathlink::PathSegment;
use tc_error::{TCError, TCResult};
use tc_ir::{Map, Scalar};
use tokio::sync::{Mutex, OwnedSemaphorePermit};
use wasmtime::{
    Engine, Instance, Memory, Module, Store, StoreLimits, StoreLimitsBuilder, TypedFunc,
};

use super::manifest::{RouteBinding, decode_entry};

/// Loads a TinyChain-compatible Library embedded in a WASM module.
pub(crate) struct WasmLibrary {
    identity: pathlink::Link,
    members: Map<Scalar>,
    module_hash: [u8; 32],
    bindings: Arc<[RouteBinding]>,
    // Wasmtime requires exclusive mutable access to a Store. The Option lets
    // an errored guest instance be discarded before rebuilding it.
    instance: Arc<Mutex<Option<WasmInstance>>>,
    module: Module,
    limits: WasmLimits,
}

#[derive(Clone, Copy)]
pub(crate) struct WasmLimits {
    pub(crate) fuel: u64,
    pub(crate) memory_bytes: usize,
    pub(crate) result_bytes: usize,
}

struct WasmInstance {
    store: Store<StoreLimits>,
    memory: Memory,
    alloc: TypedFunc<i32, i32>,
    free: TypedFunc<(i32, i32), ()>,
    // Binding positions stay stable when an errored guest instance is rebuilt.
    routes: Vec<TypedFunc<(i32, i32, i32, i32), i64>>,
}

struct WasmRoute<'a> {
    library: &'a WasmLibrary,
    binding: usize,
}

impl tc_ir::Route<crate::State> for WasmLibrary {
    fn route<'a>(
        &'a self,
        path: &[PathSegment],
    ) -> Option<Box<dyn tc_ir::Handler<'a, crate::State> + 'a>> {
        let binding = self
            .bindings
            .binary_search_by(|binding| binding.path[..].cmp(path))
            .ok()?;

        Some(Box::new(WasmRoute {
            library: self,
            binding,
        }))
    }
}

impl<'a> tc_ir::Handler<'a, crate::State> for WasmRoute<'a> {
    fn get<'txn>(self: Box<Self>) -> Option<tc_ir::GetHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        Some(Box::new(move |txn, key| {
            Box::pin(async move {
                let view = txn.view(crate::State::from(key), txn.deadline()).await?;
                let body = encode_guest_json(view, txn.request_body_limit()).await?;
                let bytes = self.library.call_route(self.binding, txn, body).await?;

                let input = stream::iter([Ok::<_, std::io::Error>(Bytes::from(bytes))]);
                destream_json::try_decode(txn.clone(), input)
                    .await
                    .map_err(|err| TCError::bad_request(format!("invalid WASM response: {err}")))
            })
        }))
    }
}

impl WasmLibrary {
    pub(crate) async fn compile(
        engine: Engine,
        bytes: Arc<[u8]>,
        limits: WasmLimits,
        deadline: crate::Deadline,
        permit: OwnedSemaphorePermit,
    ) -> TCResult<Self> {
        // Cancellation cannot stop a blocking task. Keep admission with the
        // worker until both compilation and guest initialization finish.
        let startup = tokio::task::spawn_blocking(move || {
            deadline.check()?;
            let module = Module::from_binary(&engine, &bytes)
                .map_err(|error| TCError::bad_request(format!("invalid WASM module: {error}")))?;

            deadline.check()?;
            let (mut active, instance) = WasmInstance::new(&module, limits)?;
            let entry = active.load_entry_bytes(&instance, limits.result_bytes)?;
            let module_hash = Sha256::digest(bytes).into();
            Ok::<_, TCError>((module, module_hash, active, instance, entry, permit))
        });

        let (module, module_hash, mut active, instance, entry, _permit) = startup
            .await
            .map_err(|error| TCError::internal(format!("WASM startup task failed: {error}")))??;

        deadline.check()?;
        let entry = decode_entry(entry).await?;
        active.bind_routes(&instance, &entry.routes)?;
        deadline.check()?;

        Ok(Self {
            identity: entry.identity,
            members: entry.members,
            module_hash,
            bindings: entry.routes.into(),
            instance: Arc::new(Mutex::new(Some(active))),
            module,
            limits,
        })
    }

    pub(crate) fn identity(&self) -> &pathlink::Link {
        &self.identity
    }

    pub(crate) fn members(&self) -> &Map<Scalar> {
        &self.members
    }

    pub(crate) fn module_hash(&self) -> [u8; 32] {
        self.module_hash
    }

    async fn call_route(
        &self,
        binding: usize,
        txn: &crate::TxnHandle,
        body: Vec<u8>,
    ) -> TCResult<Vec<u8>> {
        let deadline = txn.deadline();
        let mut instance = deadline
            .wait(Arc::clone(&self.instance).lock_owned())
            .await?;

        let txn_id = txn.id().to_string();
        let module = self.module.clone();
        let bindings = Arc::clone(&self.bindings);
        let limits = self.limits;
        let task = tokio::task::spawn_blocking(move || {
            deadline.check()?;
            let Some(mut active) = instance.take() else {
                return Err(TCError::internal("WASM instance is unavailable"));
            };

            let result = active.call_route(binding, txn_id.as_bytes(), &body, limits);
            if result.is_ok() {
                *instance = Some(active);
            } else {
                drop(active);
                *instance = WasmInstance::from_bindings(&module, limits, &bindings).ok();
            }

            result
        });

        deadline
            .wait(task)
            .await?
            .map_err(|error| TCError::internal(format!("WASM execution task failed: {error}")))?
    }
}

impl WasmInstance {
    fn call_route(
        &mut self,
        binding: usize,
        txn_id: &[u8],
        body: &[u8],
        limits: WasmLimits,
    ) -> TCResult<Vec<u8>> {
        self.store.set_fuel(limits.fuel).map_err(map_wasm_error)?;

        // Any failure discards the entire Store. Only a reusable instance needs
        // to release guest allocations, and a trapped guest must not run again.
        let (txn_ptr, txn_len) = self.write_buffer(txn_id, limits.memory_bytes)?;
        let (body_ptr, body_len) = self.write_buffer(body, limits.memory_bytes)?;
        let packed = self.routes[binding]
            .call(&mut self.store, (txn_ptr, txn_len, body_ptr, body_len))
            .map_err(map_wasm_error)?;

        let bytes = self.take_result(packed, limits.result_bytes)?;
        self.free_buffer(txn_ptr, txn_len)?;
        self.free_buffer(body_ptr, body_len)?;
        Ok(bytes)
    }

    fn load_entry_bytes(&mut self, instance: &Instance, limit: usize) -> TCResult<Vec<u8>> {
        let entry = instance
            .get_func(&mut self.store, "tc_library_entry")
            .ok_or_else(|| TCError::internal("missing tc_library_entry export"))?
            .typed::<(), i64>(&self.store)
            .map_err(map_wasm_error)?;

        let packed = entry.call(&mut self.store, ()).map_err(map_wasm_error)?;
        self.take_result(packed, limit)
    }

    fn write_buffer(&mut self, data: &[u8], memory_limit: usize) -> TCResult<(i32, i32)> {
        if data.is_empty() {
            return Ok((0, 0));
        }

        let len = i32::try_from(data.len())
            .map_err(|_| TCError::bad_request("payload too large for wasm memory"))?;

        let ptr = self
            .alloc
            .call(&mut self.store, len)
            .map_err(map_wasm_error)?;

        let range = self.checked_range(ptr, len, memory_limit)?;
        self.memory.data_mut(&mut self.store)[range].copy_from_slice(data);
        Ok((ptr, len))
    }

    fn take_result(&mut self, packed: i64, limit: usize) -> TCResult<Vec<u8>> {
        let ptr = packed as i32;
        let len = (packed >> 32) as i32;
        let range = self.checked_range(ptr, len, limit)?;
        let bytes = self.memory.data(&self.store)[range].to_vec();
        self.free_buffer(ptr, len)?;
        Ok(bytes)
    }

    fn checked_range(&self, ptr: i32, len: i32, limit: usize) -> TCResult<std::ops::Range<usize>> {
        let ptr =
            usize::try_from(ptr).map_err(|_| TCError::bad_request("negative WASM pointer"))?;

        let len = usize::try_from(len).map_err(|_| TCError::bad_request("negative WASM length"))?;
        if len > limit {
            return Err(TCError::bad_request(format!(
                "WASM buffer exceeds the {limit}-byte limit"
            )));
        }

        let end = ptr
            .checked_add(len)
            .ok_or_else(|| TCError::bad_request("WASM memory range overflow"))?;

        if end > self.memory.data_size(&self.store) {
            return Err(TCError::bad_request("WASM memory range is out of bounds"));
        }

        Ok(ptr..end)
    }

    fn free_buffer(&mut self, ptr: i32, len: i32) -> TCResult<()> {
        if len > 0 {
            self.free
                .call(&mut self.store, (ptr, len))
                .map_err(map_wasm_error)?;
        }

        Ok(())
    }

    fn from_bindings(
        module: &Module,
        limits: WasmLimits,
        bindings: &[RouteBinding],
    ) -> TCResult<Self> {
        let (mut active, instance) = Self::new(module, limits)?;
        active.bind_routes(&instance, bindings)?;
        Ok(active)
    }

    fn new(module: &Module, limits: WasmLimits) -> TCResult<(Self, Instance)> {
        let store_limits = StoreLimitsBuilder::new()
            .memory_size(limits.memory_bytes)
            .table_elements(10_000)
            .instances(1)
            .tables(1)
            .memories(1)
            .trap_on_grow_failure(true)
            .build();

        let mut store = Store::new(module.engine(), store_limits);
        store.limiter(|limits| limits);
        store.set_fuel(limits.fuel).map_err(map_wasm_error)?;
        let instance = Instance::new(&mut store, module, &[]).map_err(map_wasm_error)?;
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| TCError::internal("WASM module must export memory"))?;

        let alloc = instance
            .get_func(&mut store, "alloc")
            .ok_or_else(|| TCError::internal("WASM module must export alloc"))?
            .typed(&store)
            .map_err(map_wasm_error)?;

        let free = instance
            .get_func(&mut store, "free")
            .ok_or_else(|| TCError::internal("WASM module must export free"))?
            .typed(&store)
            .map_err(map_wasm_error)?;

        Ok((
            Self {
                store,
                memory,
                alloc,
                free,
                routes: Vec::new(),
            },
            instance,
        ))
    }

    fn bind_routes(&mut self, instance: &Instance, bindings: &[RouteBinding]) -> TCResult<()> {
        self.routes = bindings
            .iter()
            .map(|binding| {
                instance
                    .get_func(&mut self.store, &binding.export)
                    .ok_or_else(|| {
                        TCError::internal(format!(
                            "missing export {} for route {}",
                            binding.export, binding.path
                        ))
                    })?
                    .typed(&self.store)
                    .map_err(map_wasm_error)
            })
            .collect::<TCResult<_>>()?;

        Ok(())
    }
}

async fn encode_guest_json<T>(value: T, bound: usize) -> TCResult<Vec<u8>>
where
    T: for<'en> destream::en::IntoStream<'en>,
{
    let encode_error = |error| TCError::bad_request(format!("{error}"));
    let mut stream = destream_json::encode(value).map_err(encode_error)?;
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(encode_error)?;
        if chunk.len() > bound - bytes.len() {
            return Err(TCError::payload_too_large(
                "WASM request exceeds its ABI bound",
                tc_error::Pressure::new(
                    pathlink::path_label(&["host", "resource", "wasm", "request"]).to_string(),
                    tc_error::PressureReason::QuotaExceeded,
                ),
            ));
        }

        bytes.extend_from_slice(&chunk);
    }

    Ok(bytes)
}

fn map_wasm_error(err: wasmtime::Error) -> TCError {
    if matches!(
        err.downcast_ref::<wasmtime::Trap>(),
        Some(wasmtime::Trap::OutOfFuel)
    ) {
        TCError::resource_unavailable(
            "WASM execution fuel exhausted",
            tc_error::Pressure::new("/host/resource/wasm", tc_error::PressureReason::Saturated),
        )
    } else {
        TCError::bad_request(format!("WASM error: {err}"))
    }
}

#[cfg(test)]
#[path = "../../tests/support/wasm_library.rs"]
mod tests;

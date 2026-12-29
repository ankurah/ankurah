//! An optional native adapter for the experimental guest ABI. Each binding gets its
//! own Store. The compiled module can be shared without sharing mutable guest memory.
use crate::{
    guest::{Request, Step, MAX_FRAME},
    host::{Installation, Registry, Source},
    package::Verified,
    Error, Result,
};
use std::sync::Arc;
use wasmtime::{Caller, Config, Engine, ExternType, Linker, Memory, Module, Store, StoreLimits, StoreLimitsBuilder, TypedFunc};

fn trap(error: impl std::fmt::Display) -> Error { Error::Guest(error.to_string()) }
const FUEL: u64 = 80_000_000;
const ENTROPY_CALLS: usize = 8;
struct State {
    limits: StoreLimits,
    remaining_entropy_calls: usize,
}

impl Registry {
    /// The application approves the publisher and purpose before installing.
    /// Compilation and instantiation grant no host call slots.
    pub fn install_wasm(&self, package: &Verified) -> Result<Installation> {
        let description = package.document().understand(&self.capabilities)?;
        let engine = Engine::new(Config::new().consume_fuel(true)).map_err(trap)?;
        let module = Module::from_binary(&engine, package.code()).map_err(trap)?;
        let mut linker = Linker::new(&engine);
        for import in module.imports() {
            if !matches!(import.ty(), ExternType::Func(_)) {
                return Err(Error::Unsupported);
            }
            match (import.module(), import.name()) {
                // The workspace's wasm32 build of rand uses the wasm-bindgen entropy import
                // to create distinct Stream reference scopes. No JS, WASI or ambient I/O.
                ("__wbindgen_placeholder__", name) if name.starts_with("__wbg_getRandomValues_") => {
                    linker.func_wrap(import.module(), name, entropy).map_err(trap)?;
                }
                // Some builds retain wasm-bindgen's exception helper. It is
                // deliberately a trap, just like the unused metadata imports.
                ("__wbindgen_placeholder__", name) if name.starts_with("__wbg___wbindgen_throw_") => (),
                ("__wbindgen_placeholder__", "__wbindgen_object_drop_ref" | "__wbindgen_describe")
                | ("__wbindgen_externref_xform__", "__wbindgen_externref_table_set_null" | "__wbindgen_externref_table_grow") => (),
                _ => return Err(Error::Unsupported),
            }
        }
        // Unused wasm-bindgen metadata imports cannot provide any capability.
        linker.define_unknown_imports_as_traps(&module).map_err(trap)?;
        let template = linker.instantiate_pre(&module).map_err(trap)?;
        self.install(
            description,
            Source::Wasm(package.release()),
            Arc::new(move || {
                let limits =
                    StoreLimitsBuilder::new().memory_size(32 * 1024 * 1024).memories(1).instances(1).tables(2).table_elements(8192).build();
                let mut store = Store::new(&engine, State { limits, remaining_entropy_calls: ENTROPY_CALLS });
                store.limiter(|state| &mut state.limits);
                store.set_fuel(FUEL).map_err(trap)?;
                let instance = template.instantiate(&mut store).map_err(trap)?;
                let memory = instance.get_memory(&mut store, "memory").ok_or(Error::Incompatible)?;
                let reserve = instance.get_typed_func::<u32, u32>(&mut store, "reserve").map_err(trap)?;
                let invoke = instance.get_typed_func::<(), u64>(&mut store, "invoke").map_err(trap)?;
                let mut guest = Guest { store, memory, reserve, invoke };
                Ok(Box::new(move |request| guest.step(request)))
            }),
        )
    }
}

fn entropy(mut caller: Caller<'_, State>, ptr: u32, len: u32) -> wasmtime::Result<()> {
    let remaining = &mut caller.data_mut().remaining_entropy_calls;
    *remaining = remaining.checked_sub(1).ok_or_else(|| wasmtime::Error::msg("entropy budget exhausted"))?;
    let memory = caller.get_export("memory").and_then(|m| m.into_memory()).ok_or_else(|| wasmtime::Error::msg("guest memory missing"))?;
    if len > 65536 {
        return Err(wasmtime::Error::msg("entropy request too large"));
    }
    let start = ptr as usize;
    let dest = memory
        .data_mut(&mut caller)
        .get_mut(start..start.saturating_add(len as usize))
        .ok_or_else(|| wasmtime::Error::msg("entropy bounds"))?;
    getrandom::fill(dest).map_err(|_| wasmtime::Error::msg("entropy unavailable"))
}

struct Guest {
    store: Store<State>,
    memory: Memory,
    reserve: TypedFunc<u32, u32>,
    invoke: TypedFunc<(), u64>,
}
impl Guest {
    fn step(&mut self, request: Request<'_>) -> Result<Step> {
        let bytes = request.encode()?;
        self.store.data_mut().remaining_entropy_calls = ENTROPY_CALLS;
        self.store.set_fuel(FUEL).map_err(trap)?;
        let offset = self.reserve.call(&mut self.store, bytes.len() as u32).map_err(trap)?;
        if offset == 0 {
            return Err(Error::Guest("reservation failed".into()));
        }
        self.memory.write(&mut self.store, offset as usize, &bytes).map_err(trap)?;
        let result = self.invoke.call(&mut self.store, ()).map_err(trap)?;
        let len = (result >> 32) as usize;
        let start = result as u32 as usize;
        if len == 0 || len > MAX_FRAME {
            return Err(Error::Guest("guest returned an invalid frame".into()));
        }
        let frame = self.memory.data(&self.store).get(start..start.saturating_add(len)).ok_or(Error::Message("reply bounds"))?;
        Step::decode(frame)
    }
}

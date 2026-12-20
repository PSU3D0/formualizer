mod catalog;
pub(crate) mod database; // Phase 4 database functions (DSUM, DAVERAGE, etc.)
pub mod datetime; // Phase 3 date and time functions
pub(crate) mod engineering; // Phase 2 engineering functions (bitwise, base conversion, complex numbers, etc.)
pub(crate) mod financial; // Phase 5 financial functions
pub(crate) mod info; // Sprint 9 info / error introspection
pub(crate) mod lambda;
pub(crate) mod logical;
pub(crate) mod logical_ext;
pub(crate) mod lookup; // Sprint 4 classic lookup (partial)
pub(crate) mod math;
pub(crate) mod random;
pub(crate) mod reference_fns;
pub(crate) mod stats; // Phase 6 statistical basics + extended stats
pub(crate) mod text; // Phase 2 core text functions
pub(crate) mod utils;
pub use catalog::{BuiltinArgInfo, BuiltinArgRepeat, BuiltinFunctionInfo, catalog};
#[cfg(test)]
pub(crate) use utils::criteria_match;

#[cfg(test)]
mod tests;

/// Serializes builtin load passes, so a caller holding it never sees a registry
/// that a pass on another thread has only partly filled.
static LOAD_PASS: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn lock_load_pass() -> std::sync::MutexGuard<'static, ()> {
    LOAD_PASS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Run one full pass; the caller holds `LOAD_PASS`.
fn run_load_pass() {
    let pass = crate::function_registry::begin_builtin_load_pass();
    register_all_builtins();
    crate::function_registry::finish_builtin_load_pass(pass);
}

pub fn load_builtins() {
    crate::function_registry::count_load_builtins_call();
    if crate::function_registry::builtins_loaded() {
        return;
    }
    let _pass = lock_load_pass();
    if !crate::function_registry::builtins_loaded() {
        run_load_pass();
    }
}

/// Load the stock builtins only when no function or alias is registered, so a
/// registration made before this call is never replaced. Waits for a
/// `load_builtins` pass running on another thread, so a registry that pass has
/// only partly filled is never taken for one holding host registrations. A
/// registration made while the pass runs can still be replaced, as
/// `load_builtins` replaces it.
///
/// Not part of the public API: the `formualizer-workbook` loader calls it.
#[doc(hidden)]
pub fn load_builtins_into_empty_registry() {
    if crate::function_registry::builtins_loaded() {
        return;
    }
    let _pass = lock_load_pass();
    if crate::function_registry::registry_is_empty() {
        run_load_pass();
    }
}

/// Register every builtin module; `load_builtins` without the shortcut.
pub(crate) fn register_all_builtins() {
    database::register_builtins();
    datetime::register_builtins();
    engineering::register_builtins();
    financial::register_builtins();
    lambda::register_builtins();
    logical::register_builtins();
    logical_ext::register_builtins();
    info::register_builtins();
    math::register_builtins();
    random::register_builtins();
    reference_fns::register_builtins();
    lookup::register_builtins();
    text::register_builtins();
    stats::register_builtins();
}

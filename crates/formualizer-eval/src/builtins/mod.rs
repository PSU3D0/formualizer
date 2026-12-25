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

pub fn load_builtins() {
    crate::function_registry::count_load_builtins_call();
    if crate::function_registry::builtins_loaded() {
        return;
    }
    let _serial = crate::function_registry::builtin_load_pass_lock();
    // Another thread may have finished a pass while this one waited for the lock.
    if crate::function_registry::builtins_loaded() {
        return;
    }
    let pass = crate::function_registry::begin_builtin_load_pass();
    register_all_builtins();
    crate::function_registry::finish_builtin_load_pass(pass);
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

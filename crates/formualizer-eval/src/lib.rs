pub mod args;
pub mod broadcast;
pub mod coercion;
pub mod error_policy;
mod external_callbacks;
pub mod format;
pub mod function;
pub mod function_contract;
pub mod function_registry;
mod guarded_replay;
mod guarded_resolver;
pub mod instant;
pub mod interpreter;
mod lift;
pub mod locale;
pub(crate) mod numeric_cmp;
pub mod operation_diagnostics;
pub mod rng;
pub mod stripes;
mod text_collation;
pub(crate) mod text_limit;
pub mod timezone;
pub mod traits;

pub mod builtins;
pub mod reference;

pub use reference::CellRef;
pub use reference::Coord;
pub use reference::RangeRef;
pub use reference::SheetId;

mod macros;
#[cfg(test)]
pub mod test_utils;
#[cfg(any(test, feature = "test-support", feature = "tracing"))]
#[doc(hidden)]
pub mod test_workbook;

pub mod engine;
pub mod planner;
pub mod telemetry;

// Arrow-backed storage (Phase A)
pub mod arrow_store;
// Arrow compute affordances (Phase B ready)
pub mod compute_prelude;

#[cfg(test)]
mod tests;

//! Opt-in, engine-scoped work counts for data-table range tests and release fixtures.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

macro_rules! counts {
    ($($field:ident),+ $(,)?) => {
        #[derive(Default)]
        pub(in crate::engine) struct TrialRangeCounter {
            $(pub(in crate::engine) $field: AtomicU64,)+
        }

        /// Work performed since this engine enabled trial-range counting.
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
        pub struct TrialRangeWork {
            $(pub $field: u64,)+
        }

        impl TrialRangeCounter {
            pub(super) fn snapshot(&self) -> TrialRangeWork {
                TrialRangeWork { $($field: self.$field.load(Relaxed),)+ }
            }
        }

        impl TrialRangeWork {
            pub fn fields(self) -> impl Iterator<Item = (&'static str, u64)> {
                [ $((stringify!($field), self.$field),)+ ].into_iter()
            }
        }
    };
}

counts!(
    parallel_groups,
    patched_ranges,
    patch_writes,
    full_sheet_clones,
    cloned_column_slots,
    recycled_sheets,
    restored_columns,
    busy_clones,
    recycle_admissions,
    capacity_rejections,
    sparse_ranges,
    sparse_chunks,
    sparse_cells,
    fallback_backing,
    fallback_bounds,
    fallback_missing_chunk,
    fallback_user_fragments,
    lazy_sheet_materializations,
);

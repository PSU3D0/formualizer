use std::hash::{Hash, Hasher};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

use formualizer_common::{ExcelError, LiteralValue, SheetId};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::builtins::lookup::lookup_utils::{
    binary_search_f64_slice, binary_search_text_arena, cmp_f64_lookup, cmp_for_lookup,
    fold_text_boxed, value_to_f64_lenient,
};
use crate::engine::{DateSystem, range_view::RangeView};
use crate::text_collation::{KeyScratch, write_sort_key};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct LookupIndexKey {
    pub(crate) sheet_id: SheetId,
    pub(crate) start_row: u32,
    pub(crate) start_col: u32,
    pub(crate) end_row: u32,
    pub(crate) end_col: u32,
    pub(crate) axis: LookupAxis,
    pub(crate) snapshot_id: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum LookupAxis {
    ColumnInView(usize),
    RowInView(usize),
}

#[derive(Debug, Eq, PartialEq)]
pub enum LookupHashKey {
    Number(u64),
    Text(Box<str>),
    Boolean(bool),
    Empty,
}

impl Hash for LookupHashKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Number(bits) => {
                0u8.hash(state);
                // Integer-valued f64s have zero low bits. FxHasher preserves
                // those bits, sending whole numeric columns to one bucket.
                // Use the SplitMix64 finalizer to avalanche the bits without
                // changing key equality or numeric normalization.
                let mut mixed = *bits;
                mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                (mixed ^ (mixed >> 31)).hash(state);
            }
            Self::Text(text) => {
                1u8.hash(state);
                text.hash(state);
            }
            Self::Boolean(value) => {
                2u8.hash(state);
                value.hash(state);
            }
            Self::Empty => {
                3u8.hash(state);
            }
        }
    }
}

#[cfg(test)]
impl LookupHashKey {
    fn from_needle(value: &LiteralValue, date_system: DateSystem) -> Option<Self> {
        // Blank needles retain numeric-zero coercion; blank candidates do not.
        if matches!(value, LiteralValue::Empty) {
            Some(Self::Number(0.0f64.to_bits()))
        } else {
            Self::from_literal(value, date_system)
        }
    }

    pub(crate) fn from_literal(value: &LiteralValue, date_system: DateSystem) -> Option<Self> {
        match value {
            LiteralValue::Number(n) => Some(Self::Number(normalize_f64_bits(*n))),
            LiteralValue::Int(i) => Some(Self::Number(normalize_f64_bits(*i as f64))),
            LiteralValue::Text(s) => Some(Self::Text(fold_text_boxed(s))),
            LiteralValue::Boolean(b) => Some(Self::Boolean(*b)),
            LiteralValue::Empty => None,
            // Temporal values are numbers in Excel: key them by their serial so
            // an exact lookup finds them whether the needle or the cell (or
            // both) carry a temporal type rather than a plain numeric.
            LiteralValue::Date(_) | LiteralValue::DateTime(_) | LiteralValue::Time(_) => value
                .as_serial_number_for(date_system)
                .map(|serial| Self::Number(normalize_f64_bits(serial))),
            LiteralValue::Error(_)
            | LiteralValue::Array(_)
            | LiteralValue::Duration(_)
            | LiteralValue::Pending => None,
        }
    }
}

#[inline]
fn normalize_f64_bits(n: f64) -> u64 {
    if n.is_nan() {
        f64::NAN.to_bits()
    } else if n == 0.0 {
        // Exact comparisons identify signed zero; the index must do so too.
        0.0f64.to_bits()
    } else {
        n.to_bits()
    }
}

#[derive(Debug, Clone, Default)]
pub struct DuplicateIndices {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) all: SmallVec<[usize; 1]>,
}

/// Compact duplicate index list (16 bytes inline vs 24 bytes for `SmallVec<[usize; 1]>`
/// or 32 bytes for an unboxed `Vec<usize>`). Boxing `Vec<usize>` keeps the 99% unique-key
/// `One` variant compact inside hash buckets.
#[derive(Debug, Clone)]
#[allow(clippy::box_collection)]
enum CompactIndices {
    One(usize),
    Many(Box<Vec<usize>>),
}

impl CompactIndices {
    #[inline]
    fn push(&mut self, idx: usize) {
        match self {
            Self::One(first) => {
                let first = *first;
                *self = Self::Many(Box::new(vec![first, idx]));
            }
            Self::Many(list) => list.push(idx),
        }
    }

    #[inline]
    fn as_slice(&self) -> &[usize] {
        match self {
            Self::One(idx) => std::slice::from_ref(idx),
            Self::Many(list) => list.as_slice(),
        }
    }

    #[inline]
    fn heap_bytes(&self) -> usize {
        match self {
            Self::One(_) => 0,
            Self::Many(list) => {
                std::mem::size_of::<Vec<usize>>()
                    + list.capacity().saturating_mul(std::mem::size_of::<usize>())
            }
        }
    }
}

/// Compact 8-byte hash key for normalized numeric/temporal values with SplitMix64
/// avalanching so integer-valued f64s distribute evenly across FxHashMap buckets.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct NumericHashKey(u64);

impl Hash for NumericHashKey {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        state.write_u64(mixed ^ (mixed >> 31));
    }
}

/// Exact-match hash index split into a compact numeric map (24 bytes/bucket) and a
/// general map for text/boolean keys, lazily constructed only when exact lookups hit
/// the cached `LookupIndex`.
struct ExactLookupTable {
    numbers: FxHashMap<NumericHashKey, CompactIndices>,
    other: FxHashMap<LookupHashKey, CompactIndices>,
    bytes: usize,
}

impl ExactLookupTable {
    fn build(cell_values: &[LiteralValue], date_system: DateSystem) -> Self {
        let first_is_numeric = cell_values.iter().find_map(|v| match v {
            LiteralValue::Empty => None,
            LiteralValue::Number(_)
            | LiteralValue::Int(_)
            | LiteralValue::Date(_)
            | LiteralValue::DateTime(_)
            | LiteralValue::Time(_) => Some(true),
            _ => Some(false),
        });

        let mut numbers: FxHashMap<NumericHashKey, CompactIndices> = match first_is_numeric {
            Some(true) => {
                FxHashMap::with_capacity_and_hasher(cell_values.len(), Default::default())
            }
            _ => FxHashMap::default(),
        };
        let mut other: FxHashMap<LookupHashKey, CompactIndices> = match first_is_numeric {
            Some(false) => {
                FxHashMap::with_capacity_and_hasher(cell_values.len(), Default::default())
            }
            _ => FxHashMap::default(),
        };

        for (idx, value) in cell_values.iter().enumerate() {
            match value {
                LiteralValue::Number(n) => {
                    let key = NumericHashKey(normalize_f64_bits(*n));
                    numbers
                        .entry(key)
                        .and_modify(|entry| entry.push(idx))
                        .or_insert(CompactIndices::One(idx));
                }
                LiteralValue::Int(i) => {
                    let key = NumericHashKey(normalize_f64_bits(*i as f64));
                    numbers
                        .entry(key)
                        .and_modify(|entry| entry.push(idx))
                        .or_insert(CompactIndices::One(idx));
                }
                LiteralValue::Date(_) | LiteralValue::DateTime(_) | LiteralValue::Time(_) => {
                    if let Some(serial) = value.as_serial_number_for(date_system) {
                        let key = NumericHashKey(normalize_f64_bits(serial));
                        numbers
                            .entry(key)
                            .and_modify(|entry| entry.push(idx))
                            .or_insert(CompactIndices::One(idx));
                    }
                }
                LiteralValue::Text(s) => {
                    let key = LookupHashKey::Text(fold_text_boxed(s));
                    other
                        .entry(key)
                        .and_modify(|entry| entry.push(idx))
                        .or_insert(CompactIndices::One(idx));
                }
                LiteralValue::Boolean(b) => {
                    let key = LookupHashKey::Boolean(*b);
                    other
                        .entry(key)
                        .and_modify(|entry| entry.push(idx))
                        .or_insert(CompactIndices::One(idx));
                }
                LiteralValue::Empty
                | LiteralValue::Error(_)
                | LiteralValue::Array(_)
                | LiteralValue::Duration(_)
                | LiteralValue::Pending => {}
            }
        }

        if numbers.len().saturating_mul(2) < numbers.capacity() {
            numbers.shrink_to_fit();
        }
        if other.len().saturating_mul(2) < other.capacity() {
            other.shrink_to_fit();
        }

        let num_buckets = if numbers.capacity() == 0 {
            0
        } else {
            numbers.capacity().saturating_add(1).next_power_of_two()
        };
        let other_buckets = if other.capacity() == 0 {
            0
        } else {
            other.capacity().saturating_add(1).next_power_of_two()
        };
        let mut bytes = num_buckets
            .saturating_mul(std::mem::size_of::<(NumericHashKey, CompactIndices)>() + 1)
            .saturating_add(
                other_buckets
                    .saturating_mul(std::mem::size_of::<(LookupHashKey, CompactIndices)>() + 1),
            );
        for indices in numbers.values() {
            bytes = bytes.saturating_add(indices.heap_bytes());
        }
        for (key, indices) in &other {
            if let LookupHashKey::Text(text) = key {
                bytes = bytes.saturating_add(text.len());
            }
            bytes = bytes.saturating_add(indices.heap_bytes());
        }

        Self {
            numbers,
            other,
            bytes,
        }
    }

    #[inline]
    fn get_indices(&self, needle: &LiteralValue, date_system: DateSystem) -> Option<&[usize]> {
        match needle {
            LiteralValue::Number(n) => self
                .numbers
                .get(&NumericHashKey(normalize_f64_bits(*n)))
                .map(CompactIndices::as_slice),
            LiteralValue::Int(i) => self
                .numbers
                .get(&NumericHashKey(normalize_f64_bits(*i as f64)))
                .map(CompactIndices::as_slice),
            LiteralValue::Empty => self
                .numbers
                .get(&NumericHashKey(0.0f64.to_bits()))
                .map(CompactIndices::as_slice),
            LiteralValue::Date(_) | LiteralValue::DateTime(_) | LiteralValue::Time(_) => {
                let serial = needle.as_serial_number_for(date_system)?;
                self.numbers
                    .get(&NumericHashKey(normalize_f64_bits(serial)))
                    .map(CompactIndices::as_slice)
            }
            LiteralValue::Text(s) => self
                .other
                .get(&LookupHashKey::Text(fold_text_boxed(s)))
                .map(CompactIndices::as_slice),
            LiteralValue::Boolean(b) => self
                .other
                .get(&LookupHashKey::Boolean(*b))
                .map(CompactIndices::as_slice),
            LiteralValue::Error(_)
            | LiteralValue::Array(_)
            | LiteralValue::Duration(_)
            | LiteralValue::Pending => None,
        }
    }
}

/// Shared atomic memory budget for one cache generation. Replaced on `clear()`.
struct CacheBudget {
    bytes_in_use: AtomicUsize,
    max_bytes: usize,
}

impl CacheBudget {
    fn new(max_bytes: usize) -> Self {
        Self {
            bytes_in_use: AtomicUsize::new(0),
            max_bytes,
        }
    }

    #[inline]
    fn load(&self) -> usize {
        self.bytes_in_use.load(Ordering::Relaxed)
    }

    fn try_charge(&self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let mut current = self.bytes_in_use.load(Ordering::Relaxed);
        loop {
            if bytes > self.max_bytes.saturating_sub(current) {
                return false;
            }
            match self.bytes_in_use.compare_exchange_weak(
                current,
                current + bytes,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

    fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut current = self.bytes_in_use.load(Ordering::Relaxed);
        loop {
            let next = current
                .checked_sub(bytes)
                .expect("CacheBudget underflow on release");
            match self.bytes_in_use.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }
}

const PROJECTION_RESERVE_CHUNK: usize = 64 * 1024;

/// RAII guard for bytes reserved from a cache generation's [`CacheBudget`].
///
/// Tracks reserved bytes with checked arithmetic and releases any uncommitted
/// bytes on drop so early returns, allocation failures, or unwinds cannot leak
/// budget. Partial buffers must be declared after the guard (or dropped before
/// it) so memory is freed before its bytes are returned to other builders.
struct BudgetReservation {
    budget: Option<Arc<CacheBudget>>,
    reserved: usize,
}

impl BudgetReservation {
    fn new(budget: Option<&Arc<CacheBudget>>) -> Self {
        Self {
            budget: budget.cloned(),
            reserved: 0,
        }
    }

    fn try_reserve(&mut self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let Some(next) = self.reserved.checked_add(bytes) else {
            return false;
        };
        if let Some(budget) = &self.budget
            && !budget.try_charge(bytes)
        {
            return false;
        }
        self.reserved = next;
        true
    }

    /// Reserve a capacity increase for the growing arena: try `preferred_delta`
    /// (the geometric growth target) first, then halve down to `exact_delta`
    /// when the shared budget cannot grant the larger growth.
    fn try_reserve_capacity_growth(
        &mut self,
        preferred_delta: usize,
        exact_delta: usize,
    ) -> Option<usize> {
        debug_assert!(preferred_delta >= exact_delta);
        if self.try_reserve(preferred_delta) {
            return Some(preferred_delta);
        }
        let mut delta = preferred_delta;
        while delta > exact_delta {
            delta = (delta / 2).max(exact_delta);
            if self.try_reserve(delta) {
                return Some(delta);
            }
        }
        None
    }

    /// Release unused reserve and transfer `kept_bytes` into the projection's
    /// permanent charge exactly once.
    fn commit(mut self, kept_bytes: usize) -> usize {
        let unused = self
            .reserved
            .checked_sub(kept_bytes)
            .expect("BudgetReservation kept bytes exceed reserved bytes");
        if unused > 0
            && let Some(budget) = &self.budget
        {
            budget.release(unused);
        }
        self.reserved = 0;
        kept_bytes
    }
}

impl Drop for BudgetReservation {
    fn drop(&mut self) {
        if self.reserved > 0
            && let Some(budget) = &self.budget
        {
            budget.release(self.reserved);
            self.reserved = 0;
        }
    }
}

/// Cached sortedness verdict and compact numeric projection for approximate lookups
/// (`VLOOKUP`/`HLOOKUP` with `range_lookup=TRUE`, `MATCH` with `match_type` 1/-1).
struct ApproxNumericProjection {
    values: Box<[f64]>,
    /// Original indices into the lookup axis, or `None` when every cell was comparable (1:1).
    positions: Option<Box<[usize]>>,
    sorted_asc: bool,
    sorted_desc: bool,
    bytes: usize,
}

impl ApproxNumericProjection {
    fn build(cell_values: &[LiteralValue], date_system: DateSystem) -> Self {
        let mut values = Vec::with_capacity(cell_values.len());
        let mut positions: Option<Vec<usize>> = None;
        let mut sorted_asc = true;
        let mut sorted_desc = true;
        let mut prev: Option<f64> = None;

        for (idx, cell) in cell_values.iter().enumerate() {
            let num = if matches!(cell, LiteralValue::Empty) {
                None
            } else {
                value_to_f64_lenient(cell, date_system)
            };
            if let Some(v) = num {
                if let Some(p) = prev {
                    let c = cmp_f64_lookup(p, v);
                    if c > 0 {
                        sorted_asc = false;
                    }
                    if c < 0 {
                        sorted_desc = false;
                    }
                }
                prev = Some(v);
                if let Some(pos) = positions.as_mut() {
                    pos.push(idx);
                }
                values.push(v);
            } else if positions.is_none() {
                let mut pos = Vec::with_capacity(cell_values.len().saturating_sub(1));
                pos.extend(0..idx);
                positions = Some(pos);
            }
        }

        let values = values.into_boxed_slice();
        let positions = positions.map(Vec::into_boxed_slice);
        let bytes = values
            .len()
            .saturating_mul(std::mem::size_of::<f64>())
            .saturating_add(
                positions
                    .as_ref()
                    .map_or(0, |p| p.len().saturating_mul(std::mem::size_of::<usize>())),
            );
        Self {
            values,
            positions,
            sorted_asc,
            sorted_desc,
            bytes,
        }
    }

    #[inline]
    fn original_position(&self, index: usize) -> usize {
        match &self.positions {
            Some(pos) => pos[index],
            None => index,
        }
    }

    #[inline]
    fn search(&self, needle: f64, mode: i32) -> Option<usize> {
        let is_sorted = match mode {
            1 => self.sorted_asc,
            -1 => self.sorted_desc,
            _ => return None,
        };
        if !is_sorted {
            return None;
        }
        binary_search_f64_slice(&self.values, needle, mode).map(|i| self.original_position(i))
    }
}

/// Cached sortedness verdict and precomputed Excel sort keys for approximate
/// lookups with text needles, packed into a contiguous byte arena with `u32`
/// offsets to avoid per-cell heap allocations.
struct ApproxTextProjection {
    arena: Box<[u8]>,
    offsets: Box<[u32]>,
    /// Original indices into the lookup axis, or `None` when every cell was text (1:1).
    positions: Option<Box<[usize]>>,
    sorted_asc: bool,
    sorted_desc: bool,
    #[cfg_attr(not(test), allow(dead_code))]
    bytes: usize,
}

impl ApproxTextProjection {
    fn build(cell_values: &[LiteralValue], budget: Option<&Arc<CacheBudget>>) -> Option<Self> {
        Self::build_with_observer_and_limit(cell_values, budget, u32::MAX as usize, |_, _, _| true)
    }

    #[cfg(test)]
    fn build_with_observer(
        cell_values: &[LiteralValue],
        budget: Option<&Arc<CacheBudget>>,
        mut on_item: impl FnMut(usize) -> bool,
    ) -> Option<Self> {
        Self::build_with_observer_and_limit(
            cell_values,
            budget,
            u32::MAX as usize,
            |built, _, _| on_item(built),
        )
    }

    #[cfg(test)]
    fn build_with_capacity_observer(
        cell_values: &[LiteralValue],
        budget: Option<&Arc<CacheBudget>>,
        on_step: impl FnMut(usize, usize, usize) -> bool,
    ) -> Option<Self> {
        Self::build_with_observer_and_limit(cell_values, budget, u32::MAX as usize, on_step)
    }

    fn build_with_observer_and_limit(
        cell_values: &[LiteralValue],
        budget: Option<&Arc<CacheBudget>>,
        max_arena_bytes: usize,
        mut on_item: impl FnMut(usize, usize, usize) -> bool,
    ) -> Option<Self> {
        let max_arena_bytes = max_arena_bytes.min(u32::MAX as usize);
        // Pass 1 (zero allocations): count text cells and whether positions are needed.
        let mut text_count = 0usize;
        for cell in cell_values {
            if matches!(cell, LiteralValue::Text(_)) {
                text_count += 1;
            }
        }
        let needs_positions = text_count < cell_values.len() && text_count > 0;
        let offsets_len = if text_count == 0 {
            0
        } else {
            text_count.checked_add(1)?
        };
        let offsets_bytes = offsets_len.checked_mul(std::mem::size_of::<u32>())?;
        let positions_bytes = if needs_positions {
            text_count.checked_mul(std::mem::size_of::<usize>())?
        } else {
            0
        };
        let base_bytes = offsets_bytes.checked_add(positions_bytes)?;

        // Declared before `arena`, `offsets`, `positions`, and reusable scratch so on
        // refusal, early return, or unwind those partial buffers drop (freeing heap
        // memory) before `reservation` releases their bytes back to the shared budget.
        let mut reservation = BudgetReservation::new(budget);
        if !reservation.try_reserve(base_bytes) {
            return None;
        }

        if text_count == 0 {
            let bytes = reservation.commit(base_bytes);
            return Some(Self {
                arena: Box::new([]),
                offsets: Box::new([]),
                positions: None,
                sorted_asc: true,
                sorted_desc: true,
                bytes,
            });
        }

        let mut offsets: Vec<u32> = Vec::with_capacity(offsets_len);
        offsets.push(0);
        let mut positions: Option<Vec<usize>> = if needs_positions {
            Some(Vec::with_capacity(text_count))
        } else {
            None
        };
        // Account for capacity above the requested sizes just as for the arena.
        let actual_offsets = offsets.capacity().checked_mul(std::mem::size_of::<u32>())?;
        let actual_positions = positions
            .as_ref()
            .map_or(0, Vec::capacity)
            .checked_mul(std::mem::size_of::<usize>())?;
        let actual_base = actual_offsets.checked_add(actual_positions)?;
        if actual_base > base_bytes && !reservation.try_reserve(actual_base - base_bytes) {
            return None;
        }
        let mut arena: Vec<u8> = Vec::new();
        let mut key_buf: Vec<u8> = Vec::new();
        let mut scratch = KeyScratch::default();
        let mut sorted_asc = true;
        let mut sorted_desc = true;
        let min_arena_chunk = text_count
            .saturating_mul(8)
            .min(PROJECTION_RESERVE_CHUNK)
            .min(max_arena_bytes);

        for (idx, cell) in cell_values.iter().enumerate() {
            let LiteralValue::Text(s) = cell else {
                continue;
            };
            write_sort_key(s, &mut key_buf, &mut scratch);
            let need = key_buf.len();
            let next_end = arena.len().checked_add(need)?;
            if next_end > max_arena_bytes {
                return None;
            }
            let next_end_u32 = u32::try_from(next_end).ok()?;

            // Reserve against the budget by capacity before growing the arena so
            // live arena capacity never exceeds the budget reservation.
            let old_cap = arena.capacity();
            if next_end > old_cap {
                let exact_delta = next_end - old_cap;
                let geo_cap = old_cap
                    .saturating_mul(2)
                    .max(next_end)
                    .max(min_arena_chunk)
                    .min(max_arena_bytes);
                let geo_delta = geo_cap - old_cap;
                let reserved_delta =
                    reservation.try_reserve_capacity_growth(geo_delta, exact_delta)?;
                let target_cap = old_cap.checked_add(reserved_delta)?;
                arena.reserve_exact(target_cap - arena.len());
                let actual_cap = arena.capacity();
                if actual_cap > target_cap && !reservation.try_reserve(actual_cap - target_cap) {
                    return None;
                }
            }

            if offsets.len() >= 2 {
                let prev_start = offsets[offsets.len() - 2] as usize;
                let prev_end = offsets[offsets.len() - 1] as usize;
                match arena[prev_start..prev_end].cmp(&key_buf) {
                    std::cmp::Ordering::Greater => sorted_asc = false,
                    std::cmp::Ordering::Less => sorted_desc = false,
                    std::cmp::Ordering::Equal => {}
                }
            }
            arena.extend_from_slice(&key_buf);
            offsets.push(next_end_u32);
            if let Some(pos) = positions.as_mut() {
                pos.push(idx);
            }
            let live_cap_bytes = offsets
                .capacity()
                .saturating_mul(std::mem::size_of::<u32>())
                .saturating_add(positions.as_ref().map_or(0, |p| {
                    p.capacity().saturating_mul(std::mem::size_of::<usize>())
                }))
                .saturating_add(arena.capacity());
            debug_assert!(
                live_cap_bytes <= reservation.reserved,
                "projection live capacity ({live_cap_bytes}) exceeded reserved bytes ({})",
                reservation.reserved
            );
            if !on_item(offsets.len() - 1, live_cap_bytes, reservation.reserved) {
                return None;
            }
        }

        let kept_bytes = base_bytes.checked_add(arena.len())?;
        // Shrink the arena to its exact length before releasing unused capacity
        // back to the shared budget, so freed bytes are never handed out early.
        let arena = arena.into_boxed_slice();
        let offsets = offsets.into_boxed_slice();
        let positions = positions.map(Vec::into_boxed_slice);
        let bytes = reservation.commit(kept_bytes);
        Some(Self {
            arena,
            offsets,
            positions,
            sorted_asc,
            sorted_desc,
            bytes,
        })
    }

    #[inline]
    fn original_position(&self, index: usize) -> usize {
        match &self.positions {
            Some(pos) => pos[index],
            None => index,
        }
    }

    #[inline]
    fn search(&self, needle_str: &str, mode: i32) -> Option<usize> {
        let is_sorted = match mode {
            1 => self.sorted_asc,
            -1 => self.sorted_desc,
            _ => return None,
        };
        if !is_sorted {
            return None;
        }
        crate::text_collation::with_sort_key(needle_str, |needle_key| {
            binary_search_text_arena(&self.arena, &self.offsets, needle_key, mode)
                .map(|i| self.original_position(i))
        })
    }
}

pub struct LookupIndex {
    pub(crate) len: usize,
    date_system: DateSystem,
    pub(crate) bytes: usize,
    pub(crate) cell_values: Box<[LiteralValue]>,
    budget: Option<Arc<CacheBudget>>,
    exact: OnceLock<Option<ExactLookupTable>>,
    approx_numeric: OnceLock<Option<ApproxNumericProjection>>,
    approx_text: OnceLock<Option<ApproxTextProjection>>,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ApproxTextPathCounts {
    pub(crate) streamed_searches: usize,
    pub(crate) projection_builds: usize,
    pub(crate) projection_admitted: usize,
    pub(crate) projection_rejected: usize,
    pub(crate) projection_searches: usize,
    pub(crate) indexed_fallbacks: usize,
}

#[cfg(test)]
thread_local! {
    static BUILD_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static APPROX_TEXT_PATHS: std::cell::Cell<ApproxTextPathCounts> =
        const { std::cell::Cell::new(ApproxTextPathCounts {
            streamed_searches: 0,
            projection_builds: 0,
            projection_admitted: 0,
            projection_rejected: 0,
            projection_searches: 0,
            indexed_fallbacks: 0,
        }) };
}

#[cfg(test)]
pub(crate) fn take_build_attempts() -> usize {
    BUILD_ATTEMPTS.with(|c| c.replace(0))
}

#[cfg(test)]
pub(crate) fn take_approx_text_path_counts() -> ApproxTextPathCounts {
    APPROX_TEXT_PATHS.with(|c| c.replace(ApproxTextPathCounts::default()))
}

#[cfg(test)]
pub(crate) fn note_streamed_approx_text_search() {
    APPROX_TEXT_PATHS.with(|c| {
        let mut counts = c.get();
        counts.streamed_searches += 1;
        c.set(counts);
    });
}

#[cfg(test)]
fn note_approx_text_path(update: impl FnOnce(&mut ApproxTextPathCounts)) {
    APPROX_TEXT_PATHS.with(|c| {
        let mut counts = c.get();
        update(&mut counts);
        c.set(counts);
    });
}

impl LookupIndex {
    pub(crate) fn build(
        view: &RangeView<'_>,
        axis: LookupAxis,
        date_system: DateSystem,
    ) -> Result<BuildOutcome, ExcelError> {
        #[cfg(test)]
        BUILD_ATTEMPTS.with(|c| c.set(c.get() + 1));
        let (rows, cols) = view.dims();
        let len = match axis {
            LookupAxis::ColumnInView(col) => {
                if col >= cols {
                    return Ok(BuildOutcome::Degenerate);
                }
                rows
            }
            LookupAxis::RowInView(row) => {
                if row >= rows {
                    return Ok(BuildOutcome::Degenerate);
                }
                cols
            }
        };
        if len == 0 {
            return Ok(BuildOutcome::Degenerate);
        }

        let mut cell_values = Vec::with_capacity(len);
        let mut payload_bytes = 0usize;
        let mut has_error = false;

        view.visit_axis_values(axis, &mut |_idx, value| {
            if matches!(value, LiteralValue::Error(_)) {
                has_error = true;
                return ControlFlow::Break(());
            }
            payload_bytes = payload_bytes.saturating_add(literal_payload_bytes(&value));
            cell_values.push(value);
            ControlFlow::Continue(())
        })?;

        if has_error {
            return Ok(BuildOutcome::ErrorInLookupAxis);
        }

        let bytes = cell_values
            .len()
            .saturating_mul(std::mem::size_of::<LiteralValue>())
            .saturating_add(payload_bytes)
            .saturating_add(256);
        Ok(BuildOutcome::Built(Self {
            len,
            date_system,
            bytes,
            cell_values: cell_values.into_boxed_slice(),
            budget: None,
            exact: OnceLock::new(),
            approx_numeric: OnceLock::new(),
            approx_text: OnceLock::new(),
        }))
    }

    #[inline]
    fn try_charge_derived(&self, bytes: usize) -> bool {
        match &self.budget {
            Some(budget) => budget.try_charge(bytes),
            None => true,
        }
    }

    #[inline]
    fn exact_table(&self) -> Option<&ExactLookupTable> {
        self.exact
            .get_or_init(|| {
                let table = ExactLookupTable::build(&self.cell_values, self.date_system);
                if self.try_charge_derived(table.bytes) {
                    Some(table)
                } else {
                    None
                }
            })
            .as_ref()
    }

    /// Whether the cell at `idx`, found under `needle`'s key in the exact
    /// table, is an exact match for it.
    ///
    /// Text is decided by the key alone. The table keys text by the fold
    /// exact matching compares (`PreparedLookupMatcher`: the whole string
    /// lowercased), so a cell under the needle's key equals it. Checking it
    /// again with the ordering comparison is wrong, not just redundant: that
    /// comparison folds one character at a time, as sorting needs, and the
    /// two folds differ where lowercasing depends on position. `ΑΣ` is `ας`
    /// as a whole string and `ασ` by character, so `MATCH("ας", ..)` found
    /// the cell `ΑΣ` by a scan and lost it once the index was built (#715).
    #[inline]
    fn exact_candidate_matches(&self, needle: &LiteralValue, idx: usize) -> bool {
        let candidate = &self.cell_values[idx];
        match (needle, candidate) {
            (LiteralValue::Text(_), LiteralValue::Text(_)) => true,
            _ => cmp_for_lookup(needle, candidate, self.date_system) == Some(0),
        }
    }

    pub(crate) fn find_first_exact(&self, needle: &LiteralValue) -> Option<usize> {
        if let Some(table) = self.exact_table() {
            if let Some(indices) = table.get_indices(needle, self.date_system) {
                for &idx in indices {
                    if self.exact_candidate_matches(needle, idx) {
                        return Some(idx);
                    }
                }
            }
            return None;
        }
        // Over-budget fallback when the derived exact hash table could not be admitted.
        let matcher = crate::builtins::lookup::lookup_utils::PreparedLookupMatcher::new(
            needle,
            false,
            self.date_system,
        );
        self.cell_values.iter().position(|v| matcher.matches(v))
    }

    pub(crate) fn find_last_exact(&self, needle: &LiteralValue) -> Option<usize> {
        if let Some(table) = self.exact_table() {
            if let Some(indices) = table.get_indices(needle, self.date_system) {
                for &idx in indices.iter().rev() {
                    if self.exact_candidate_matches(needle, idx) {
                        return Some(idx);
                    }
                }
            }
            return None;
        }
        let matcher = crate::builtins::lookup::lookup_utils::PreparedLookupMatcher::new(
            needle,
            false,
            self.date_system,
        );
        self.cell_values.iter().rposition(|v| matcher.matches(v))
    }

    /// Cached O(log N) approximate lookup (with O(1) amortized #283/#399 sortedness
    /// validation) sharing one projection per comparability class across all calls.
    pub(crate) fn find_approximate(&self, needle: &LiteralValue, mode: i32) -> Option<usize> {
        if (mode != 1 && mode != -1) || self.cell_values.is_empty() {
            return None;
        }
        match needle {
            LiteralValue::Number(_)
            | LiteralValue::Int(_)
            | LiteralValue::Boolean(_)
            | LiteralValue::Empty
            | LiteralValue::Date(_)
            | LiteralValue::DateTime(_)
            | LiteralValue::Time(_) => {
                let nn = value_to_f64_lenient(needle, self.date_system)?;
                let proj_opt = self
                    .approx_numeric
                    .get_or_init(|| {
                        let proj =
                            ApproxNumericProjection::build(&self.cell_values, self.date_system);
                        if self.try_charge_derived(proj.bytes) {
                            Some(proj)
                        } else {
                            None
                        }
                    })
                    .as_ref();
                if let Some(proj) = proj_opt {
                    proj.search(nn, mode)
                } else {
                    // Tight-budget fallback: single-pass over cell_values without caching.
                    let mut prev: Option<f64> = None;
                    let mut best: Option<usize> = None;
                    let mut found_exact_desc = false;
                    for (idx, cell) in self.cell_values.iter().enumerate() {
                        if matches!(cell, LiteralValue::Empty) {
                            continue;
                        }
                        let Some(val) = value_to_f64_lenient(cell, self.date_system) else {
                            continue;
                        };
                        if let Some(p) = prev {
                            let c = cmp_f64_lookup(p, val);
                            if (mode == 1 && c > 0) || (mode == -1 && c < 0) {
                                return None;
                            }
                        }
                        prev = Some(val);
                        if mode == 1 {
                            if cmp_f64_lookup(val, nn) <= 0 {
                                best = Some(idx);
                            }
                        } else if !found_exact_desc {
                            let c = cmp_f64_lookup(val, nn);
                            if c == 0 {
                                best = Some(idx);
                                found_exact_desc = true;
                            } else if c > 0 {
                                best = Some(idx);
                            }
                        }
                    }
                    best
                }
            }
            LiteralValue::Text(s) => {
                let proj_opt = self
                    .approx_text
                    .get_or_init(|| {
                        #[cfg(test)]
                        note_approx_text_path(|c| c.projection_builds += 1);
                        let proj =
                            ApproxTextProjection::build(&self.cell_values, self.budget.as_ref());
                        #[cfg(test)]
                        note_approx_text_path(|c| {
                            if proj.is_some() {
                                c.projection_admitted += 1;
                            } else {
                                c.projection_rejected += 1;
                            }
                        });
                        proj
                    })
                    .as_ref();
                if let Some(proj) = proj_opt {
                    #[cfg(test)]
                    note_approx_text_path(|c| c.projection_searches += 1);
                    proj.search(s, mode)
                } else {
                    #[cfg(test)]
                    note_approx_text_path(|c| c.indexed_fallbacks += 1);
                    // Tight-budget fallback: single-pass over cell_values using
                    // streaming ASCII comparisons and lazily reused key buffers.
                    let mut scratch = KeyScratch::default();
                    let mut needle_key: Option<Vec<u8>> = None;
                    let mut prev_text: Option<&str> = None;
                    let mut prev_key: Vec<u8> = Vec::new();
                    let mut curr_key: Vec<u8> = Vec::new();
                    let mut prev_key_valid = false;
                    let mut best: Option<usize> = None;
                    let mut found_exact_desc = false;
                    for (idx, cell) in self.cell_values.iter().enumerate() {
                        let LiteralValue::Text(cell_str) = cell else {
                            continue;
                        };
                        let mut curr_key_valid = false;
                        if let Some(prev) = prev_text {
                            let ord = match crate::text_collation::compare_ascii_opt(prev, cell_str)
                            {
                                Some(ord) => ord,
                                None => {
                                    if !prev_key_valid {
                                        write_sort_key(prev, &mut prev_key, &mut scratch);
                                    }
                                    write_sort_key(cell_str, &mut curr_key, &mut scratch);
                                    curr_key_valid = true;
                                    prev_key.as_slice().cmp(curr_key.as_slice())
                                }
                            };
                            if (mode == 1 && ord == std::cmp::Ordering::Greater)
                                || (mode == -1 && ord == std::cmp::Ordering::Less)
                            {
                                return None;
                            }
                        }
                        if mode == 1 {
                            let ord = match crate::text_collation::compare_ascii_opt(cell_str, s) {
                                Some(ord) => ord,
                                None => {
                                    if !curr_key_valid {
                                        write_sort_key(cell_str, &mut curr_key, &mut scratch);
                                        curr_key_valid = true;
                                    }
                                    let nk = needle_key.get_or_insert_with(|| {
                                        let mut buf = Vec::with_capacity(s.len());
                                        write_sort_key(s, &mut buf, &mut scratch);
                                        buf
                                    });
                                    curr_key.as_slice().cmp(nk.as_slice())
                                }
                            };
                            if ord != std::cmp::Ordering::Greater {
                                best = Some(idx);
                            }
                        } else if !found_exact_desc {
                            let ord = match crate::text_collation::compare_ascii_opt(cell_str, s) {
                                Some(ord) => ord,
                                None => {
                                    if !curr_key_valid {
                                        write_sort_key(cell_str, &mut curr_key, &mut scratch);
                                        curr_key_valid = true;
                                    }
                                    let nk = needle_key.get_or_insert_with(|| {
                                        let mut buf = Vec::with_capacity(s.len());
                                        write_sort_key(s, &mut buf, &mut scratch);
                                        buf
                                    });
                                    curr_key.as_slice().cmp(nk.as_slice())
                                }
                            };
                            match ord {
                                std::cmp::Ordering::Equal => {
                                    best = Some(idx);
                                    found_exact_desc = true;
                                }
                                std::cmp::Ordering::Greater => {
                                    best = Some(idx);
                                }
                                std::cmp::Ordering::Less => {}
                            }
                        }
                        prev_text = Some(cell_str.as_str());
                        if curr_key_valid {
                            std::mem::swap(&mut prev_key, &mut curr_key);
                            prev_key_valid = true;
                        } else {
                            prev_key_valid = false;
                        }
                    }
                    best
                }
            }
            _ => None,
        }
    }
}

#[cfg(test)]
fn retained_bytes(
    values: &[LiteralValue],
    entries: &FxHashMap<LookupHashKey, DuplicateIndices>,
) -> usize {
    // HashMap capacity excludes control bytes and vacant buckets. Round up to
    // the backing power-of-two bucket count; allocator bookkeeping is estimated.
    let buckets = if entries.capacity() == 0 {
        0
    } else {
        entries.capacity().saturating_add(1).next_power_of_two()
    };
    let mut bytes = values
        .len()
        .saturating_mul(std::mem::size_of::<LiteralValue>())
        .saturating_add(
            buckets.saturating_mul(std::mem::size_of::<(LookupHashKey, DuplicateIndices)>() + 1),
        )
        .saturating_add(256);
    for value in values {
        bytes = bytes.saturating_add(literal_payload_bytes(value));
    }
    for (key, indices) in entries {
        if let LookupHashKey::Text(text) = key {
            bytes = bytes.saturating_add(text.len());
        }
        if indices.all.spilled() {
            bytes = bytes.saturating_add(
                indices
                    .all
                    .capacity()
                    .saturating_mul(std::mem::size_of::<usize>()),
            );
        }
    }
    bytes
}

fn literal_payload_bytes(value: &LiteralValue) -> usize {
    match value {
        LiteralValue::Text(text) => text.capacity(),
        LiteralValue::Array(rows) => rows.iter().fold(
            rows.capacity()
                .saturating_mul(std::mem::size_of::<Vec<LiteralValue>>()),
            |bytes, row| {
                row.iter().fold(
                    bytes.saturating_add(
                        row.capacity()
                            .saturating_mul(std::mem::size_of::<LiteralValue>()),
                    ),
                    |bytes, value| bytes.saturating_add(literal_payload_bytes(value)),
                )
            },
        ),
        _ => 0,
    }
}

pub(crate) fn estimate_bytes(len: usize, entries: usize) -> usize {
    len.saturating_mul(std::mem::size_of::<LiteralValue>().saturating_add(8))
        .saturating_add(entries.saturating_mul(96))
        .saturating_add(256)
}

#[allow(clippy::large_enum_variant)]
pub(crate) enum BuildOutcome {
    Built(LookupIndex),
    ErrorInLookupAxis,
    Degenerate,
}

const LOOKUP_INDEX_BUILD_THRESHOLD: u32 = 3;
const CAP_REJECTED: u32 = u32::MAX;
const CALL_COUNT_PRUNE_LIMIT: usize = 4096;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LookupIndexCacheReport {
    pub(crate) builds: usize,
    pub(crate) hits: usize,
    pub(crate) misses: usize,
    pub(crate) skipped_volatile: usize,
    pub(crate) skipped_error: usize,
    pub(crate) skipped_tiny: usize,
    pub(crate) skipped_cap: usize,
    pub(crate) skipped_below_threshold: usize,
    pub(crate) bytes_in_cache: usize,
    pub(crate) entries_count: usize,
}

pub struct LookupIndexCache {
    inner: RwLock<FxHashMap<LookupIndexKey, Arc<LookupIndex>>>,
    call_counts: RwLock<FxHashMap<LookupIndexKey, u32>>,
    volatile_keys: RwLock<FxHashMap<LookupIndexKey, ()>>,
    build_threshold: u32,
    budget: Arc<CacheBudget>,
    max_bytes: usize,
    builds: AtomicUsize,
    hits: AtomicUsize,
    misses: AtomicUsize,
    skipped_volatile: AtomicUsize,
    skipped_error: AtomicUsize,
    skipped_tiny: AtomicUsize,
    skipped_cap: AtomicUsize,
    skipped_below_threshold: AtomicUsize,
    /// Program 3: builds in progress. Parallel members of a lookup family
    /// miss the cache together; one builds the index and the others wait
    /// for it instead of each building (and allocating) a copy.
    in_flight: std::sync::Mutex<FxHashMap<LookupIndexKey, Arc<BuildFlight>>>,
    /// Index builds started from `single_flight` (tests).
    #[cfg(test)]
    pub(crate) flights_built: AtomicUsize,
}

/// The outcome of one in-progress build, shared by the callers waiting on it.
pub(crate) type BuildFlight = std::sync::OnceLock<Option<Arc<LookupIndex>>>;

fn volatile_key(mut key: LookupIndexKey) -> LookupIndexKey {
    key.snapshot_id = 0;
    key
}

impl LookupIndexCache {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            inner: RwLock::new(FxHashMap::default()),
            call_counts: RwLock::new(FxHashMap::default()),
            volatile_keys: RwLock::new(FxHashMap::default()),
            build_threshold: LOOKUP_INDEX_BUILD_THRESHOLD,
            budget: Arc::new(CacheBudget::new(max_bytes)),
            max_bytes,
            builds: AtomicUsize::new(0),
            hits: AtomicUsize::new(0),
            misses: AtomicUsize::new(0),
            skipped_volatile: AtomicUsize::new(0),
            skipped_error: AtomicUsize::new(0),
            skipped_tiny: AtomicUsize::new(0),
            skipped_cap: AtomicUsize::new(0),
            skipped_below_threshold: AtomicUsize::new(0),
            in_flight: std::sync::Mutex::new(FxHashMap::default()),
            #[cfg(test)]
            flights_built: AtomicUsize::new(0),
        }
    }

    /// Run `build` once for `key` among concurrent callers: the first
    /// caller builds, the others block until it has finished and share its
    /// outcome.
    pub(crate) fn single_flight(
        &self,
        key: LookupIndexKey,
        build: impl FnOnce() -> Option<Arc<LookupIndex>>,
    ) -> Option<Arc<LookupIndex>> {
        let flight = {
            let Ok(mut guard) = self.in_flight.lock() else {
                return build();
            };
            Arc::clone(guard.entry(key).or_default())
        };
        let mut built = false;
        let outcome = flight
            .get_or_init(|| {
                built = true;
                build()
            })
            .clone();
        // A waiter's shared outcome is a cache hit (as a duplicate build
        // finding the entry in `insert_if_room` was).
        if !built && outcome.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        if let Ok(mut guard) = self.in_flight.lock()
            && guard.get(&key).is_some_and(|f| Arc::ptr_eq(f, &flight))
        {
            guard.remove(&key);
        }
        outcome
    }

    // Called only at an exclusive Engine mutation boundary, after all evaluation
    // workers have joined. No old-generation builder can race this reclamation.
    pub(crate) fn clear(&mut self) {
        self.inner
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        self.call_counts
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        self.volatile_keys
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        self.budget = Arc::new(CacheBudget::new(self.max_bytes));
        self.in_flight
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
    }

    pub(crate) fn get(&self, key: &LookupIndexKey) -> Option<Arc<LookupIndex>> {
        let found = self
            .inner
            .read()
            .ok()
            .and_then(|guard| guard.get(key).cloned());
        if found.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        found
    }

    /// A builder's re-check after its `get` missed: an entry published in
    /// between is a hit (no second miss is counted).
    pub(crate) fn recheck(&self, key: &LookupIndexKey) -> Option<Arc<LookupIndex>> {
        let found = self
            .inner
            .read()
            .ok()
            .and_then(|guard| guard.get(key).cloned());
        if found.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        found
    }

    pub(crate) fn should_build(&self, key: LookupIndexKey) -> bool {
        let Ok(mut guard) = self.call_counts.write() else {
            self.skipped_below_threshold.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        if guard.len() > CALL_COUNT_PRUNE_LIMIT {
            guard.retain(|existing_key, _| existing_key.snapshot_id == key.snapshot_id);
        }
        let count = guard.entry(key).or_insert(0);
        if *count == CAP_REJECTED {
            self.skipped_cap.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        *count = count.saturating_add(1).min(CAP_REJECTED - 1);
        if *count <= self.build_threshold {
            self.skipped_below_threshold.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    pub(crate) fn would_exceed_cap(&self, bytes: usize) -> bool {
        self.budget.load().saturating_add(bytes) > self.max_bytes
    }

    pub(crate) fn is_known_volatile(&self, key: &LookupIndexKey) -> bool {
        let volatile_key = volatile_key(*key);
        self.volatile_keys
            .read()
            .map(|guard| guard.contains_key(&volatile_key))
            .unwrap_or(false)
    }

    pub(crate) fn note_volatile_key(&self, key: LookupIndexKey) {
        if let Ok(mut guard) = self.volatile_keys.write() {
            if guard.len() > CALL_COUNT_PRUNE_LIMIT {
                guard.clear();
            }
            guard.insert(volatile_key(key), ());
        }
    }

    pub(crate) fn insert_if_room(
        &self,
        key: LookupIndexKey,
        mut index: LookupIndex,
    ) -> Option<Arc<LookupIndex>> {
        let bytes = index.bytes;
        if let Ok(mut guard) = self.inner.write() {
            if let Some(existing) = guard.get(&key) {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Some(existing.clone());
            }
            // Serialize duplicate detection, admission and accounting. The earlier
            // preflight estimate is only a hint and cannot reserve concurrent space.
            if !self.budget.try_charge(bytes) {
                self.skipped_cap.fetch_add(1, Ordering::Relaxed);
                // Actual payloads (especially text) can exceed the preflight
                // estimate. Do not rebuild and discard them on every later call.
                if let Ok(mut counts) = self.call_counts.write() {
                    counts.insert(key, CAP_REJECTED);
                }
                return None;
            }
            index.budget = Some(Arc::clone(&self.budget));
            let index = Arc::new(index);
            guard.insert(key, index.clone());
            self.builds.fetch_add(1, Ordering::Relaxed);
            Some(index)
        } else {
            None
        }
    }

    pub(crate) fn note_skipped_volatile(&self) {
        self.skipped_volatile.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_skipped_error(&self) {
        self.skipped_error.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_skipped_tiny(&self) {
        self.skipped_tiny.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_skipped_cap(&self) {
        self.skipped_cap.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn reset_counters(&self) {
        self.builds.store(0, Ordering::Relaxed);
        self.hits.store(0, Ordering::Relaxed);
        self.misses.store(0, Ordering::Relaxed);
        self.skipped_volatile.store(0, Ordering::Relaxed);
        self.skipped_error.store(0, Ordering::Relaxed);
        self.skipped_tiny.store(0, Ordering::Relaxed);
        self.skipped_cap.store(0, Ordering::Relaxed);
        self.skipped_below_threshold.store(0, Ordering::Relaxed);
    }

    pub(crate) fn report(&self) -> LookupIndexCacheReport {
        let guard = self.inner.read().ok();
        let entries_count = guard.as_ref().map_or(0, |guard| guard.len());
        LookupIndexCacheReport {
            builds: self.builds.load(Ordering::Relaxed),
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            skipped_volatile: self.skipped_volatile.load(Ordering::Relaxed),
            skipped_error: self.skipped_error.load(Ordering::Relaxed),
            skipped_tiny: self.skipped_tiny.load(Ordering::Relaxed),
            skipped_cap: self.skipped_cap.load(Ordering::Relaxed),
            skipped_below_threshold: self.skipped_below_threshold.load(Ordering::Relaxed),
            bytes_in_cache: self.budget.load(),
            entries_count,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveTime;

    fn key(col: u32) -> LookupIndexKey {
        LookupIndexKey {
            sheet_id: 0,
            start_row: 0,
            start_col: col,
            end_row: 128,
            end_col: col,
            axis: LookupAxis::ColumnInView(0),
            snapshot_id: 1,
        }
    }
    fn index(bytes: usize) -> LookupIndex {
        LookupIndex {
            len: 0,
            date_system: DateSystem::Excel1900,
            bytes,
            cell_values: Box::new([]),
            budget: None,
            exact: OnceLock::new(),
            approx_numeric: OnceLock::new(),
            approx_text: OnceLock::new(),
        }
    }

    #[test]
    fn numeric_keys_distribute_across_initial_buckets() {
        let buckets: std::collections::HashSet<_> = (1..=4096)
            .map(|i| {
                let mut hasher = rustc_hash::FxHasher::default();
                LookupHashKey::Number((i as f64).to_bits()).hash(&mut hasher);
                hasher.finish() & 8191
            })
            .collect();
        assert!(
            buckets.len() > 2048,
            "only {} initial buckets",
            buckets.len()
        );
    }

    /// #715: an exact lookup has one answer, whether the column is scanned
    /// (no index yet), read through the index's exact table (warmed), or
    /// scanned inside an index whose table did not fit the budget. The scan
    /// is the reference: its matcher is what an uncached lookup uses.
    #[test]
    fn exact_lookup_is_the_same_scanned_indexed_and_over_budget() {
        use crate::builtins::lookup::lookup_utils::PreparedLookupMatcher;
        let texts = [
            // Final sigma: lowercasing depends on the position in the word.
            "æ",
            "ΑΣ",
            "ας",
            "ασ",
            "ΑΣΑ",
            "ασα",
            "Σ",
            "σ",
            "ς",
            "ΟΔΟΣ",
            "οδος",
            "οδοσ",
            "ΟΣ ΟΣ",
            "ος ος",
            // Lowercase forms of another length.
            "İ",
            "i\u{307}",
            "I",
            "ı",
            "i",
            "ß",
            "ẞ",
            "SS",
            "ss",
            "ﬁ",
            "FI",
            "fi",
            "\u{212a}",
            "k",
            "K",
            "\u{212b}",
            "å",
            "Å",
            // Combining marks, apostrophes and hyphens, which ordering treats
            // specially and equality does not.
            "é",
            "e\u{301}",
            "É",
            "è",
            "＊",
            "*",
            "？",
            "?",
            "it's",
            "its",
            "IT'S",
            "co-op",
            "coop",
            "CO-OP",
            // Text that reads as a number.
            "NaN",
            "nan",
            "inf",
            "INF",
            "Infinity",
            "1e3",
            "1E3",
            "1000",
            "0",
            "",
            " ",
            "TRUE",
            "true",
        ];
        let mut cells: Vec<LiteralValue> = texts
            .iter()
            .map(|t| LiteralValue::Text((*t).to_string()))
            .collect();
        cells.extend([
            LiteralValue::Number(1000.0),
            LiteralValue::Boolean(true),
            LiteralValue::Empty,
            LiteralValue::Number(0.0),
            LiteralValue::Boolean(false),
            LiteralValue::Int(1),
        ]);
        // Every text again, so first and last differ.
        cells.extend(
            texts
                .iter()
                .rev()
                .map(|t| LiteralValue::Text(t.to_uppercase())),
        );
        let view = RangeView::from_owned_rows(
            cells.iter().map(|v| vec![v.clone()]).collect(),
            DateSystem::Excel1900,
        );
        let build = || {
            let BuildOutcome::Built(index) =
                LookupIndex::build(&view, LookupAxis::ColumnInView(0), DateSystem::Excel1900)
                    .unwrap()
            else {
                panic!("expected built index");
            };
            index
        };
        let indexed = build();
        assert!(indexed.exact_table().is_some());
        // Room for the cells, none for the exact table.
        let base = build();
        let cache = LookupIndexCache::new(base.bytes);
        let over_budget = cache
            .insert_if_room(key(0), base)
            .expect("the base index fits");
        assert!(over_budget.exact_table().is_none());

        let mut needles: Vec<LiteralValue> = Vec::new();
        for text in texts {
            for needle in [text.to_string(), text.to_uppercase(), text.to_lowercase()] {
                needles.push(LiteralValue::Text(needle));
            }
        }
        needles.extend([
            LiteralValue::Number(1000.0),
            LiteralValue::Number(0.0),
            LiteralValue::Int(1),
            LiteralValue::Empty,
            LiteralValue::Boolean(true),
            LiteralValue::Boolean(false),
        ]);
        for needle in &needles {
            let matcher = PreparedLookupMatcher::new(needle, false, DateSystem::Excel1900);
            let first = cells.iter().position(|cell| matcher.matches(cell));
            let last = cells.iter().rposition(|cell| matcher.matches(cell));
            for (path, index) in [("indexed", &indexed), ("over budget", &*over_budget)] {
                assert_eq!(
                    index.find_first_exact(needle),
                    first,
                    "{path} first {needle:?}"
                );
                assert_eq!(
                    index.find_last_exact(needle),
                    last,
                    "{path} last {needle:?}"
                );
            }
        }
        // The report's lookup: `ας` finds the cell `ΑΣ` (the second).
        let needle = LiteralValue::Text("ας".into());
        assert_eq!(indexed.find_first_exact(&needle), Some(1));
        assert_eq!(over_budget.find_first_exact(&needle), Some(1));
    }

    #[test]
    fn exact_index_selects_signed_zero_and_temporal_zero_duplicates() {
        assert_eq!(
            LookupHashKey::from_literal(&LiteralValue::Empty, DateSystem::Excel1900),
            None
        );
        assert_eq!(
            LookupHashKey::from_needle(&LiteralValue::Empty, DateSystem::Excel1900),
            Some(LookupHashKey::Number(0.0f64.to_bits()))
        );
        let midnight = LiteralValue::Time(NaiveTime::from_hms_opt(0, 0, 0).unwrap());
        let values = vec![
            LiteralValue::Empty,
            LiteralValue::Boolean(false),
            LiteralValue::Text("0".into()),
            LiteralValue::Number(-0.0),
            midnight.clone(),
            LiteralValue::Number(0.0),
            LiteralValue::Boolean(false),
            LiteralValue::Text("0".into()),
        ];
        let view = RangeView::from_owned_rows(
            values.into_iter().map(|value| vec![value]).collect(),
            DateSystem::Excel1900,
        );
        let BuildOutcome::Built(index) =
            LookupIndex::build(&view, LookupAxis::ColumnInView(0), DateSystem::Excel1900).unwrap()
        else {
            panic!("expected a lookup index");
        };

        assert_eq!(index.find_first_exact(&LiteralValue::Number(0.0)), Some(3));
        assert_eq!(index.find_last_exact(&LiteralValue::Number(-0.0)), Some(5));
        assert_eq!(index.find_first_exact(&midnight), Some(3));
        assert_eq!(index.find_last_exact(&midnight), Some(5));
        assert_eq!(index.find_first_exact(&LiteralValue::Empty), Some(3));
        assert_eq!(index.find_last_exact(&LiteralValue::Empty), Some(5));

        let temporal_only_view = RangeView::from_owned_rows(
            vec![
                vec![LiteralValue::Empty],
                vec![LiteralValue::Boolean(false)],
                vec![LiteralValue::Text("0".into())],
                vec![midnight],
            ],
            DateSystem::Excel1900,
        );
        let BuildOutcome::Built(temporal_only) = LookupIndex::build(
            &temporal_only_view,
            LookupAxis::ColumnInView(0),
            DateSystem::Excel1900,
        )
        .unwrap() else {
            panic!("expected a temporal lookup index");
        };
        assert_eq!(
            temporal_only.find_first_exact(&LiteralValue::Number(0.0)),
            Some(3)
        );
    }

    #[test]
    fn concurrent_admission_and_duplicate_races_obey_cap() {
        for duplicate in [false, true] {
            let mut cache = LookupIndexCache::new(if duplicate { 1024 } else { 4096 });
            let barrier = std::sync::Barrier::new(16);
            std::thread::scope(|scope| {
                let handles: Vec<_> = (0..16)
                    .map(|i| {
                        let cache = &cache;
                        let barrier = &barrier;
                        scope.spawn(move || {
                            barrier.wait();
                            cache.insert_if_room(key(if duplicate { 0 } else { i }), index(1024))
                        })
                    })
                    .collect();
                let admitted: Vec<_> = handles
                    .into_iter()
                    .filter_map(|h| h.join().unwrap())
                    .collect();
                assert_eq!(admitted.len(), if duplicate { 16 } else { 4 });
                if duplicate {
                    assert!(admitted.iter().all(|item| Arc::ptr_eq(item, &admitted[0])));
                }
            });
            let report = cache.report();
            assert_eq!(report.bytes_in_cache, cache.max_bytes);
            assert_eq!(report.builds, if duplicate { 1 } else { 4 });
            assert_eq!(report.entries_count, report.builds);
            assert_eq!(report.skipped_cap, if duplicate { 0 } else { 12 });
            cache.clear();
            assert_eq!(cache.report().bytes_in_cache, 0);
            assert_eq!(cache.report().entries_count, 0);
            assert!(cache.insert_if_room(key(0), index(1024)).is_some());
        }
    }

    #[test]
    fn retained_text_and_duplicate_heap_payloads_are_charged() {
        let mut entries = FxHashMap::default();
        let mut text = String::with_capacity(4096);
        text.push_str("LONG KEY");
        let values = [LiteralValue::Text(text)];
        let empty_bytes = retained_bytes(&[], &entries);
        assert_eq!(
            retained_bytes(&values, &entries) - empty_bytes,
            std::mem::size_of::<LiteralValue>() + 4096
        );
        let mut dups = DuplicateIndices::default();
        dups.all.extend(0..100);
        let heap_bytes = dups.all.capacity() * std::mem::size_of::<usize>();
        entries.insert(LookupHashKey::Text("long key".into()), dups);
        let charged = retained_bytes(&values, &entries);
        assert!(charged >= empty_bytes + 4096 + 8 + heap_bytes);
        entries
            .get_mut(&LookupHashKey::Text("long key".into()))
            .unwrap()
            .all = SmallVec::new();
        assert_eq!(charged - retained_bytes(&values, &entries), heap_bytes);
        let cache = LookupIndexCache::new(charged - 1);
        assert!(cache.insert_if_room(key(0), index(charged)).is_none());
    }

    #[test]
    fn derived_exact_and_approx_projections_respect_tight_budget_and_stay_accurate() {
        let rows: Vec<Vec<LiteralValue>> = (1..=128)
            .map(|i| vec![LiteralValue::Number(i as f64 * 10.0)])
            .collect();
        let view = RangeView::from_owned_rows(rows, DateSystem::Excel1900);
        let BuildOutcome::Built(built) =
            LookupIndex::build(&view, LookupAxis::ColumnInView(0), DateSystem::Excel1900).unwrap()
        else {
            panic!("expected built index");
        };
        let base_bytes = built.bytes;

        // Budget admits base cell_values, but leaves zero headroom for derived exact/approx tables.
        let cache = LookupIndexCache::new(base_bytes);
        let admitted = cache
            .insert_if_room(key(0), built)
            .expect("base index should fit");
        assert_eq!(cache.report().bytes_in_cache, base_bytes);

        // Fallback paths still return exact answers without exceeding max_bytes.
        assert_eq!(
            admitted.find_first_exact(&LiteralValue::Number(500.0)),
            Some(49)
        );
        assert_eq!(
            admitted.find_last_exact(&LiteralValue::Number(500.0)),
            Some(49)
        );
        assert_eq!(
            admitted.find_approximate(&LiteralValue::Number(505.0), 1),
            Some(49)
        );
        assert_eq!(
            admitted.find_approximate(&LiteralValue::Number(5.0), 1),
            None
        );
        assert!(
            cache.report().bytes_in_cache <= base_bytes,
            "derived projections exceeded budget: {:?}",
            cache.report()
        );
    }

    #[test]
    fn axis_visitors_and_lookup_index_honor_uniform_range_tails() {
        use crate::builtins::lookup::lookup_utils::approximate_search_in_view;

        // 2x2 numeric core extended to 1_048_576 x 4 via RangeTail:
        // col 0: [10, 20, 30, 30, ..., 30] (ascending)
        // col 1: [50, 40, 30, 30, ..., 30] (descending)
        // col 2 (right_tail + corner): [100, 200, 300, ..., 300] (ascending)
        let core_num = RangeView::from_owned_rows(
            vec![
                vec![LiteralValue::Number(10.0), LiteralValue::Number(50.0)],
                vec![LiteralValue::Number(20.0), LiteralValue::Number(40.0)],
            ],
            DateSystem::Excel1900,
        );
        let tailed_num = RangeView::from_core_and_tail(
            1_048_576,
            4,
            2,
            2,
            Arc::new(core_num.sheet().clone()),
            vec![LiteralValue::Number(100.0), LiteralValue::Number(200.0)],
            vec![LiteralValue::Number(30.0), LiteralValue::Number(30.0)],
            LiteralValue::Number(300.0),
            None,
            10_000_000,
        );

        // O(1) tail handling on 1M-row ascending numeric column (last tie is row 1_048_575).
        assert_eq!(
            approximate_search_in_view(
                &tailed_num,
                LookupAxis::ColumnInView(0),
                &LiteralValue::Number(30.0),
                1,
                DateSystem::Excel1900,
            )
            .unwrap(),
            Some(1_048_575)
        );
        assert_eq!(
            approximate_search_in_view(
                &tailed_num,
                LookupAxis::ColumnInView(0),
                &LiteralValue::Number(25.0),
                1,
                DateSystem::Excel1900,
            )
            .unwrap(),
            Some(1)
        );
        // Descending col 1: exact tie on 30 starts at row 2 (first occurrence), while 35 -> row 1.
        assert_eq!(
            approximate_search_in_view(
                &tailed_num,
                LookupAxis::ColumnInView(1),
                &LiteralValue::Number(30.0),
                -1,
                DateSystem::Excel1900,
            )
            .unwrap(),
            Some(2)
        );
        assert_eq!(
            approximate_search_in_view(
                &tailed_num,
                LookupAxis::ColumnInView(1),
                &LiteralValue::Number(35.0),
                -1,
                DateSystem::Excel1900,
            )
            .unwrap(),
            Some(1)
        );
        // Right + corner tail column (col 2): [100, 200, 300, ..., 300].
        assert_eq!(
            approximate_search_in_view(
                &tailed_num,
                LookupAxis::ColumnInView(2),
                &LiteralValue::Number(300.0),
                1,
                DateSystem::Excel1900,
            )
            .unwrap(),
            Some(1_048_575)
        );
        // Row 0 across core + right_tail: [10, 50, 100, 100].
        assert_eq!(
            approximate_search_in_view(
                &tailed_num,
                LookupAxis::RowInView(0),
                &LiteralValue::Number(100.0),
                1,
                DateSystem::Excel1900,
            )
            .unwrap(),
            Some(3)
        );
        // Row 5 (bottom_tail + corner): [30, 30, 300, 300].
        assert_eq!(
            approximate_search_in_view(
                &tailed_num,
                LookupAxis::RowInView(5),
                &LiteralValue::Number(50.0),
                1,
                DateSystem::Excel1900,
            )
            .unwrap(),
            Some(1)
        );

        // Small tailed text view verifying visit_axis_values, LookupIndex::build,
        // exact + approximate search, and visit_axis_approx_text parity.
        let core_text = RangeView::from_owned_rows(
            vec![
                vec![LiteralValue::Text("alpha".into())],
                vec![LiteralValue::Text("beta".into())],
            ],
            DateSystem::Excel1900,
        );
        let tailed_text = RangeView::from_core_and_tail(
            6,
            2,
            2,
            1,
            Arc::new(core_text.sheet().clone()),
            vec![
                LiteralValue::Text("x".into()),
                LiteralValue::Text("y".into()),
            ],
            vec![LiteralValue::Text("gamma".into())],
            LiteralValue::Text("z".into()),
            None,
            10_000_000,
        );

        let BuildOutcome::Built(idx) = LookupIndex::build(
            &tailed_text,
            LookupAxis::ColumnInView(0),
            DateSystem::Excel1900,
        )
        .unwrap() else {
            panic!("expected built index for tailed text view");
        };
        assert_eq!(idx.len, 6);
        assert_eq!(
            idx.find_first_exact(&LiteralValue::Text("GAMMA".into())),
            Some(2)
        );
        assert_eq!(
            idx.find_last_exact(&LiteralValue::Text("GAMMA".into())),
            Some(5)
        );
        assert_eq!(
            idx.find_approximate(&LiteralValue::Text("GAMMA".into()), 1),
            Some(5)
        );
        assert_eq!(
            approximate_search_in_view(
                &tailed_text,
                LookupAxis::ColumnInView(0),
                &LiteralValue::Text("GAMMA".into()),
                1,
                DateSystem::Excel1900,
            )
            .unwrap(),
            Some(5)
        );
        assert_eq!(
            approximate_search_in_view(
                &tailed_text,
                LookupAxis::ColumnInView(1),
                &LiteralValue::Text("Z".into()),
                1,
                DateSystem::Excel1900,
            )
            .unwrap(),
            Some(5)
        );
    }

    #[test]
    fn approximate_text_lookups_use_sort_order_while_exact_lookups_keep_narrow_keys() {
        use crate::builtins::lookup::lookup_utils::approximate_search_in_view;

        let axis = LookupAxis::ColumnInView(0);
        let system = DateSystem::Excel1900;
        let check = |needle: &str, mode, values: [&str; 3], expected| {
            let needle = LiteralValue::Text(needle.into());
            let view = RangeView::from_owned_rows(
                values
                    .into_iter()
                    .map(|s| vec![LiteralValue::Text(s.into())])
                    .collect(),
                system,
            );
            let build = || {
                let BuildOutcome::Built(index) = LookupIndex::build(&view, axis, system).unwrap()
                else {
                    panic!("expected built index");
                };
                index
            };
            let indexed = build();
            let base = build();
            let cache = LookupIndexCache::new(base.bytes);
            let fallback = cache.insert_if_room(key(0), base).unwrap();
            let streamed = approximate_search_in_view(&view, axis, &needle, mode, system).unwrap();
            assert_eq!(streamed, expected, "{values:?}, mode {mode}");
            for index in [&indexed, fallback.as_ref()] {
                assert_eq!(
                    index.find_approximate(&needle, mode),
                    expected,
                    "{values:?}, mode {mode}"
                );
                assert_eq!(index.find_first_exact(&needle), None);
            }
            assert!(indexed.approx_text.get().unwrap().is_some());
            assert!(fallback.approx_text.get().unwrap().is_none());
        };
        for (spelling, needle) in [("ﬁx", "fix"), ("ß", "ss"), ("e\u{301}", "é")] {
            check(needle, 1, [spelling, spelling, "z"], Some(1));
            check(needle, -1, ["z", spelling, spelling], Some(1));
            check(needle, 1, ["z", spelling, spelling], None);
            check(needle, -1, [spelling, spelling, "z"], None);
        }
        check("a1", 1, ["a?", "a~*", "a²"], Some(1));
        check("è", 1, ["e", "é", "ê"], Some(1));
    }

    #[test]
    fn approx_text_projection_matches_uncached_on_mixed_numeric_text_ranges() {
        use crate::builtins::lookup::core::binary_search_match;
        use crate::builtins::lookup::lookup_utils::approximate_search_in_view;

        let check_all_four_paths = |label: &str,
                                    values: Vec<LiteralValue>,
                                    mode: i32,
                                    needles: &[&str]| {
            let view = RangeView::from_owned_rows(
                values.iter().cloned().map(|v| vec![v]).collect(),
                DateSystem::Excel1900,
            );
            let build = || {
                let BuildOutcome::Built(idx) =
                    LookupIndex::build(&view, LookupAxis::ColumnInView(0), DateSystem::Excel1900)
                        .unwrap()
                else {
                    panic!("{label}: expected built index");
                };
                idx
            };
            let proj_idx = build();
            let fb_base = build();
            let fb_cache = LookupIndexCache::new(fb_base.bytes);
            let fb_idx = fb_cache
                .insert_if_room(key(0), fb_base)
                .expect("base index fits");

            for &needle_str in needles {
                let needle = LiteralValue::Text(needle_str.into());
                let via_array =
                    binary_search_match(&values, &needle, mode, DateSystem::Excel1900).unwrap();
                let via_streamed = approximate_search_in_view(
                    &view,
                    LookupAxis::ColumnInView(0),
                    &needle,
                    mode,
                    DateSystem::Excel1900,
                )
                .unwrap();
                let via_proj = proj_idx.find_approximate(&needle, mode);
                let via_fallback = fb_idx.find_approximate(&needle, mode);
                assert_eq!(
                    via_streamed, via_array,
                    "{label} mode={mode} needle={needle_str:?}: streamed vs array"
                );
                assert_eq!(
                    via_proj, via_array,
                    "{label} mode={mode} needle={needle_str:?}: projection vs array"
                );
                assert_eq!(
                    via_fallback, via_array,
                    "{label} mode={mode} needle={needle_str:?}: fallback vs array"
                );
            }
        };

        // Pure text sorted ascending in Excel's order (symbols, digits, hyphens, accents).
        let pure_text = [
            LiteralValue::Text("a_1".into()),
            LiteralValue::Text("a1".into()),
            LiteralValue::Text("aa".into()),
            LiteralValue::Text("ab".into()),
            LiteralValue::Text("a-b".into()),
            LiteralValue::Text("ac".into()),
            LiteralValue::Text("e".into()),
            LiteralValue::Text("é".into()),
            LiteralValue::Text("f".into()),
        ];
        let pure_proj = ApproxTextProjection::build(&pure_text, None).unwrap();
        assert!(pure_proj.sorted_asc);
        assert!(!pure_proj.sorted_desc);

        // Numeric-ordered text ["2", "3", "4", "10", "z"] is NOT sorted in Excel text order
        // because "10" < "2".
        let numeric_ordered_text = vec![
            LiteralValue::Text("2".into()),
            LiteralValue::Text("3".into()),
            LiteralValue::Text("4".into()),
            LiteralValue::Text("10".into()),
            LiteralValue::Text("z".into()),
        ];
        let unsorted_proj = ApproxTextProjection::build(&numeric_ordered_text, None).unwrap();
        assert!(!unsorted_proj.sorted_asc);
        assert!(!unsorted_proj.sorted_desc);
        check_all_four_paths(
            "unsorted_numeric_text_asc",
            numeric_ordered_text,
            1,
            &["1", "1a", "2", "3", "5", "10", "10a", "z", "zz"],
        );

        // Excel-text-sorted mixed range with numbers/blanks interspersed, symbols, digits,
        // hyphens, apostrophes, and accents.
        let asc_sorted = vec![
            LiteralValue::Text("_sym".into()),
            LiteralValue::Number(100.0),
            LiteralValue::Text("10".into()),
            LiteralValue::Text("2".into()),
            LiteralValue::Empty,
            LiteralValue::Text("3".into()),
            LiteralValue::Text("a_1".into()),
            LiteralValue::Text("a1".into()),
            LiteralValue::Text("aa".into()),
            LiteralValue::Text("ab".into()),
            LiteralValue::Text("a'b".into()),
            LiteralValue::Text("a-b".into()),
            LiteralValue::Text("ac".into()),
            LiteralValue::Text("e".into()),
            LiteralValue::Text("é".into()),
            LiteralValue::Text("f".into()),
            LiteralValue::Text("z".into()),
        ];
        let asc_proj = ApproxTextProjection::build(&asc_sorted, None).unwrap();
        assert!(asc_proj.sorted_asc);
        assert!(!asc_proj.sorted_desc);
        let needles = [
            "!", "_sym", "1", "10", "1a", "2", "5", "a_0", "a_1", "a1", "a-b", "a'b", "ab", "ac",
            "e", "e-a", "é", "è", "f", "z", "zz",
        ];
        check_all_four_paths("excel_text_asc", asc_sorted.clone(), 1, &needles);

        let desc_sorted: Vec<LiteralValue> = asc_sorted.into_iter().rev().collect();
        let desc_proj = ApproxTextProjection::build(&desc_sorted, None).unwrap();
        assert!(!desc_proj.sorted_asc);
        assert!(desc_proj.sorted_desc);
        check_all_four_paths("excel_text_desc", desc_sorted, -1, &needles);

        // Unsorted descending numeric-text mirror returns None across all four paths.
        let desc_unsorted = vec![
            LiteralValue::Text("z".into()),
            LiteralValue::Text("20".into()),
            LiteralValue::Text("10".into()),
            LiteralValue::Text("4".into()),
            LiteralValue::Text("3".into()),
            LiteralValue::Text("2".into()),
            LiteralValue::Text("0".into()),
        ];
        check_all_four_paths(
            "unsorted_numeric_text_desc",
            desc_unsorted,
            -1,
            &["zz", "z", "20", "15", "10", "1a", "3", "0", "-1"],
        );
    }

    #[test]
    fn sparse_axis_under_small_budget_is_refused_without_allocating_positions() {
        use crate::engine::authority::tests::alloc::measure;

        let mut cells = vec![LiteralValue::Empty; 50_000];
        for i in 0..500 {
            cells[i * 100] = LiteralValue::Text(format!("item_{i:04}"));
        }
        // Budget smaller than slots + positions for 500 text cells.
        let budget = Arc::new(CacheBudget::new(128));
        let (proj, used) = measure(None, || ApproxTextProjection::build(&cells, Some(&budget)));
        assert!(proj.is_none());
        assert_eq!(used.allocs, 0, "positions/slots must not be allocated");
        assert_eq!(used.peak, 0);
        assert_eq!(used.net, 0);
        assert_eq!(budget.load(), 0);
    }

    #[test]
    fn oversized_cell_is_refused_with_nothing_kept() {
        use crate::engine::authority::tests::alloc::measure;

        for (label, huge) in [
            ("ascii", "a".repeat(200_000)),
            ("non_ascii", "É".repeat(50_000)),
        ] {
            let mut cells: Vec<LiteralValue> = (0..16)
                .map(|i| LiteralValue::Text(format!("k{i:02}")))
                .collect();
            cells.push(LiteralValue::Text(huge));
            let budget = Arc::new(CacheBudget::new(64 * 1024));
            let (proj, used) = measure(None, || ApproxTextProjection::build(&cells, Some(&budget)));
            assert!(proj.is_none(), "{label}");
            assert_eq!(used.net, 0, "{label}: partial buffers must not be kept");
            assert_eq!(budget.load(), 0, "{label}: budget must return to 0");
        }
    }

    #[test]
    fn projection_fitting_only_without_chunk_rounding_is_admitted() {
        let cells: Vec<LiteralValue> = (0..100)
            .map(|i| {
                if i % 5 == 0 {
                    LiteralValue::Text(format!("ÉLÈVE_{i:03}"))
                } else {
                    LiteralValue::Text(format!("row_{i:03}"))
                }
            })
            .collect();
        let unbudgeted = ApproxTextProjection::build(&cells, None).unwrap();
        let exact_bytes = unbudgeted.bytes;
        assert!(
            exact_bytes < PROJECTION_RESERVE_CHUNK,
            "fixture must be smaller than one 64 KiB reserve chunk"
        );

        let exact_budget = Arc::new(CacheBudget::new(exact_bytes));
        let admitted = ApproxTextProjection::build(&cells, Some(&exact_budget));
        assert!(
            admitted.is_some(),
            "exact-fit projection below chunk size must be admitted"
        );
        assert_eq!(exact_budget.load(), exact_bytes);

        let one_short = Arc::new(CacheBudget::new(exact_bytes - 1));
        assert!(ApproxTextProjection::build(&cells, Some(&one_short)).is_none());
        assert_eq!(one_short.load(), 0);

        // Single text cell larger than PROJECTION_RESERVE_CHUNK also fits at exact budget.
        let large_cells = [
            LiteralValue::Text("a".repeat(70_000)),
            LiteralValue::Text("b".repeat(100)),
        ];
        let large_exact = ApproxTextProjection::build(&large_cells, None)
            .unwrap()
            .bytes;
        let large_budget = Arc::new(CacheBudget::new(large_exact));
        assert!(ApproxTextProjection::build(&large_cells, Some(&large_budget)).is_some());
        assert_eq!(large_budget.load(), large_exact);

        let large_short = Arc::new(CacheBudget::new(large_exact - 1));
        assert!(ApproxTextProjection::build(&large_cells, Some(&large_short)).is_none());
        assert_eq!(large_short.load(), 0);
    }

    #[test]
    fn early_return_and_caught_panic_after_charging_leave_budget_unchanged() {
        use crate::engine::authority::tests::alloc::measure;

        let budget = Arc::new(CacheBudget::new(512 * 1024));
        assert!(budget.try_charge(1024));
        let initial = budget.load();

        // Direct BudgetReservation early return via `?` and panic unwind.
        let early = || -> Result<(), ()> {
            let mut res = BudgetReservation::new(Some(&budget));
            assert!(res.try_reserve(4096));
            assert_eq!(budget.load(), initial + 4096);
            Err(())?;
            Ok(())
        };
        assert!(early().is_err());
        assert_eq!(budget.load(), initial);

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut res = BudgetReservation::new(Some(&budget));
            assert!(res.try_reserve(8192));
            assert_eq!(budget.load(), initial + 8192);
            panic!("simulated unwind after charging");
        }));
        assert!(panicked.is_err());
        assert_eq!(budget.load(), initial);

        // Inside ApproxTextProjection::build_with_observer after slots, positions,
        // and the first chunk have been reserved.
        let mut cells = Vec::with_capacity(64);
        for i in 0..32 {
            cells.push(LiteralValue::Empty);
            cells.push(LiteralValue::Text(format!("val_{i:03}_payload")));
        }

        let (proj, used_early) = measure(None, || {
            ApproxTextProjection::build_with_observer(&cells, Some(&budget), |built| {
                if built == 10 {
                    assert!(budget.load() > initial);
                    false
                } else {
                    true
                }
            })
        });
        assert!(proj.is_none());
        assert_eq!(budget.load(), initial);
        assert_eq!(used_early.net, 0);

        // Use `resume_unwind` with a zero-sized payload so Rust unwinds every
        // drop guard (partial buffers + `BudgetReservation`) without invoking
        // the test harness panic hook, which allocates into the stdout buffer.
        let (panicked, used_panic) = measure(None, || {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = ApproxTextProjection::build_with_observer(&cells, Some(&budget), |built| {
                    if built == 10 {
                        assert!(budget.load() > initial);
                        std::panic::resume_unwind(Box::new(()));
                    }
                    true
                });
            }))
            .is_err()
        });
        assert!(panicked);
        assert_eq!(budget.load(), initial);
        assert_eq!(used_panic.net, 0);
    }

    #[test]
    fn concurrent_projection_builds_never_exceed_budget_and_match_admitted_sum() {
        // 64 cells * 512 B = 32 KiB text + 1 KiB slots (~33 KiB per projection).
        // With 16 threads and max_bytes = 5.5x single (~181 KiB), all 16 slots
        // together take only 16 KiB, leaving >2 full 64 KiB chunks so concurrent
        // builders contend sharply without all 16 starving on slots alone.
        let pad = "x".repeat(500);
        let cells: Vec<LiteralValue> = (0..64)
            .map(|i| LiteralValue::Text(format!("key_{i:04}_{pad}")))
            .collect();
        let single_bytes = ApproxTextProjection::build(&cells, None).unwrap().bytes;
        let max_bytes = single_bytes * 5 + single_bytes / 2;
        let budget = Arc::new(CacheBudget::new(max_bytes));
        let barrier = std::sync::Barrier::new(16);

        let admitted_bytes: Vec<usize> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..16)
                .map(|_| {
                    let cells = &cells;
                    let budget = Arc::clone(&budget);
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        let proj =
                            ApproxTextProjection::build_with_observer(cells, Some(&budget), |_| {
                                assert!(
                                    budget.load() <= max_bytes,
                                    "budget exceeded max_bytes during concurrent build"
                                );
                                true
                            });
                        proj.map(|p| p.bytes)
                    })
                })
                .collect();
            handles
                .into_iter()
                .filter_map(|h| h.join().unwrap())
                .collect()
        });

        assert!(
            (1..=5).contains(&admitted_bytes.len()),
            "expected partial admission in 1..=5 under contention, got {}",
            admitted_bytes.len()
        );
        let sum: usize = admitted_bytes.iter().sum();
        assert_eq!(budget.load(), sum);
        assert!(budget.load() <= max_bytes);
    }

    #[test]
    fn deterministic_second_builder_falls_back_when_budget_exhausted() {
        let build_idx = |prefix: &str| {
            let rows: Vec<Vec<LiteralValue>> = (0..100)
                .map(|i| vec![LiteralValue::Text(format!("{prefix}_{i:03}"))])
                .collect();
            let view = RangeView::from_owned_rows(rows, DateSystem::Excel1900);
            let BuildOutcome::Built(idx) =
                LookupIndex::build(&view, LookupAxis::ColumnInView(0), DateSystem::Excel1900)
                    .unwrap()
            else {
                panic!("expected built index");
            };
            let proj_bytes = ApproxTextProjection::build(&idx.cell_values, None)
                .unwrap()
                .bytes;
            (idx, proj_bytes)
        };

        let (idx1, proj1_bytes) = build_idx("alpha");
        let (idx2, proj2_bytes) = build_idx("beta");
        let base_total = idx1.bytes + idx2.bytes;
        let max_bytes = base_total + proj1_bytes + (proj2_bytes / 2);

        let cache = LookupIndexCache::new(max_bytes);
        let a1 = cache.insert_if_room(key(0), idx1).expect("idx1 fits");
        let a2 = cache.insert_if_room(key(1), idx2).expect("idx2 fits");
        assert_eq!(cache.report().bytes_in_cache, base_total);

        // First builder is admitted.
        let _ = take_approx_text_path_counts();
        assert_eq!(
            a1.find_approximate(&LiteralValue::Text("alpha_050".into()), 1),
            Some(50)
        );
        let c1 = take_approx_text_path_counts();
        assert_eq!(c1.projection_builds, 1);
        assert_eq!(c1.projection_admitted, 1);
        assert_eq!(c1.projection_rejected, 0);
        assert_eq!(c1.projection_searches, 1);
        assert_eq!(c1.indexed_fallbacks, 0);
        assert_eq!(cache.report().bytes_in_cache, base_total + proj1_bytes);

        // Second builder no longer fits and falls back deterministically.
        assert_eq!(
            a2.find_approximate(&LiteralValue::Text("beta_050".into()), 1),
            Some(50)
        );
        let c2 = take_approx_text_path_counts();
        assert_eq!(c2.projection_builds, 1);
        assert_eq!(c2.projection_admitted, 0);
        assert_eq!(c2.projection_rejected, 1);
        assert_eq!(c2.projection_searches, 0);
        assert_eq!(c2.indexed_fallbacks, 1);
        assert_eq!(cache.report().bytes_in_cache, base_total + proj1_bytes);

        // Subsequent search on idx2 reuses the cached refusal without rebuilding.
        assert_eq!(
            a2.find_approximate(&LiteralValue::Text("beta_075".into()), 1),
            Some(75)
        );
        let c3 = take_approx_text_path_counts();
        assert_eq!(c3.projection_builds, 0);
        assert_eq!(c3.indexed_fallbacks, 1);
    }

    #[test]
    fn retained_projection_bytes_equal_requested_layouts_apart_from_peak() {
        use crate::engine::authority::tests::alloc::measure;

        let dense: Vec<LiteralValue> = (0..128)
            .map(|i| match i % 4 {
                0 => LiteralValue::Text(format!("ASCII_{i:03}")),
                1 => LiteralValue::Text(format!("lower_{i:03}")),
                2 => LiteralValue::Text(format!("ÉCOLE_{i:03}")),
                _ => LiteralValue::Text(String::new()),
            })
            .collect();
        let mut sparse = Vec::with_capacity(256);
        for (i, cell) in dense.iter().enumerate() {
            sparse.push(cell.clone());
            sparse.push(if i % 2 == 0 {
                LiteralValue::Empty
            } else {
                LiteralValue::Number(i as f64)
            });
        }

        for (label, cells) in [("dense", &dense), ("sparse", &sparse)] {
            let budget = Arc::new(CacheBudget::new(1024 * 1024));
            let (proj, used) = measure(None, || ApproxTextProjection::build(cells, Some(&budget)));
            let proj = proj.expect("projection should fit");
            assert_eq!(
                used.net, proj.bytes as i64,
                "{label}: retained bytes must equal requested layouts"
            );
            assert_eq!(budget.load(), proj.bytes, "{label}: budget charge mismatch");
            assert!(
                used.peak >= used.net,
                "{label}: peak {} must be >= retained {}",
                used.peak,
                used.net
            );
            drop(proj);
        }
    }

    #[test]
    fn final_sigma_matches_on_all_four_paths() {
        use crate::builtins::lookup::core::binary_search_match;
        use crate::builtins::lookup::lookup_utils::approximate_search_in_view;

        // Excel treats σ (U+03C3) and ς (U+03C2) as equal, so `ΑΣ001`..`ΑΣ065`
        // match `αςNNN` at the same positions across array, streamed, projection,
        // and over-budget indexed fallback paths.
        let values: Vec<LiteralValue> = (1..=65)
            .map(|i| LiteralValue::Text(format!("ΑΣ{i:03}")))
            .collect();
        let rows: Vec<Vec<LiteralValue>> = values.iter().cloned().map(|v| vec![v]).collect();
        let view = RangeView::from_owned_rows(rows, DateSystem::Excel1900);
        let build = || {
            let BuildOutcome::Built(idx) =
                LookupIndex::build(&view, LookupAxis::ColumnInView(0), DateSystem::Excel1900)
                    .unwrap()
            else {
                panic!("expected built index");
            };
            idx
        };

        let admitted_idx = build();
        let fallback_base = build();
        let fallback_cache = LookupIndexCache::new(fallback_base.bytes);
        let fallback_idx = fallback_cache
            .insert_if_room(key(0), fallback_base)
            .expect("base index fits");

        let cases = [("ας001", Some(0)), ("ας033", Some(32)), ("ας065", Some(64))];
        for (needle_str, want) in cases {
            let needle = LiteralValue::Text(needle_str.into());
            assert_eq!(
                binary_search_match(&values, &needle, 1, DateSystem::Excel1900).unwrap(),
                want,
                "array path mismatch for {needle_str}"
            );
            assert_eq!(
                approximate_search_in_view(
                    &view,
                    LookupAxis::ColumnInView(0),
                    &needle,
                    1,
                    DateSystem::Excel1900,
                )
                .unwrap(),
                want,
                "streamed path mismatch for {needle_str}"
            );
        }

        let _ = take_approx_text_path_counts();
        for (needle_str, want) in cases {
            assert_eq!(
                admitted_idx.find_approximate(&LiteralValue::Text(needle_str.into()), 1),
                want,
                "admitted projection mismatch for {needle_str}"
            );
        }
        let c_admitted = take_approx_text_path_counts();
        assert_eq!(c_admitted.projection_admitted, 1);
        assert_eq!(c_admitted.projection_searches, 3);
        assert_eq!(c_admitted.indexed_fallbacks, 0);

        for (needle_str, want) in cases {
            assert_eq!(
                fallback_idx.find_approximate(&LiteralValue::Text(needle_str.into()), 1),
                want,
                "forced indexed fallback mismatch for {needle_str}"
            );
        }
        let c_fallback = take_approx_text_path_counts();
        assert_eq!(c_fallback.projection_rejected, 1);
        assert_eq!(c_fallback.projection_searches, 0);
        assert_eq!(c_fallback.indexed_fallbacks, 3);
    }

    #[test]
    fn streamed_and_fallback_search_4096_cells_allocates_same_as_64() {
        use crate::builtins::lookup::lookup_utils::approximate_search_in_view;
        use crate::engine::authority::tests::alloc::measure;

        let make_fixture = |n: usize, kind: &str| {
            let rows: Vec<Vec<LiteralValue>> = (0..n)
                .map(|i| {
                    let s = match kind {
                        "ascii" => format!("k{i:04}"),
                        "codes" => format!("AB-{i:07}"),
                        "accented_hyphen" => format!("é-k{i:04}"),
                        _ => unreachable!(),
                    };
                    vec![LiteralValue::Text(s)]
                })
                .collect();
            let view = RangeView::from_owned_rows(rows, DateSystem::Excel1900);
            let BuildOutcome::Built(base) =
                LookupIndex::build(&view, LookupAxis::ColumnInView(0), DateSystem::Excel1900)
                    .unwrap()
            else {
                panic!("expected built index");
            };
            let cache = LookupIndexCache::new(base.bytes);
            let fb_idx = cache.insert_if_room(key(0), base).expect("base fits");
            (view, fb_idx)
        };

        for (label, needle_str) in [
            ("ascii", "k0050"),
            ("codes", "AB-0000050"),
            ("accented_hyphen", "é-k0050"),
        ] {
            let (view64, fb64) = make_fixture(64, label);
            let (view4096, fb4096) = make_fixture(4096, label);
            let needle = LiteralValue::Text(needle_str.into());

            let (r64, u64_stream) = measure(None, || {
                approximate_search_in_view(
                    &view64,
                    LookupAxis::ColumnInView(0),
                    &needle,
                    1,
                    DateSystem::Excel1900,
                )
                .unwrap()
            });
            let (r4096, u4096_stream) = measure(None, || {
                approximate_search_in_view(
                    &view4096,
                    LookupAxis::ColumnInView(0),
                    &needle,
                    1,
                    DateSystem::Excel1900,
                )
                .unwrap()
            });
            assert_eq!(r64, Some(50), "{label} streamed 64");
            assert_eq!(r4096, Some(50), "{label} streamed 4096");
            assert_eq!(
                u4096_stream.allocs, u64_stream.allocs,
                "{label}: streamed search over 4096 cells must allocate no more often than over 64 (4096={}, 64={})",
                u4096_stream.allocs, u64_stream.allocs
            );

            let (f64_res, u64_fb) = measure(None, || fb64.find_approximate(&needle, 1));
            let (f4096_res, u4096_fb) = measure(None, || fb4096.find_approximate(&needle, 1));
            assert_eq!(f64_res, Some(50), "{label} fallback 64");
            assert_eq!(f4096_res, Some(50), "{label} fallback 4096");
            assert_eq!(
                u4096_fb.allocs, u64_fb.allocs,
                "{label}: over-budget fallback over 4096 cells must allocate no more often than over 64 (4096={}, 64={})",
                u4096_fb.allocs, u64_fb.allocs
            );
            if label != "accented_hyphen" {
                assert_eq!(
                    u4096_fb.allocs, 0,
                    "{label}: ASCII/codes over-budget fallback must not allocate"
                );
            }
        }
    }

    #[test]
    fn warm_projection_search_does_not_allocate_for_short_needles() {
        use crate::engine::authority::tests::alloc::measure;

        for (label, rows, needle) in [
            (
                "ascii",
                (0..128)
                    .map(|i| LiteralValue::Text(format!("Item {i:07} Bx")))
                    .collect::<Vec<_>>(),
                "Item 0000064 Bx",
            ),
            (
                "codes",
                (0..128)
                    .map(|i| LiteralValue::Text(format!("AB-{i:07}")))
                    .collect::<Vec<_>>(),
                "AB-0000064",
            ),
            (
                "names",
                (0..128)
                    .map(|i| LiteralValue::Text(format!("n{i:07} Émilie Lefèvre")))
                    .collect::<Vec<_>>(),
                "n0000064 Émilie Lefèvre",
            ),
        ] {
            let proj = ApproxTextProjection::build(&rows, None).unwrap();
            let (found, used) = measure(None, || proj.search(needle, 1));
            assert_eq!(found, Some(64), "{label}");
            assert_eq!(
                used.allocs, 0,
                "{label}: warm projection search should not allocate for short needle"
            );
        }
    }

    #[test]
    fn arena_offset_overflow_is_refused_and_releases_budget() {
        use crate::engine::authority::tests::alloc::measure;

        let rows: Vec<LiteralValue> = (0..32)
            .map(|i| LiteralValue::Text(format!("AB-{i:07}")))
            .collect();
        let budget = Arc::new(CacheBudget::new(1024 * 1024));
        // Limit smaller than total arena bytes (32 * 19 = 608) simulates u32 offset overflow.
        let (proj, used) = measure(None, || {
            ApproxTextProjection::build_with_observer_and_limit(
                &rows,
                Some(&budget),
                256,
                |_, _, _| true,
            )
        });
        assert!(proj.is_none());
        assert_eq!(budget.load(), 0, "budget must return to 0 on overflow");
        assert_eq!(used.net, 0, "no heap bytes may be leaked on overflow");
    }

    #[test]
    fn flat_key_arena_avoids_per_cell_allocations() {
        use crate::engine::authority::tests::alloc::measure;

        let rows: Vec<LiteralValue> = (0..4096)
            .map(|i| LiteralValue::Text(format!("AB-{i:07}")))
            .collect();
        let (proj, used) = measure(None, || ApproxTextProjection::build(&rows, None).unwrap());
        assert_eq!(proj.search("AB-0002048", 1), Some(2048));
        // Flat arena + offsets grows logarithmically instead of 1 Box per cell.
        assert!(
            used.allocs < 40,
            "expected flat arena to avoid per-cell allocations, got {} allocs for 4096 rows",
            used.allocs
        );
        // Kept bytes for AB-0000001 (19 B key + 4 B u32 offset = 23 B/cell) stay
        // below Box<str> (16 B fat ptr + 10 B text = 26 B/cell).
        assert_eq!(proj.bytes, 4096 * 19 + 4097 * 4);
    }

    #[test]
    fn arena_build_live_capacity_never_exceeds_reserved_or_budget() {
        use crate::engine::authority::tests::alloc::measure;

        // Skewed two-cell fixtures that previously triggered 2x geometric arena
        // doubling (60,012 B against a 30,112 B budget; 140,012 B against 70,112 B).
        let skewed_30k = vec![
            LiteralValue::Text("a".repeat(30_000)),
            LiteralValue::Text("b".repeat(100)),
        ];
        let skewed_70k = vec![
            LiteralValue::Text("a".repeat(70_000)),
            LiteralValue::Text("b".repeat(100)),
        ];
        // Dense and sparse multi-cell fixtures with short (100 B) keys so the
        // single unreserved key_buf scratch is tiny and counting-allocator peak
        // directly proves arena capacity never doubled past the tight budget.
        let pad = "x".repeat(92);
        let dense_1k: Vec<LiteralValue> = (0..1_000)
            .map(|i| LiteralValue::Text(format!("k{i:06}_{pad}")))
            .collect();
        let mut sparse_1k = Vec::with_capacity(2_000);
        for (i, cell) in dense_1k.iter().enumerate() {
            sparse_1k.push(cell.clone());
            sparse_1k.push(if i % 2 == 0 {
                LiteralValue::Empty
            } else {
                LiteralValue::Number(i as f64)
            });
        }

        for (label, cells, max_key_scratch) in [
            ("skewed_30k", &skewed_30k, 30_000usize),
            ("skewed_70k", &skewed_70k, 70_000usize),
            ("dense_1k", &dense_1k, 256usize),
            ("sparse_1k", &sparse_1k, 256usize),
        ] {
            let exact_bytes = ApproxTextProjection::build(cells, None)
                .expect("unbudgeted build succeeds")
                .bytes;

            // Exact-fit, tight (+1 KiB), and loose (4x) budgets all admit,
            // keep live capacity <= reserved <= max_bytes on every step, and
            // shrink + refund unused capacity back to exact_bytes on commit.
            for (mode, cap) in [
                ("exact", exact_bytes),
                ("tight", exact_bytes + 1024),
                ("loose", exact_bytes * 4),
            ] {
                let budget = Arc::new(CacheBudget::new(cap));
                let mut peak_live_cap = 0usize;
                let (proj, used) = measure(None, || {
                    ApproxTextProjection::build_with_capacity_observer(
                        cells,
                        Some(&budget),
                        |_built, live_cap, reserved| {
                            assert!(
                                live_cap <= reserved,
                                "{label}/{mode}: live capacity {live_cap} exceeded reserved {reserved}"
                            );
                            assert!(
                                reserved <= cap,
                                "{label}/{mode}: reserved {reserved} exceeded budget {cap}"
                            );
                            assert!(
                                budget.load() <= cap,
                                "{label}/{mode}: budget load {} exceeded cap {cap}",
                                budget.load()
                            );
                            peak_live_cap = peak_live_cap.max(live_cap);
                            true
                        },
                    )
                });
                let proj = proj.unwrap_or_else(|| panic!("{label}/{mode} should fit in {cap}"));
                assert_eq!(proj.bytes, exact_bytes, "{label}/{mode}: retained bytes");
                assert_eq!(
                    budget.load(),
                    exact_bytes,
                    "{label}/{mode}: unused capacity must be refunded after into_boxed_slice"
                );
                assert_eq!(used.net, exact_bytes as i64, "{label}/{mode}: net bytes");
                assert!(
                    peak_live_cap <= cap,
                    "{label}/{mode}: peak live capacity {peak_live_cap} exceeded budget {cap}"
                );
                if mode == "exact" {
                    assert_eq!(
                        peak_live_cap, exact_bytes,
                        "{label}/exact: peak live capacity must match exact budget"
                    );
                    // `alloc::Probe::realloc` counts the old and new arena
                    // buffers simultaneously during copy-on-realloc, so peak
                    // is bounded by `exact_bytes + exact_arena + max_key_scratch`
                    // (while 2x geometric doubling on skewed_30k/70k would
                    // reach `exact_bytes + 2 * first_key + max_key_scratch`).
                    let exact_arena = proj.arena.len();
                    assert!(
                        used.peak <= (exact_bytes + exact_arena + max_key_scratch) as i64 + 256,
                        "{label}/exact: allocator peak {} exceeded exact budget {exact_bytes} + realloc arena {exact_arena} + scratch {max_key_scratch}",
                        used.peak
                    );
                }
                drop(proj);
            }

            // One byte short of exact fit must refuse without exceeding budget
            // at any point during the build and leave zero budget/heap leak.
            let short_cap = exact_bytes - 1;
            let short_budget = Arc::new(CacheBudget::new(short_cap));
            let (proj, used) = measure(None, || {
                ApproxTextProjection::build_with_capacity_observer(
                    cells,
                    Some(&short_budget),
                    |_built, live_cap, reserved| {
                        assert!(
                            live_cap <= reserved && reserved <= short_cap,
                            "{label}/short: live={live_cap} reserved={reserved} cap={short_cap}"
                        );
                        true
                    },
                )
            });
            assert!(proj.is_none(), "{label}/short must refuse at exact - 1");
            assert_eq!(short_budget.load(), 0, "{label}/short must release budget");
            assert_eq!(used.net, 0, "{label}/short must free all partial buffers");
        }
    }
}

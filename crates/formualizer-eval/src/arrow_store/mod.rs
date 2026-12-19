use arrow_array::Array;
use arrow_array::new_null_array;
use arrow_schema::DataType;
use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, Float64Builder, StringBuilder, UInt8Builder};
use arrow_array::{ArrayRef, BooleanArray, Float64Array, StringArray, UInt8Array, UInt32Array};
use std::sync::OnceLock;

use crate::format::FormatId;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use rustc_hash::FxHashMap;
use std::collections::BTreeMap;

mod overlay_patch;
use overlay_patch::{BooleanPatch, LanePatch, PrimitivePatch};

/// Compact type tag per row (UInt8 backing)
#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum TypeTag {
    Empty = 0,
    Number = 1,
    Boolean = 2,
    Text = 3,
    Error = 4,
    DateTime = 5, // reserved for future temporal lanes
    Duration = 6, // reserved
    Pending = 7,
}

impl TypeTag {
    fn from_value(v: &LiteralValue) -> Self {
        match v {
            LiteralValue::Empty => TypeTag::Empty,
            LiteralValue::Int(_) | LiteralValue::Number(_) => TypeTag::Number,
            LiteralValue::Boolean(_) => TypeTag::Boolean,
            LiteralValue::Text(_) => TypeTag::Text,
            LiteralValue::Error(_) => TypeTag::Error,
            LiteralValue::Date(_) | LiteralValue::DateTime(_) | LiteralValue::Time(_) => {
                TypeTag::DateTime
            }
            LiteralValue::Duration(_) => TypeTag::Duration,
            LiteralValue::Pending => TypeTag::Pending,
            LiteralValue::Array(_) => TypeTag::Error, // arrays not storable in a single cell lane
        }
    }
}

impl TypeTag {
    #[inline]
    pub fn from_u8(b: u8) -> Self {
        match b {
            x if x == TypeTag::Empty as u8 => TypeTag::Empty,
            x if x == TypeTag::Number as u8 => TypeTag::Number,
            x if x == TypeTag::Boolean as u8 => TypeTag::Boolean,
            x if x == TypeTag::Text as u8 => TypeTag::Text,
            x if x == TypeTag::Error as u8 => TypeTag::Error,
            x if x == TypeTag::DateTime as u8 => TypeTag::DateTime,
            x if x == TypeTag::Duration as u8 => TypeTag::Duration,
            x if x == TypeTag::Pending as u8 => TypeTag::Pending,
            _ => TypeTag::Empty,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ColumnChunkMeta {
    pub len: usize,
    pub non_null_num: usize,
    pub non_null_bool: usize,
    pub non_null_text: usize,
    pub non_null_err: usize,
}

/// Run-end encoded per-cell format ids. Run ends are exclusive logical offsets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatRuns {
    run_ends: Vec<u32>,
    format_ids: Vec<u16>,
}

impl FormatRuns {
    /// Extends the lane to `new_len` offsets, the new ones General. O(1).
    fn grow_to(&mut self, new_len: usize) {
        let Some(last_end) = self.run_ends.last_mut() else {
            return;
        };
        if new_len as u32 <= *last_end {
            return;
        }
        if self.format_ids.last().copied() == Some(FormatId::GENERAL.0) {
            *last_end = new_len as u32;
        } else {
            self.format_ids.push(FormatId::GENERAL.0);
            self.run_ends.push(new_len as u32);
        }
    }

    pub fn from_ids(ids: &[u16]) -> Option<Self> {
        if ids.iter().all(|id| *id == FormatId::GENERAL.0) {
            return None;
        }
        let mut run_ends = Vec::new();
        let mut format_ids = Vec::new();
        for (idx, id) in ids.iter().copied().enumerate() {
            if format_ids.last().copied() != Some(id) {
                format_ids.push(id);
                if idx > 0 {
                    run_ends.push(idx as u32);
                }
            }
        }
        run_ends.push(ids.len() as u32);
        Some(Self {
            run_ends,
            format_ids,
        })
    }

    #[inline]
    pub fn get(&self, offset: usize) -> FormatId {
        let run = self
            .run_ends
            .partition_point(|end| (*end as usize) <= offset);
        self.format_ids
            .get(run)
            .copied()
            .map(FormatId)
            .unwrap_or_default()
    }

    pub fn to_ids(&self, len: usize) -> Vec<u16> {
        (0..len).map(|offset| self.get(offset).0).collect()
    }

    /// Whether every offset in `[offset, offset + len)` is GENERAL.
    pub(crate) fn all_general_in(&self, offset: usize, len: usize) -> bool {
        if len == 0 {
            return true;
        }
        let first = self
            .run_ends
            .partition_point(|end| (*end as usize) <= offset);
        let last_off = offset + len - 1;
        let mut run = first;
        loop {
            match self.format_ids.get(run) {
                // Past the last run: the default (GENERAL).
                None => return true,
                Some(&id) if id != FormatId::GENERAL.0 => return false,
                Some(_) => {}
            }
            match self.run_ends.get(run) {
                Some(&end) if (end as usize) <= last_off => run += 1,
                _ => return true,
            }
        }
    }

    pub fn slice(&self, offset: usize, len: usize) -> Option<Self> {
        let ids: Vec<_> = (offset..offset.saturating_add(len))
            .map(|i| self.get(i).0)
            .collect();
        Self::from_ids(&ids)
    }

    #[inline]
    fn push_run(run_ends: &mut Vec<u32>, format_ids: &mut Vec<u16>, end: u32, fmt: u16) {
        if let Some(&last_end) = run_ends.last()
            && end <= last_end
        {
            return;
        }
        if format_ids.last().copied() == Some(fmt) {
            *run_ends.last_mut().unwrap() = end;
        } else {
            run_ends.push(end);
            format_ids.push(fmt);
        }
    }

    /// Replace `[start, end)` with a uniform format id `fmt` in O(num_runs).
    /// Returns `None` if the resulting lane is entirely GENERAL.
    pub(crate) fn replace_uniform_range(
        existing: Option<&Self>,
        chunk_len: usize,
        start: usize,
        end: usize,
        fmt: u16,
    ) -> Option<Self> {
        let end = end.min(chunk_len);
        if chunk_len == 0 || start >= end {
            return existing.cloned();
        }
        let Some(runs) = existing else {
            if fmt == FormatId::GENERAL.0 {
                return None;
            }
            let mut run_ends = Vec::with_capacity(3);
            let mut format_ids = Vec::with_capacity(3);
            if start > 0 {
                Self::push_run(
                    &mut run_ends,
                    &mut format_ids,
                    start as u32,
                    FormatId::GENERAL.0,
                );
            }
            Self::push_run(&mut run_ends, &mut format_ids, end as u32, fmt);
            if end < chunk_len {
                Self::push_run(
                    &mut run_ends,
                    &mut format_ids,
                    chunk_len as u32,
                    FormatId::GENERAL.0,
                );
            }
            return Some(Self {
                run_ends,
                format_ids,
            });
        };

        let mut run_ends = Vec::with_capacity(runs.run_ends.len() + 2);
        let mut format_ids = Vec::with_capacity(runs.format_ids.len() + 2);
        let mut prev = 0usize;
        let mut inserted_mid = false;
        let mut any_non_general = false;

        for (&r_end_u32, &r_fmt) in runs.run_ends.iter().zip(runs.format_ids.iter()) {
            let r_end = (r_end_u32 as usize).min(chunk_len);
            if r_end <= prev {
                continue;
            }
            // Prefix strictly before `start`.
            if prev < start {
                let seg_end = r_end.min(start);
                if r_fmt != FormatId::GENERAL.0 {
                    any_non_general = true;
                }
                Self::push_run(&mut run_ends, &mut format_ids, seg_end as u32, r_fmt);
            }
            // Emit replacement once we reach/cross `start`.
            if !inserted_mid && r_end >= start {
                if fmt != FormatId::GENERAL.0 {
                    any_non_general = true;
                }
                Self::push_run(&mut run_ends, &mut format_ids, end as u32, fmt);
                inserted_mid = true;
            }
            // Suffix strictly after `end`.
            if r_end > end {
                if r_fmt != FormatId::GENERAL.0 {
                    any_non_general = true;
                }
                Self::push_run(&mut run_ends, &mut format_ids, r_end as u32, r_fmt);
            }
            prev = r_end;
        }
        if prev < chunk_len {
            if prev < start {
                Self::push_run(
                    &mut run_ends,
                    &mut format_ids,
                    start as u32,
                    FormatId::GENERAL.0,
                );
            }
            if !inserted_mid {
                if fmt != FormatId::GENERAL.0 {
                    any_non_general = true;
                }
                Self::push_run(&mut run_ends, &mut format_ids, end as u32, fmt);
            }
            if end < chunk_len {
                Self::push_run(
                    &mut run_ends,
                    &mut format_ids,
                    chunk_len as u32,
                    FormatId::GENERAL.0,
                );
            }
        }
        if !any_non_general {
            return None;
        }
        Some(Self {
            run_ends,
            format_ids,
        })
    }

    /// Clear base formats in `[start, end)` to GENERAL in O(num_runs).
    pub(crate) fn clear_range(&self, start: usize, end: usize) -> Option<Self> {
        let len = self.run_ends.last().copied().unwrap_or(0) as usize;
        if len == 0 || start >= end || start >= len {
            return Some(self.clone());
        }
        Self::replace_uniform_range(Some(self), len, start, end.min(len), FormatId::GENERAL.0)
    }

    /// Clear base formats at sorted (possibly duplicated) offsets in a single
    /// O(num_runs + offsets.len()) pass by coalescing contiguous offset intervals.
    pub(crate) fn clear_offsets(&self, sorted_offsets: &[usize]) -> Option<Self> {
        let len = self.run_ends.last().copied().unwrap_or(0) as usize;
        if len == 0 || sorted_offsets.is_empty() {
            return Some(self.clone());
        }
        // Build maximal contiguous [start, end) clear intervals within 0..len.
        let mut intervals: Vec<(usize, usize)> = Vec::new();
        for &off in sorted_offsets {
            if off >= len {
                break;
            }
            if let Some(last) = intervals.last_mut()
                && off <= last.1
            {
                last.1 = last.1.max(off + 1);
                continue;
            }
            intervals.push((off, off + 1));
        }
        if intervals.is_empty() {
            return Some(self.clone());
        }

        let mut run_ends = Vec::with_capacity(self.run_ends.len() + intervals.len());
        let mut format_ids = Vec::with_capacity(self.format_ids.len() + intervals.len());
        let mut any_non_general = false;
        let mut iv_idx = 0usize;
        let mut prev = 0usize;

        for (&r_end_u32, &r_fmt) in self.run_ends.iter().zip(self.format_ids.iter()) {
            let r_end = (r_end_u32 as usize).min(len);
            let mut cur = prev;
            while cur < r_end {
                while iv_idx < intervals.len() && intervals[iv_idx].1 <= cur {
                    iv_idx += 1;
                }
                if iv_idx >= intervals.len() || intervals[iv_idx].0 >= r_end {
                    if r_fmt != FormatId::GENERAL.0 {
                        any_non_general = true;
                    }
                    Self::push_run(&mut run_ends, &mut format_ids, r_end as u32, r_fmt);
                    cur = r_end;
                } else {
                    let (iv_s, iv_e) = intervals[iv_idx];
                    if cur < iv_s {
                        if r_fmt != FormatId::GENERAL.0 {
                            any_non_general = true;
                        }
                        Self::push_run(&mut run_ends, &mut format_ids, iv_s as u32, r_fmt);
                    }
                    let clr_end = iv_e.min(r_end);
                    Self::push_run(
                        &mut run_ends,
                        &mut format_ids,
                        clr_end as u32,
                        FormatId::GENERAL.0,
                    );
                    cur = clr_end;
                }
            }
            prev = r_end;
        }
        if !any_non_general {
            return None;
        }
        Some(Self {
            run_ends,
            format_ids,
        })
    }

    /// Replace `[start, start + new_formats.len())` with explicit per-row format ids
    /// while preserving untouched runs verbatim.
    pub(crate) fn replace_range(
        existing: Option<&Self>,
        chunk_len: usize,
        start: usize,
        new_formats: &[u16],
    ) -> Option<Self> {
        let end = start.saturating_add(new_formats.len()).min(chunk_len);
        if chunk_len == 0 || start >= end {
            return existing.cloned();
        }
        let mut run_ends = Vec::new();
        let mut format_ids = Vec::new();
        let mut any_non_general = false;

        // 1. Prefix [0..start) from existing (or GENERAL).
        if start > 0 {
            if let Some(runs) = existing {
                let mut prev = 0usize;
                for (&r_end_u32, &r_fmt) in runs.run_ends.iter().zip(runs.format_ids.iter()) {
                    let r_end = (r_end_u32 as usize).min(start);
                    if r_end > prev {
                        if r_fmt != FormatId::GENERAL.0 {
                            any_non_general = true;
                        }
                        Self::push_run(&mut run_ends, &mut format_ids, r_end as u32, r_fmt);
                        prev = r_end;
                    }
                    if r_end >= start {
                        break;
                    }
                }
                if prev < start {
                    Self::push_run(
                        &mut run_ends,
                        &mut format_ids,
                        start as u32,
                        FormatId::GENERAL.0,
                    );
                }
            } else {
                Self::push_run(
                    &mut run_ends,
                    &mut format_ids,
                    start as u32,
                    FormatId::GENERAL.0,
                );
            }
        }

        // 2. Replaced slice [start..end).
        for (i, &fmt) in new_formats[..end - start].iter().enumerate() {
            if fmt != FormatId::GENERAL.0 {
                any_non_general = true;
            }
            Self::push_run(&mut run_ends, &mut format_ids, (start + i + 1) as u32, fmt);
        }

        // 3. Suffix [end..chunk_len) from existing (or GENERAL).
        if end < chunk_len {
            if let Some(runs) = existing {
                let mut prev = end;
                for (&r_end_u32, &r_fmt) in runs.run_ends.iter().zip(runs.format_ids.iter()) {
                    let r_end = (r_end_u32 as usize).min(chunk_len);
                    if r_end > prev {
                        if r_fmt != FormatId::GENERAL.0 {
                            any_non_general = true;
                        }
                        Self::push_run(&mut run_ends, &mut format_ids, r_end as u32, r_fmt);
                        prev = r_end;
                    }
                }
                if prev < chunk_len {
                    Self::push_run(
                        &mut run_ends,
                        &mut format_ids,
                        chunk_len as u32,
                        FormatId::GENERAL.0,
                    );
                }
            } else {
                Self::push_run(
                    &mut run_ends,
                    &mut format_ids,
                    chunk_len as u32,
                    FormatId::GENERAL.0,
                );
            }
        }

        if !any_non_general {
            return None;
        }
        Some(Self {
            run_ends,
            format_ids,
        })
    }
}

/// One cached merged lane: valid while the base lane (held, so its
/// address cannot be reused) and both overlay epochs are unchanged.
struct MergedLane<T> {
    base: Arc<T>,
    key: (u64, u64),
    merged: Option<Arc<T>>,
    /// Rows requested (and merged per call) since this key was seen.
    pending: usize,
}

#[derive(Default)]
struct MergedInner {
    numbers: Option<MergedLane<Float64Array>>,
    errors: Option<MergedLane<UInt8Array>>,
}

/// Per-chunk merged-lane cache (interior mutability: range reads are `&self`
/// and may run on the evaluation pool). Cloning a chunk starts empty.
#[derive(Default)]
struct MergedLaneCache {
    /// Boxed on first use: most chunks are never range-read repeatedly.
    inner: std::sync::Mutex<Option<Box<MergedInner>>>,
}

impl Clone for MergedLaneCache {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl std::fmt::Debug for MergedLaneCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MergedLaneCache")
    }
}

impl MergedLaneCache {
    fn lookup<T>(
        slot: &mut Option<MergedLane<T>>,
        base: &Arc<T>,
        key: (u64, u64),
        request: usize,
        chunk_len: usize,
        build: impl FnOnce() -> Arc<T>,
    ) -> Option<Arc<T>> {
        let lane = match slot {
            Some(lane) if Arc::ptr_eq(&lane.base, base) && lane.key == key => lane,
            _ => slot.insert(MergedLane {
                base: base.clone(),
                key,
                merged: None,
                pending: 0,
            }),
        };
        if let Some(merged) = &lane.merged {
            return Some(merged.clone());
        }
        lane.pending = lane.pending.saturating_add(request);
        // Build only once the rows requested since the last change exceed
        // two chunks: whole-chunk reads repeated once per change (a formula
        // re-reading its column after each edit) never pay a full merge
        // they cannot reuse.
        if lane.pending <= 2 * chunk_len {
            return None;
        }
        let merged = build();
        lane.merged = Some(merged.clone());
        Some(merged)
    }
}

#[derive(Debug, Clone)]
pub struct ColumnChunk {
    pub numbers: Option<Arc<Float64Array>>,
    pub booleans: Option<Arc<BooleanArray>>,
    pub text: Option<ArrayRef>,          // Utf8 for Phase A
    pub errors: Option<Arc<UInt8Array>>, // compact error code (UInt8)
    pub type_tag: Arc<UInt8Array>,
    pub formula_id: Option<Arc<UInt32Array>>, // reserved for Phase A+
    /// Optional two-vec run-end format lane; absent means General throughout.
    pub format: Option<FormatRuns>,
    pub meta: ColumnChunkMeta,
    // Lazy null providers (per-chunk)
    lazy_null_numbers: OnceLock<Arc<Float64Array>>,
    lazy_null_booleans: OnceLock<Arc<BooleanArray>>,
    lazy_null_text: OnceLock<ArrayRef>,
    lazy_null_errors: OnceLock<Arc<UInt8Array>>,
    // Cache: lowered text lane, nulls preserved
    lowered_text: OnceLock<ArrayRef>,
    // Whole-chunk merged (base + overlays) lanes, reused across range reads
    // until either overlay or the base changes (decision 20.3).
    merged: MergedLaneCache,
    // Pre-grown backing of the base lanes while the chunk is still growing
    // row by row (see `ChunkReserve`).
    reserve: Option<Box<ChunkReserve>>,
    // Phase C: per-chunk overlay (delta edits since last compaction)
    pub overlay: Overlay,
    // Phase 0/1: separate computed overlay (formula/spill outputs)
    pub computed_overlay: Overlay,
}

/// Physical capacity behind a chunk's base lanes, kept while the sheet's last
/// chunk grows a row at a time.
///
/// A chunk's lanes are immutable Arrow arrays whose length is the chunk's
/// logical length, an invariant the whole store reads (`ColumnChunk::len`,
/// range slicing, chunk alignment). Growing such a chunk by one row used to
/// rebuild every lane, so appending `n` rows one at a time copied `O(n^2)`
/// cells per column. The reserve holds the same lanes at a geometrically grown
/// length whose tail is already padded (`Empty` tags, null values); the lanes
/// the chunk exposes are zero-copy prefixes of them. Growing inside the
/// reserve re-slices in O(1) and the logical-length invariant never changes.
///
/// The reserve is self-validating: it is used only while the exposed lanes
/// still point into it (`ColumnChunk::reserve_backs_lanes`), so any code that
/// replaces a lane simply orphans it and the next growth rebuilds.
#[derive(Debug, Clone)]
struct ChunkReserve {
    type_tag: UInt8Array,
    numbers: Option<Float64Array>,
    booleans: Option<BooleanArray>,
    errors: Option<UInt8Array>,
    text: Option<StringArray>,
    /// The exact lane arrays the chunk exposed from this reserve. Holding
    /// them makes identity unambiguous: the chunk's lanes are the reserve's
    /// prefixes if and only if they are still these `Arc`s.
    exposed: ExposedLanes,
}

#[derive(Debug, Clone)]
struct ExposedLanes {
    type_tag: Arc<UInt8Array>,
    numbers: Option<Arc<Float64Array>>,
    booleans: Option<Arc<BooleanArray>>,
    errors: Option<Arc<UInt8Array>>,
    text: Option<ArrayRef>,
}

/// Smallest physical capacity of a growing chunk, in rows.
const CHUNK_RESERVE_MIN_ROWS: usize = 16;

impl ColumnChunk {
    /// Whether the exposed base lanes are the prefixes this chunk last took
    /// from its reserve, i.e. nothing replaced a lane since.
    fn reserve_backs_lanes(&self) -> bool {
        let Some(reserve) = self.reserve.as_deref() else {
            return false;
        };
        fn same<T: ?Sized>(a: &Option<Arc<T>>, b: &Option<Arc<T>>) -> bool {
            match (a, b) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            }
        }
        let exposed = &reserve.exposed;
        Arc::ptr_eq(&self.type_tag, &exposed.type_tag)
            && same(&self.numbers, &exposed.numbers)
            && same(&self.booleans, &exposed.booleans)
            && same(&self.errors, &exposed.errors)
            && same(&self.text, &exposed.text)
    }

    /// Releases the growth reserve. Code that replaces the base lanes calls
    /// this so the retired lanes are freed now rather than at the next growth
    /// (a full chunk never grows again).
    pub(crate) fn drop_growth_reserve(&mut self) {
        self.reserve = None;
    }

    /// Exposes the first `len` rows of the reserve as the chunk's base lanes.
    fn expose_reserve_prefix(&mut self, len: usize) {
        let Some(reserve) = self.reserve.as_deref_mut() else {
            return;
        };
        self.type_tag = Arc::new(reserve.type_tag.slice(0, len));
        self.numbers = reserve.numbers.as_ref().map(|a| Arc::new(a.slice(0, len)));
        self.booleans = reserve.booleans.as_ref().map(|a| Arc::new(a.slice(0, len)));
        self.errors = reserve.errors.as_ref().map(|a| Arc::new(a.slice(0, len)));
        self.text = reserve
            .text
            .as_ref()
            .map(|a| Arc::new(a.slice(0, len)) as ArrayRef);
        reserve.exposed = ExposedLanes {
            type_tag: Arc::clone(&self.type_tag),
            numbers: self.numbers.clone(),
            booleans: self.booleans.clone(),
            errors: self.errors.clone(),
            text: self.text.clone(),
        };
        // A reserve with no room left cannot serve another growth; the
        // exposed lanes already own the storage.
        if len >= reserve.type_tag.len() {
            self.reserve = None;
        }
    }

    /// Grow the chunk to `new_len` rows like [`Self::grow_len_to`], reserving
    /// physical capacity geometrically (never beyond `max_len`, the length of
    /// a full chunk) so that growing a row at a time is amortised O(1) per
    /// row instead of a rebuild of every lane.
    pub(crate) fn grow_len_reserving(&mut self, new_len: usize, max_len: usize) {
        let old_len = self.len();
        if new_len <= old_len {
            return;
        }
        let within_reserve = self.reserve_backs_lanes()
            && self
                .reserve
                .as_deref()
                .is_some_and(|reserve| new_len <= reserve.type_tag.len());
        // The format lane is run-end encoded: grow it in O(1) and keep it at
        // the logical length rather than padding it to the capacity.
        let mut format = self.format.take();
        if !within_reserve {
            let capacity = new_len
                .max(CHUNK_RESERVE_MIN_ROWS)
                .next_power_of_two()
                .min(max_len)
                .max(new_len);
            self.reserve = None;
            // Rebuild the lanes once at the padded capacity, keep them as the
            // reserve, and expose the logical prefix.
            self.grow_len_to(capacity);
            self.reserve = Some(Box::new(ChunkReserve {
                type_tag: self.type_tag.as_ref().clone(),
                numbers: self.numbers.as_deref().cloned(),
                booleans: self.booleans.as_deref().cloned(),
                errors: self.errors.as_deref().cloned(),
                text: self
                    .text
                    .as_ref()
                    .and_then(|a| a.as_any().downcast_ref::<StringArray>().cloned()),
                exposed: ExposedLanes {
                    type_tag: Arc::clone(&self.type_tag),
                    numbers: self.numbers.clone(),
                    booleans: self.booleans.clone(),
                    errors: self.errors.clone(),
                    text: self.text.clone(),
                },
            }));
        }
        self.expose_reserve_prefix(new_len);
        if let Some(format) = format.as_mut() {
            format.grow_to(new_len);
        }
        self.format = format;
        self.reset_length_caches();
        self.meta.len = new_len;
    }

    fn reset_length_caches(&mut self) {
        self.lazy_null_numbers = OnceLock::new();
        self.lazy_null_booleans = OnceLock::new();
        self.lazy_null_text = OnceLock::new();
        self.lazy_null_errors = OnceLock::new();
        self.lowered_text = OnceLock::new();
    }

    /// Value generations for exact derived products; includes same-layer writes.
    pub(crate) fn criteria_overlay_epochs(&self) -> (u64, u64) {
        (self.overlay.epoch, self.computed_overlay.epoch)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.type_tag.len()
    }

    /// `range` of the numeric lane with both overlays applied, served from
    /// the chunk's merged-lane cache. `None` when the cache declines (the
    /// caller then merges per call): a whole-chunk merge is built only once
    /// requests since the last change have covered more than two chunks'
    /// worth of rows, so the cache never costs more than the per-call merges
    /// it replaces plus one, and reads repeated fewer than three times per
    /// change retain nothing.
    pub(crate) fn merged_numbers(
        &self,
        range: core::ops::Range<usize>,
    ) -> Option<Arc<Float64Array>> {
        let base = self.numbers_or_null();
        let key = (self.overlay.epoch, self.computed_overlay.epoch);
        let len = self.len();
        let mut guard = self.merged.inner.lock().ok()?;
        let inner = guard.get_or_insert_with(Default::default);
        let entry =
            MergedLaneCache::lookup(&mut inner.numbers, &base, key, range.len(), len, || {
                OverlayCascade::new(&self.overlay, &self.computed_overlay)
                    .select_numbers(0..len, &base)
            })?;
        Some(Arc::new(entry.slice(range.start, range.len())))
    }

    /// [`Self::merged_numbers`] for the error-code lane.
    pub(crate) fn merged_errors(&self, range: core::ops::Range<usize>) -> Option<Arc<UInt8Array>> {
        let base = self.errors_or_null();
        let key = (self.overlay.epoch, self.computed_overlay.epoch);
        let len = self.len();
        let mut guard = self.merged.inner.lock().ok()?;
        let inner = guard.get_or_insert_with(Default::default);
        let entry =
            MergedLaneCache::lookup(&mut inner.errors, &base, key, range.len(), len, || {
                OverlayCascade::new(&self.overlay, &self.computed_overlay)
                    .select_errors(0..len, &base)
            })?;
        Some(Arc::new(entry.slice(range.start, range.len())))
    }
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    #[inline]
    pub fn numbers_or_null(&self) -> Arc<Float64Array> {
        #[cfg(test)]
        crate::engine::range_view::range_work::record(|w| w.provider_requests[0] += 1);
        if let Some(a) = &self.numbers {
            return a.clone();
        }
        self.lazy_null_numbers
            .get_or_init(|| {
                #[cfg(test)]
                crate::engine::range_view::range_work::record(|w| {
                    w.provider_builds[0] += 1;
                    w.provider_slots[0] += self.len();
                });
                let arr = new_null_array(&DataType::Float64, self.len());
                Arc::new(arr.as_any().downcast_ref::<Float64Array>().unwrap().clone())
            })
            .clone()
    }
    #[inline]
    pub fn booleans_or_null(&self) -> Arc<BooleanArray> {
        #[cfg(test)]
        crate::engine::range_view::range_work::record(|w| w.provider_requests[1] += 1);
        if let Some(a) = &self.booleans {
            return a.clone();
        }
        self.lazy_null_booleans
            .get_or_init(|| {
                #[cfg(test)]
                crate::engine::range_view::range_work::record(|w| {
                    w.provider_builds[1] += 1;
                    w.provider_slots[1] += self.len();
                });
                let arr = new_null_array(&DataType::Boolean, self.len());
                Arc::new(arr.as_any().downcast_ref::<BooleanArray>().unwrap().clone())
            })
            .clone()
    }
    #[inline]
    pub fn errors_or_null(&self) -> Arc<UInt8Array> {
        #[cfg(test)]
        crate::engine::range_view::range_work::record(|w| w.provider_requests[2] += 1);
        if let Some(a) = &self.errors {
            return a.clone();
        }
        self.lazy_null_errors
            .get_or_init(|| {
                #[cfg(test)]
                crate::engine::range_view::range_work::record(|w| {
                    w.provider_builds[2] += 1;
                    w.provider_slots[2] += self.len();
                });
                let arr = new_null_array(&DataType::UInt8, self.len());
                Arc::new(arr.as_any().downcast_ref::<UInt8Array>().unwrap().clone())
            })
            .clone()
    }
    #[inline]
    pub fn text_or_null(&self) -> ArrayRef {
        #[cfg(test)]
        crate::engine::range_view::range_work::record(|w| w.provider_requests[3] += 1);
        if let Some(a) = &self.text {
            return a.clone();
        }
        self.lazy_null_text
            .get_or_init(|| {
                #[cfg(test)]
                crate::engine::range_view::range_work::record(|w| {
                    w.provider_builds[3] += 1;
                    w.provider_slots[3] += self.len();
                });
                new_null_array(&DataType::Utf8, self.len())
            })
            .clone()
    }

    /// Lowercased text lane, with nulls preserved. Cached per chunk.
    pub fn text_lower_or_null(&self) -> ArrayRef {
        if let Some(a) = self.lowered_text.get() {
            return a.clone();
        }
        // Lowercase when text present; else return null Utf8
        let out: ArrayRef = if let Some(txt) = &self.text {
            let sa = txt.as_any().downcast_ref::<StringArray>().unwrap();
            let mut b = arrow_array::builder::StringBuilder::with_capacity(sa.len(), sa.len() * 8);
            for i in 0..sa.len() {
                if sa.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(crate::text_collation::narrow_key(sa.value(i)));
                }
            }
            let lowered = b.finish();
            Arc::new(lowered)
        } else {
            new_null_array(&DataType::Utf8, self.len())
        };
        self.lowered_text.get_or_init(|| out.clone());
        out
    }

    /// Grow this chunk's logical length to `new_len` (padding with empty/null values).
    ///
    /// This is used to keep already-materialized chunks consistent when `ArrowSheet::nrows`
    /// grows incrementally inside the current last chunk.
    pub fn grow_len_to(&mut self, new_len: usize) {
        let old_len = self.len();
        if new_len <= old_len {
            return;
        }

        // Grow type tags (pad with Empty).
        let mut tags: Vec<u8> = self.type_tag.values().to_vec();
        tags.resize(new_len, TypeTag::Empty as u8);
        self.type_tag = Arc::new(UInt8Array::from(tags));

        // Grow lanes when present; append nulls for new rows.
        if let Some(a) = &self.numbers {
            use arrow_array::builder::Float64Builder;
            let mut b = Float64Builder::with_capacity(new_len);
            for i in 0..old_len {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i));
                }
            }
            for _ in old_len..new_len {
                b.append_null();
            }
            self.numbers = Some(Arc::new(b.finish()));
        }
        if let Some(a) = &self.booleans {
            use arrow_array::builder::BooleanBuilder;
            let mut b = BooleanBuilder::with_capacity(new_len);
            for i in 0..old_len {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i));
                }
            }
            for _ in old_len..new_len {
                b.append_null();
            }
            self.booleans = Some(Arc::new(b.finish()));
        }
        if let Some(a) = &self.errors {
            use arrow_array::builder::UInt8Builder;
            let mut b = UInt8Builder::with_capacity(new_len);
            for i in 0..old_len {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i));
                }
            }
            for _ in old_len..new_len {
                b.append_null();
            }
            self.errors = Some(Arc::new(b.finish()));
        }
        if let Some(a) = &self.text {
            use arrow_array::builder::StringBuilder;
            let sa = a.as_any().downcast_ref::<StringArray>().unwrap();
            let mut b = StringBuilder::with_capacity(new_len, 0);
            for i in 0..old_len {
                if sa.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(sa.value(i));
                }
            }
            for _ in old_len..new_len {
                b.append_null();
            }
            self.text = Some(Arc::new(b.finish()) as ArrayRef);
        }

        if let Some(format) = &self.format {
            let mut ids = format.to_ids(old_len);
            ids.resize(new_len, FormatId::GENERAL.0);
            self.format = FormatRuns::from_ids(&ids);
        }

        // Length-dependent caches must be dropped.
        self.lazy_null_numbers = OnceLock::new();
        self.lazy_null_booleans = OnceLock::new();
        self.lazy_null_text = OnceLock::new();
        self.lazy_null_errors = OnceLock::new();
        self.lowered_text = OnceLock::new();

        self.meta.len = new_len;
    }
}

#[derive(Debug, Clone)]
pub struct ArrowColumn {
    pub chunks: Vec<ColumnChunk>,
    pub sparse_chunks: FxHashMap<usize, ColumnChunk>,
    pub index: u32,
}

impl ArrowColumn {
    #[inline]
    pub fn chunk(&self, idx: usize) -> Option<&ColumnChunk> {
        if idx < self.chunks.len() {
            Some(&self.chunks[idx])
        } else {
            self.sparse_chunks.get(&idx)
        }
    }

    #[inline]
    pub fn chunk_mut(&mut self, idx: usize) -> Option<&mut ColumnChunk> {
        if idx < self.chunks.len() {
            Some(&mut self.chunks[idx])
        } else {
            self.sparse_chunks.get_mut(&idx)
        }
    }

    #[inline]
    pub fn has_sparse_chunks(&self) -> bool {
        !self.sparse_chunks.is_empty()
    }

    #[inline]
    pub fn total_chunk_count(&self) -> usize {
        self.chunks.len() + self.sparse_chunks.len()
    }
}

#[derive(Debug, Clone)]
pub struct ArrowSheet {
    pub name: Arc<str>,
    /// Serial encoding used by every temporal lane in this sheet.
    ///
    /// Changing this value requires re-encoding all temporal cells; engine and
    /// workbook constructors therefore set it once when the sheet is created.
    pub date_system: crate::engine::DateSystem,
    pub columns: Vec<ArrowColumn>,
    pub nrows: u32,
    pub chunk_starts: Vec<usize>,
    /// Preferred chunk size (rows) for capacity growth operations.
    ///
    /// For Arrow-ingested sheets this matches the ingest `chunk_rows`. For sparse/overlay-created
    /// sheets this defaults to 32k to avoid creating thousands of tiny chunks during growth.
    pub chunk_rows: usize,
}

#[derive(Debug, Default, Clone)]
pub struct SheetStore {
    pub sheets: Vec<ArrowSheet>,
}

impl SheetStore {
    pub fn sheet(&self, name: &str) -> Option<&ArrowSheet> {
        self.sheets.iter().find(|s| s.name.as_ref() == name)
    }
    pub fn sheet_mut(&mut self, name: &str) -> Option<&mut ArrowSheet> {
        self.sheets.iter_mut().find(|s| s.name.as_ref() == name)
    }
}

/// Ingestion builder that writes per-column Arrow arrays with a lane/tag design.
pub struct IngestBuilder {
    name: Arc<str>,
    ncols: usize,
    chunk_rows: usize,
    date_system: crate::engine::DateSystem,

    // Per-column active builders for current chunk
    num_builders: Vec<Float64Builder>,
    bool_builders: Vec<BooleanBuilder>,
    text_builders: Vec<StringBuilder>,
    err_builders: Vec<UInt8Builder>,
    tag_builders: Vec<UInt8Builder>,
    format_builders: Vec<Vec<u16>>,

    // Per-column per-lane non-null counters for current chunk
    lane_counts: Vec<LaneCounts>,
    // Text payload bytes the previous chunk used per column; sizes the next reserve.
    next_text_bytes: Vec<usize>,
    // Most text bytes one column's chunk may hold. See `MAX_CHUNK_TEXT_BYTES`.
    max_chunk_text_bytes: usize,
    // Builders were consumed by a chunk flush and must be re-created before the next row.
    needs_provision: bool,

    // Accumulated chunks
    chunks: Vec<Vec<ColumnChunk>>, // indexed by col
    row_in_chunk: usize,
    total_rows: u32,
}

#[derive(Debug, Clone, Copy, Default)]
struct LaneCounts {
    n_num: usize,
    n_bool: usize,
    n_text: usize,
    n_err: usize,
}

/// Initial lane capacity (rows) of a sheet's first ingest chunk.
const FIRST_CHUNK_ROWS: usize = 1024;

/// Most text bytes one column may hold in one chunk. A text lane is an Arrow
/// `StringArray`, whose offsets are `i32`: its builder panics on the append
/// that would pass 2 GiB, so the append is refused before it is made.
const MAX_CHUNK_TEXT_BYTES: usize = i32::MAX as usize;

impl IngestBuilder {
    pub fn new(
        sheet_name: &str,
        ncols: usize,
        chunk_rows: usize,
        date_system: crate::engine::DateSystem,
    ) -> Self {
        Self::with_row_hint(sheet_name, ncols, chunk_rows, date_system, FIRST_CHUNK_ROWS)
    }

    /// Use the sheet's estimated row count to size the first chunk's lanes.
    /// The estimate never limits appended rows or changes chunk boundaries.
    pub fn with_row_hint(
        sheet_name: &str,
        ncols: usize,
        chunk_rows: usize,
        date_system: crate::engine::DateSystem,
        row_hint: usize,
    ) -> Self {
        let mut chunks = Vec::with_capacity(ncols);
        chunks.resize_with(ncols, Vec::new);
        // The first chunk's lanes start small and grow: a sheet with fewer
        // rows than a chunk (most sheets) never reserves chunk-row lanes
        // for every column, which dominated the load peak of wide sheets.
        // Later chunks follow a full one, so they reserve a whole chunk.
        let cap = chunk_rows.min(row_hint).clamp(1, FIRST_CHUNK_ROWS);
        Self {
            name: Arc::from(sheet_name.to_string()),
            ncols,
            chunk_rows: chunk_rows.max(1),
            date_system,
            num_builders: (0..ncols)
                .map(|_| Float64Builder::with_capacity(cap))
                .collect(),
            bool_builders: (0..ncols)
                .map(|_| BooleanBuilder::with_capacity(cap))
                .collect(),
            // Text payload bytes are reserved lazily: most lanes never see text,
            // and a text lane grows its value buffer on first use.
            text_builders: (0..ncols)
                .map(|_| StringBuilder::with_capacity(cap, 0))
                .collect(),
            err_builders: (0..ncols)
                .map(|_| UInt8Builder::with_capacity(cap))
                .collect(),
            tag_builders: (0..ncols)
                .map(|_| UInt8Builder::with_capacity(cap))
                .collect(),
            format_builders: (0..ncols).map(|_| Vec::with_capacity(cap)).collect(),
            lane_counts: vec![LaneCounts::default(); ncols],
            next_text_bytes: vec![0; ncols],
            max_chunk_text_bytes: MAX_CHUNK_TEXT_BYTES,
            needs_provision: false,
            chunks,
            row_in_chunk: 0,
            total_rows: 0,
        }
    }

    /// Whether column `c`'s current chunk can take `len` more bytes of text.
    #[inline]
    fn text_fits(&self, c: usize, len: usize) -> bool {
        self.text_builders[c]
            .values_slice()
            .len()
            .saturating_add(len)
            <= self.max_chunk_text_bytes
    }

    #[cold]
    #[inline(never)]
    fn text_overflow_error(&self) -> ExcelError {
        ExcelError::new(ExcelErrorKind::Value).with_message(format!(
            "sheet {}: one column holds more than {} bytes of text within {} rows",
            self.name, self.max_chunk_text_bytes, self.chunk_rows
        ))
    }

    /// Zero-allocation row append from typed cell tokens (no LiteralValue).
    /// Text borrows are copied into the internal StringBuilder.
    ///
    /// # Errors
    ///
    /// A column chunk holds at most 2 GiB of text (Arrow's `i32` offsets).
    /// The row that would pass it is appended with that text left out, so the
    /// lanes stay aligned, and the append returns `#VALUE!`. The same holds
    /// for [`Self::append_row_cells_iter`] and [`Self::append_row`].
    pub fn append_row_cells<'a>(&mut self, row: &[CellIngest<'a>]) -> Result<(), ExcelError> {
        assert_eq!(row.len(), self.ncols, "row width mismatch");
        self.provision_if_needed();
        let mut overflow = false;
        for (c, cell) in row.iter().enumerate() {
            let cell = match cell {
                CellIngest::Text(s) if !self.text_fits(c, s.len()) => {
                    overflow = true;
                    &CellIngest::Empty
                }
                cell => cell,
            };
            self.format_builders[c].push(match cell {
                CellIngest::DateSerial(serial) if serial.fract().abs() > f64::EPSILON => {
                    FormatId::DATETIME.0
                }
                CellIngest::DateSerial(_) => FormatId::DATE.0,
                CellIngest::FormattedNumber(_, id) => id.0,
                CellIngest::DurationSerial(_) => FormatId::DURATION.0,
                _ => FormatId::GENERAL.0,
            });
            match cell {
                CellIngest::Empty => {
                    self.tag_builders[c].append_value(TypeTag::Empty as u8);
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                CellIngest::Number(n) => {
                    self.tag_builders[c].append_value(TypeTag::Number as u8);
                    self.num_builders[c].append_value(*n);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                CellIngest::Boolean(b) => {
                    self.tag_builders[c].append_value(TypeTag::Boolean as u8);
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_value(*b);
                    self.lane_counts[c].n_bool += 1;
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                CellIngest::Text(s) => {
                    self.tag_builders[c].append_value(TypeTag::Text as u8);
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_value(s);
                    self.lane_counts[c].n_text += 1;
                    self.err_builders[c].append_null();
                }
                CellIngest::ErrorCode(code) => {
                    self.tag_builders[c].append_value(TypeTag::Error as u8);
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_value(*code);
                    self.lane_counts[c].n_err += 1;
                }
                CellIngest::DateSerial(serial) | CellIngest::FormattedNumber(serial, _) => {
                    self.tag_builders[c].append_value(TypeTag::Number as u8);
                    self.num_builders[c].append_value(*serial);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                CellIngest::DurationSerial(serial) => {
                    self.tag_builders[c].append_value(TypeTag::Number as u8);
                    self.num_builders[c].append_value(*serial);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                CellIngest::Pending => {
                    self.tag_builders[c].append_value(TypeTag::Pending as u8);
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
            }
        }
        self.row_in_chunk += 1;
        self.total_rows += 1;
        if self.row_in_chunk >= self.chunk_rows {
            self.finish_chunk();
        }
        if overflow {
            return Err(self.text_overflow_error());
        }
        Ok(())
    }

    /// Streaming row append from an iterator of typed cell tokens.
    /// Requires an `ExactSizeIterator` to validate row width without materializing a Vec.
    pub fn append_row_cells_iter<'a, I>(&mut self, iter: I) -> Result<(), ExcelError>
    where
        I: ExactSizeIterator<Item = CellIngest<'a>>,
    {
        assert_eq!(iter.len(), self.ncols, "row width mismatch");
        self.provision_if_needed();
        let mut overflow = false;
        for (c, cell) in iter.enumerate() {
            let cell = match cell {
                CellIngest::Text(s) if !self.text_fits(c, s.len()) => {
                    overflow = true;
                    CellIngest::Empty
                }
                cell => cell,
            };
            self.format_builders[c].push(match cell {
                CellIngest::DateSerial(serial) if serial.fract().abs() > f64::EPSILON => {
                    FormatId::DATETIME.0
                }
                CellIngest::DateSerial(_) => FormatId::DATE.0,
                CellIngest::FormattedNumber(_, id) => id.0,
                CellIngest::DurationSerial(_) => FormatId::DURATION.0,
                _ => FormatId::GENERAL.0,
            });
            match cell {
                CellIngest::Empty => {
                    self.tag_builders[c].append_value(TypeTag::Empty as u8);
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                CellIngest::Number(n) => {
                    self.tag_builders[c].append_value(TypeTag::Number as u8);
                    self.num_builders[c].append_value(n);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                CellIngest::Boolean(b) => {
                    self.tag_builders[c].append_value(TypeTag::Boolean as u8);
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_value(b);
                    self.lane_counts[c].n_bool += 1;
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                CellIngest::Text(s) => {
                    self.tag_builders[c].append_value(TypeTag::Text as u8);
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_value(s);
                    self.lane_counts[c].n_text += 1;
                    self.err_builders[c].append_null();
                }
                CellIngest::ErrorCode(code) => {
                    self.tag_builders[c].append_value(TypeTag::Error as u8);
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_value(code);
                    self.lane_counts[c].n_err += 1;
                }
                CellIngest::DateSerial(serial) | CellIngest::FormattedNumber(serial, _) => {
                    self.tag_builders[c].append_value(TypeTag::Number as u8);
                    self.num_builders[c].append_value(serial);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                CellIngest::DurationSerial(serial) => {
                    self.tag_builders[c].append_value(TypeTag::Number as u8);
                    self.num_builders[c].append_value(serial);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                CellIngest::Pending => {
                    self.tag_builders[c].append_value(TypeTag::Pending as u8);
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
            }
        }
        self.row_in_chunk += 1;
        self.total_rows += 1;
        if self.row_in_chunk >= self.chunk_rows {
            self.finish_chunk();
        }
        if overflow {
            return Err(self.text_overflow_error());
        }
        Ok(())
    }

    /// Append a single row of values. Length must match `ncols`.
    pub fn append_row(&mut self, row: &[LiteralValue]) -> Result<(), ExcelError> {
        assert_eq!(row.len(), self.ncols, "row width mismatch");
        self.provision_if_needed();

        let mut overflow = false;
        let empty = LiteralValue::Empty;
        for (c, v) in row.iter().enumerate() {
            let v = match v {
                LiteralValue::Text(s) if !self.text_fits(c, s.len()) => {
                    overflow = true;
                    &empty
                }
                v => v,
            };
            self.format_builders[c].push(match v {
                LiteralValue::Date(_) => FormatId::DATE.0,
                LiteralValue::DateTime(_) => FormatId::DATETIME.0,
                LiteralValue::Time(_) => FormatId::TIME.0,
                LiteralValue::Duration(_) => FormatId::DURATION.0,
                _ => FormatId::GENERAL.0,
            });
            let tag = match v {
                LiteralValue::Date(_)
                | LiteralValue::DateTime(_)
                | LiteralValue::Time(_)
                | LiteralValue::Duration(_) => TypeTag::Number,
                _ => TypeTag::from_value(v),
            } as u8;
            self.tag_builders[c].append_value(tag);

            match v {
                LiteralValue::Empty => {
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                LiteralValue::Int(i) => {
                    self.num_builders[c].append_value(*i as f64);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                LiteralValue::Number(n) => {
                    self.num_builders[c].append_value(*n);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                LiteralValue::Boolean(b) => {
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_value(*b);
                    self.lane_counts[c].n_bool += 1;
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                LiteralValue::Text(s) => {
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_value(s);
                    self.lane_counts[c].n_text += 1;
                    self.err_builders[c].append_null();
                }
                LiteralValue::Error(e) => {
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_value(map_error_code(e.kind));
                    self.lane_counts[c].n_err += 1;
                }
                // Phase A: coerce temporal to serials in numeric lane with DateTime tag
                LiteralValue::Date(d) => {
                    let dt = d.and_hms_opt(0, 0, 0).unwrap();
                    let serial = formualizer_common::datetime_to_serial_for(self.date_system, &dt);
                    self.num_builders[c].append_value(serial);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                LiteralValue::DateTime(dt) => {
                    let serial = formualizer_common::datetime_to_serial_for(self.date_system, dt);
                    self.num_builders[c].append_value(serial);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                LiteralValue::Time(t) => {
                    let serial = formualizer_common::time_to_fraction(t);
                    self.num_builders[c].append_value(serial);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                LiteralValue::Duration(dur) => {
                    let serial = formualizer_common::duration_to_days_fraction(dur);
                    self.num_builders[c].append_value(serial);
                    self.lane_counts[c].n_num += 1;
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
                LiteralValue::Array(_) => {
                    // Not allowed as a stored scalar; mark as error kind VALUE
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_value(map_error_code(ExcelErrorKind::Value));
                    self.lane_counts[c].n_err += 1;
                }
                LiteralValue::Pending => {
                    // Pending: tag only; all lanes remain null (no error)
                    self.num_builders[c].append_null();
                    self.bool_builders[c].append_null();
                    self.text_builders[c].append_null();
                    self.err_builders[c].append_null();
                }
            }
        }

        self.row_in_chunk += 1;
        self.total_rows += 1;

        if self.row_in_chunk >= self.chunk_rows {
            self.finish_chunk();
        }

        if overflow {
            return Err(self.text_overflow_error());
        }
        Ok(())
    }

    /// Re-create full-capacity lane builders after a chunk flush. Deferred to
    /// the next appended row so a terminal flush (partial or exactly at a chunk
    /// boundary) never allocates builders that [`Self::finish`] would drop.
    #[inline]
    fn provision_if_needed(&mut self) {
        if !self.needs_provision {
            return;
        }
        self.needs_provision = false;
        for c in 0..self.ncols {
            self.num_builders[c] = Float64Builder::with_capacity(self.chunk_rows);
            self.bool_builders[c] = BooleanBuilder::with_capacity(self.chunk_rows);
            // The text payload reserve follows what this column's previous chunk used.
            self.text_builders[c] =
                StringBuilder::with_capacity(self.chunk_rows, self.next_text_bytes[c]);
            self.err_builders[c] = UInt8Builder::with_capacity(self.chunk_rows);
            self.tag_builders[c] = UInt8Builder::with_capacity(self.chunk_rows);
            self.format_builders[c] = Vec::with_capacity(self.chunk_rows);
        }
    }

    fn finish_chunk(&mut self) {
        if self.row_in_chunk == 0 {
            return;
        }
        // A short chunk (a small sheet, or a sheet's last chunk) copies its
        // lanes into exact-size buffers: `finish` keeps the builder's
        // chunk-row capacity, which made every small sheet cost the same as
        // a full chunk per column (8 bytes x 32k rows per numeric lane).
        let exact = self.row_in_chunk.saturating_mul(2) <= self.chunk_rows;
        for c in 0..self.ncols {
            let len = self.row_in_chunk;
            let numbers_arc: Option<Arc<Float64Array>> = if self.lane_counts[c].n_num == 0 {
                None
            } else if exact {
                Some(Arc::new(self.num_builders[c].finish_cloned()))
            } else {
                Some(Arc::new(self.num_builders[c].finish()))
            };
            let booleans_arc: Option<Arc<BooleanArray>> = if self.lane_counts[c].n_bool == 0 {
                None
            } else if exact {
                Some(Arc::new(self.bool_builders[c].finish_cloned()))
            } else {
                Some(Arc::new(self.bool_builders[c].finish()))
            };
            let mut text_bytes = 0usize;
            let text_ref: Option<ArrayRef> = if self.lane_counts[c].n_text == 0 {
                None
            } else {
                let text = if exact {
                    self.text_builders[c].finish_cloned()
                } else {
                    self.text_builders[c].finish()
                };
                text_bytes = text.values().len();
                Some(Arc::new(text))
            };
            let errors_arc: Option<Arc<UInt8Array>> = if self.lane_counts[c].n_err == 0 {
                None
            } else if exact {
                Some(Arc::new(self.err_builders[c].finish_cloned()))
            } else {
                Some(Arc::new(self.err_builders[c].finish()))
            };
            let tags: UInt8Array = if exact {
                self.tag_builders[c].finish_cloned()
            } else {
                self.tag_builders[c].finish()
            };

            let chunk = ColumnChunk {
                numbers: numbers_arc,
                booleans: booleans_arc,
                text: text_ref,
                errors: errors_arc,
                type_tag: Arc::new(tags),
                formula_id: None,
                format: FormatRuns::from_ids(&self.format_builders[c]),
                meta: ColumnChunkMeta {
                    len,
                    non_null_num: self.lane_counts[c].n_num,
                    non_null_bool: self.lane_counts[c].n_bool,
                    non_null_text: self.lane_counts[c].n_text,
                    non_null_err: self.lane_counts[c].n_err,
                },
                lazy_null_numbers: OnceLock::new(),
                lazy_null_booleans: OnceLock::new(),
                lazy_null_text: OnceLock::new(),
                lazy_null_errors: OnceLock::new(),
                lowered_text: OnceLock::new(),
                merged: MergedLaneCache::default(),
                reserve: None,
                overlay: Overlay::new(),
                computed_overlay: Overlay::new(),
            };
            // Most sheets fit in one chunk. Vec's first push otherwise reserves
            // four of these large metadata structs for every column.
            if self.chunks[c].is_empty() {
                self.chunks[c].reserve_exact(1);
            }
            self.chunks[c].push(chunk);

            self.lane_counts[c] = LaneCounts::default();
            self.next_text_bytes[c] = text_bytes;
        }
        self.row_in_chunk = 0;
        self.needs_provision = true;
    }

    pub fn finish(mut self) -> ArrowSheet {
        // flush partial chunk; builders for a next chunk are never provisioned
        self.finish_chunk();

        let mut columns = Vec::with_capacity(self.ncols);
        for (idx, mut chunks) in self.chunks.into_iter().enumerate() {
            // Loading is complete; spare geometric growth slots need not stay
            // resident for the lifetime of the workbook.
            chunks.shrink_to_fit();
            columns.push(ArrowColumn {
                chunks,
                sparse_chunks: FxHashMap::default(),
                index: idx as u32,
            });
        }
        // Precompute chunk starts from first column and enforce alignment across columns
        let mut chunk_starts: Vec<usize> = Vec::new();
        if let Some(col0) = columns.first() {
            let chunks_len0 = col0.chunks.len();
            for (ci, col) in columns.iter().enumerate() {
                if col.chunks.len() != chunks_len0 {
                    panic!(
                        "ArrowSheet chunk misalignment: column {} chunks={} != {}",
                        ci,
                        col.chunks.len(),
                        chunks_len0
                    );
                }
            }
            let mut cur = 0usize;
            for i in 0..chunks_len0 {
                let len_i = col0.chunks[i].type_tag.len();
                for (ci, col) in columns.iter().enumerate() {
                    let got = col.chunks[i].type_tag.len();
                    if got != len_i {
                        panic!(
                            "ArrowSheet chunk row-length misalignment at chunk {i}: col {ci} len={got} != {len_i}"
                        );
                    }
                }
                chunk_starts.push(cur);
                cur += len_i;
            }
        }
        ArrowSheet {
            name: self.name,
            date_system: self.date_system,
            columns,
            nrows: self.total_rows,
            chunk_starts,
            chunk_rows: self.chunk_rows,
        }
    }
}

pub fn map_error_code(kind: ExcelErrorKind) -> u8 {
    match kind {
        ExcelErrorKind::Null => 1,
        ExcelErrorKind::Ref => 2,
        ExcelErrorKind::Name => 3,
        ExcelErrorKind::Value => 4,
        ExcelErrorKind::Div => 5,
        ExcelErrorKind::Na => 6,
        ExcelErrorKind::Num => 7,
        ExcelErrorKind::Error => 8,
        ExcelErrorKind::NImpl => 9,
        ExcelErrorKind::Spill => 10,
        ExcelErrorKind::Calc => 11,
        ExcelErrorKind::Circ => 12,
        ExcelErrorKind::Cancelled => 13,
        _ => 8,
    }
}

pub fn unmap_error_code(code: u8) -> ExcelErrorKind {
    match code {
        1 => ExcelErrorKind::Null,
        2 => ExcelErrorKind::Ref,
        3 => ExcelErrorKind::Name,
        4 => ExcelErrorKind::Value,
        5 => ExcelErrorKind::Div,
        6 => ExcelErrorKind::Na,
        7 => ExcelErrorKind::Num,
        8 => ExcelErrorKind::Error,
        9 => ExcelErrorKind::NImpl,
        10 => ExcelErrorKind::Spill,
        11 => ExcelErrorKind::Calc,
        12 => ExcelErrorKind::Circ,
        13 => ExcelErrorKind::Cancelled,
        _ => ExcelErrorKind::Error,
    }
}

// ─────────────────────────── Overlay (Phase C) ────────────────────────────

/// Zero-allocation cell token for ingestion.
pub enum CellIngest<'a> {
    Empty,
    Number(f64),
    Boolean(bool),
    Text(&'a str),
    ErrorCode(u8),
    DateSerial(f64),
    DurationSerial(f64),
    FormattedNumber(f64, FormatId),
    Pending,
}

#[derive(Debug, Clone, PartialEq)]
pub enum OverlayValue {
    Empty,
    Number(f64),
    /// Date/Time/DateTime stored as an Excel serial in the numeric lane.
    DateTime(f64),
    /// Duration stored as an Excel-style day-fraction in the numeric lane.
    Duration(f64),
    Boolean(bool),
    Text(Arc<str>),
    Error(u8),
    /// Exceptional Rust function failure; retain its typed payload through reads.
    FunctionPanicked(Arc<ExcelError>),
    Pending,
}

impl OverlayValue {
    pub fn from_literal_value(
        value: &LiteralValue,
        date_system: crate::engine::DateSystem,
    ) -> Self {
        match value {
            LiteralValue::Empty => OverlayValue::Empty,
            LiteralValue::Int(i) => OverlayValue::Number(*i as f64),
            LiteralValue::Number(n) => OverlayValue::Number(*n),
            LiteralValue::Boolean(b) => OverlayValue::Boolean(*b),
            LiteralValue::Text(s) if s.is_empty() => OverlayValue::Text(Arc::default()),
            LiteralValue::Text(s) => OverlayValue::Text(Arc::from(s.as_str())),
            LiteralValue::Error(e)
                if matches!(
                    e.extra(),
                    formualizer_common::ExcelErrorExtra::FunctionPanicked { .. }
                ) =>
            {
                OverlayValue::FunctionPanicked(Arc::new(e.clone()))
            }
            LiteralValue::Error(e) => OverlayValue::Error(map_error_code(e.kind)),
            LiteralValue::Date(d) => {
                let dt = d.and_hms_opt(0, 0, 0).unwrap();
                OverlayValue::DateTime(formualizer_common::datetime_to_serial_for(date_system, &dt))
            }
            LiteralValue::DateTime(dt) => {
                OverlayValue::DateTime(formualizer_common::datetime_to_serial_for(date_system, dt))
            }
            LiteralValue::Time(t) => {
                OverlayValue::DateTime(formualizer_common::time_to_fraction(t))
            }
            LiteralValue::Duration(d) => {
                OverlayValue::Duration(formualizer_common::duration_to_days_fraction(d))
            }
            LiteralValue::Pending => OverlayValue::Pending,
            LiteralValue::Array(_) => OverlayValue::Error(map_error_code(ExcelErrorKind::Value)),
        }
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        match self {
            OverlayValue::Empty | OverlayValue::Pending => 0,
            OverlayValue::Number(_) | OverlayValue::DateTime(_) | OverlayValue::Duration(_) => {
                core::mem::size_of::<f64>()
            }
            OverlayValue::Boolean(_) => core::mem::size_of::<bool>(),
            OverlayValue::Error(_) => core::mem::size_of::<u8>(),
            OverlayValue::FunctionPanicked(e) => {
                let text = match e.extra() {
                    formualizer_common::ExcelErrorExtra::FunctionPanicked { function, message } => {
                        function.capacity() + message.as_ref().map_or(0, String::capacity)
                    }
                    _ => 0,
                };
                core::mem::size_of::<ExcelError>() + text
            }
            // Deterministic estimate: count string bytes only.
            OverlayValue::Text(s) => s.len(),
        }
    }

    #[inline]
    pub(crate) fn type_tag(&self) -> TypeTag {
        match self {
            OverlayValue::Empty => TypeTag::Empty,
            OverlayValue::Number(_) => TypeTag::Number,
            OverlayValue::DateTime(_) => TypeTag::DateTime,
            OverlayValue::Duration(_) => TypeTag::Duration,
            OverlayValue::Boolean(_) => TypeTag::Boolean,
            OverlayValue::Text(_) => TypeTag::Text,
            OverlayValue::Error(_) | OverlayValue::FunctionPanicked(_) => TypeTag::Error,
            OverlayValue::Pending => TypeTag::Pending,
        }
    }

    #[inline]
    pub(crate) fn numeric_lane_value(&self) -> Option<f64> {
        match self {
            OverlayValue::Number(n) | OverlayValue::DateTime(n) | OverlayValue::Duration(n) => {
                Some(*n)
            }
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn boolean_lane_value(&self) -> Option<bool> {
        match self {
            OverlayValue::Boolean(b) => Some(*b),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn text_lane_value(&self) -> Option<&str> {
        match self {
            OverlayValue::Text(s) => Some(s.as_ref()),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn error_lane_value(&self) -> Option<u8> {
        match self {
            OverlayValue::Error(code) => Some(*code),
            OverlayValue::FunctionPanicked(e) => Some(map_error_code(e.kind)),
            _ => None,
        }
    }

    pub(crate) fn lowered_text_value(&self) -> Option<String> {
        match self {
            OverlayValue::Text(s) => Some(crate::text_collation::narrow_key(s)),
            OverlayValue::Number(n) | OverlayValue::DateTime(n) | OverlayValue::Duration(n) => {
                Some(n.to_string())
            }
            OverlayValue::Boolean(b) => Some(if *b { "true" } else { "false" }.to_string()),
            OverlayValue::Empty
            | OverlayValue::Error(_)
            | OverlayValue::FunctionPanicked(_)
            | OverlayValue::Pending => None,
        }
    }

    pub(crate) fn to_literal_for(&self, date_system: crate::engine::DateSystem) -> LiteralValue {
        match self {
            OverlayValue::Empty => LiteralValue::Empty,
            OverlayValue::Number(n) => LiteralValue::Number(*n),
            OverlayValue::DateTime(serial) | OverlayValue::Duration(serial) => {
                let _ = date_system;
                LiteralValue::Number(*serial)
            }
            OverlayValue::Boolean(b) => LiteralValue::Boolean(*b),
            OverlayValue::Text(s) => LiteralValue::Text((**s).to_string()),
            OverlayValue::FunctionPanicked(e) => LiteralValue::Error((**e).clone()),
            OverlayValue::Error(code) => {
                LiteralValue::Error(ExcelError::new(unmap_error_code(*code)))
            }
            OverlayValue::Pending => LiteralValue::Pending,
        }
    }

    #[cfg(test)]
    pub(crate) fn to_literal(&self) -> LiteralValue {
        self.to_literal_for(crate::engine::DateSystem::Excel1900)
    }
}

#[derive(Debug, Clone)]
pub(crate) enum OverlayScalar<'a> {
    Borrowed(&'a OverlayValue),
    Owned(OverlayValue),
    /// The Arrow string buffer owns these bytes for the lifetime of the read.
    Text(&'a str),
}

impl OverlayScalar<'_> {
    #[inline]
    fn overlay_value_ref(&self) -> Option<&OverlayValue> {
        match self {
            Self::Borrowed(value) => Some(value),
            Self::Owned(value) => Some(value),
            Self::Text(_) => None,
        }
    }

    #[inline]
    pub(crate) fn to_overlay_value(&self) -> OverlayValue {
        match self {
            Self::Text(text) => OverlayValue::Text(Arc::from(*text)),
            Self::Borrowed(value) => (*value).clone(),
            Self::Owned(value) => value.clone(),
        }
    }

    #[inline]
    pub(crate) fn type_tag(&self) -> TypeTag {
        self.overlay_value_ref()
            .map_or(TypeTag::Text, OverlayValue::type_tag)
    }

    #[inline]
    pub(crate) fn numeric_lane_value(&self) -> Option<f64> {
        self.overlay_value_ref()?.numeric_lane_value()
    }

    #[inline]
    pub(crate) fn boolean_lane_value(&self) -> Option<bool> {
        self.overlay_value_ref()?.boolean_lane_value()
    }

    #[inline]
    pub(crate) fn text_lane_value(&self) -> Option<&str> {
        match self {
            Self::Text(text) => Some(text),
            _ => self.overlay_value_ref()?.text_lane_value(),
        }
    }

    #[inline]
    pub(crate) fn error_lane_value(&self) -> Option<u8> {
        self.overlay_value_ref()?.error_lane_value()
    }

    pub(crate) fn lowered_text_value(&self) -> Option<String> {
        match self {
            Self::Text(text) => {
                Some(crate::builtins::lookup::lookup_utils::fold_text_boxed(text).into_string())
            }
            _ => self.overlay_value_ref()?.lowered_text_value(),
        }
    }

    pub(crate) fn to_literal_for(&self, date_system: crate::engine::DateSystem) -> LiteralValue {
        match self {
            Self::Text(text) => LiteralValue::Text((*text).to_owned()),
            Self::Borrowed(value) => value.to_literal_for(date_system),
            Self::Owned(value) => value.to_literal_for(date_system),
        }
    }

    #[cfg(test)]
    pub(crate) fn to_literal(&self) -> LiteralValue {
        self.to_literal_for(crate::engine::DateSystem::Excel1900)
    }
}

const OVERLAY_ENTRY_BASE_BYTES: usize = 32;
const OVERLAY_FRAGMENT_BASE_BYTES: usize = 48;

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub(crate) struct OverlayFragmentPayload {
    type_tags: Arc<UInt8Array>,
    panic_errors: Option<Box<FxHashMap<usize, Arc<ExcelError>>>>,
    numbers: Option<Arc<Float64Array>>,
    booleans: Option<Arc<BooleanArray>>,
    text: Option<ArrayRef>,
    errors: Option<Arc<UInt8Array>>,
    estimated_bytes: usize,
    /// Length of the lane buffers this payload views (its own length unless
    /// it is a zero-copy slice of a larger payload).
    root_len: usize,
}

impl OverlayFragmentPayload {
    /// A slice keeps sharing its parent's buffers while it is at least a
    /// quarter of them (or they are tiny); smaller slices are copied so a
    /// split never pins more than max(4x its size, SHARE_ALWAYS_LEN). Each
    /// element is therefore copied O(log) times over any sequence of splits,
    /// and a split is O(1) otherwise.
    const SHARE_MIN_FRACTION: usize = 4;
    const SHARE_ALWAYS_LEN: usize = 64;

    #[inline]
    fn shares(root_len: usize, len: usize) -> bool {
        root_len <= Self::SHARE_ALWAYS_LEN
            || len.saturating_mul(Self::SHARE_MIN_FRACTION) >= root_len
    }

    #[inline]
    fn len(&self) -> usize {
        self.type_tags.len()
    }

    fn slice(&self, offset: usize, len: usize) -> Self {
        debug_assert!(offset.saturating_add(len) <= self.len());
        if len == self.len() {
            return self.clone();
        }
        if !Self::shares(self.root_len, len) {
            return Self::from_values(self.values_slice(offset, len));
        }
        fn cut<A: Array + Clone + 'static>(a: &Arc<A>, offset: usize, len: usize) -> Arc<A> {
            let sliced = a.slice(offset, len);
            Arc::new(
                sliced
                    .as_any()
                    .downcast_ref::<A>()
                    .expect("slice keeps the array type")
                    .clone(),
            )
        }
        let own = self.len().max(1);
        Self {
            type_tags: cut(&self.type_tags, offset, len),
            panic_errors: self.panic_errors.as_ref().map(|errors| {
                Box::new(
                    errors
                        .iter()
                        .filter(|(i, _)| **i >= offset && **i < offset + len)
                        .map(|(i, e)| (*i - offset, e.clone()))
                        .collect(),
                )
            }),
            numbers: self.numbers.as_ref().map(|a| cut(a, offset, len)),
            booleans: self.booleans.as_ref().map(|a| cut(a, offset, len)),
            text: self.text.as_ref().map(|a| a.slice(offset, len)),
            errors: self.errors.as_ref().map(|a| cut(a, offset, len)),
            // Proportional share of the parent's estimate: deterministic, and
            // the pieces of a split sum to at most the parent.
            estimated_bytes: self.estimated_bytes.saturating_mul(len) / own,
            root_len: self.root_len,
        }
    }

    /// Sparse removals can leave almost all the text in a single row.
    /// Apportion only fixed costs by row count. Copy if a slice would pin
    /// disproportionate text storage, including after repeated cuts.
    fn sparse_slice(&self, offset: usize, len: usize) -> Self {
        if len == self.len() || !Self::shares(self.root_len, len) {
            return self.slice(offset, len);
        }
        if self.panic_errors.is_some() {
            return Self::from_values(self.values_slice(offset, len));
        }
        let Some(text) = &self.text else {
            return self.slice(offset, len);
        };
        let text = text
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("UTF-8 payload");
        let offsets = text.value_offsets();
        let live = (offsets[offset + len] - offsets[offset]) as usize;
        let root_bytes = text.values().len();
        if root_bytes > 4096 && live.saturating_mul(Self::SHARE_MIN_FRACTION) < root_bytes {
            return Self::from_values(self.values_slice(offset, len));
        }
        let parent_live = (offsets[self.len()] - offsets[0]) as usize;
        let fixed = self.estimated_bytes.saturating_sub(parent_live);
        let mut slice = self.slice(offset, len);
        slice.estimated_bytes = live.saturating_add(fixed.saturating_mul(len) / self.len());
        slice
    }

    fn from_values(values: Vec<OverlayValue>) -> Self {
        let len = values.len();
        let mut tag_b = UInt8Builder::with_capacity(len);
        let mut nb = Float64Builder::with_capacity(len);
        if len != 0 && values.iter().all(|v| matches!(v, OverlayValue::Number(_))) {
            tag_b.append_value_n(TypeTag::Number as u8, len);
            for value in values {
                if let OverlayValue::Number(number) = value {
                    nb.append_value(number);
                }
            }
            let type_tags = Arc::new(tag_b.finish());
            let numbers = Arc::new(nb.finish());
            return Self {
                estimated_bytes: type_tags.get_array_memory_size()
                    + numbers.get_array_memory_size(),
                type_tags,
                panic_errors: None,
                numbers: Some(numbers),
                booleans: None,
                text: None,
                errors: None,
                root_len: len,
            };
        }
        let mut bb = BooleanBuilder::with_capacity(len);
        let mut sb = StringBuilder::with_capacity(len, len.saturating_mul(8));
        let mut eb = UInt8Builder::with_capacity(len);
        let mut non_num = 0usize;
        let mut non_bool = 0usize;
        let mut non_text = 0usize;
        let mut non_err = 0usize;

        let mut panic_errors = None;
        let mut panic_bytes = 0usize;
        for (i, value) in values.iter().enumerate() {
            if let OverlayValue::FunctionPanicked(error) = value {
                panic_errors
                    .get_or_insert_with(|| Box::new(FxHashMap::default()))
                    .insert(i, error.clone());
                panic_bytes = panic_bytes
                    .saturating_add(value.estimated_payload_bytes() + OVERLAY_ENTRY_BASE_BYTES);
            }
            append_overlay_value_to_lane_builders(
                value,
                &mut tag_b,
                &mut nb,
                &mut bb,
                &mut sb,
                &mut eb,
                &mut non_num,
                &mut non_bool,
                &mut non_text,
                &mut non_err,
            );
        }

        let type_tags = Arc::new(tag_b.finish());
        let numbers = {
            let a = nb.finish();
            (non_num > 0).then(|| Arc::new(a))
        };
        let booleans = {
            let a = bb.finish();
            (non_bool > 0).then(|| Arc::new(a))
        };
        let text = {
            let a = sb.finish();
            (non_text > 0).then(|| Arc::new(a) as ArrayRef)
        };
        let errors = {
            let a = eb.finish();
            (non_err > 0).then(|| Arc::new(a))
        };

        let estimated_bytes = type_tags
            .get_array_memory_size()
            .saturating_add(
                numbers
                    .as_ref()
                    .map(|a| a.get_array_memory_size())
                    .unwrap_or(0),
            )
            .saturating_add(
                booleans
                    .as_ref()
                    .map(|a| a.get_array_memory_size())
                    .unwrap_or(0),
            )
            .saturating_add(
                text.as_ref()
                    .map(|a| a.get_array_memory_size())
                    .unwrap_or(0),
            )
            .saturating_add(
                errors
                    .as_ref()
                    .map(|a| a.get_array_memory_size())
                    .unwrap_or(0),
            );

        Self {
            type_tags,
            panic_errors,
            numbers,
            booleans,
            text,
            errors,
            estimated_bytes: estimated_bytes.saturating_add(panic_bytes),
            root_len: len,
        }
    }

    fn overlay_value(&self, idx: usize) -> Option<OverlayValue> {
        if idx >= self.type_tags.len() || self.type_tags.is_null(idx) {
            return None;
        }
        match TypeTag::from_u8(self.type_tags.value(idx)) {
            TypeTag::Empty => Some(OverlayValue::Empty),
            TypeTag::Number => Some(OverlayValue::Number(self.number_at(idx)?)),
            TypeTag::DateTime => Some(OverlayValue::DateTime(self.number_at(idx)?)),
            TypeTag::Duration => Some(OverlayValue::Duration(self.number_at(idx)?)),
            TypeTag::Boolean => Some(OverlayValue::Boolean(self.boolean_at(idx)?)),
            TypeTag::Text => Some(OverlayValue::Text(Arc::from(self.text_at(idx)?))),
            TypeTag::Error => Some(
                self.panic_errors
                    .as_ref()
                    .and_then(|errors| errors.get(&idx))
                    .map(|e| OverlayValue::FunctionPanicked(e.clone()))
                    .unwrap_or(OverlayValue::Error(self.error_at(idx)?)),
            ),
            TypeTag::Pending => Some(OverlayValue::Pending),
        }
    }

    #[inline]
    fn get_scalar(&self, idx: usize) -> Option<OverlayScalar<'_>> {
        if self.type_tags.values().get(idx) == Some(&(TypeTag::Text as u8))
            && self.type_tags.is_valid(idx)
        {
            return self.text_at(idx).map(OverlayScalar::Text);
        }
        self.overlay_value(idx).map(OverlayScalar::Owned)
    }

    #[inline]
    fn number_at(&self, idx: usize) -> Option<f64> {
        let arr = self.numbers.as_ref()?;
        (!arr.is_null(idx)).then(|| arr.value(idx))
    }

    #[inline]
    fn boolean_at(&self, idx: usize) -> Option<bool> {
        let arr = self.booleans.as_ref()?;
        (!arr.is_null(idx)).then(|| arr.value(idx))
    }

    #[inline]
    fn text_at(&self, idx: usize) -> Option<&str> {
        let arr = self.text.as_ref()?;
        let arr = arr.as_any().downcast_ref::<StringArray>()?;
        (!arr.is_null(idx)).then(|| arr.value(idx))
    }

    #[inline]
    fn error_at(&self, idx: usize) -> Option<u8> {
        let arr = self.errors.as_ref()?;
        (!arr.is_null(idx)).then(|| arr.value(idx))
    }

    #[inline]
    fn values_slice(&self, start: usize, len: usize) -> Vec<OverlayValue> {
        (start..start.saturating_add(len))
            .filter_map(|idx| self.overlay_value(idx))
            .collect()
    }

    #[inline]
    fn estimated_bytes(&self) -> usize {
        self.estimated_bytes
    }
}
#[derive(Debug, Clone)]
pub(crate) enum OverlayFragment {
    SparseOffsets {
        /// Strictly ascending; shared between the pieces of a split.
        offsets: arrow_buffer::ScalarBuffer<u32>,
        payload: OverlayFragmentPayload,
    },
    DenseRange {
        start: u32,
        len: u32,
        payload: OverlayFragmentPayload,
    },
    RunRange {
        start: u32,
        len: u32,
        run_ends: RunEnds,
        payload: OverlayFragmentPayload,
    },
}

/// Exclusive run ends of a `RunRange`, relative to the fragment start. The
/// buffer is shared between the pieces of a split: run `i` of a piece ends at
/// `ends[i] - base`, capped at the piece length.
#[derive(Debug, Clone)]
pub(crate) struct RunEnds {
    ends: arrow_buffer::ScalarBuffer<u32>,
    base: u32,
    len: u32,
}

impl RunEnds {
    fn new(ends: Vec<u32>) -> Self {
        let len = ends.last().copied().unwrap_or(0);
        Self {
            ends: ends.into(),
            base: 0,
            len,
        }
    }

    #[inline]
    fn count(&self) -> usize {
        self.ends.len()
    }

    /// Exclusive end of run `idx`, relative to the piece start.
    #[inline]
    fn end(&self, idx: usize) -> usize {
        (self.ends[idx] - self.base).min(self.len) as usize
    }

    /// Index of the run holding relative offset `rel`.
    #[inline]
    fn run_at(&self, rel: usize) -> usize {
        let key = rel as u64 + self.base as u64;
        self.ends.partition_point(|end| (*end as u64) <= key)
    }

    /// The runs of `[rel_start, rel_end)` as `(ends, first run index, run count)`.
    fn slice(&self, rel_start: usize, rel_end: usize, share: bool) -> (Self, usize, usize) {
        let lo = self.run_at(rel_start);
        let hi = self.run_at(rel_end - 1) + 1;
        let len = (rel_end - rel_start) as u32;
        let ends = if share {
            Self {
                ends: self.ends.slice(lo, hi - lo),
                base: self.base + rel_start as u32,
                len,
            }
        } else {
            let mut ends: Vec<u32> = (lo..hi)
                .map(|idx| (self.end(idx) - rel_start) as u32)
                .collect();
            if let Some(last) = ends.last_mut() {
                *last = (*last).min(len);
            }
            Self::new(ends)
        };
        (ends, lo, hi - lo)
    }
}

impl OverlayFragment {
    const MAX_SPLIT_SEGMENTS_BEFORE_SPARSE_FALLBACK: usize = 128;
    /// A sparse fragment left with more pieces than this is copied into one.
    const MAX_SPARSE_SPLIT_SEGMENTS: usize = 4;

    pub(crate) fn sparse_offsets(items: Vec<(usize, OverlayValue)>) -> Option<Self> {
        if items.is_empty() {
            return None;
        }
        // Coalesced computed writes and slices already have distinct sorted
        // offsets. Other callers may supply duplicates; retain the last write.
        let items = if items.windows(2).all(|w| w[0].0 < w[1].0) {
            items
        } else {
            items
                .into_iter()
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect()
        };
        let (offsets, values): (Vec<u32>, Vec<OverlayValue>) = items
            .into_iter()
            .map(|(offset, value)| {
                (
                    u32::try_from(offset).expect("overlay offset fits in u32"),
                    value,
                )
            })
            .unzip();

        Some(Self::SparseOffsets {
            offsets: offsets.into(),
            payload: OverlayFragmentPayload::from_values(values),
        })
    }

    pub(crate) fn sparse_offsets_if_estimated_smaller_than_points(
        items: Vec<(usize, OverlayValue)>,
        point_estimate: usize,
    ) -> Option<Result<Self, Vec<(usize, OverlayValue)>>> {
        // A sparse fragment always owns its offsets and a non-null tag array.
        // For short sorted groups this alone can exceed the point estimate.
        let min_bytes = OVERLAY_FRAGMENT_BASE_BYTES
            .saturating_add(size_of::<UInt8Array>())
            .saturating_add(items.len().saturating_mul(size_of::<u32>() + 1));
        if !items.is_empty()
            && min_bytes >= point_estimate
            && items.windows(2).all(|w| w[0].0 < w[1].0)
        {
            return Some(Err(items));
        }
        let fragment = Self::sparse_offsets(items)?;
        if fragment.estimated_bytes() < point_estimate {
            Some(Ok(fragment))
        } else {
            Some(Err(fragment.cells()))
        }
    }

    pub(crate) fn dense_range(start: usize, values: Vec<OverlayValue>) -> Option<Self> {
        let len = values.len();
        if len == 0 {
            return None;
        }
        Some(Self::DenseRange {
            start: u32::try_from(start).expect("overlay start fits in u32"),
            len: u32::try_from(len).expect("overlay length fits in u32"),
            payload: OverlayFragmentPayload::from_values(values),
        })
    }

    pub(crate) fn run_range(start: usize, values: Vec<OverlayValue>) -> Option<Self> {
        if values.is_empty() {
            return None;
        }

        let mut run_ends = Vec::new();
        let mut run_values = Vec::new();
        let mut current = values[0].clone();
        for (idx, value) in values.iter().enumerate().skip(1) {
            if *value != current {
                run_ends.push(idx);
                run_values.push(current);
                current = value.clone();
            }
        }
        run_ends.push(values.len());
        run_values.push(current);

        Self::run_range_from_parts(start, values.len(), run_ends, run_values)
    }

    fn run_range_from_parts(
        start: usize,
        len: usize,
        run_ends: Vec<usize>,
        values: Vec<OverlayValue>,
    ) -> Option<Self> {
        if len == 0 || run_ends.is_empty() || run_ends.len() != values.len() {
            return None;
        }

        let mut merged_ends: Vec<u32> = Vec::with_capacity(run_ends.len());
        let mut merged_values: Vec<OverlayValue> = Vec::with_capacity(values.len());
        let mut prev_end = 0usize;
        for (end, value) in run_ends.into_iter().zip(values) {
            if end <= prev_end || end > len {
                return None;
            }
            if merged_values.last().is_some_and(|last| *last == value) {
                if let Some(last_end) = merged_ends.last_mut() {
                    *last_end = u32::try_from(end).expect("run end fits in u32");
                }
            } else {
                merged_ends.push(u32::try_from(end).expect("run end fits in u32"));
                merged_values.push(value);
            }
            prev_end = end;
        }

        if prev_end != len || merged_ends.last().copied() != Some(len as u32) {
            return None;
        }

        Some(Self::RunRange {
            start: u32::try_from(start).expect("overlay start fits in u32"),
            len: u32::try_from(len).expect("overlay length fits in u32"),
            run_ends: RunEnds::new(merged_ends),
            payload: OverlayFragmentPayload::from_values(merged_values),
        })
    }

    #[inline]
    fn estimated_bytes(&self) -> usize {
        match self {
            OverlayFragment::SparseOffsets { offsets, payload } => OVERLAY_FRAGMENT_BASE_BYTES
                .saturating_add(offsets.len().saturating_mul(core::mem::size_of::<u32>()))
                .saturating_add(payload.estimated_bytes()),
            OverlayFragment::DenseRange { payload, .. } => {
                OVERLAY_FRAGMENT_BASE_BYTES.saturating_add(payload.estimated_bytes())
            }
            OverlayFragment::RunRange {
                run_ends, payload, ..
            } => OVERLAY_FRAGMENT_BASE_BYTES
                .saturating_add(run_ends.count().saturating_mul(core::mem::size_of::<u32>()))
                .saturating_add(payload.estimated_bytes()),
        }
    }

    #[inline]
    fn coverage_len(&self) -> usize {
        match self {
            OverlayFragment::SparseOffsets { offsets, .. } => offsets.len(),
            OverlayFragment::DenseRange { len, .. } | OverlayFragment::RunRange { len, .. } => {
                *len as usize
            }
        }
    }

    pub(crate) fn max_covered_offset(&self) -> usize {
        match self {
            OverlayFragment::SparseOffsets { offsets, .. } => {
                offsets.iter().copied().max().unwrap_or(0) as usize
            }
            OverlayFragment::DenseRange { start, len, .. }
            | OverlayFragment::RunRange { start, len, .. } => (*start as usize)
                .saturating_add(*len as usize)
                .saturating_sub(1),
        }
    }

    fn interval_coverage(&self) -> Option<core::ops::Range<usize>> {
        match self {
            OverlayFragment::DenseRange { start, len, .. }
            | OverlayFragment::RunRange { start, len, .. } => {
                let start = *start as usize;
                Some(start..start.saturating_add(*len as usize))
            }
            OverlayFragment::SparseOffsets { .. } => None,
        }
    }

    fn sparse_offsets_slice(&self) -> Option<&[u32]> {
        match self {
            OverlayFragment::SparseOffsets { offsets, .. } => Some(offsets),
            _ => None,
        }
    }

    fn has_any_in_range(&self, range: core::ops::Range<usize>) -> bool {
        if range.is_empty() {
            return false;
        }
        match self {
            OverlayFragment::SparseOffsets { offsets, .. } => {
                let start = u32::try_from(range.start).unwrap_or(u32::MAX);
                let idx = offsets.partition_point(|off| *off < start);
                offsets
                    .get(idx)
                    .is_some_and(|off| (*off as usize) < range.end)
            }
            OverlayFragment::DenseRange { .. } | OverlayFragment::RunRange { .. } => self
                .interval_coverage()
                .is_some_and(|r| r.start < range.end && range.start < r.end),
        }
    }

    fn intersects_fragment_exact(&self, replacement: &OverlayFragment) -> bool {
        if let Some(offsets) = replacement.sparse_offsets_slice() {
            self.intersects_sparse_offsets(offsets)
        } else if let Some(range) = replacement.interval_coverage() {
            self.intersects_interval(range)
        } else {
            false
        }
    }

    fn intersects_interval(&self, range: core::ops::Range<usize>) -> bool {
        if range.is_empty() {
            return false;
        }
        match self {
            OverlayFragment::SparseOffsets { offsets, .. } => {
                let start = u32::try_from(range.start).unwrap_or(u32::MAX);
                let idx = offsets.partition_point(|off| *off < start);
                offsets
                    .get(idx)
                    .is_some_and(|off| (*off as usize) < range.end)
            }
            OverlayFragment::DenseRange { .. } | OverlayFragment::RunRange { .. } => self
                .interval_coverage()
                .is_some_and(|own| own.start < range.end && range.start < own.end),
        }
    }

    fn intersects_sparse_offsets(&self, replacement_offsets: &[u32]) -> bool {
        if replacement_offsets.is_empty() {
            return false;
        }
        match self {
            OverlayFragment::SparseOffsets { offsets, .. } => {
                Self::sorted_offsets_intersect(offsets, replacement_offsets)
            }
            OverlayFragment::DenseRange { .. } | OverlayFragment::RunRange { .. } => {
                self.interval_coverage().is_some_and(|range| {
                    let start = u32::try_from(range.start).unwrap_or(u32::MAX);
                    let idx = replacement_offsets.partition_point(|off| *off < start);
                    replacement_offsets
                        .get(idx)
                        .is_some_and(|off| (*off as usize) < range.end)
                })
            }
        }
    }

    fn sorted_offsets_intersect(a: &[u32], b: &[u32]) -> bool {
        Self::sorted_offset_matches(a, b).next().is_some()
    }

    /// Positions in `offsets` of the values also in `others`; both are strictly
    /// ascending. Walks the shorter list and gallops through the longer one, so
    /// finding one offset among many is a binary search.
    fn sorted_offset_matches<'a>(
        offsets: &'a [u32],
        others: &'a [u32],
    ) -> impl Iterator<Item = usize> + 'a {
        let walk_others = others.len() < offsets.len();
        let (short, long) = if walk_others {
            (others, offsets)
        } else {
            (offsets, others)
        };
        let mut next = 0usize;
        short.iter().enumerate().filter_map(move |(idx, off)| {
            let mut probe = next;
            let mut step = 1usize;
            while long.get(probe).is_some_and(|candidate| candidate < off) {
                next = probe + 1;
                probe += step;
                step *= 2;
            }
            next += long[next..probe.min(long.len())].partition_point(|candidate| candidate < off);
            (long.get(next) == Some(off)).then_some(if walk_others { next } else { idx })
        })
    }

    fn covers_offset(&self, off: usize) -> bool {
        self.get_scalar(off).is_some()
    }

    /// Coverage test without reading the value (payload entries are never
    /// null, so coverage is the interval or the offset list).
    #[inline]
    fn covers_offset_fast(&self, off: usize) -> bool {
        match self {
            OverlayFragment::SparseOffsets { offsets, .. } => {
                u32::try_from(off).is_ok_and(|off| offsets.binary_search(&off).is_ok())
            }
            OverlayFragment::DenseRange { start, len, .. }
            | OverlayFragment::RunRange { start, len, .. } => {
                let start = *start as usize;
                off >= start && off - start < *len as usize
            }
        }
    }

    /// Take the points this fragment covers into a rebuilt fragment of the
    /// same kind. `None` when it covers no point. Returns the bytes of the
    /// removed points (estimated like `Overlay::point_estimate`).
    fn fold_points(
        &self,
        points: &mut FxHashMap<usize, OverlayValue>,
    ) -> Option<(usize, OverlayFragment)> {
        let mut removed = 0usize;
        let mut take = |off: usize, points: &mut FxHashMap<usize, OverlayValue>| {
            points.remove(&off).inspect(|v| {
                removed = removed.saturating_add(Overlay::point_estimate(v));
            })
        };
        match self {
            OverlayFragment::SparseOffsets { offsets, payload } => {
                if !offsets
                    .iter()
                    .any(|off| points.contains_key(&(*off as usize)))
                {
                    return None;
                }
                let cells: Vec<_> = offsets
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, off)| {
                        let off = *off as usize;
                        take(off, points)
                            .or_else(|| payload.overlay_value(idx))
                            .map(|v| (off, v))
                    })
                    .collect();
                let rebuilt = OverlayFragment::sparse_offsets(cells)?;
                Some((removed, rebuilt))
            }
            OverlayFragment::DenseRange { start, len, .. }
            | OverlayFragment::RunRange { start, len, .. } => {
                let start = *start as usize;
                let len = *len as usize;
                if !(start..start + len).any(|off| points.contains_key(&off)) {
                    return None;
                }
                let values: Vec<OverlayValue> = (start..start + len)
                    .map(|off| {
                        take(off, points).unwrap_or_else(|| {
                            self.get_scalar(off)
                                .expect("fragment covers its interval")
                                .to_overlay_value()
                        })
                    })
                    .collect();
                let rebuilt = if matches!(self, OverlayFragment::RunRange { .. }) {
                    OverlayFragment::run_range(start, values)?
                } else {
                    OverlayFragment::dense_range(start, values)?
                };
                Some((removed, rebuilt))
            }
        }
    }

    fn get_scalar(&self, off: usize) -> Option<OverlayScalar<'_>> {
        match self {
            OverlayFragment::SparseOffsets { offsets, payload } => {
                let off = u32::try_from(off).ok()?;
                let idx = offsets.binary_search(&off).ok()?;
                payload.get_scalar(idx)
            }
            OverlayFragment::DenseRange {
                start,
                len,
                payload,
            } => {
                let start = *start as usize;
                let rel = off.checked_sub(start)?;
                if rel >= *len as usize {
                    return None;
                }
                payload.get_scalar(rel)
            }
            OverlayFragment::RunRange {
                start,
                len,
                run_ends,
                payload,
            } => {
                let start = *start as usize;
                let rel = off.checked_sub(start)?;
                if rel >= *len as usize {
                    return None;
                }
                payload.get_scalar(run_ends.run_at(rel))
            }
        }
    }

    fn subtract_fragment(&self, replacement: &OverlayFragment) -> Vec<OverlayFragment> {
        if let Some(offsets) = replacement.sparse_offsets_slice() {
            self.subtract_sparse_offsets(offsets)
        } else if let Some(range) = replacement.interval_coverage() {
            self.subtract_interval(range)
        } else {
            vec![self.clone()]
        }
    }

    fn subtract_offset(&self, off: usize) -> Vec<OverlayFragment> {
        match self {
            OverlayFragment::SparseOffsets { .. } => {
                let Ok(off) = u32::try_from(off) else {
                    return vec![self.clone()];
                };
                self.subtract_sparse_offsets(core::slice::from_ref(&off))
            }
            OverlayFragment::DenseRange { .. } | OverlayFragment::RunRange { .. } => {
                self.subtract_interval(off..off.saturating_add(1))
            }
        }
    }

    fn subtract_interval(&self, replacement: core::ops::Range<usize>) -> Vec<OverlayFragment> {
        if replacement.is_empty() {
            return vec![self.clone()];
        }

        match self {
            OverlayFragment::SparseOffsets { offsets, .. } => {
                let lo = offsets.partition_point(|off| (*off as usize) < replacement.start);
                let hi = offsets.partition_point(|off| (*off as usize) < replacement.end);
                self.sparse_segments(&[0..lo, hi..offsets.len()])
            }
            OverlayFragment::DenseRange { .. } => {
                let Some(own) = self.interval_coverage() else {
                    return vec![self.clone()];
                };
                if own.end <= replacement.start || replacement.end <= own.start {
                    return vec![self.clone()];
                }
                let cut_start = replacement.start.max(own.start);
                let cut_end = replacement.end.min(own.end);
                let mut out = Vec::with_capacity(2);
                if own.start < cut_start
                    && let Some(left) =
                        self.dense_segment_with_start(own.start, own.start, cut_start)
                {
                    out.push(left);
                }
                if cut_end < own.end
                    && let Some(right) = self.dense_segment_with_start(cut_end, cut_end, own.end)
                {
                    out.push(right);
                }
                out
            }
            OverlayFragment::RunRange { .. } => {
                let Some(own) = self.interval_coverage() else {
                    return vec![self.clone()];
                };
                if own.end <= replacement.start || replacement.end <= own.start {
                    return vec![self.clone()];
                }
                let cut_start = replacement.start.max(own.start);
                let cut_end = replacement.end.min(own.end);
                let mut out = Vec::with_capacity(2);
                if own.start < cut_start
                    && let Some(left) = self.run_segment_with_start(own.start, own.start, cut_start)
                {
                    out.push(left);
                }
                if cut_end < own.end
                    && let Some(right) = self.run_segment_with_start(cut_end, cut_end, own.end)
                {
                    out.push(right);
                }
                out
            }
        }
    }

    fn subtract_sparse_offsets(&self, replacement_offsets: &[u32]) -> Vec<OverlayFragment> {
        if replacement_offsets.is_empty() {
            return vec![self.clone()];
        }

        match self {
            OverlayFragment::SparseOffsets { offsets, .. } => {
                let mut kept = Vec::new();
                let mut start = 0usize;
                for hole in Self::sorted_offset_matches(offsets, replacement_offsets) {
                    kept.push(start..hole);
                    start = hole + 1;
                }
                kept.push(start..offsets.len());
                self.sparse_segments(&kept)
            }
            OverlayFragment::DenseRange { .. } => {
                self.subtract_sparse_offsets_from_dense(replacement_offsets)
            }
            OverlayFragment::RunRange { .. } => {
                self.subtract_sparse_offsets_from_run(replacement_offsets)
            }
        }
    }

    /// The entries of a sparse fragment at the ascending index ranges `kept`.
    /// A few ranges become zero-copy pieces (see `OverlayFragmentPayload::slice`);
    /// many are copied into one fragment.
    fn sparse_segments(&self, kept: &[core::ops::Range<usize>]) -> Vec<OverlayFragment> {
        let OverlayFragment::SparseOffsets { offsets, payload } = self else {
            return vec![self.clone()];
        };
        let kept = kept.iter().filter(|range| !range.is_empty()).cloned();
        if kept.clone().count() > Self::MAX_SPARSE_SPLIT_SEGMENTS {
            let (offsets, values): (Vec<u32>, Vec<_>) = kept
                .flatten()
                .filter_map(|idx| Some((offsets[idx], payload.overlay_value(idx)?)))
                .unzip();
            return vec![OverlayFragment::SparseOffsets {
                offsets: offsets.into(),
                payload: OverlayFragmentPayload::from_values(values),
            }];
        }
        kept.map(|range| {
            let payload = payload.sparse_slice(range.start, range.len());
            let offsets = if payload.root_len == range.len() && range.len() < offsets.len() {
                offsets[range].to_vec().into()
            } else {
                offsets.slice(range.start, range.len())
            };
            OverlayFragment::SparseOffsets { offsets, payload }
        })
        .collect()
    }

    fn sparse_holes_in_interval(offsets: &[u32], range: core::ops::Range<usize>) -> Vec<usize> {
        if range.is_empty() {
            return Vec::new();
        }
        let start = u32::try_from(range.start).unwrap_or(u32::MAX);
        let mut idx = offsets.partition_point(|off| *off < start);
        let mut holes = Vec::new();
        let mut last = None;
        while let Some(off) = offsets.get(idx).copied() {
            let off_usize = off as usize;
            if off_usize >= range.end {
                break;
            }
            if last != Some(off_usize) {
                holes.push(off_usize);
                last = Some(off_usize);
            }
            idx += 1;
        }
        holes
    }

    fn subtract_sparse_offsets_from_dense(
        &self,
        replacement_offsets: &[u32],
    ) -> Vec<OverlayFragment> {
        let Some(own) = self.interval_coverage() else {
            return vec![self.clone()];
        };
        let holes = Self::sparse_holes_in_interval(replacement_offsets, own.clone());
        if holes.is_empty() {
            return vec![self.clone()];
        }
        if holes.len().saturating_add(1) > Self::MAX_SPLIT_SEGMENTS_BEFORE_SPARSE_FALLBACK {
            return self.sparse_remainder_excluding_offsets(&holes);
        }

        let mut out = Vec::with_capacity(holes.len().saturating_add(1));
        let mut seg_start = own.start;
        for hole in holes {
            if seg_start < hole
                && let Some(segment) = self.dense_segment_with_start(seg_start, seg_start, hole)
            {
                out.push(segment);
            }
            seg_start = hole.saturating_add(1);
        }
        if seg_start < own.end
            && let Some(segment) = self.dense_segment_with_start(seg_start, seg_start, own.end)
        {
            out.push(segment);
        }
        out
    }

    fn subtract_sparse_offsets_from_run(
        &self,
        replacement_offsets: &[u32],
    ) -> Vec<OverlayFragment> {
        let Some(own) = self.interval_coverage() else {
            return vec![self.clone()];
        };
        let holes = Self::sparse_holes_in_interval(replacement_offsets, own.clone());
        if holes.is_empty() {
            return vec![self.clone()];
        }
        if holes.len().saturating_add(1) > Self::MAX_SPLIT_SEGMENTS_BEFORE_SPARSE_FALLBACK {
            return self.sparse_remainder_excluding_offsets(&holes);
        }

        let mut out = Vec::with_capacity(holes.len().saturating_add(1));
        let mut seg_start = own.start;
        for hole in holes {
            if seg_start < hole
                && let Some(segment) = self.run_segment_with_start(seg_start, seg_start, hole)
            {
                out.push(segment);
            }
            seg_start = hole.saturating_add(1);
        }
        if seg_start < own.end
            && let Some(segment) = self.run_segment_with_start(seg_start, seg_start, own.end)
        {
            out.push(segment);
        }
        out
    }

    fn sparse_remainder_excluding_offsets(&self, sorted_holes: &[usize]) -> Vec<OverlayFragment> {
        let cells: Vec<_> = self
            .cells()
            .into_iter()
            .filter(|(off, _)| sorted_holes.binary_search(off).is_err())
            .collect();
        OverlayFragment::sparse_offsets(cells).into_iter().collect()
    }

    fn dense_segment_with_start(
        &self,
        new_start: usize,
        abs_start: usize,
        abs_end: usize,
    ) -> Option<OverlayFragment> {
        match self {
            OverlayFragment::DenseRange { start, payload, .. } => {
                if abs_start >= abs_end {
                    return None;
                }
                let base = *start as usize;
                let rel_start = abs_start.checked_sub(base)?;
                let len = abs_end
                    .saturating_sub(abs_start)
                    .min(payload.len().saturating_sub(rel_start));
                if len == 0 {
                    return None;
                }
                Some(OverlayFragment::DenseRange {
                    start: u32::try_from(new_start).expect("overlay start fits in u32"),
                    len: len as u32,
                    payload: payload.slice(rel_start, len),
                })
            }
            _ => None,
        }
    }

    fn run_segment_with_start(
        &self,
        new_start: usize,
        abs_start: usize,
        abs_end: usize,
    ) -> Option<OverlayFragment> {
        let OverlayFragment::RunRange {
            start,
            len,
            run_ends,
            payload,
        } = self
        else {
            return None;
        };
        if abs_start >= abs_end {
            return None;
        }
        let base = *start as usize;
        let frag_end = base.saturating_add(*len as usize);
        if abs_start < base || abs_end > frag_end {
            return None;
        }

        let rel_start = abs_start - base;
        let rel_end = abs_end - base;
        // Zero-copy piece (shared run ends and payload) unless it would pin
        // buffers more than 4x its size; see `OverlayFragmentPayload::slice`.
        let lo = run_ends.run_at(rel_start);
        let hi = run_ends.run_at(rel_end - 1) + 1;
        let share = OverlayFragmentPayload::shares(payload.root_len, hi - lo);
        let (new_ends, lo, count) = run_ends.slice(rel_start, rel_end, share);
        let payload = if share {
            payload.slice(lo, count)
        } else {
            OverlayFragmentPayload::from_values(payload.values_slice(lo, count))
        };
        Some(OverlayFragment::RunRange {
            start: u32::try_from(new_start).expect("overlay start fits in u32"),
            len: (rel_end - rel_start) as u32,
            run_ends: new_ends,
            payload,
        })
    }

    fn cells(&self) -> Vec<(usize, OverlayValue)> {
        match self {
            OverlayFragment::SparseOffsets { offsets, payload } => offsets
                .iter()
                .enumerate()
                .filter_map(|(idx, off)| {
                    payload
                        .overlay_value(idx)
                        .map(|value| (*off as usize, value))
                })
                .collect(),
            OverlayFragment::DenseRange {
                start,
                len,
                payload,
            } => {
                let start = *start as usize;
                (0..*len as usize)
                    .filter_map(|idx| {
                        payload
                            .overlay_value(idx)
                            .map(|value| (start.saturating_add(idx), value))
                    })
                    .collect()
            }
            OverlayFragment::RunRange { start, len, .. } => {
                let start = *start as usize;
                (0..*len as usize)
                    .filter_map(|idx| {
                        self.get_scalar(start.saturating_add(idx))
                            .map(|value| (start.saturating_add(idx), value.to_overlay_value()))
                    })
                    .collect()
            }
        }
    }

    fn slice(&self, off: usize, len: usize) -> Option<OverlayFragment> {
        let end = off.saturating_add(len);
        if len == 0 {
            return None;
        }

        match self {
            OverlayFragment::SparseOffsets { offsets, payload } => {
                let start = u32::try_from(off).unwrap_or(u32::MAX);
                let lo = offsets.partition_point(|candidate| *candidate < start);
                let hi = offsets.partition_point(|candidate| (*candidate as usize) < end);
                let cells: Vec<_> = (lo..hi)
                    .filter_map(|idx| {
                        let rebased = (offsets[idx] as usize).saturating_sub(off);
                        payload.overlay_value(idx).map(|value| (rebased, value))
                    })
                    .collect();
                OverlayFragment::sparse_offsets(cells)
            }
            OverlayFragment::DenseRange { .. } => {
                let own = self.interval_coverage()?;
                let seg_start = own.start.max(off);
                let seg_end = own.end.min(end);
                if seg_start >= seg_end {
                    return None;
                }
                self.dense_segment_with_start(seg_start - off, seg_start, seg_end)
            }
            OverlayFragment::RunRange { .. } => {
                let own = self.interval_coverage()?;
                let seg_start = own.start.max(off);
                let seg_end = own.end.min(end);
                if seg_start >= seg_end {
                    return None;
                }
                self.run_segment_with_start(seg_start - off, seg_start, seg_end)
            }
        }
    }
}
static OVERLAY_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[inline]
fn next_overlay_epoch() -> u64 {
    OVERLAY_EPOCH.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

impl Default for Overlay {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
pub struct Overlay {
    /// Content epoch: globally unique, renewed on every value mutation
    /// (formats excluded). Merged-lane caches key on it.
    epoch: u64,
    points: FxHashMap<usize, OverlayValue>,
    /// Allocated on the first format (most overlays never carry one).
    format_points: Option<Box<FxHashMap<usize, FormatId>>>,
    fragments: Vec<OverlayFragment>,
    /// Points whose offset a fragment also covers (the point wins). Kept
    /// exact so `len` stays the logical coverage; folded into the fragments
    /// once they are a fixed fraction of the fragment coverage.
    shadowed: u32,
    /// Sum of fragment coverage lengths (offsets are u32 within a chunk).
    fragment_coverage: u32,
    /// Per-overlay counter incremented each time `fold_shadowed_points` runs.
    fold_count: u64,
    // Deterministic (and intentionally approximate) accounting of overlay memory.
    // This is used for budget enforcement/observability; it does not attempt to reflect
    // the allocator's exact overhead.
    estimated_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NotReplaceable;

impl Overlay {
    // Deterministic estimate per entry to keep budget enforcement stable across platforms.
    // Includes key + map/node overhead (approx) and value payload bytes.
    const ENTRY_BASE_BYTES: usize = OVERLAY_ENTRY_BASE_BYTES;

    pub fn new() -> Self {
        Self {
            epoch: next_overlay_epoch(),
            points: FxHashMap::default(),
            format_points: None,
            fragments: Vec::new(),
            shadowed: 0,
            fragment_coverage: 0,
            fold_count: 0,
            estimated_bytes: 0,
        }
    }

    #[inline]
    fn point_estimate(v: &OverlayValue) -> usize {
        Self::ENTRY_BASE_BYTES + v.estimated_payload_bytes()
    }

    #[inline]
    fn adjust_estimated_bytes(&mut self, delta: isize) {
        if delta >= 0 {
            self.estimated_bytes = self.estimated_bytes.saturating_add(delta as usize);
        } else {
            self.estimated_bytes = self.estimated_bytes.saturating_sub((-delta) as usize);
        }
    }

    #[inline]
    pub(crate) fn get_scalar(&self, off: usize) -> Option<OverlayScalar<'_>> {
        self.points
            .get(&off)
            .map(OverlayScalar::Borrowed)
            .or_else(|| self.fragments.iter().rev().find_map(|f| f.get_scalar(off)))
    }

    #[inline]
    pub fn get(&self, off: usize) -> Option<OverlayValue> {
        self.get_scalar(off).map(|value| value.to_overlay_value())
    }

    #[inline]
    pub fn get_format(&self, off: usize) -> Option<FormatId> {
        self.format_points.as_ref()?.get(&off).copied()
    }

    #[inline]
    pub(crate) fn has_formats(&self) -> bool {
        self.format_points.as_ref().is_some_and(|m| !m.is_empty())
    }

    #[inline]
    pub(crate) fn has_format_map(&self) -> bool {
        self.format_points.is_some()
    }

    #[inline]
    pub(crate) fn drop_format_map_if_empty(&mut self) {
        if self.format_points.as_ref().is_some_and(|m| m.is_empty()) {
            self.format_points = None;
        }
    }

    /// Replace the value and format of an existing point. Never inserts,
    /// never touches fragments or `shadowed`, so it cannot fold. Returns the
    /// previous value, previous format, and estimated-bytes delta, or refuses
    /// without mutating anything.
    #[inline]
    pub(crate) fn replace_point(
        &mut self,
        off: usize,
        value: OverlayValue,
        format: Option<FormatId>,
    ) -> Result<(OverlayValue, Option<FormatId>, isize), NotReplaceable> {
        let Some(slot) = self.points.get_mut(&off) else {
            return Err(NotReplaceable);
        };
        let old_est = Self::point_estimate(slot);
        let new_est = Self::point_estimate(&value);
        let old_value = core::mem::replace(slot, value);
        self.epoch = next_overlay_epoch();
        let delta = new_est as isize - old_est as isize;
        self.adjust_estimated_bytes(delta);
        let old_format = self.get_format(off);
        self.set_format(off, format);
        Ok((old_value, old_format, delta))
    }

    #[inline]
    pub fn set_format(&mut self, off: usize, format: Option<FormatId>) {
        match format.filter(|id| *id != FormatId::GENERAL) {
            Some(id) => {
                self.format_points
                    .get_or_insert_with(Default::default)
                    .insert(off, id);
            }
            None => {
                if let Some(map) = self.format_points.as_mut() {
                    map.remove(&off);
                }
            }
        }
    }

    /// Clear computed formats in `[start, end)`. Empty lanes return in O(1);
    /// populated lanes pay for existing formatted entries, not range length.
    pub(crate) fn clear_format_range(&mut self, start: usize, end: usize) {
        let Some(map) = self.format_points.as_mut() else {
            return;
        };
        if map.is_empty() || start >= end {
            return;
        }
        map.retain(|off, _| *off < start || *off >= end);
    }

    /// Clear exact computed-format offsets for a sparse computed write.
    pub(crate) fn clear_format_offsets(&mut self, offsets: &[usize]) {
        let Some(map) = self.format_points.as_mut() else {
            return;
        };
        for off in offsets {
            map.remove(off);
        }
    }

    /// Set one offset. Points are read before fragments and applied after
    /// them, so the point shadows any fragment covering `off`: the fragment is
    /// left as it is (a split would add a fragment per write). Its shadowed
    /// value stays counted in `estimated_bytes` until a fragment write or
    /// removal covers it.
    #[inline]
    pub(crate) fn set_scalar(&mut self, off: usize, v: OverlayValue) -> isize {
        self.epoch = next_overlay_epoch();
        let new_est = Self::point_estimate(&v);
        let old_est = match self.points.insert(off, v) {
            Some(old) => Self::point_estimate(&old),
            None => {
                if self.fragment_covers(off) {
                    self.shadowed += 1;
                }
                0
            }
        };
        let delta = new_est as isize - old_est as isize;
        self.adjust_estimated_bytes(delta);
        if self.shadowed as usize
            >= Self::SHADOW_FOLD_MIN.max(self.fragment_coverage as usize / Self::SHADOW_FOLD_DEN)
        {
            delta.saturating_add(self.fold_shadowed_points())
        } else {
            delta
        }
    }

    /// Fold shadowed points once they reach `max(MIN, coverage / DEN)`: the
    /// fold is O(fragment coverage + points), so each point write pays O(DEN)
    /// amortized for it.
    const SHADOW_FOLD_MIN: usize = 32;
    const SHADOW_FOLD_DEN: usize = 8;

    #[inline]
    pub(crate) fn fold_count(&self) -> u64 {
        self.fold_count
    }

    #[inline]
    pub(crate) fn shadow_fold_threshold(&self) -> usize {
        Self::SHADOW_FOLD_MIN.max(self.fragment_coverage as usize / Self::SHADOW_FOLD_DEN)
    }

    #[inline]
    pub(crate) fn fold_due(&self) -> bool {
        self.shadowed as usize >= self.shadow_fold_threshold()
    }

    #[inline]
    pub(crate) fn has_point(&self, off: usize) -> bool {
        self.points.contains_key(&off)
    }

    #[inline]
    pub(crate) fn raw_point(&self, off: usize) -> Option<&OverlayValue> {
        self.points.get(&off)
    }

    #[inline]
    pub(crate) fn point_estimate_bytes(v: &OverlayValue) -> usize {
        Self::point_estimate(v)
    }

    #[inline]
    fn fragment_covers(&self, off: usize) -> bool {
        self.fragments.iter().any(|f| f.covers_offset_fast(off))
    }

    /// Rewrite every fragment holding a shadowed point with the point's value
    /// and drop those points. Returns the estimated-bytes delta.
    fn fold_shadowed_points(&mut self) -> isize {
        if self.shadowed == 0 {
            return 0;
        }
        self.fold_count = self.fold_count.wrapping_add(1);
        let mut delta = 0isize;
        let mut fragments = core::mem::take(&mut self.fragments);
        for fragment in fragments.iter_mut() {
            let Some(folded) = fragment.fold_points(&mut self.points) else {
                continue;
            };
            let (points_removed, replacement) = folded;
            delta = delta.saturating_sub(points_removed as isize);
            delta = delta.saturating_add(
                replacement.estimated_bytes() as isize - fragment.estimated_bytes() as isize,
            );
            *fragment = replacement;
        }
        self.fragments = fragments;
        self.shadowed = 0;
        self.adjust_estimated_bytes(delta);
        delta
    }

    /// Before points are dropped: how many of them are shadowed.
    fn shadowed_among(&self, offsets: &[usize]) -> usize {
        if self.shadowed == 0 {
            return 0;
        }
        offsets
            .iter()
            .filter(|off| self.fragment_covers(**off))
            .count()
    }

    #[inline]
    pub fn set(&mut self, off: usize, v: OverlayValue) -> isize {
        self.set_scalar(off, v)
    }

    pub(crate) fn apply_fragment(&mut self, fragment: OverlayFragment) -> isize {
        self.epoch = next_overlay_epoch();
        // A write that is small next to the existing fragments goes in as
        // points: carving it out of them would scan every fragment and split
        // them into more pieces that every later read scans. The points fold
        // back in at the shadow threshold.
        if fragment
            .coverage_len()
            .saturating_mul(Self::SHADOW_FOLD_DEN)
            < self.fragment_coverage as usize
        {
            let mut delta = 0isize;
            for (off, value) in fragment.cells() {
                delta = delta.saturating_add(self.set_scalar(off, value));
            }
            return delta;
        }
        let mut delta = self.remove_points_covered_by_fragment(&fragment);
        delta = delta.saturating_add(self.remove_fragments_covered_by_fragment(&fragment));

        let fragment_est = fragment.estimated_bytes();
        self.fragment_coverage = self
            .fragment_coverage
            .saturating_add(fragment.coverage_len() as u32);
        self.fragments.push(fragment);
        self.adjust_estimated_bytes(fragment_est as isize);
        delta.saturating_add(fragment_est as isize)
    }

    /// Point offsets in `range`: O(min(range, points)).
    fn point_offsets_in_range(&self, range: core::ops::Range<usize>) -> Vec<usize> {
        if range.len() < self.points.len() {
            range.filter(|off| self.points.contains_key(off)).collect()
        } else {
            self.points
                .keys()
                .copied()
                .filter(|off| range.contains(off))
                .collect()
        }
    }

    /// Drop the points at `offsets` (fragments untouched). Returns the bytes
    /// removed; keeps `shadowed` exact.
    fn drop_points(&mut self, offsets: &[usize]) -> usize {
        let shadowed = self.shadowed_among(offsets);
        let mut removed = 0usize;
        let mut dropped = 0usize;
        for off in offsets {
            if let Some(old) = self.points.remove(off) {
                removed = removed.saturating_add(Self::point_estimate(&old));
                dropped += 1;
            }
        }
        debug_assert!(shadowed <= dropped);
        self.shadowed = self.shadowed.saturating_sub(shadowed as u32);
        self.estimated_bytes = self.estimated_bytes.saturating_sub(removed);
        removed
    }

    fn remove_points_covered_by_fragment(&mut self, fragment: &OverlayFragment) -> isize {
        let offsets: Vec<usize> = match fragment {
            OverlayFragment::SparseOffsets { offsets, .. } => offsets
                .iter()
                .map(|off| *off as usize)
                .filter(|off| self.points.contains_key(off))
                .collect(),
            OverlayFragment::DenseRange { .. } | OverlayFragment::RunRange { .. } => fragment
                .interval_coverage()
                .map(|range| self.point_offsets_in_range(range))
                .unwrap_or_default(),
        };
        if offsets.is_empty() {
            return 0;
        }
        -(self.drop_points(&offsets) as isize)
    }

    fn remove_fragments_covered_by_fragment(&mut self, replacement: &OverlayFragment) -> isize {
        if self.fragments.is_empty() {
            return 0;
        }

        let mut delta: isize = 0;
        let mut fragments = Vec::with_capacity(self.fragments.len());
        for fragment in self.fragments.drain(..) {
            if !fragment.intersects_fragment_exact(replacement) {
                fragments.push(fragment);
                continue;
            }

            let old_est = fragment.estimated_bytes();
            let replacements = fragment.subtract_fragment(replacement);
            let new_est = replacements
                .iter()
                .map(OverlayFragment::estimated_bytes)
                .fold(0usize, usize::saturating_add);
            fragments.extend(replacements);
            delta = delta.saturating_add(new_est as isize - old_est as isize);
        }
        self.fragments = fragments;
        self.refresh_fragment_coverage();
        self.adjust_estimated_bytes(delta);
        delta.saturating_add(self.compact_sparse_fragments())
    }

    /// Reads scan every fragment, so hole-punching may not leave an unbounded
    /// number of sparse pieces: once more than this many sparse fragments
    /// accumulate, they are merged back into one. `remove`/`remove_range` add
    /// at most one piece per cut fragment, while a sparse replacement can add
    /// more and `apply_fragment` pushes its new fragment after compacting (so
    /// up to `MAX_SPARSE_FRAGMENTS + 1` sparse fragments may coexist).
    const MAX_SPARSE_FRAGMENTS: usize = 16;

    /// Merge the sparse fragments once there are too many. Returns the
    /// estimated-bytes delta.
    fn compact_sparse_fragments(&mut self) -> isize {
        let is_sparse = |f: &OverlayFragment| f.sparse_offsets_slice().is_some();
        if self.fragments.iter().filter(|f| is_sparse(f)).count() <= Self::MAX_SPARSE_FRAGMENTS {
            return 0;
        }
        let mut delta = 0isize;
        let mut cells = Vec::new();
        self.fragments.retain(|fragment| {
            if is_sparse(fragment) {
                delta = delta.saturating_sub(fragment.estimated_bytes() as isize);
                cells.extend(fragment.cells());
            }
            !is_sparse(fragment)
        });
        if let Some(merged) = OverlayFragment::sparse_offsets(cells) {
            delta = delta.saturating_add(merged.estimated_bytes() as isize);
            self.fragments.push(merged);
        }
        self.adjust_estimated_bytes(delta);
        delta
    }

    #[inline]
    fn refresh_fragment_coverage(&mut self) {
        self.fragment_coverage = self
            .fragments
            .iter()
            .map(OverlayFragment::coverage_len)
            .fold(0usize, usize::saturating_add) as u32;
    }

    #[inline]
    pub(crate) fn remove_scalar(&mut self, off: usize) -> isize {
        self.epoch = next_overlay_epoch();
        let mut delta = 0isize;
        if self.points.contains_key(&off) {
            delta = delta.saturating_sub(self.drop_points(&[off]) as isize);
        }

        if !self.fragments.is_empty() && self.fragment_covers(off) {
            let mut fragment_delta = 0isize;
            let mut fragments = Vec::with_capacity(self.fragments.len() + 1);
            for fragment in self.fragments.drain(..) {
                if !fragment.covers_offset_fast(off) {
                    fragments.push(fragment);
                    continue;
                }

                let old_est = fragment.estimated_bytes();
                let replacements = fragment.subtract_offset(off);
                let new_est = replacements
                    .iter()
                    .map(OverlayFragment::estimated_bytes)
                    .fold(0usize, usize::saturating_add);
                fragments.extend(replacements);
                fragment_delta = fragment_delta.saturating_add(new_est as isize - old_est as isize);
            }
            self.fragments = fragments;
            self.refresh_fragment_coverage();
            self.adjust_estimated_bytes(fragment_delta);
            delta = delta
                .saturating_add(fragment_delta)
                .saturating_add(self.compact_sparse_fragments());
        }

        delta
    }

    #[inline]
    pub fn remove(&mut self, off: usize) -> isize {
        self.remove_scalar(off)
    }

    pub(crate) fn remove_range(&mut self, range: core::ops::Range<usize>) -> isize {
        self.epoch = next_overlay_epoch();
        if range.is_empty() {
            return 0;
        }

        let mut delta = 0isize;
        let offsets = self.point_offsets_in_range(range.clone());
        if !offsets.is_empty() {
            delta = delta.saturating_sub(self.drop_points(&offsets) as isize);
        }

        if !self.fragments.is_empty() {
            let mut fragment_delta = 0isize;
            let mut fragments = Vec::with_capacity(self.fragments.len());
            for fragment in self.fragments.drain(..) {
                if !fragment.has_any_in_range(range.clone()) {
                    fragments.push(fragment);
                    continue;
                }
                let old_est = fragment.estimated_bytes();
                let replacements = fragment.subtract_interval(range.clone());
                let new_est = replacements
                    .iter()
                    .map(OverlayFragment::estimated_bytes)
                    .fold(0usize, usize::saturating_add);
                fragments.extend(replacements);
                fragment_delta = fragment_delta.saturating_add(new_est as isize - old_est as isize);
            }
            self.fragments = fragments;
            self.refresh_fragment_coverage();
            self.adjust_estimated_bytes(fragment_delta);
            delta = delta
                .saturating_add(fragment_delta)
                .saturating_add(self.compact_sparse_fragments());
        }

        delta
    }

    #[inline]
    pub(crate) fn clear_all(&mut self) -> usize {
        self.epoch = next_overlay_epoch();
        let freed = self.estimated_bytes;
        self.points.clear();
        self.fragments.clear();
        self.shadowed = 0;
        self.fragment_coverage = 0;
        self.estimated_bytes = 0;
        freed
    }

    #[inline]
    pub fn clear(&mut self) -> usize {
        self.clear_all()
    }

    /// Number of covered offsets (a shadowed point counts once).
    #[inline]
    pub fn len(&self) -> usize {
        (self.points.len() - self.shadowed as usize).saturating_add(self.fragment_coverage as usize)
    }

    #[inline]
    pub fn estimated_bytes(&self) -> usize {
        self.estimated_bytes
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.points.is_empty() && self.fragments.is_empty()
    }

    #[inline]
    pub(crate) fn has_any_in_range(&self, range: core::ops::Range<usize>) -> bool {
        let points = if range.len() < self.points.len() {
            range.clone().any(|off| self.points.contains_key(&off))
        } else {
            self.points.keys().any(|k| range.contains(k))
        };
        points
            || self
                .fragments
                .iter()
                .any(|fragment| fragment.has_any_in_range(range.clone()))
    }

    #[inline]
    pub fn any_in_range(&self, range: core::ops::Range<usize>) -> bool {
        self.has_any_in_range(range)
    }

    pub(crate) fn slice(&self, off: usize, len: usize) -> Overlay {
        let mut out = Overlay::new();
        let end = off.saturating_add(len);
        for fragment in &self.fragments {
            if let Some(sliced) = fragment.slice(off, len) {
                let _ = out.apply_fragment(sliced);
            }
        }
        for (k, v) in self.points.iter() {
            if *k >= off && *k < end {
                let _ = out.set_scalar(*k - off, v.clone());
            }
        }
        for (k, format) in self.format_points.iter().flat_map(|m| m.iter()) {
            if *k >= off && *k < end {
                out.set_format(*k - off, Some(*format));
            }
        }
        out
    }

    /// Iterate over logical `(offset, value)` pairs in the overlay.
    pub fn iter(&self) -> impl Iterator<Item = (usize, OverlayValue)> {
        let mut cells = BTreeMap::new();
        for fragment in &self.fragments {
            for (off, value) in fragment.cells() {
                cells.insert(off, value);
            }
        }
        for (off, value) in &self.points {
            cells.insert(*off, value.clone());
        }
        cells.into_iter()
    }

    /// Iterate over physical point entries only.
    /// Visit the points at offsets in `range`: probing each offset when the
    /// range is shorter than the point map (a small read must not scan every
    /// point of the chunk), else scanning the map. Each offset is visited at
    /// most once, so the visit order does not matter to callers.
    #[inline]
    pub(crate) fn for_each_point_in_range(
        &self,
        range: core::ops::Range<usize>,
        mut visit: impl FnMut(usize, &OverlayValue),
    ) {
        if self.points.is_empty() {
            return;
        }
        if range.len() < self.points.len() {
            for off in range {
                if let Some(value) = self.points.get(&off) {
                    visit(off, value);
                }
            }
        } else {
            for (off, value) in &self.points {
                if range.contains(off) {
                    visit(*off, value);
                }
            }
        }
    }

    pub(crate) fn iter_points(&self) -> impl Iterator<Item = (&usize, &OverlayValue)> {
        self.points.iter()
    }
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RawOverlayVal {
    Empty,
    Number(u64),
    DateTime(u64),
    Duration(u64),
    Boolean(bool),
    Text(String),
    Error(u8),
    FunctionPanicked(ExcelError),
    Pending,
}

#[cfg(test)]
impl RawOverlayVal {
    fn from_overlay(v: &OverlayValue) -> Self {
        match v {
            OverlayValue::Empty => Self::Empty,
            OverlayValue::Number(n) => Self::Number(n.to_bits()),
            OverlayValue::DateTime(n) => Self::DateTime(n.to_bits()),
            OverlayValue::Duration(n) => Self::Duration(n.to_bits()),
            OverlayValue::Boolean(b) => Self::Boolean(*b),
            OverlayValue::Text(s) => Self::Text(s.to_string()),
            OverlayValue::Error(e) => Self::Error(*e),
            OverlayValue::FunctionPanicked(e) => Self::FunctionPanicked((**e).clone()),
            OverlayValue::Pending => Self::Pending,
        }
    }
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RawFragmentPayloadSnapshot {
    pub(crate) type_tags: Vec<Option<u8>>,
    pub(crate) panic_errors: Option<Vec<(usize, ExcelError)>>,
    pub(crate) numbers: Option<Vec<Option<u64>>>,
    pub(crate) booleans: Option<Vec<Option<bool>>>,
    pub(crate) text: Option<Vec<Option<String>>>,
    pub(crate) errors: Option<Vec<Option<u8>>>,
    pub(crate) estimated_bytes: usize,
    pub(crate) root_len: usize,
}

#[cfg(test)]
impl OverlayFragmentPayload {
    fn raw_snapshot(&self) -> RawFragmentPayloadSnapshot {
        let type_tags = (0..self.type_tags.len())
            .map(|i| (!self.type_tags.is_null(i)).then(|| self.type_tags.value(i)))
            .collect();
        let panic_errors = self.panic_errors.as_ref().map(|map| {
            let mut entries: Vec<(usize, ExcelError)> = map
                .iter()
                .map(|(&idx, err)| (idx, (**err).clone()))
                .collect();
            entries.sort_unstable_by_key(|(idx, _)| *idx);
            entries
        });
        let numbers = self.numbers.as_ref().map(|arr| {
            (0..arr.len())
                .map(|i| (!arr.is_null(i)).then(|| arr.value(i).to_bits()))
                .collect()
        });
        let booleans = self.booleans.as_ref().map(|arr| {
            (0..arr.len())
                .map(|i| (!arr.is_null(i)).then(|| arr.value(i)))
                .collect()
        });
        let text = self.text.as_ref().map(|arr| {
            let sa = arr
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("UTF-8 overlay fragment payload");
            (0..sa.len())
                .map(|i| (!sa.is_null(i)).then(|| sa.value(i).to_string()))
                .collect()
        });
        let errors = self.errors.as_ref().map(|arr| {
            (0..arr.len())
                .map(|i| (!arr.is_null(i)).then(|| arr.value(i)))
                .collect()
        });
        RawFragmentPayloadSnapshot {
            type_tags,
            panic_errors,
            numbers,
            booleans,
            text,
            errors,
            estimated_bytes: self.estimated_bytes,
            root_len: self.root_len,
        }
    }
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RawFragmentEncoding {
    SparseOffsets {
        offsets: Vec<u32>,
        payload: RawFragmentPayloadSnapshot,
    },
    DenseRange {
        start: u32,
        len: u32,
        payload: RawFragmentPayloadSnapshot,
    },
    RunRange {
        start: u32,
        len: u32,
        run_ends: Vec<u32>,
        run_ends_base: u32,
        run_ends_len: u32,
        payload: RawFragmentPayloadSnapshot,
    },
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RawFragmentSnapshot {
    pub(crate) encoding: RawFragmentEncoding,
    pub(crate) estimated_bytes: usize,
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OverlayRawSnapshot {
    pub(crate) points: Vec<(usize, RawOverlayVal)>,
    pub(crate) format_map_allocated: bool,
    pub(crate) format_points: Vec<(usize, FormatId)>,
    pub(crate) fragments: Vec<RawFragmentSnapshot>,
    pub(crate) shadowed: u32,
    pub(crate) fragment_coverage: u32,
    pub(crate) estimated_bytes: usize,
    pub(crate) fold_count: u64,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub(crate) struct OverlayDebugStats {
    pub(crate) points: usize,
    pub(crate) sparse_fragments: usize,
    pub(crate) dense_fragments: usize,
    pub(crate) run_fragments: usize,
    pub(crate) covered_len: usize,
}

#[cfg(test)]
impl Overlay {
    pub(crate) fn debug_remove_point(&mut self, off: usize) -> usize {
        self.drop_points(&[off])
    }

    pub(crate) fn debug_set_fold_count(&mut self, count: u64) {
        self.fold_count = count;
    }

    pub(crate) fn raw_snapshot(&self) -> OverlayRawSnapshot {
        let mut points: Vec<(usize, RawOverlayVal)> = self
            .points
            .iter()
            .map(|(&off, v)| (off, RawOverlayVal::from_overlay(v)))
            .collect();
        points.sort_unstable_by_key(|(off, _)| *off);

        let format_map_allocated = self.format_points.is_some();
        let mut format_points: Vec<(usize, FormatId)> = self
            .format_points
            .as_ref()
            .map(|m| m.iter().map(|(&off, &fid)| (off, fid)).collect())
            .unwrap_or_default();
        format_points.sort_unstable_by_key(|(off, _)| *off);

        let fragments: Vec<RawFragmentSnapshot> = self
            .fragments
            .iter()
            .map(|frag| {
                let encoding = match frag {
                    OverlayFragment::SparseOffsets { offsets, payload } => {
                        RawFragmentEncoding::SparseOffsets {
                            offsets: offsets.iter().copied().collect(),
                            payload: payload.raw_snapshot(),
                        }
                    }
                    OverlayFragment::DenseRange {
                        start,
                        len,
                        payload,
                    } => RawFragmentEncoding::DenseRange {
                        start: *start,
                        len: *len,
                        payload: payload.raw_snapshot(),
                    },
                    OverlayFragment::RunRange {
                        start,
                        len,
                        run_ends,
                        payload,
                    } => RawFragmentEncoding::RunRange {
                        start: *start,
                        len: *len,
                        run_ends: run_ends.ends.iter().copied().collect(),
                        run_ends_base: run_ends.base,
                        run_ends_len: run_ends.len,
                        payload: payload.raw_snapshot(),
                    },
                };
                RawFragmentSnapshot {
                    encoding,
                    estimated_bytes: frag.estimated_bytes(),
                }
            })
            .collect();

        OverlayRawSnapshot {
            points,
            format_map_allocated,
            format_points,
            fragments,
            shadowed: self.shadowed,
            fragment_coverage: self.fragment_coverage,
            estimated_bytes: self.estimated_bytes,
            fold_count: self.fold_count,
        }
    }

    pub(crate) fn debug_stats(&self) -> OverlayDebugStats {
        let mut stats = OverlayDebugStats {
            points: self.points.len(),
            covered_len: self.len(),
            ..OverlayDebugStats::default()
        };
        for fragment in &self.fragments {
            match fragment {
                OverlayFragment::SparseOffsets { .. } => stats.sparse_fragments += 1,
                OverlayFragment::DenseRange { .. } => stats.dense_fragments += 1,
                OverlayFragment::RunRange { .. } => stats.run_fragments += 1,
            }
        }
        stats
    }

    /// Fragments are pairwise disjoint; points may shadow fragment offsets
    /// (counted exactly by `shadowed`); `len` is the logical coverage.
    pub(crate) fn debug_is_normalized(&self) -> bool {
        let mut covered = std::collections::HashSet::new();
        for fragment in &self.fragments {
            for (off, _) in fragment.cells() {
                if !covered.insert(off) {
                    return false;
                }
            }
        }
        let fragment_coverage = covered.len();
        let mut shadowed = 0usize;
        for off in self.points.keys().copied() {
            if !covered.insert(off) {
                shadowed += 1;
            }
        }
        shadowed == self.shadowed as usize
            && fragment_coverage == self.fragment_coverage as usize
            && covered.len() == self.len()
    }

    pub(crate) fn debug_recomputed_estimated_bytes(&self) -> usize {
        let point_bytes = self
            .points
            .values()
            .map(Self::point_estimate)
            .fold(0usize, usize::saturating_add);
        let fragment_bytes = self
            .fragments
            .iter()
            .map(OverlayFragment::estimated_bytes)
            .fold(0usize, usize::saturating_add);
        point_bytes.saturating_add(fragment_bytes)
    }
}

#[derive(Debug, Clone, Copy, Default)]
#[cfg_attr(test, derive(serde::Serialize))]
pub(crate) struct OverlaySelectStats {
    pub(crate) zip_select_calls: usize,
    pub(crate) direct_dense_slices: usize,
    pub(crate) direct_run_materializations: usize,
    pub(crate) partial_sparse_intersections: usize,
    pub(crate) partial_dense_intersections: usize,
    pub(crate) partial_run_intersections: usize,
    pub(crate) partial_overlay_builds: usize,
    pub(crate) row_scalar_fallbacks: usize,
    pub(crate) point_entries_applied: usize,
    pub(crate) fragment_intersections: usize,
    /// Short point-only ranges merged per offset (no builders or zip).
    pub(crate) small_point_selects: usize,
    /// Longer point-only ranges: the base lane copied and patched per point.
    pub(crate) point_patch_selects: usize,
}

#[cfg(test)]
thread_local! {
    static OVERLAY_SELECT_STATS: std::cell::RefCell<OverlaySelectStats> =
        std::cell::RefCell::new(OverlaySelectStats::default());
}

#[cfg(test)]
pub(crate) fn reset_overlay_select_stats() {
    OVERLAY_SELECT_STATS.with(|stats| *stats.borrow_mut() = OverlaySelectStats::default());
}

#[cfg(test)]
pub(crate) fn snapshot_overlay_select_stats() -> OverlaySelectStats {
    OVERLAY_SELECT_STATS.with(|stats| *stats.borrow())
}

#[cfg(test)]
fn record_overlay_select_stats(f: impl FnOnce(&mut OverlaySelectStats)) {
    OVERLAY_SELECT_STATS.with(|stats| f(&mut stats.borrow_mut()));
}

#[cfg(not(test))]
#[inline]
fn record_overlay_select_stats(_f: impl FnOnce(&mut OverlaySelectStats)) {}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum OverlayFragmentShape {
    Sparse,
    Dense,
    Run,
}

struct OverlaySlots<T> {
    present: Vec<bool>,
    values: Vec<Option<T>>,
    any_present: bool,
}

impl<T> OverlaySlots<T> {
    fn new(len: usize) -> Self {
        Self {
            present: vec![false; len],
            values: (0..len).map(|_| None).collect(),
            any_present: false,
        }
    }

    #[inline]
    fn any_present(&self) -> bool {
        self.any_present
    }
}

impl<T> LanePatch<T> for OverlaySlots<T> {
    #[inline]
    fn set(&mut self, idx: usize, value: Option<T>) {
        if idx >= self.present.len() {
            return;
        }
        self.present[idx] = true;
        self.values[idx] = value;
        self.any_present = true;
    }
}

pub(crate) struct OverlayCascade<'a> {
    user: &'a Overlay,
    computed: &'a Overlay,
}

impl<'a> OverlayCascade<'a> {
    #[inline]
    pub(crate) fn new(user: &'a Overlay, computed: &'a Overlay) -> Self {
        Self { user, computed }
    }

    #[inline]
    pub(crate) fn get_scalar(&self, off: usize) -> Option<OverlayScalar<'a>> {
        self.user
            .get_scalar(off)
            .or_else(|| self.computed.get_scalar(off))
    }

    #[inline]
    pub(crate) fn get_format(&self, off: usize) -> Option<FormatId> {
        self.user
            .get_format(off)
            .or_else(|| self.computed.get_format(off))
    }

    #[inline]
    pub(crate) fn has_any_in_range(&self, range: core::ops::Range<usize>) -> bool {
        self.user.has_any_in_range(range.clone()) || self.computed.has_any_in_range(range)
    }

    /// For a short range that no fragment of either layer touches: per
    /// position `(index, user point, computed point)`.
    #[allow(clippy::type_complexity)]
    fn small_points_only(
        &self,
        range: core::ops::Range<usize>,
    ) -> Option<
        impl Iterator<Item = (usize, Option<&'a OverlayValue>, Option<&'a OverlayValue>)> + 'a,
    > {
        const SMALL: usize = 16;
        if range.len() > SMALL
            || self
                .user
                .fragments
                .iter()
                .chain(self.computed.fragments.iter())
                .any(|f| f.has_any_in_range(range.clone()))
        {
            return None;
        }
        let (user, computed) = (self.user, self.computed);
        let start = range.start;
        Some(range.map(move |off| {
            (
                off - start,
                user.points.get(&off),
                computed.points.get(&off),
            )
        }))
    }

    fn record_primitive_patch(&self) {
        record_overlay_select_stats(|stats| {
            if self.user.fragments.is_empty() && self.computed.fragments.is_empty() {
                stats.point_patch_selects += 1;
            } else {
                stats.partial_overlay_builds += 1;
            }
        });
    }

    pub(crate) fn select_numbers(
        &self,
        range: core::ops::Range<usize>,
        base: &Float64Array,
    ) -> Arc<Float64Array> {
        if let Some(fragment) = self.user.full_cover_dense_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
            return Self::dense_numbers(fragment, range);
        }
        if let Some(fragment) = self.user.full_cover_run_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
            return Self::run_numbers(fragment, range);
        }
        if !self.user.has_any_in_range(range.clone()) {
            if let Some(fragment) = self.computed.full_cover_dense_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
                return Self::dense_numbers(fragment, range);
            }
            if let Some(fragment) = self.computed.full_cover_run_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
                return Self::run_numbers(fragment, range);
            }
        }

        if !self.has_any_in_range(range.clone()) {
            return Arc::new(base.clone());
        }
        if let Some(small) = self.small_points_only(range.clone()) {
            record_overlay_select_stats(|stats| stats.small_point_selects += 1);
            // Per offset: user point, else computed point, else base (the
            // layering below, without copying the lane).
            let values: Vec<Option<f64>> = small
                .map(|(i, user, computed)| match user.or(computed) {
                    Some(v) => {
                        record_overlay_select_stats(|stats| stats.point_entries_applied += 1);
                        v.numeric_lane_value()
                    }
                    None => base.is_valid(i).then(|| base.value(i)),
                })
                .collect();
            return Arc::new(Float64Array::from(values));
        }

        self.record_primitive_patch();
        let mut patch = PrimitivePatch::new(base);
        Self::apply_number_layer(self.computed, range.clone(), &mut patch);
        Self::apply_number_layer(self.user, range, &mut patch);
        patch.finish()
    }

    pub(crate) fn select_booleans(
        &self,
        range: core::ops::Range<usize>,
        base: &BooleanArray,
    ) -> Arc<BooleanArray> {
        if let Some(fragment) = self.user.full_cover_dense_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
            return Self::dense_booleans(fragment, range);
        }
        if let Some(fragment) = self.user.full_cover_run_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
            return Self::run_booleans(fragment, range);
        }
        if !self.user.has_any_in_range(range.clone()) {
            if let Some(fragment) = self.computed.full_cover_dense_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
                return Self::dense_booleans(fragment, range);
            }
            if let Some(fragment) = self.computed.full_cover_run_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
                return Self::run_booleans(fragment, range);
            }
        }

        if !self.has_any_in_range(range.clone()) {
            return Arc::new(base.clone());
        }

        self.record_primitive_patch();
        let mut patch = BooleanPatch::new(base);
        Self::apply_boolean_layer(self.computed, range.clone(), &mut patch);
        Self::apply_boolean_layer(self.user, range, &mut patch);
        patch.finish()
    }

    pub(crate) fn select_text(
        &self,
        range: core::ops::Range<usize>,
        base: &StringArray,
    ) -> ArrayRef {
        if let Some(fragment) = self.user.full_cover_dense_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
            return Self::dense_text(fragment, range);
        }
        if let Some(fragment) = self.user.full_cover_run_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
            return Self::run_text(fragment, range);
        }
        if !self.user.has_any_in_range(range.clone()) {
            if let Some(fragment) = self.computed.full_cover_dense_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
                return Self::dense_text(fragment, range);
            }
            if let Some(fragment) = self.computed.full_cover_run_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
                return Self::run_text(fragment, range);
            }
        }

        if !self.has_any_in_range(range.clone()) {
            return Arc::new(base.clone()) as ArrayRef;
        }

        record_overlay_select_stats(|stats| stats.partial_overlay_builds += 1);
        let len = range.end.saturating_sub(range.start);
        let mut slots = OverlaySlots::<String>::new(len);
        Self::apply_text_layer(self.computed, range.clone(), &mut slots);
        Self::apply_text_layer(self.user, range.clone(), &mut slots);
        if !slots.any_present() {
            return Arc::new(base.clone()) as ArrayRef;
        }

        let mut mask_b = BooleanBuilder::with_capacity(len);
        let mut values_b = StringBuilder::with_capacity(len, len.saturating_mul(8));
        for idx in 0..len {
            mask_b.append_value(slots.present[idx]);
            match &slots.values[idx] {
                Some(value) => values_b.append_value(value),
                None => values_b.append_null(),
            }
        }
        record_overlay_select_stats(|stats| stats.zip_select_calls += 1);
        let mask = mask_b.finish();
        let values = values_b.finish();
        crate::compute_prelude::zip_select(&mask, &values, base).expect("zip text overlay")
    }

    pub(crate) fn select_errors(
        &self,
        range: core::ops::Range<usize>,
        base: &UInt8Array,
    ) -> Arc<UInt8Array> {
        if let Some(fragment) = self.user.full_cover_dense_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
            return Self::dense_errors(fragment, range);
        }
        if let Some(fragment) = self.user.full_cover_run_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
            return Self::run_errors(fragment, range);
        }
        if !self.user.has_any_in_range(range.clone()) {
            if let Some(fragment) = self.computed.full_cover_dense_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
                return Self::dense_errors(fragment, range);
            }
            if let Some(fragment) = self.computed.full_cover_run_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
                return Self::run_errors(fragment, range);
            }
        }

        if !self.has_any_in_range(range.clone()) {
            return Arc::new(base.clone());
        }
        if let Some(small) = self.small_points_only(range.clone()) {
            record_overlay_select_stats(|stats| stats.small_point_selects += 1);
            let values: Vec<Option<u8>> = small
                .map(|(i, user, computed)| match user.or(computed) {
                    Some(v) => {
                        record_overlay_select_stats(|stats| stats.point_entries_applied += 1);
                        v.error_lane_value()
                    }
                    None => base.is_valid(i).then(|| base.value(i)),
                })
                .collect();
            return Arc::new(UInt8Array::from(values));
        }

        self.record_primitive_patch();
        let mut patch = PrimitivePatch::new(base);
        Self::apply_error_layer(self.computed, range.clone(), &mut patch);
        Self::apply_error_layer(self.user, range, &mut patch);
        patch.finish()
    }

    pub(crate) fn select_type_tags(
        &self,
        range: core::ops::Range<usize>,
        base: &UInt8Array,
    ) -> Arc<UInt8Array> {
        if let Some(fragment) = self.user.full_cover_dense_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
            return Self::dense_type_tags(fragment, range);
        }
        if let Some(fragment) = self.user.full_cover_run_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
            return Self::run_type_tags(fragment, range);
        }
        if !self.user.has_any_in_range(range.clone()) {
            if let Some(fragment) = self.computed.full_cover_dense_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
                return Self::dense_type_tags(fragment, range);
            }
            if let Some(fragment) = self.computed.full_cover_run_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
                return Self::run_type_tags(fragment, range);
            }
        }

        if !self.has_any_in_range(range.clone()) {
            return Arc::new(base.clone());
        }

        self.record_primitive_patch();
        let mut patch = PrimitivePatch::new(base);
        Self::apply_type_tag_layer(self.computed, range.clone(), &mut patch);
        Self::apply_type_tag_layer(self.user, range, &mut patch);
        patch.finish()
    }

    pub(crate) fn select_lowered_text(
        &self,
        range: core::ops::Range<usize>,
        base: &StringArray,
    ) -> Arc<StringArray> {
        if let Some(fragment) = self.user.full_cover_dense_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
            return Self::dense_lowered_text(fragment, range);
        }
        if let Some(fragment) = self.user.full_cover_run_fragment(range.clone()) {
            record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
            return Self::run_lowered_text(fragment, range);
        }
        if !self.user.has_any_in_range(range.clone()) {
            if let Some(fragment) = self.computed.full_cover_dense_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_dense_slices += 1);
                return Self::dense_lowered_text(fragment, range);
            }
            if let Some(fragment) = self.computed.full_cover_run_fragment(range.clone()) {
                record_overlay_select_stats(|stats| stats.direct_run_materializations += 1);
                return Self::run_lowered_text(fragment, range);
            }
        }

        if !self.has_any_in_range(range.clone()) {
            return Arc::new(base.clone());
        }
        if self.user.fragments.is_empty() && self.computed.fragments.is_empty() {
            return self.select_lowered_text_point_scalar(range, base);
        }

        record_overlay_select_stats(|stats| stats.partial_overlay_builds += 1);
        let len = range.end.saturating_sub(range.start);
        let mut slots = OverlaySlots::<String>::new(len);
        Self::apply_lowered_text_layer(self.computed, range.clone(), &mut slots);
        Self::apply_lowered_text_layer(self.user, range.clone(), &mut slots);
        if !slots.any_present() {
            return Arc::new(base.clone());
        }

        let mut mask_b = BooleanBuilder::with_capacity(len);
        let mut values_b = StringBuilder::with_capacity(len, len.saturating_mul(8));
        for idx in 0..len {
            mask_b.append_value(slots.present[idx]);
            match &slots.values[idx] {
                Some(value) => values_b.append_value(value),
                None => values_b.append_null(),
            }
        }
        record_overlay_select_stats(|stats| stats.zip_select_calls += 1);
        let mask = mask_b.finish();
        let values = values_b.finish();
        let zipped = crate::compute_prelude::zip_select(&mask, &values, base)
            .expect("zip lowered text overlay");
        Arc::new(
            zipped
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("lowered text overlay zip type")
                .clone(),
        )
    }

    fn select_lowered_text_point_scalar(
        &self,
        range: core::ops::Range<usize>,
        base: &StringArray,
    ) -> Arc<StringArray> {
        let len = range.end.saturating_sub(range.start);
        let mut mask_b = BooleanBuilder::with_capacity(len);
        let mut values_b = StringBuilder::with_capacity(len, len.saturating_mul(8));
        record_overlay_select_stats(|stats| stats.row_scalar_fallbacks += len);
        for off in range {
            if let Some(value) = self.get_scalar(off) {
                mask_b.append_value(true);
                if let Some(s) = value.lowered_text_value() {
                    values_b.append_value(&s);
                } else {
                    values_b.append_null();
                }
                record_overlay_select_stats(|stats| stats.point_entries_applied += 1);
            } else {
                mask_b.append_value(false);
                values_b.append_null();
            }
        }
        record_overlay_select_stats(|stats| stats.zip_select_calls += 1);
        let mask = mask_b.finish();
        let values = values_b.finish();
        let zipped = crate::compute_prelude::zip_select(&mask, &values, base)
            .expect("zip lowered text overlay");
        Arc::new(
            zipped
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("lowered text overlay zip type")
                .clone(),
        )
    }

    fn dense_numbers(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
    ) -> Arc<Float64Array> {
        let (rel_start, len, payload) = Self::dense_payload_window(fragment, range);
        Self::payload_numbers_slice(payload, rel_start, len)
    }

    fn dense_booleans(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
    ) -> Arc<BooleanArray> {
        let (rel_start, len, payload) = Self::dense_payload_window(fragment, range);
        Self::payload_booleans_slice(payload, rel_start, len)
    }

    fn dense_text(fragment: &OverlayFragment, range: core::ops::Range<usize>) -> ArrayRef {
        let (rel_start, len, payload) = Self::dense_payload_window(fragment, range);
        Self::payload_text_slice(payload, rel_start, len)
    }

    fn dense_errors(fragment: &OverlayFragment, range: core::ops::Range<usize>) -> Arc<UInt8Array> {
        let (rel_start, len, payload) = Self::dense_payload_window(fragment, range);
        Self::payload_errors_slice(payload, rel_start, len)
    }

    fn dense_type_tags(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
    ) -> Arc<UInt8Array> {
        let (rel_start, len, payload) = Self::dense_payload_window(fragment, range);
        Self::payload_type_tags_slice(payload, rel_start, len)
    }

    fn dense_lowered_text(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
    ) -> Arc<StringArray> {
        let (rel_start, len, payload) = Self::dense_payload_window(fragment, range);
        Self::payload_lowered_text_materialize(payload, rel_start, len)
    }

    fn dense_payload_window(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
    ) -> (usize, usize, &OverlayFragmentPayload) {
        let OverlayFragment::DenseRange { start, payload, .. } = fragment else {
            unreachable!("dense payload window requires DenseRange")
        };
        let rel_start = range.start.saturating_sub(*start as usize);
        (rel_start, range.end.saturating_sub(range.start), payload)
    }

    fn run_numbers(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
    ) -> Arc<Float64Array> {
        let mut b = Float64Builder::with_capacity(range.end.saturating_sub(range.start));
        Self::for_each_run_payload_index(fragment, range, |payload, run_idx, repeat| {
            if let Some(value) = payload.number_at(run_idx) {
                for _ in 0..repeat {
                    b.append_value(value);
                }
            } else {
                for _ in 0..repeat {
                    b.append_null();
                }
            }
        });
        Arc::new(b.finish())
    }

    fn run_booleans(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
    ) -> Arc<BooleanArray> {
        let mut b = BooleanBuilder::with_capacity(range.end.saturating_sub(range.start));
        Self::for_each_run_payload_index(fragment, range, |payload, run_idx, repeat| {
            if let Some(value) = payload.boolean_at(run_idx) {
                for _ in 0..repeat {
                    b.append_value(value);
                }
            } else {
                for _ in 0..repeat {
                    b.append_null();
                }
            }
        });
        Arc::new(b.finish())
    }

    fn run_text(fragment: &OverlayFragment, range: core::ops::Range<usize>) -> ArrayRef {
        let mut b = StringBuilder::with_capacity(
            range.end.saturating_sub(range.start),
            range.end.saturating_sub(range.start).saturating_mul(8),
        );
        Self::for_each_run_payload_index(fragment, range, |payload, run_idx, repeat| {
            if let Some(value) = payload.text_at(run_idx) {
                for _ in 0..repeat {
                    b.append_value(value);
                }
            } else {
                for _ in 0..repeat {
                    b.append_null();
                }
            }
        });
        Arc::new(b.finish()) as ArrayRef
    }

    fn run_errors(fragment: &OverlayFragment, range: core::ops::Range<usize>) -> Arc<UInt8Array> {
        let mut b = UInt8Builder::with_capacity(range.end.saturating_sub(range.start));
        Self::for_each_run_payload_index(fragment, range, |payload, run_idx, repeat| {
            if let Some(value) = payload.error_at(run_idx) {
                for _ in 0..repeat {
                    b.append_value(value);
                }
            } else {
                for _ in 0..repeat {
                    b.append_null();
                }
            }
        });
        Arc::new(b.finish())
    }

    fn run_type_tags(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
    ) -> Arc<UInt8Array> {
        let mut b = UInt8Builder::with_capacity(range.end.saturating_sub(range.start));
        Self::for_each_run_payload_index(fragment, range, |payload, run_idx, repeat| {
            let tag = payload.type_tag_at(run_idx).unwrap_or(TypeTag::Empty) as u8;
            for _ in 0..repeat {
                b.append_value(tag);
            }
        });
        Arc::new(b.finish())
    }

    fn run_lowered_text(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
    ) -> Arc<StringArray> {
        let mut b = StringBuilder::with_capacity(
            range.end.saturating_sub(range.start),
            range.end.saturating_sub(range.start).saturating_mul(8),
        );
        Self::for_each_run_payload_index(fragment, range, |payload, run_idx, repeat| {
            let value = Self::payload_lowered_text_at(payload, run_idx);
            if let Some(value) = value {
                for _ in 0..repeat {
                    b.append_value(&value);
                }
            } else {
                for _ in 0..repeat {
                    b.append_null();
                }
            }
        });
        Arc::new(b.finish())
    }

    fn payload_numbers_slice(
        payload: &OverlayFragmentPayload,
        start: usize,
        len: usize,
    ) -> Arc<Float64Array> {
        if let Some(array) = &payload.numbers {
            let sliced = array.slice(start, len);
            Arc::new(
                sliced
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .clone(),
            )
        } else {
            Self::null_numbers(len)
        }
    }

    fn payload_booleans_slice(
        payload: &OverlayFragmentPayload,
        start: usize,
        len: usize,
    ) -> Arc<BooleanArray> {
        if let Some(array) = &payload.booleans {
            let sliced = array.slice(start, len);
            Arc::new(
                sliced
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .clone(),
            )
        } else {
            Self::null_booleans(len)
        }
    }

    fn payload_text_slice(payload: &OverlayFragmentPayload, start: usize, len: usize) -> ArrayRef {
        if let Some(array) = &payload.text {
            array.slice(start, len)
        } else {
            new_null_array(&DataType::Utf8, len)
        }
    }

    fn payload_errors_slice(
        payload: &OverlayFragmentPayload,
        start: usize,
        len: usize,
    ) -> Arc<UInt8Array> {
        if let Some(array) = &payload.errors {
            let sliced = array.slice(start, len);
            Arc::new(
                sliced
                    .as_any()
                    .downcast_ref::<UInt8Array>()
                    .unwrap()
                    .clone(),
            )
        } else {
            Self::null_errors(len)
        }
    }

    fn payload_type_tags_slice(
        payload: &OverlayFragmentPayload,
        start: usize,
        len: usize,
    ) -> Arc<UInt8Array> {
        let sliced = payload.type_tags.slice(start, len);
        Arc::new(
            sliced
                .as_any()
                .downcast_ref::<UInt8Array>()
                .unwrap()
                .clone(),
        )
    }

    fn payload_lowered_text_materialize(
        payload: &OverlayFragmentPayload,
        start: usize,
        len: usize,
    ) -> Arc<StringArray> {
        let mut b = StringBuilder::with_capacity(len, len.saturating_mul(8));
        for idx in start..start.saturating_add(len) {
            if let Some(value) = Self::payload_lowered_text_at(payload, idx) {
                b.append_value(&value);
            } else {
                b.append_null();
            }
        }
        Arc::new(b.finish())
    }

    fn payload_lowered_text_at(payload: &OverlayFragmentPayload, idx: usize) -> Option<String> {
        match payload.type_tag_at(idx)? {
            TypeTag::Text => payload.text_at(idx).map(crate::text_collation::narrow_key),
            TypeTag::Number | TypeTag::DateTime | TypeTag::Duration => {
                payload.number_at(idx).map(|value| value.to_string())
            }
            TypeTag::Boolean => payload
                .boolean_at(idx)
                .map(|value| if value { "true" } else { "false" }.to_string()),
            TypeTag::Empty | TypeTag::Error | TypeTag::Pending => None,
        }
    }

    fn null_numbers(len: usize) -> Arc<Float64Array> {
        let arr = new_null_array(&DataType::Float64, len);
        Arc::new(arr.as_any().downcast_ref::<Float64Array>().unwrap().clone())
    }

    fn null_booleans(len: usize) -> Arc<BooleanArray> {
        let arr = new_null_array(&DataType::Boolean, len);
        Arc::new(arr.as_any().downcast_ref::<BooleanArray>().unwrap().clone())
    }

    fn null_errors(len: usize) -> Arc<UInt8Array> {
        let arr = new_null_array(&DataType::UInt8, len);
        Arc::new(arr.as_any().downcast_ref::<UInt8Array>().unwrap().clone())
    }

    fn apply_number_layer(
        layer: &Overlay,
        range: core::ops::Range<usize>,
        patch: &mut impl LanePatch<f64>,
    ) {
        Self::apply_fragment_layer(layer, range.clone(), patch, |payload, idx| {
            payload.number_at(idx)
        });
        layer.for_each_point_in_range(range.clone(), |off, value| {
            patch.set(off - range.start, value.numeric_lane_value());
            record_overlay_select_stats(|stats| stats.point_entries_applied += 1);
        });
    }

    fn apply_boolean_layer(
        layer: &Overlay,
        range: core::ops::Range<usize>,
        patch: &mut impl LanePatch<bool>,
    ) {
        Self::apply_fragment_layer(layer, range.clone(), patch, |payload, idx| {
            payload.boolean_at(idx)
        });
        layer.for_each_point_in_range(range.clone(), |off, value| {
            patch.set(off - range.start, value.boolean_lane_value());
            record_overlay_select_stats(|stats| stats.point_entries_applied += 1);
        });
    }

    fn apply_text_layer(
        layer: &Overlay,
        range: core::ops::Range<usize>,
        slots: &mut OverlaySlots<String>,
    ) {
        Self::apply_fragment_layer(layer, range.clone(), slots, |payload, idx| {
            payload.text_at(idx).map(ToString::to_string)
        });
        layer.for_each_point_in_range(range.clone(), |off, value| {
            slots.set(
                off - range.start,
                value.text_lane_value().map(ToString::to_string),
            );
            record_overlay_select_stats(|stats| stats.point_entries_applied += 1);
        });
    }

    fn apply_error_layer(
        layer: &Overlay,
        range: core::ops::Range<usize>,
        patch: &mut impl LanePatch<u8>,
    ) {
        Self::apply_fragment_layer(layer, range.clone(), patch, |payload, idx| {
            payload.error_at(idx)
        });
        layer.for_each_point_in_range(range.clone(), |off, value| {
            patch.set(off - range.start, value.error_lane_value());
            record_overlay_select_stats(|stats| stats.point_entries_applied += 1);
        });
    }

    fn apply_type_tag_layer(
        layer: &Overlay,
        range: core::ops::Range<usize>,
        patch: &mut impl LanePatch<u8>,
    ) {
        Self::apply_fragment_layer(layer, range.clone(), patch, |payload, idx| {
            payload.type_tag_at(idx).map(|tag| tag as u8)
        });
        layer.for_each_point_in_range(range.clone(), |off, value| {
            patch.set(off - range.start, Some(value.type_tag() as u8));
            record_overlay_select_stats(|stats| stats.point_entries_applied += 1);
        });
    }

    fn apply_lowered_text_layer(
        layer: &Overlay,
        range: core::ops::Range<usize>,
        slots: &mut OverlaySlots<String>,
    ) {
        Self::apply_fragment_layer(layer, range.clone(), slots, Self::payload_lowered_text_at);
        layer.for_each_point_in_range(range.clone(), |off, value| {
            slots.set(off - range.start, value.lowered_text_value());
            record_overlay_select_stats(|stats| stats.point_entries_applied += 1);
        });
    }

    fn apply_fragment_layer<T>(
        layer: &Overlay,
        range: core::ops::Range<usize>,
        patch: &mut impl LanePatch<T>,
        mut value_at: impl FnMut(&OverlayFragmentPayload, usize) -> Option<T>,
    ) {
        for fragment in &layer.fragments {
            if !fragment.has_any_in_range(range.clone()) {
                continue;
            }
            Self::record_fragment_intersection(fragment);
            Self::for_each_fragment_payload_index(
                fragment,
                range.clone(),
                |out_idx, payload, payload_idx| {
                    patch.set(out_idx, value_at(payload, payload_idx));
                },
            );
        }
    }

    fn record_fragment_intersection(fragment: &OverlayFragment) {
        let shape = match fragment {
            OverlayFragment::SparseOffsets { .. } => OverlayFragmentShape::Sparse,
            OverlayFragment::DenseRange { .. } => OverlayFragmentShape::Dense,
            OverlayFragment::RunRange { .. } => OverlayFragmentShape::Run,
        };
        record_overlay_select_stats(|stats| {
            stats.fragment_intersections += 1;
            match shape {
                OverlayFragmentShape::Sparse => stats.partial_sparse_intersections += 1,
                OverlayFragmentShape::Dense => stats.partial_dense_intersections += 1,
                OverlayFragmentShape::Run => stats.partial_run_intersections += 1,
            }
        });
    }

    fn for_each_fragment_payload_index(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
        mut f: impl FnMut(usize, &OverlayFragmentPayload, usize),
    ) {
        if range.is_empty() {
            return;
        }
        match fragment {
            OverlayFragment::SparseOffsets { offsets, payload } => {
                let start = u32::try_from(range.start).unwrap_or(u32::MAX);
                let lo = offsets.partition_point(|off| *off < start);
                let hi = offsets.partition_point(|off| (*off as usize) < range.end);
                for (idx, off) in offsets.iter().enumerate().take(hi).skip(lo) {
                    let out_idx = (*off as usize).saturating_sub(range.start);
                    f(out_idx, payload, idx);
                }
            }
            OverlayFragment::DenseRange {
                start,
                len,
                payload,
            } => {
                let frag_start = *start as usize;
                let frag_end = frag_start.saturating_add(*len as usize);
                let inter_start = frag_start.max(range.start);
                let inter_end = frag_end.min(range.end);
                if inter_start >= inter_end {
                    return;
                }
                for abs in inter_start..inter_end {
                    f(abs - range.start, payload, abs - frag_start);
                }
            }
            OverlayFragment::RunRange {
                start,
                len,
                run_ends,
                payload,
            } => {
                let frag_start = *start as usize;
                let frag_end = frag_start.saturating_add(*len as usize);
                let inter_start = frag_start.max(range.start);
                let inter_end = frag_end.min(range.end);
                if inter_start >= inter_end {
                    return;
                }
                let first = run_ends.run_at(inter_start - frag_start);
                let mut prev_end = if first == 0 {
                    0
                } else {
                    run_ends.end(first - 1)
                };
                for run_idx in first..run_ends.count() {
                    let run_end = run_ends.end(run_idx);
                    let run_start_abs = frag_start.saturating_add(prev_end);
                    let run_end_abs = frag_start.saturating_add(run_end);
                    let start_abs = run_start_abs.max(inter_start);
                    let end_abs = run_end_abs.min(inter_end);
                    if start_abs < end_abs {
                        for abs in start_abs..end_abs {
                            f(abs - range.start, payload, run_idx);
                        }
                    }
                    prev_end = run_end;
                    if run_end_abs >= inter_end {
                        break;
                    }
                }
            }
        }
    }

    fn for_each_run_payload_index(
        fragment: &OverlayFragment,
        range: core::ops::Range<usize>,
        mut f: impl FnMut(&OverlayFragmentPayload, usize, usize),
    ) {
        let OverlayFragment::RunRange {
            start,
            len,
            run_ends,
            payload,
        } = fragment
        else {
            unreachable!("run payload iteration requires RunRange")
        };
        let frag_start = *start as usize;
        let frag_end = frag_start.saturating_add(*len as usize);
        let inter_start = frag_start.max(range.start);
        let inter_end = frag_end.min(range.end);
        if inter_start >= inter_end {
            return;
        }
        let first = run_ends.run_at(inter_start - frag_start);
        let mut prev_end = if first == 0 {
            0
        } else {
            run_ends.end(first - 1)
        };
        for run_idx in first..run_ends.count() {
            let run_end = run_ends.end(run_idx);
            let run_start_abs = frag_start.saturating_add(prev_end);
            let run_end_abs = frag_start.saturating_add(run_end);
            let start_abs = run_start_abs.max(inter_start);
            let end_abs = run_end_abs.min(inter_end);
            if start_abs < end_abs {
                f(payload, run_idx, end_abs - start_abs);
            }
            prev_end = run_end;
            if run_end_abs >= inter_end {
                break;
            }
        }
    }
}

impl OverlayFragmentPayload {
    #[inline]
    fn type_tag_at(&self, idx: usize) -> Option<TypeTag> {
        if idx >= self.type_tags.len() || self.type_tags.is_null(idx) {
            return None;
        }
        Some(TypeTag::from_u8(self.type_tags.value(idx)))
    }
}

impl Overlay {
    fn full_cover_dense_fragment(
        &self,
        range: core::ops::Range<usize>,
    ) -> Option<&OverlayFragment> {
        self.full_cover_single_fragment(range, OverlayFragmentShape::Dense)
    }

    fn full_cover_run_fragment(&self, range: core::ops::Range<usize>) -> Option<&OverlayFragment> {
        self.full_cover_single_fragment(range, OverlayFragmentShape::Run)
    }

    fn full_cover_single_fragment(
        &self,
        range: core::ops::Range<usize>,
        shape: OverlayFragmentShape,
    ) -> Option<&OverlayFragment> {
        if range.is_empty() || self.fragments.is_empty() {
            return None;
        }
        let has_point = if range.len() < self.points.len() {
            range.clone().any(|off| self.points.contains_key(&off))
        } else {
            self.points.keys().any(|off| range.contains(off))
        };
        if has_point {
            return None;
        }
        let mut found = None;
        for fragment in &self.fragments {
            if !fragment.has_any_in_range(range.clone()) {
                continue;
            }
            let shape_matches = matches!(
                (shape, fragment),
                (
                    OverlayFragmentShape::Dense,
                    OverlayFragment::DenseRange { .. }
                ) | (OverlayFragmentShape::Run, OverlayFragment::RunRange { .. })
            );
            let covers = fragment
                .interval_coverage()
                .is_some_and(|own| own.start <= range.start && range.end <= own.end);
            if shape_matches && covers && found.is_none() {
                found = Some(fragment);
            } else {
                return None;
            }
        }
        found
    }
}
fn append_overlay_value_to_lane_builders(
    ov: &OverlayValue,
    tag_b: &mut UInt8Builder,
    nb: &mut Float64Builder,
    bb: &mut BooleanBuilder,
    sb: &mut StringBuilder,
    eb: &mut UInt8Builder,
    non_num: &mut usize,
    non_bool: &mut usize,
    non_text: &mut usize,
    non_err: &mut usize,
) {
    match ov {
        OverlayValue::Empty => {
            tag_b.append_value(TypeTag::Empty as u8);
            nb.append_null();
            bb.append_null();
            sb.append_null();
            eb.append_null();
        }
        OverlayValue::Number(n) => {
            tag_b.append_value(TypeTag::Number as u8);
            nb.append_value(*n);
            *non_num += 1;
            bb.append_null();
            sb.append_null();
            eb.append_null();
        }
        OverlayValue::DateTime(serial) => {
            tag_b.append_value(TypeTag::DateTime as u8);
            nb.append_value(*serial);
            *non_num += 1;
            bb.append_null();
            sb.append_null();
            eb.append_null();
        }
        OverlayValue::Duration(serial) => {
            tag_b.append_value(TypeTag::Duration as u8);
            nb.append_value(*serial);
            *non_num += 1;
            bb.append_null();
            sb.append_null();
            eb.append_null();
        }
        OverlayValue::Boolean(b) => {
            tag_b.append_value(TypeTag::Boolean as u8);
            nb.append_null();
            bb.append_value(*b);
            *non_bool += 1;
            sb.append_null();
            eb.append_null();
        }
        OverlayValue::Text(s) => {
            tag_b.append_value(TypeTag::Text as u8);
            nb.append_null();
            bb.append_null();
            sb.append_value(s);
            *non_text += 1;
            eb.append_null();
        }
        OverlayValue::FunctionPanicked(error) => {
            append_overlay_value_to_lane_builders(
                &OverlayValue::Error(map_error_code(error.kind)),
                tag_b,
                nb,
                bb,
                sb,
                eb,
                non_num,
                non_bool,
                non_text,
                non_err,
            );
        }
        OverlayValue::Error(code) => {
            tag_b.append_value(TypeTag::Error as u8);
            nb.append_null();
            bb.append_null();
            sb.append_null();
            eb.append_value(*code);
            *non_err += 1;
        }
        OverlayValue::Pending => {
            tag_b.append_value(TypeTag::Pending as u8);
            nb.append_null();
            bb.append_null();
            sb.append_null();
            eb.append_null();
        }
    }
}

impl ArrowSheet {
    /// Create a logical sheet whose cells are initially implicit empty values.
    ///
    /// Columns start with no materialized chunks; callers can populate only touched
    /// column/chunk pairs via `set_sparse_overlay_value`. Missing chunks remain
    /// observable as empty cells through scalar and range reads.
    pub fn new_sparse(sheet_name: &str, ncols: usize, nrows: usize, chunk_rows: usize) -> Self {
        Self::new_sparse_with_date_system(
            sheet_name,
            ncols,
            nrows,
            chunk_rows,
            crate::engine::DateSystem::Excel1900,
        )
    }

    /// Create a sparse sheet using an explicitly selected workbook date system.
    pub fn new_sparse_with_date_system(
        sheet_name: &str,
        ncols: usize,
        nrows: usize,
        chunk_rows: usize,
        date_system: crate::engine::DateSystem,
    ) -> Self {
        let chunk_rows = chunk_rows.max(1);
        let columns = (0..ncols)
            .map(|idx| ArrowColumn {
                chunks: Vec::new(),
                sparse_chunks: FxHashMap::default(),
                index: idx as u32,
            })
            .collect();
        let mut sheet = Self {
            name: Arc::from(sheet_name.to_string()),
            date_system,
            columns,
            nrows: 0,
            chunk_starts: Vec::new(),
            chunk_rows,
        };
        sheet.ensure_row_capacity(nrows);
        sheet
    }

    /// Populate a single sparse cell using the overlay cascade while preserving
    /// implicit-empty chunks elsewhere. This is intended for sparse initial ingest,
    /// not for user edits; no graph/changelog side effects are triggered here.
    pub fn set_sparse_overlay_value(
        &mut self,
        abs_row: usize,
        abs_col: usize,
        value: OverlayValue,
    ) -> isize {
        if abs_col >= self.columns.len() {
            let start = self.columns.len();
            self.columns
                .extend((start..=abs_col).map(|idx| ArrowColumn {
                    chunks: Vec::new(),
                    sparse_chunks: FxHashMap::default(),
                    index: idx as u32,
                }));
        }
        if abs_row >= self.nrows as usize {
            self.ensure_row_capacity(abs_row + 1);
        }
        let Some((ch_idx, in_off)) = self.chunk_of_row(abs_row) else {
            return 0;
        };
        let Some(ch) = self.ensure_sparse_column_chunk_mut(abs_col, ch_idx) else {
            return 0;
        };
        ch.overlay.set(in_off, value)
    }

    pub fn set_sparse_overlay_format(
        &mut self,
        abs_row: usize,
        abs_col: usize,
        format: Option<FormatId>,
    ) {
        if abs_row >= self.nrows as usize || abs_col >= self.columns.len() {
            return;
        }
        let Some((ch_idx, in_off)) = self.chunk_of_row(abs_row) else {
            return;
        };
        if let Some(ch) = self.ensure_sparse_column_chunk_mut(abs_col, ch_idx) {
            ch.overlay.set_format(in_off, format);
        }
    }

    /// Clear every explicit and computed format source at a grid position.
    pub(crate) fn clear_format(&mut self, abs_row: usize, abs_col: usize) {
        if abs_row >= self.nrows as usize || abs_col >= self.columns.len() {
            return;
        }
        let Some((ch_idx, in_off)) = self.chunk_of_row(abs_row) else {
            return;
        };
        let Some(ch) = self.columns[abs_col].chunk_mut(ch_idx) else {
            return;
        };
        ch.overlay.set_format(in_off, None);
        ch.computed_overlay.set_format(in_off, None);
        if let Some(runs) = &ch.format {
            ch.format = runs.clear_range(in_off, in_off + 1);
        }
    }

    /// Return a summary of each column's chunk counts, total rows, and lane presence.
    pub fn shape(&self) -> Vec<ColumnShape> {
        self.columns
            .iter()
            .map(|c| {
                let chunks = c.chunks.len();
                let rows = self.nrows as usize;
                let has_num = c.chunks.iter().any(|ch| ch.meta.non_null_num > 0);
                let has_bool = c.chunks.iter().any(|ch| ch.meta.non_null_bool > 0);
                let has_text = c.chunks.iter().any(|ch| ch.meta.non_null_text > 0);
                let has_err = c.chunks.iter().any(|ch| ch.meta.non_null_err > 0);
                ColumnShape {
                    index: c.index,
                    chunks,
                    rows,
                    has_num,
                    has_bool,
                    has_text,
                    has_err,
                }
            })
            .collect()
    }

    pub fn range_view(
        &self,
        sr: usize,
        sc: usize,
        er: usize,
        ec: usize,
    ) -> crate::engine::range_view::RangeView<'_> {
        let r0 = er.checked_sub(sr).map(|d| d + 1).unwrap_or(0);
        let c0 = ec.checked_sub(sc).map(|d| d + 1).unwrap_or(0);
        let (rows, cols) = if r0 == 0 || c0 == 0 { (0, 0) } else { (r0, c0) };
        crate::engine::range_view::RangeView::new(
            crate::engine::range_view::RangeBacking::Borrowed(self),
            sr,
            sc,
            er,
            ec,
            rows,
            cols,
        )
    }

    pub(crate) fn has_formats(&self) -> bool {
        self.columns.iter().any(|column| {
            column
                .chunks
                .iter()
                .chain(column.sparse_chunks.values())
                .any(|chunk| {
                    chunk.format.is_some()
                        || chunk.overlay.has_formats()
                        || chunk.computed_overlay.has_formats()
                })
        })
    }

    #[inline]
    fn cell_chunk(&self, row: usize, col: usize) -> Option<(&ColumnChunk, usize)> {
        let (index, offset) = self.chunk_of_row(row)?;
        Some((self.columns.get(col)?.chunk(index)?, offset))
    }

    /// Return the effective explicit/derived format for a cell.
    pub fn format_id(&self, abs_row: usize, abs_col: usize) -> Option<FormatId> {
        let (chunk, offset) = self.cell_chunk(abs_row, abs_col)?;
        Self::chunk_format(chunk, offset)
    }

    #[inline]
    fn chunk_format(ch: &ColumnChunk, in_off: usize) -> Option<FormatId> {
        ch.overlay
            .get_format(in_off)
            .or_else(|| {
                ch.format
                    .as_ref()
                    .map(|runs| runs.get(in_off))
                    .filter(|id| *id != FormatId::GENERAL)
            })
            .or_else(|| ch.computed_overlay.get_format(in_off))
            .filter(|id| *id != FormatId::GENERAL)
    }

    /// A spill writes only the computed value lane, leaving formats alone.
    /// A user override (including an Empty tombstone) or absent computed
    /// entry requires publication even if the currently visible value matches.
    pub(crate) fn spill_value_already_installed(
        &self,
        row: usize,
        col: usize,
        value: &LiteralValue,
    ) -> bool {
        let Some((chunk, offset)) = self.cell_chunk(row, col) else {
            return false;
        };
        if chunk.overlay.get_scalar(offset).is_some() {
            return false;
        }
        let Some(old) = chunk.computed_overlay.get_scalar(offset) else {
            return false;
        };
        if let LiteralValue::Text(text) = value {
            return old.text_lane_value() == Some(text.as_str());
        }
        match (
            old.to_overlay_value(),
            OverlayValue::from_literal_value(value, self.date_system),
        ) {
            (OverlayValue::Number(a), OverlayValue::Number(b))
            | (OverlayValue::DateTime(a), OverlayValue::DateTime(b))
            | (OverlayValue::Duration(a), OverlayValue::Duration(b)) => a.to_bits() == b.to_bits(),
            (OverlayValue::Empty, OverlayValue::Empty) => true,
            (OverlayValue::Boolean(a), OverlayValue::Boolean(b)) => a == b,
            (OverlayValue::Error(a), OverlayValue::Error(b)) => a == b,
            // Publish pending or exceptional values through the normal path.
            _ => false,
        }
    }

    /// Fast single-cell read (0-based row/col) with overlay precedence.
    ///
    /// This avoids constructing a 1x1 RangeView and is intended for tight read loops.
    #[inline]
    pub fn get_cell_value(&self, abs_row: usize, abs_col: usize) -> LiteralValue {
        self.cell_chunk(abs_row, abs_col)
            .map_or(LiteralValue::Empty, |(ch, offset)| {
                self.chunk_value(ch, offset)
            })
    }

    /// A formula cell read needs both lanes. Locate dense or sparse chunk
    /// storage once, even when both the cell and its format are missing.
    #[inline]
    pub(crate) fn cell_value_and_format(
        &self,
        row: usize,
        col: usize,
    ) -> (LiteralValue, Option<FormatId>) {
        let Some((chunk, offset)) = self.cell_chunk(row, col) else {
            return (LiteralValue::Empty, None);
        };
        (
            self.chunk_value(chunk, offset),
            Self::chunk_format(chunk, offset),
        )
    }

    #[inline]
    fn chunk_value(&self, ch: &ColumnChunk, in_off: usize) -> LiteralValue {
        // Overlay takes precedence: user edits over computed over base.
        let cascade = OverlayCascade::new(&ch.overlay, &ch.computed_overlay);
        if let Some(ov) = cascade.get_scalar(in_off) {
            return ov.to_literal_for(self.date_system);
        }

        // Read tag and route to lane.
        let tag_u8 = ch.type_tag.value(in_off);
        match TypeTag::from_u8(tag_u8) {
            TypeTag::Empty => LiteralValue::Empty,
            TypeTag::Number => {
                if let Some(arr) = &ch.numbers {
                    if arr.is_null(in_off) {
                        return LiteralValue::Empty;
                    }
                    LiteralValue::Number(arr.value(in_off))
                } else {
                    LiteralValue::Empty
                }
            }
            TypeTag::DateTime | TypeTag::Duration => {
                if let Some(arr) = &ch.numbers {
                    if arr.is_null(in_off) {
                        LiteralValue::Empty
                    } else {
                        LiteralValue::Number(arr.value(in_off))
                    }
                } else {
                    LiteralValue::Empty
                }
            }
            TypeTag::Boolean => {
                if let Some(arr) = &ch.booleans {
                    if arr.is_null(in_off) {
                        return LiteralValue::Empty;
                    }
                    LiteralValue::Boolean(arr.value(in_off))
                } else {
                    LiteralValue::Empty
                }
            }
            TypeTag::Text => {
                if let Some(arr) = &ch.text {
                    if arr.is_null(in_off) {
                        return LiteralValue::Empty;
                    }
                    let sa = arr
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>()
                        .unwrap();
                    LiteralValue::Text(sa.value(in_off).to_string())
                } else {
                    LiteralValue::Empty
                }
            }
            TypeTag::Error => {
                if let Some(arr) = &ch.errors {
                    if arr.is_null(in_off) {
                        return LiteralValue::Empty;
                    }
                    let kind = unmap_error_code(arr.value(in_off));
                    LiteralValue::Error(ExcelError::new(kind))
                } else {
                    LiteralValue::Empty
                }
            }
            TypeTag::Pending => LiteralValue::Pending,
        }
    }

    /// Start of the chunk that follows the current last one once the sheet
    /// grows: a full `chunk_rows` after the last start, and never inside rows
    /// the sheet already has (a structural row insert can leave the last
    /// chunk longer than `chunk_rows`).
    #[inline]
    fn next_chunk_start_after_growth(&self) -> usize {
        self.chunk_starts
            .last()
            .copied()
            .unwrap_or(0)
            .saturating_add(self.chunk_rows.max(1))
            .max(self.nrows as usize)
    }

    /// Start row of chunk `ch_idx`, for an existing chunk or for one
    /// [`Self::ensure_row_capacity`] would create.
    pub(crate) fn chunk_start_after_growth(&self, ch_idx: usize) -> usize {
        if let Some(start) = self.chunk_starts.get(ch_idx) {
            return *start;
        }
        let chunk_rows = self.chunk_rows.max(1);
        if self.chunk_starts.is_empty() {
            return ch_idx.saturating_mul(chunk_rows);
        }
        let beyond = ch_idx - self.chunk_starts.len();
        self.next_chunk_start_after_growth()
            .saturating_add(beyond.saturating_mul(chunk_rows))
    }

    /// `(chunk index, chunk start)` of `abs_row`, for a row the sheet has or
    /// one it would have after [`Self::ensure_row_capacity`]. Planning code
    /// uses this so that it names the same chunk the store will create.
    pub(crate) fn chunk_of_row_after_growth(&self, abs_row: usize) -> (usize, usize) {
        let chunk_rows = self.chunk_rows.max(1);
        if self.chunk_starts.is_empty() {
            let idx = abs_row / chunk_rows;
            return (idx, idx * chunk_rows);
        }
        let first_new = self.next_chunk_start_after_growth();
        if abs_row < first_new {
            let idx = match self.chunk_starts.binary_search(&abs_row) {
                Ok(i) => i,
                Err(0) => 0,
                Err(i) => i - 1,
            };
            return (idx, self.chunk_starts[idx]);
        }
        let beyond = (abs_row - first_new) / chunk_rows;
        (
            self.chunk_starts.len() + beyond,
            first_new + beyond * chunk_rows,
        )
    }

    /// Ensure capacity to address at least `target_rows` rows by extending the row chunk map.
    ///
    /// This updates `chunk_starts`/`nrows` but does **not** eagerly densify all columns with
    /// new empty chunks. Missing chunks are treated as all-empty and can be materialized lazily.
    pub fn ensure_row_capacity(&mut self, target_rows: usize) {
        if target_rows as u32 <= self.nrows {
            return;
        }

        let chunk_size = self.chunk_rows.max(1);

        // `chunk_starts` must represent fixed-size chunk boundaries based on `chunk_rows`, not
        // incremental growth steps. In particular, repeated calls like ensure_row_capacity(1),
        // ensure_row_capacity(2), ... must NOT create a new chunk per row.
        if self.chunk_starts.is_empty() {
            self.chunk_starts.push(0);
        }
        let chunks_before = self.chunk_starts.len();

        // Extend chunk starts only when `target_rows` crosses a chunk boundary.
        // Example: chunk_size=3, target_rows=6 => chunk_starts=[0,3]
        //
        // A structural row insert can leave the last chunk longer than
        // `chunk_rows`. Its rows stay in it: the next chunk starts after the
        // rows the sheet already has, never inside them (which would orphan
        // the chunk's tail and misalign every later row).
        let mut next_start = self.next_chunk_start_after_growth();
        while next_start < target_rows {
            self.chunk_starts.push(next_start);
            next_start = next_start.saturating_add(chunk_size);
        }

        self.nrows = target_rows as u32;
        // Growing inside the last chunk can only change that chunk. Crossing
        // a chunk boundary is rare, so it re-checks every materialized chunk.
        let first_affected = if self.chunk_starts.len() == chunks_before {
            chunks_before - 1
        } else {
            0
        };

        // Any previously-materialized chunk may have been created when the sheet had fewer rows.
        // When `chunk_starts` extends, chunks that used to be "last" can become interior chunks
        // with a larger fixed boundary. Ensure materialized chunks are grown to their current
        // boundary-derived length so RangeView slicing stays in-bounds.
        let starts = self.chunk_starts.clone();
        let nrows = self.nrows as usize;
        let required_len_for = |ch_idx: usize| -> Option<usize> {
            let start = *starts.get(ch_idx)?;
            let end = starts.get(ch_idx + 1).copied().unwrap_or(nrows);
            Some(end.saturating_sub(start))
        };

        // Chunks grow with reserved capacity so a row-at-a-time caller is not
        // quadratic.
        for col in &mut self.columns {
            for (idx, ch) in col.chunks.iter_mut().enumerate().skip(first_affected) {
                if let Some(req) = required_len_for(idx) {
                    ch.grow_len_reserving(req, chunk_size.max(req));
                }
            }
            if !col.sparse_chunks.is_empty() {
                for (&idx, ch) in col.sparse_chunks.iter_mut() {
                    if idx >= first_affected
                        && let Some(req) = required_len_for(idx)
                    {
                        ch.grow_len_reserving(req, chunk_size);
                    }
                }
            }
        }
    }

    /// Ensure a mutable chunk for sparse initial ingest, storing chunks beyond
    /// `col.chunks.len()` in `sparse_chunks` without promoting to the dense prefix.
    fn ensure_sparse_column_chunk_mut(
        &mut self,
        col_idx: usize,
        ch_idx: usize,
    ) -> Option<&mut ColumnChunk> {
        let start = *self.chunk_starts.get(ch_idx)?;
        let end = self
            .chunk_starts
            .get(ch_idx + 1)
            .copied()
            .unwrap_or(self.nrows as usize);
        let len = end.saturating_sub(start);

        let col = self.columns.get_mut(col_idx)?;
        if ch_idx < col.chunks.len() {
            return Some(&mut col.chunks[ch_idx]);
        }
        Some(
            col.sparse_chunks
                .entry(ch_idx)
                .or_insert_with(|| Self::make_empty_chunk(len)),
        )
    }

    /// Ensure a mutable chunk for a given column/chunk index.
    ///
    /// When `ch_idx == col.chunks.len()`, the chunk is appended to the column's
    /// dense prefix (and any immediately contiguous `sparse_chunks` entries are
    /// pulled forward) so columns written from row 0 stay dense and eligible for
    /// dense read/cache fast paths without densifying untouched neighbor columns.
    /// Non-contiguous chunks beyond `col.chunks.len()` are stored in `sparse_chunks`.
    pub fn ensure_column_chunk_mut(
        &mut self,
        col_idx: usize,
        ch_idx: usize,
    ) -> Option<&mut ColumnChunk> {
        let start = *self.chunk_starts.get(ch_idx)?;
        let end = self
            .chunk_starts
            .get(ch_idx + 1)
            .copied()
            .unwrap_or(self.nrows as usize);
        let len = end.saturating_sub(start);

        let col = self.columns.get_mut(col_idx)?;
        if ch_idx < col.chunks.len() {
            return Some(&mut col.chunks[ch_idx]);
        }
        if ch_idx == col.chunks.len() {
            let chunk = col
                .sparse_chunks
                .remove(&ch_idx)
                .unwrap_or_else(|| Self::make_empty_chunk(len));
            col.chunks.push(chunk);
            let mut next_idx = ch_idx + 1;
            while let Some(next_chunk) = col.sparse_chunks.remove(&next_idx) {
                col.chunks.push(next_chunk);
                next_idx += 1;
            }
            return Some(&mut col.chunks[ch_idx]);
        }
        Some(
            col.sparse_chunks
                .entry(ch_idx)
                .or_insert_with(|| Self::make_empty_chunk(len)),
        )
    }

    /// Derive `(chunk_start_row0, chunk_len)` strictly from `chunk_starts` and `nrows`
    /// (never from `ColumnChunk::len()`).
    #[inline]
    pub(crate) fn chunk_extent(&self, ch_idx: usize) -> Option<(usize, usize)> {
        let start = *self.chunk_starts.get(ch_idx)?;
        let end = self
            .chunk_starts
            .get(ch_idx + 1)
            .copied()
            .unwrap_or(self.nrows as usize);
        Some((start, end.saturating_sub(start)))
    }

    /// Install a freshly built chunk at `(col_idx, ch_idx)`, promoting onto the
    /// contiguous dense prefix `col.chunks` (and pulling forward contiguous
    /// `sparse_chunks`) whenever `ch_idx == col.chunks.len()`, so `CriteriaMaskCache`
    /// stays active on write-built columns.
    pub(crate) fn install_column_chunk(
        &mut self,
        col_idx: usize,
        ch_idx: usize,
        chunk: ColumnChunk,
    ) {
        let Some(col) = self.columns.get_mut(col_idx) else {
            return;
        };
        if ch_idx < col.chunks.len() {
            col.chunks[ch_idx] = chunk;
            return;
        }
        if ch_idx == col.chunks.len() {
            col.sparse_chunks.remove(&ch_idx);
            col.chunks.push(chunk);
            let mut next_idx = ch_idx + 1;
            while let Some(next_chunk) = col.sparse_chunks.remove(&next_idx) {
                col.chunks.push(next_chunk);
                next_idx += 1;
            }
            return;
        }
        col.sparse_chunks.insert(ch_idx, chunk);
    }

    /// Return (chunk_idx, in_chunk_offset) for absolute 0-based row.
    pub fn chunk_of_row(&self, abs_row: usize) -> Option<(usize, usize)> {
        if abs_row >= self.nrows as usize {
            return None;
        }
        let ch_idx = match self.chunk_starts.binary_search(&abs_row) {
            Ok(i) => i,
            Err(0) => 0,
            Err(i) => i - 1,
        };
        let start = self.chunk_starts[ch_idx];
        Some((ch_idx, abs_row - start))
    }

    fn recompute_chunk_starts(&mut self) {
        self.chunk_starts.clear();
        if let Some(col0) = self.columns.first() {
            let mut cur = 0usize;
            for ch in &col0.chunks {
                self.chunk_starts.push(cur);
                cur += ch.type_tag.len();
            }
        }
    }

    pub(crate) fn make_empty_chunk(len: usize) -> ColumnChunk {
        ColumnChunk {
            numbers: None,
            booleans: None,
            text: None,
            errors: None,
            type_tag: Arc::new(UInt8Array::from(vec![TypeTag::Empty as u8; len])),
            formula_id: None,
            format: None,
            meta: ColumnChunkMeta {
                len,
                non_null_num: 0,
                non_null_bool: 0,
                non_null_text: 0,
                non_null_err: 0,
            },
            lazy_null_numbers: OnceLock::new(),
            lazy_null_booleans: OnceLock::new(),
            lazy_null_text: OnceLock::new(),
            lazy_null_errors: OnceLock::new(),
            lowered_text: OnceLock::new(),
            merged: MergedLaneCache::default(),
            reserve: None,
            overlay: Overlay::new(),
            computed_overlay: Overlay::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_chunk(
        type_tag: Arc<UInt8Array>,
        numbers: Option<Arc<Float64Array>>,
        booleans: Option<Arc<BooleanArray>>,
        text: Option<ArrayRef>,
        errors: Option<Arc<UInt8Array>>,
        format: Option<FormatRuns>,
        meta: ColumnChunkMeta,
        overlay: Overlay,
        computed_overlay: Overlay,
    ) -> ColumnChunk {
        ColumnChunk {
            numbers,
            booleans,
            text,
            errors,
            type_tag,
            formula_id: None,
            format,
            meta,
            lazy_null_numbers: OnceLock::new(),
            lazy_null_booleans: OnceLock::new(),
            lazy_null_text: OnceLock::new(),
            lazy_null_errors: OnceLock::new(),
            lowered_text: OnceLock::new(),
            merged: MergedLaneCache::default(),
            reserve: None,
            overlay,
            computed_overlay,
        }
    }

    fn slice_chunk(ch: &ColumnChunk, off: usize, len: usize) -> ColumnChunk {
        // Slice type tags
        use arrow_array::Array;
        let type_tag: Arc<UInt8Array> = Arc::new(
            Array::slice(ch.type_tag.as_ref(), off, len)
                .as_any()
                .downcast_ref::<UInt8Array>()
                .unwrap()
                .clone(),
        );
        // Slice numbers if present and keep only if any non-null
        let numbers: Option<Arc<Float64Array>> = ch.numbers.as_ref().and_then(|a| {
            let sl = Array::slice(a.as_ref(), off, len);
            let fa = sl.as_any().downcast_ref::<Float64Array>().unwrap().clone();
            let nn = len.saturating_sub(fa.null_count());
            if nn == 0 { None } else { Some(Arc::new(fa)) }
        });
        let booleans: Option<Arc<BooleanArray>> = ch.booleans.as_ref().and_then(|a| {
            let sl = Array::slice(a.as_ref(), off, len);
            let ba = sl.as_any().downcast_ref::<BooleanArray>().unwrap().clone();
            let nn = len.saturating_sub(ba.null_count());
            if nn == 0 { None } else { Some(Arc::new(ba)) }
        });
        let text: Option<ArrayRef> = ch.text.as_ref().and_then(|a| {
            let sl = Array::slice(a.as_ref(), off, len);
            let sa = sl.as_any().downcast_ref::<StringArray>().unwrap().clone();
            let nn = len.saturating_sub(sa.null_count());
            if nn == 0 {
                None
            } else {
                Some(Arc::new(sa) as ArrayRef)
            }
        });
        let errors: Option<Arc<UInt8Array>> = ch.errors.as_ref().and_then(|a| {
            let sl = Array::slice(a.as_ref(), off, len);
            let ea = sl.as_any().downcast_ref::<UInt8Array>().unwrap().clone();
            let nn = len.saturating_sub(ea.null_count());
            if nn == 0 { None } else { Some(Arc::new(ea)) }
        });
        // Split overlays for this slice.
        let overlay = ch.overlay.slice(off, len);
        let computed_overlay = ch.computed_overlay.slice(off, len);
        let non_null_num = numbers.as_ref().map(|a| len - a.null_count()).unwrap_or(0);
        let non_null_bool = booleans.as_ref().map(|a| len - a.null_count()).unwrap_or(0);
        let non_null_text = text.as_ref().map(|a| len - a.null_count()).unwrap_or(0);
        let non_null_err = errors.as_ref().map(|a| len - a.null_count()).unwrap_or(0);
        ColumnChunk {
            numbers: numbers.clone(),
            booleans: booleans.clone(),
            text: text.clone(),
            errors: errors.clone(),
            type_tag,
            formula_id: None,
            format: ch.format.as_ref().and_then(|runs| runs.slice(off, len)),
            meta: ColumnChunkMeta {
                len,
                non_null_num,
                non_null_bool,
                non_null_text,
                non_null_err,
            },
            lazy_null_numbers: OnceLock::new(),
            lazy_null_booleans: OnceLock::new(),
            lazy_null_text: OnceLock::new(),
            lazy_null_errors: OnceLock::new(),
            lowered_text: OnceLock::new(),
            merged: MergedLaneCache::default(),
            reserve: None,
            overlay,
            computed_overlay,
        }
    }

    /// Heuristic compaction: rebuilds a chunk's base arrays by applying its overlay when
    /// overlay density crosses thresholds. Returns true if a rebuild occurred.
    pub fn maybe_compact_chunk(
        &mut self,
        col_idx: usize,
        ch_idx: usize,
        abs_threshold: usize,
        frac_den: usize,
    ) -> usize {
        if col_idx >= self.columns.len() {
            return 0;
        }

        let (len, tags, numbers, booleans, text, errors, non_num, non_bool, non_text, non_err) = {
            let Some(ch_ref) = self.columns[col_idx].chunk(ch_idx) else {
                return 0;
            };
            let len = ch_ref.type_tag.len();
            if len == 0 {
                return 0;
            }

            let ov_len = ch_ref.overlay.len();
            let den = frac_den.max(1);
            let trig = ov_len > (len / den) || ov_len > abs_threshold;
            if !trig {
                return 0;
            }

            // Rebuild: merge base lanes with overlays row-by-row.
            let mut tag_b = UInt8Builder::with_capacity(len);
            let mut nb = Float64Builder::with_capacity(len);
            let mut bb = BooleanBuilder::with_capacity(len);
            let mut sb = StringBuilder::with_capacity(len, len * 8);
            let mut eb = UInt8Builder::with_capacity(len);
            let mut non_num = 0usize;
            let mut non_bool = 0usize;
            let mut non_text = 0usize;
            let mut non_err = 0usize;

            for i in 0..len {
                // If overlay present, use it. Otherwise, use base tag+lane.
                if let Some(ov) = ch_ref.overlay.get_scalar(i) {
                    let ov = ov.to_overlay_value();
                    if matches!(ov, OverlayValue::FunctionPanicked(_)) {
                        return 0;
                    }
                    append_overlay_value_to_lane_builders(
                        &ov,
                        &mut tag_b,
                        &mut nb,
                        &mut bb,
                        &mut sb,
                        &mut eb,
                        &mut non_num,
                        &mut non_bool,
                        &mut non_text,
                        &mut non_err,
                    );
                } else {
                    let tag = TypeTag::from_u8(ch_ref.type_tag.value(i));
                    match tag {
                        TypeTag::Empty => {
                            tag_b.append_value(TypeTag::Empty as u8);
                            nb.append_null();
                            bb.append_null();
                            sb.append_null();
                            eb.append_null();
                        }
                        TypeTag::Number | TypeTag::DateTime | TypeTag::Duration => {
                            tag_b.append_value(tag as u8);
                            if let Some(a) = &ch_ref.numbers {
                                let fa = a.as_any().downcast_ref::<Float64Array>().unwrap();
                                if fa.is_null(i) {
                                    nb.append_null();
                                } else {
                                    nb.append_value(fa.value(i));
                                    non_num += 1;
                                }
                            } else {
                                nb.append_null();
                            }
                            bb.append_null();
                            sb.append_null();
                            eb.append_null();
                        }
                        TypeTag::Boolean => {
                            tag_b.append_value(TypeTag::Boolean as u8);
                            nb.append_null();
                            if let Some(a) = &ch_ref.booleans {
                                let ba = a.as_any().downcast_ref::<BooleanArray>().unwrap();
                                if ba.is_null(i) {
                                    bb.append_null();
                                } else {
                                    bb.append_value(ba.value(i));
                                    non_bool += 1;
                                }
                            } else {
                                bb.append_null();
                            }
                            sb.append_null();
                            eb.append_null();
                        }
                        TypeTag::Text => {
                            tag_b.append_value(TypeTag::Text as u8);
                            nb.append_null();
                            bb.append_null();
                            if let Some(a) = &ch_ref.text {
                                let sa = a.as_any().downcast_ref::<StringArray>().unwrap();
                                if sa.is_null(i) {
                                    sb.append_null();
                                } else {
                                    sb.append_value(sa.value(i));
                                    non_text += 1;
                                }
                            } else {
                                sb.append_null();
                            }
                            eb.append_null();
                        }
                        TypeTag::Error => {
                            tag_b.append_value(TypeTag::Error as u8);
                            nb.append_null();
                            bb.append_null();
                            sb.append_null();
                            if let Some(a) = &ch_ref.errors {
                                let ea = a.as_any().downcast_ref::<UInt8Array>().unwrap();
                                if ea.is_null(i) {
                                    eb.append_null();
                                } else {
                                    eb.append_value(ea.value(i));
                                    non_err += 1;
                                }
                            } else {
                                eb.append_null();
                            }
                        }
                        TypeTag::Pending => {
                            tag_b.append_value(TypeTag::Pending as u8);
                            nb.append_null();
                            bb.append_null();
                            sb.append_null();
                            eb.append_null();
                        }
                    }
                }
            }

            let tags = Arc::new(tag_b.finish());
            let numbers = {
                let a = nb.finish();
                if non_num == 0 {
                    None
                } else {
                    Some(Arc::new(a))
                }
            };
            let booleans = {
                let a = bb.finish();
                if non_bool == 0 {
                    None
                } else {
                    Some(Arc::new(a))
                }
            };
            let text = {
                let a = sb.finish();
                if non_text == 0 {
                    None
                } else {
                    Some(Arc::new(a) as ArrayRef)
                }
            };
            let errors = {
                let a = eb.finish();
                if non_err == 0 {
                    None
                } else {
                    Some(Arc::new(a))
                }
            };

            (
                len, tags, numbers, booleans, text, errors, non_num, non_bool, non_text, non_err,
            )
        };

        let Some(ch_mut) = self.columns[col_idx].chunk_mut(ch_idx) else {
            return 0;
        };

        ch_mut.drop_growth_reserve();
        ch_mut.type_tag = tags;
        ch_mut.numbers = numbers;
        ch_mut.booleans = booleans;
        ch_mut.text = text;
        ch_mut.errors = errors;
        let freed = ch_mut.overlay.clear();
        ch_mut.lowered_text = OnceLock::new();
        ch_mut.meta.len = len;
        ch_mut.meta.non_null_num = non_num;
        ch_mut.meta.non_null_bool = non_bool;
        ch_mut.meta.non_null_text = non_text;
        ch_mut.meta.non_null_err = non_err;
        freed
    }

    /// Compact a dense chunk's computed overlay into its base arrays, freeing overlay memory
    /// while preserving the data. Returns the number of bytes freed.
    ///
    /// This is the computed-overlay counterpart of `maybe_compact_chunk` (which compacts
    /// user-edit overlays). The read cascade is `overlay → computed_overlay → base`, so
    /// folding computed overlay entries into base arrays is transparent: the `overlay` layer
    /// (user edits) is left untouched and still takes precedence on reads.
    pub fn compact_computed_overlay_chunk(&mut self, col_idx: usize, ch_idx: usize) -> usize {
        if col_idx >= self.columns.len() {
            return 0;
        }

        let (len, tags, numbers, booleans, text, errors, non_num, non_bool, non_text, non_err) = {
            let Some(ch_ref) = self.columns[col_idx].chunk(ch_idx) else {
                return 0;
            };
            let len = ch_ref.type_tag.len();
            if len == 0 || ch_ref.computed_overlay.is_empty() {
                return 0;
            }

            let mut tag_b = UInt8Builder::with_capacity(len);
            let mut nb = Float64Builder::with_capacity(len);
            let mut bb = BooleanBuilder::with_capacity(len);
            let mut sb = StringBuilder::with_capacity(len, len * 8);
            let mut eb = UInt8Builder::with_capacity(len);
            let mut non_num = 0usize;
            let mut non_bool = 0usize;
            let mut non_text = 0usize;
            let mut non_err = 0usize;

            for i in 0..len {
                if let Some(ov) = ch_ref.computed_overlay.get_scalar(i) {
                    let ov = ov.to_overlay_value();
                    if matches!(ov, OverlayValue::FunctionPanicked(_)) {
                        return 0;
                    }
                    append_overlay_value_to_lane_builders(
                        &ov,
                        &mut tag_b,
                        &mut nb,
                        &mut bb,
                        &mut sb,
                        &mut eb,
                        &mut non_num,
                        &mut non_bool,
                        &mut non_text,
                        &mut non_err,
                    );
                } else {
                    let tag = TypeTag::from_u8(ch_ref.type_tag.value(i));
                    match tag {
                        TypeTag::Empty => {
                            tag_b.append_value(TypeTag::Empty as u8);
                            nb.append_null();
                            bb.append_null();
                            sb.append_null();
                            eb.append_null();
                        }
                        TypeTag::Number | TypeTag::DateTime | TypeTag::Duration => {
                            tag_b.append_value(tag as u8);
                            if let Some(a) = &ch_ref.numbers {
                                let fa = a.as_any().downcast_ref::<Float64Array>().unwrap();
                                if fa.is_null(i) {
                                    nb.append_null();
                                } else {
                                    nb.append_value(fa.value(i));
                                    non_num += 1;
                                }
                            } else {
                                nb.append_null();
                            }
                            bb.append_null();
                            sb.append_null();
                            eb.append_null();
                        }
                        TypeTag::Boolean => {
                            tag_b.append_value(TypeTag::Boolean as u8);
                            nb.append_null();
                            if let Some(a) = &ch_ref.booleans {
                                let ba = a.as_any().downcast_ref::<BooleanArray>().unwrap();
                                if ba.is_null(i) {
                                    bb.append_null();
                                } else {
                                    bb.append_value(ba.value(i));
                                    non_bool += 1;
                                }
                            } else {
                                bb.append_null();
                            }
                            sb.append_null();
                            eb.append_null();
                        }
                        TypeTag::Text => {
                            tag_b.append_value(TypeTag::Text as u8);
                            nb.append_null();
                            bb.append_null();
                            if let Some(a) = &ch_ref.text {
                                let sa = a.as_any().downcast_ref::<StringArray>().unwrap();
                                if sa.is_null(i) {
                                    sb.append_null();
                                } else {
                                    sb.append_value(sa.value(i));
                                    non_text += 1;
                                }
                            } else {
                                sb.append_null();
                            }
                            eb.append_null();
                        }
                        TypeTag::Error => {
                            tag_b.append_value(TypeTag::Error as u8);
                            nb.append_null();
                            bb.append_null();
                            sb.append_null();
                            if let Some(a) = &ch_ref.errors {
                                let ea = a.as_any().downcast_ref::<UInt8Array>().unwrap();
                                if ea.is_null(i) {
                                    eb.append_null();
                                } else {
                                    eb.append_value(ea.value(i));
                                    non_err += 1;
                                }
                            } else {
                                eb.append_null();
                            }
                        }
                        TypeTag::Pending => {
                            tag_b.append_value(TypeTag::Pending as u8);
                            nb.append_null();
                            bb.append_null();
                            sb.append_null();
                            eb.append_null();
                        }
                    }
                }
            }

            let tags = Arc::new(tag_b.finish());
            let numbers = {
                let a = nb.finish();
                if non_num == 0 {
                    None
                } else {
                    Some(Arc::new(a))
                }
            };
            let booleans = {
                let a = bb.finish();
                if non_bool == 0 {
                    None
                } else {
                    Some(Arc::new(a))
                }
            };
            let text = {
                let a = sb.finish();
                if non_text == 0 {
                    None
                } else {
                    Some(Arc::new(a) as ArrayRef)
                }
            };
            let errors = {
                let a = eb.finish();
                if non_err == 0 {
                    None
                } else {
                    Some(Arc::new(a))
                }
            };

            (
                len, tags, numbers, booleans, text, errors, non_num, non_bool, non_text, non_err,
            )
        };

        let Some(ch_mut) = self.columns[col_idx].chunk_mut(ch_idx) else {
            return 0;
        };

        ch_mut.drop_growth_reserve();
        ch_mut.type_tag = tags;
        ch_mut.numbers = numbers;
        ch_mut.booleans = booleans;
        ch_mut.text = text;
        ch_mut.errors = errors;
        let freed = ch_mut.computed_overlay.clear();
        ch_mut.lowered_text = OnceLock::new();
        ch_mut.meta.len = len;
        ch_mut.meta.non_null_num = non_num;
        ch_mut.meta.non_null_bool = non_bool;
        ch_mut.meta.non_null_text = non_text;
        ch_mut.meta.non_null_err = non_err;
        freed
    }

    /// Compact a sparse chunk's computed overlay into its base arrays.
    /// Equivalent to `compact_computed_overlay_chunk` but for sparse chunks.
    pub fn compact_computed_overlay_sparse_chunk(
        &mut self,
        col_idx: usize,
        ch_idx: usize,
    ) -> usize {
        // Sparse chunks are accessed via the same chunk/chunk_mut API,
        // so we delegate to the dense method which already handles both.
        self.compact_computed_overlay_chunk(col_idx, ch_idx)
    }

    /// Insert `count` rows before absolute 0-based row `before`.
    pub fn insert_rows(&mut self, before: usize, count: usize) {
        if count == 0 {
            return;
        }

        let total_rows = self.nrows as usize;
        if total_rows == 0 {
            self.nrows = count as u32;
            if self.nrows > 0 && self.chunk_starts.is_empty() {
                self.chunk_starts.push(0);
            }
            return;
        }

        // Ensure a valid chunk map for non-empty sheets.
        if self.chunk_starts.is_empty() {
            self.chunk_starts.push(0);
        }

        // "Dense" mode: every column has every chunk (legacy invariant).
        let dense_aligned = !self.columns.is_empty()
            && self
                .columns
                .iter()
                .all(|c| c.sparse_chunks.is_empty() && c.chunks.len() == self.chunk_starts.len());

        let insert_at = before.min(total_rows);
        let (split_idx, split_off) = if insert_at == total_rows {
            // Append at end: split after last chunk.
            let last_idx = self.chunk_starts.len() - 1;
            let last_start = self.chunk_starts[last_idx];
            let last_len = total_rows.saturating_sub(last_start);
            (last_idx, last_len)
        } else {
            self.chunk_of_row(insert_at).unwrap_or((0, 0))
        };

        if dense_aligned {
            // Rebuild chunks for each column (including inserted empty chunk) and recompute starts.
            for col in &mut self.columns {
                let mut new_chunks: Vec<ColumnChunk> = Vec::with_capacity(col.chunks.len() + 2);
                for (i, orig) in col.chunks.iter().enumerate() {
                    if i != split_idx {
                        new_chunks.push(orig.clone());
                    } else {
                        let len = orig.type_tag.len();
                        if split_off > 0 {
                            new_chunks.push(Self::slice_chunk(orig, 0, split_off));
                        }
                        new_chunks.push(Self::make_empty_chunk(count));
                        if split_off < len {
                            new_chunks.push(Self::slice_chunk(orig, split_off, len - split_off));
                        }
                    }
                }
                col.chunks = new_chunks;
                col.sparse_chunks.clear();
            }
            self.nrows = (total_rows + count) as u32;
            self.recompute_chunk_starts();
            return;
        }

        // Sparse-aware mode: `chunk_starts` is authoritative and missing chunks are treated as empty.
        #[derive(Clone, Copy)]
        enum PlanItem {
            Slice {
                old_idx: usize,
                off: usize,
                len: usize,
            },
            Empty {
                len: usize,
            },
        }

        let mut plan: Vec<PlanItem> = Vec::with_capacity(self.chunk_starts.len() + 2);
        for old_idx in 0..self.chunk_starts.len() {
            let ch_start = self.chunk_starts[old_idx];
            let ch_end = self
                .chunk_starts
                .get(old_idx + 1)
                .copied()
                .unwrap_or(total_rows);
            let ch_len = ch_end.saturating_sub(ch_start);
            if ch_len == 0 {
                continue;
            }

            if old_idx != split_idx {
                plan.push(PlanItem::Slice {
                    old_idx,
                    off: 0,
                    len: ch_len,
                });
                continue;
            }

            let left_len = split_off.min(ch_len);
            let right_len = ch_len.saturating_sub(left_len);
            if left_len > 0 {
                plan.push(PlanItem::Slice {
                    old_idx,
                    off: 0,
                    len: left_len,
                });
            }
            plan.push(PlanItem::Empty { len: count });
            if right_len > 0 {
                plan.push(PlanItem::Slice {
                    old_idx,
                    off: left_len,
                    len: right_len,
                });
            }
        }

        let mut new_starts: Vec<usize> = Vec::with_capacity(plan.len());
        let mut cur = 0usize;
        for item in &plan {
            let len = match *item {
                PlanItem::Slice { len, .. } => len,
                PlanItem::Empty { len } => len,
            };
            if len == 0 {
                continue;
            }
            new_starts.push(cur);
            cur = cur.saturating_add(len);
        }

        debug_assert_eq!(cur, total_rows.saturating_add(count));

        // Update sheet row layout first.
        self.nrows = (total_rows + count) as u32;
        self.chunk_starts = new_starts;

        // Rebuild stored chunks per column using the plan.
        for col in &mut self.columns {
            let old_dense = std::mem::take(&mut col.chunks);
            let old_sparse = std::mem::take(&mut col.sparse_chunks);
            let get_old = |idx: usize| -> Option<&ColumnChunk> {
                if idx < old_dense.len() {
                    Some(&old_dense[idx])
                } else {
                    old_sparse.get(&idx)
                }
            };

            let mut dense: Vec<ColumnChunk> = Vec::new();
            let mut sparse: FxHashMap<usize, ColumnChunk> = FxHashMap::default();
            let mut dense_prefix = true;

            for (new_idx, item) in plan.iter().enumerate() {
                let produced: Option<ColumnChunk> = match *item {
                    PlanItem::Empty { .. } => None,
                    PlanItem::Slice { old_idx, off, len } => match get_old(old_idx) {
                        Some(orig) => {
                            if off == 0 && len == orig.type_tag.len() {
                                Some(orig.clone())
                            } else {
                                Some(Self::slice_chunk(orig, off, len))
                            }
                        }
                        None => None,
                    },
                };

                if let Some(ch) = produced {
                    if dense_prefix && new_idx == dense.len() {
                        dense.push(ch);
                    } else {
                        sparse.insert(new_idx, ch);
                        dense_prefix = false;
                    }
                } else if dense_prefix && new_idx == dense.len() {
                    dense_prefix = false;
                }
            }

            col.chunks = dense;
            col.sparse_chunks = sparse;
        }
    }

    /// Delete `count` rows starting from absolute 0-based row `start`.
    pub fn delete_rows(&mut self, start: usize, count: usize) {
        if count == 0 || self.nrows == 0 {
            return;
        }

        let total_rows = self.nrows as usize;
        if start >= total_rows {
            return;
        }
        let end = (start + count).min(total_rows);
        let del_len = end.saturating_sub(start);
        if del_len == 0 {
            return;
        }

        // Ensure a valid chunk map for non-empty sheets.
        if total_rows > 0 && self.chunk_starts.is_empty() {
            self.chunk_starts.push(0);
        }

        // "Dense" mode: every column has every chunk (legacy invariant).
        let dense_aligned = !self.columns.is_empty()
            && self
                .columns
                .iter()
                .all(|c| c.sparse_chunks.is_empty() && c.chunks.len() == self.chunk_starts.len());

        if dense_aligned {
            // Dense rebuild by slicing out the deleted window.
            for col in &mut self.columns {
                let mut new_chunks: Vec<ColumnChunk> = Vec::new();
                let mut cur_start = 0usize;
                for ch in &col.chunks {
                    let len = ch.type_tag.len();
                    let ch_end = cur_start + len;
                    // No overlap
                    if ch_end <= start || cur_start >= end {
                        new_chunks.push(ch.clone());
                    } else {
                        // Overlap exists
                        let del_start = start.max(cur_start);
                        let del_end = end.min(ch_end);
                        let left_len = del_start.saturating_sub(cur_start);
                        let right_len = ch_end.saturating_sub(del_end);
                        if left_len > 0 {
                            new_chunks.push(Self::slice_chunk(ch, 0, left_len));
                        }
                        if right_len > 0 {
                            let off = len - right_len;
                            new_chunks.push(Self::slice_chunk(ch, off, right_len));
                        }
                    }
                    cur_start = ch_end;
                }
                col.chunks = new_chunks;
                col.sparse_chunks.clear();
            }
            self.nrows = (total_rows - del_len) as u32;
            self.recompute_chunk_starts();
            return;
        }

        // Sparse-aware mode: `chunk_starts` is authoritative and missing chunks are treated as empty.
        #[derive(Clone, Copy)]
        enum PlanItem {
            Slice {
                old_idx: usize,
                off: usize,
                len: usize,
            },
        }

        let mut plan: Vec<PlanItem> = Vec::with_capacity(self.chunk_starts.len());
        for old_idx in 0..self.chunk_starts.len() {
            let ch_start = self.chunk_starts[old_idx];
            let ch_end = self
                .chunk_starts
                .get(old_idx + 1)
                .copied()
                .unwrap_or(total_rows);
            let ch_len = ch_end.saturating_sub(ch_start);
            if ch_len == 0 {
                continue;
            }

            // No overlap
            if ch_end <= start || ch_start >= end {
                plan.push(PlanItem::Slice {
                    old_idx,
                    off: 0,
                    len: ch_len,
                });
                continue;
            }

            // Left remainder
            if start > ch_start {
                let left_end = start.min(ch_end);
                let left_len = left_end.saturating_sub(ch_start);
                if left_len > 0 {
                    plan.push(PlanItem::Slice {
                        old_idx,
                        off: 0,
                        len: left_len,
                    });
                }
            }

            // Right remainder
            if end < ch_end {
                let right_off = end.saturating_sub(ch_start);
                let right_len = ch_end.saturating_sub(end);
                if right_len > 0 {
                    plan.push(PlanItem::Slice {
                        old_idx,
                        off: right_off,
                        len: right_len,
                    });
                }
            }
        }

        let mut new_starts: Vec<usize> = Vec::with_capacity(plan.len());
        let mut cur = 0usize;
        for item in &plan {
            let len = match *item {
                PlanItem::Slice { len, .. } => len,
            };
            if len == 0 {
                continue;
            }
            new_starts.push(cur);
            cur = cur.saturating_add(len);
        }

        debug_assert_eq!(cur, total_rows.saturating_sub(del_len));

        // Update sheet row layout first.
        self.nrows = (total_rows - del_len) as u32;
        self.chunk_starts = new_starts;

        // Rebuild stored chunks per column using the plan.
        for col in &mut self.columns {
            let old_dense = std::mem::take(&mut col.chunks);
            let old_sparse = std::mem::take(&mut col.sparse_chunks);
            let get_old = |idx: usize| -> Option<&ColumnChunk> {
                if idx < old_dense.len() {
                    Some(&old_dense[idx])
                } else {
                    old_sparse.get(&idx)
                }
            };

            let mut dense: Vec<ColumnChunk> = Vec::new();
            let mut sparse: FxHashMap<usize, ColumnChunk> = FxHashMap::default();
            let mut dense_prefix = true;

            for (new_idx, item) in plan.iter().enumerate() {
                let produced: Option<ColumnChunk> = match *item {
                    PlanItem::Slice { old_idx, off, len } => match get_old(old_idx) {
                        Some(orig) => {
                            if off == 0 && len == orig.type_tag.len() {
                                Some(orig.clone())
                            } else {
                                Some(Self::slice_chunk(orig, off, len))
                            }
                        }
                        None => None,
                    },
                };

                if let Some(ch) = produced {
                    if dense_prefix && new_idx == dense.len() {
                        dense.push(ch);
                    } else {
                        sparse.insert(new_idx, ch);
                        dense_prefix = false;
                    }
                } else if dense_prefix && new_idx == dense.len() {
                    dense_prefix = false;
                }
            }

            col.chunks = dense;
            col.sparse_chunks = sparse;
        }
    }

    /// Ensure at least `min_cols` columns exist without eagerly allocating dense
    /// empty chunks for intermediate untouched columns (B5).
    pub(crate) fn ensure_column_capacity_lazy(&mut self, min_cols: usize) {
        if min_cols > self.columns.len() {
            let start = self.columns.len();
            self.columns
                .extend((start..min_cols).map(|idx| ArrowColumn {
                    chunks: Vec::new(),
                    sparse_chunks: FxHashMap::default(),
                    index: idx as u32,
                }));
        }
    }

    /// Insert `count` columns before absolute 0-based column `before` with empty chunks.
    pub fn insert_columns(&mut self, before: usize, count: usize) {
        if count == 0 {
            return;
        }
        // Determine chunk schema from first column if present
        let empty_col = |lens: &[usize]| -> ArrowColumn {
            let mut chunks = Vec::with_capacity(lens.len());
            for &l in lens {
                chunks.push(Self::make_empty_chunk(l));
            }
            ArrowColumn {
                chunks,
                sparse_chunks: FxHashMap::default(),
                index: 0,
            }
        };
        let dense_aligned = !self.columns.is_empty()
            && self
                .columns
                .iter()
                .all(|c| c.sparse_chunks.is_empty() && c.chunks.len() == self.chunk_starts.len());

        let lens: Vec<usize> = if dense_aligned {
            self.columns[0]
                .chunks
                .iter()
                .map(|c| c.type_tag.len())
                .collect()
        } else if self.columns.is_empty() {
            // Derive chunk lengths from chunk_starts so chunks always align with
            // chunk boundaries instead of collapsing into one oversized chunk (E1).
            if self.nrows > 0 {
                if self.chunk_starts.is_empty() {
                    self.chunk_starts.push(0);
                }
                let nrows = self.nrows as usize;
                (0..self.chunk_starts.len())
                    .map(|i| {
                        let start = self.chunk_starts[i];
                        let end = self.chunk_starts.get(i + 1).copied().unwrap_or(nrows);
                        end.saturating_sub(start)
                    })
                    .collect()
            } else {
                Vec::new()
            }
        } else {
            // Sparse sheet: keep inserted columns cheap by materializing no chunks.
            Vec::new()
        };
        let before_idx = before.min(self.columns.len());
        self.columns
            .splice(before_idx..before_idx, (0..count).map(|_| empty_col(&lens)));
        for (idx, col) in self.columns.iter_mut().enumerate() {
            col.index = idx as u32;
        }
        // chunk_starts unchanged; lens were matched
    }

    /// Delete `count` columns starting at absolute 0-based column `start`.
    pub fn delete_columns(&mut self, start: usize, count: usize) {
        if count == 0 || self.columns.is_empty() {
            return;
        }
        let end = (start + count).min(self.columns.len());
        if start >= end {
            return;
        }
        self.columns.drain(start..end);
        for (idx, col) in self.columns.iter_mut().enumerate() {
            col.index = idx as u32;
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ColumnShape {
    pub index: u32,
    pub chunks: usize,
    pub rows: usize,
    pub has_num: bool,
    pub has_bool: bool,
    pub has_text: bool,
    pub has_err: bool,
}

#[cfg(test)]
mod growth_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ingest_row_hint_only_affects_initial_capacity() {
        for hint in [0, 1, 200_000] {
            let mut builder = IngestBuilder::with_row_hint(
                "S",
                2,
                128,
                crate::engine::DateSystem::Excel1900,
                hint,
            );
            for i in 0..257 {
                builder
                    .append_row(&[
                        LiteralValue::Number(i as f64),
                        LiteralValue::Text(format!("item {i}")),
                    ])
                    .unwrap();
            }
            let sheet = builder.finish();
            assert_eq!(sheet.chunk_starts, [0, 128, 256]);
            for i in [0, 127, 128, 255, 256] {
                assert_eq!(sheet.get_cell_value(i, 0), LiteralValue::Number(i as f64));
                assert_eq!(
                    sheet.get_cell_value(i, 1),
                    LiteralValue::Text(format!("item {i}"))
                );
            }
        }
    }

    /// FORM-000130: lazy next-chunk provisioning and the text reserve policy
    /// must not change chunk layout, lane presence, null semantics or formats,
    /// at exact chunk multiples, partial terminal chunks and lane transitions.
    #[test]
    fn ingest_builder_chunk_boundaries_and_lane_transitions_are_preserved() {
        let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap();
        let value_at = |i: usize| match i % 7 {
            0 | 1 if i < 8 => LiteralValue::Number(i as f64),
            0 => LiteralValue::Text(format!("t{i}")),
            1 => LiteralValue::Boolean(i.is_multiple_of(2)),
            2 => LiteralValue::Empty,
            3 => LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)),
            4 => LiteralValue::Date(date),
            5 => LiteralValue::Pending,
            _ => LiteralValue::Int(i as i64),
        };
        // The same rows as borrowed ingest cells (the reader load paths).
        fn cell_at(value: LiteralValue, i: usize, text: &str) -> CellIngest<'_> {
            match value {
                LiteralValue::Number(n) => CellIngest::Number(n),
                LiteralValue::Text(_) => CellIngest::Text(text),
                LiteralValue::Boolean(b) => CellIngest::Boolean(b),
                LiteralValue::Empty => CellIngest::Empty,
                LiteralValue::Error(e) => CellIngest::ErrorCode(map_error_code(e.kind)),
                LiteralValue::Date(_) => CellIngest::DateSerial(i as f64 + 45_000.0),
                LiteralValue::Pending => CellIngest::Pending,
                LiteralValue::Int(n) => CellIngest::Number(n as f64),
                other => unreachable!("{other:?}"),
            }
        }
        let cases = [(0usize, 4usize), (4, 4), (8, 4), (9, 4), (3, 4), (23, 5)];
        for ((rows, chunk_rows), path) in cases
            .into_iter()
            .flat_map(|case| ["row", "cells", "cells_iter"].map(|path| (case, path)))
        {
            let mut ingest =
                IngestBuilder::new("S", 2, chunk_rows, crate::engine::DateSystem::Excel1900);
            for i in 0..rows {
                let text = format!("t{i}");
                let number = CellIngest::Number(i as f64);
                match path {
                    "row" => ingest
                        .append_row(&[value_at(i), LiteralValue::Number(i as f64)])
                        .unwrap(),
                    "cells" => ingest
                        .append_row_cells(&[cell_at(value_at(i), i, &text), number])
                        .unwrap(),
                    _ => ingest
                        .append_row_cells_iter([cell_at(value_at(i), i, &text), number].into_iter())
                        .unwrap(),
                }
            }
            let sheet = ingest.finish();
            let expected_chunks = rows.div_ceil(chunk_rows);
            assert_eq!(sheet.nrows as usize, rows);
            assert_eq!(sheet.chunk_starts.len(), expected_chunks);
            for (ci, col) in sheet.columns.iter().enumerate() {
                assert_eq!(col.chunks.len(), expected_chunks, "col {ci} rows {rows}");
                assert_eq!(
                    col.chunks.capacity(),
                    expected_chunks,
                    "no unused chunk metadata: col {ci} rows {rows}"
                );
                for (k, chunk) in col.chunks.iter().enumerate() {
                    let start = k * chunk_rows;
                    let len = chunk_rows.min(rows - start);
                    assert_eq!(chunk.meta.len, len);
                    assert_eq!(chunk.type_tag.len(), len);
                    for lane_len in [
                        chunk.numbers.as_ref().map(|a| a.len()),
                        chunk.booleans.as_ref().map(|a| a.len()),
                        chunk.text.as_ref().map(|a| a.len()),
                        chunk.errors.as_ref().map(|a| a.len()),
                    ]
                    .into_iter()
                    .flatten()
                    {
                        assert_eq!(lane_len, len, "materialized lanes span the chunk");
                    }
                    assert_eq!(chunk.text.is_some(), chunk.meta.non_null_text > 0);
                    assert_eq!(chunk.numbers.is_some(), chunk.meta.non_null_num > 0);
                }
            }
            for i in 0..rows {
                let got = sheet.get_cell_value(i, 0);
                match value_at(i) {
                    // Dates round-trip through the numeric lane with a DATE format.
                    LiteralValue::Date(_) => {
                        assert_eq!(sheet.format_id(i, 0), Some(FormatId::DATE))
                    }
                    LiteralValue::Error(e) => {
                        assert!(matches!(got, LiteralValue::Error(g) if g.kind == e.kind))
                    }
                    LiteralValue::Int(n) => assert_eq!(got, LiteralValue::Number(n as f64)),
                    expected => assert_eq!(
                        expected, got,
                        "{path} row {i} rows {rows} chunk {chunk_rows}"
                    ),
                }
                assert_eq!(sheet.get_cell_value(i, 1), LiteralValue::Number(i as f64));
            }
        }
    }

    #[test]
    fn explicit_format_precedence_and_general_filter_are_stable() {
        let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap();
        let mut ingest = IngestBuilder::new("Sheet1", 1, 16, crate::engine::DateSystem::Excel1900);
        ingest.append_row(&[LiteralValue::Date(date)]).unwrap();
        ingest.append_row(&[LiteralValue::Number(1.0)]).unwrap();
        let mut sheet = ingest.finish();

        let chunk = sheet.columns[0].chunk_mut(0).unwrap();
        chunk.computed_overlay.set_format(0, Some(FormatId::TIME));
        assert_eq!(
            sheet.format_id(0, 0),
            Some(FormatId::DATE),
            "base explicit format must beat the derived overlay"
        );

        sheet.columns[0]
            .chunk_mut(0)
            .unwrap()
            .overlay
            .set_format(0, Some(FormatId::DATETIME));
        assert_eq!(
            sheet.format_id(0, 0),
            Some(FormatId::DATETIME),
            "user explicit overlay must beat base and derived formats"
        );
        assert_eq!(
            sheet.format_id(1, 0),
            None,
            "General is absence, not an effective explicit format"
        );
        sheet.ensure_row_capacity(3);
        assert_eq!(
            sheet.format_id(2, 0),
            None,
            "growing a formatted chunk must fill new rows with General"
        );
    }

    #[test]
    fn known_error_storage_codes_are_stable() {
        let cases = [
            (ExcelErrorKind::Null, 1),
            (ExcelErrorKind::Ref, 2),
            (ExcelErrorKind::Name, 3),
            (ExcelErrorKind::Value, 4),
            (ExcelErrorKind::Div, 5),
            (ExcelErrorKind::Na, 6),
            (ExcelErrorKind::Num, 7),
            (ExcelErrorKind::Error, 8),
            (ExcelErrorKind::NImpl, 9),
            (ExcelErrorKind::Spill, 10),
            (ExcelErrorKind::Calc, 11),
            (ExcelErrorKind::Circ, 12),
            (ExcelErrorKind::Cancelled, 13),
        ];
        for (kind, code) in cases {
            assert_eq!(map_error_code(kind), code, "{kind:?}");
            assert_eq!(unmap_error_code(code), kind, "code {code}");
        }
        assert_eq!(unmap_error_code(u8::MAX), ExcelErrorKind::Error);
    }
    use arrow_array::Array;
    use arrow_schema::DataType;
    use chrono::{Datelike, Timelike};

    #[test]
    fn sparse_constructor_defaults_to_excel_1900_and_decodes_excel_1904() {
        let date = chrono::NaiveDate::from_ymd_opt(1904, 1, 1).unwrap();
        let _datetime = date.and_hms_opt(12, 0, 0).unwrap();

        let mut default_sheet = ArrowSheet::new_sparse("Default", 1, 1, 16);
        assert_eq!(
            default_sheet.date_system,
            crate::engine::DateSystem::Excel1900
        );
        default_sheet.set_sparse_overlay_value(0, 0, OverlayValue::DateTime(1462.5));
        assert_eq!(
            default_sheet.get_cell_value(0, 0),
            LiteralValue::Number(1462.5)
        );

        let mut excel_1904 = ArrowSheet::new_sparse_with_date_system(
            "1904",
            1,
            1,
            16,
            crate::engine::DateSystem::Excel1904,
        );
        assert_eq!(excel_1904.date_system, crate::engine::DateSystem::Excel1904);
        excel_1904.set_sparse_overlay_value(0, 0, OverlayValue::DateTime(0.5));
        assert_eq!(excel_1904.get_cell_value(0, 0), LiteralValue::Number(0.5));
    }

    #[test]
    fn datetime_lanes_round_trip_the_sheet_date_system() {
        let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap();
        let datetime = date.and_hms_opt(12, 30, 0).unwrap();
        let time = chrono::NaiveTime::from_hms_opt(12, 30, 0).unwrap();

        for system in [
            crate::engine::DateSystem::Excel1900,
            crate::engine::DateSystem::Excel1904,
        ] {
            let values = vec![
                LiteralValue::Date(date),
                LiteralValue::DateTime(datetime),
                LiteralValue::Time(time),
            ];
            let mut ingest = IngestBuilder::new("Sheet1", 3, 16, system);
            ingest.append_row(&values).unwrap();
            let sheet = ingest.finish();

            assert_eq!(sheet.date_system, system);
            let date_serial = formualizer_common::date_to_serial_for(system, &date);
            let datetime_serial = formualizer_common::datetime_to_serial_for(system, &datetime);
            assert_eq!(
                sheet.get_cell_value(0, 0),
                LiteralValue::Number(date_serial)
            );
            assert_eq!(
                sheet.get_cell_value(0, 1),
                LiteralValue::Number(datetime_serial)
            );
            assert_eq!(sheet.format_id(0, 0), Some(FormatId::DATE));
            assert_eq!(sheet.format_id(0, 1), Some(FormatId::DATETIME));
            assert_eq!(sheet.format_id(0, 2), Some(FormatId::TIME));
            let view = sheet.range_view(0, 0, 0, 1);
            assert_eq!(view.get_cell(0, 0), LiteralValue::Number(date_serial));
            assert_eq!(view.get_cell(0, 1), LiteralValue::Number(datetime_serial));

            let mut sparse = ArrowSheet::new_sparse_with_date_system("Sparse", 1, 1, 16, system);
            sparse.set_sparse_overlay_value(
                0,
                0,
                OverlayValue::from_literal_value(&values[1], system),
            );
            assert_eq!(
                sparse.get_cell_value(0, 0),
                LiteralValue::Number(datetime_serial)
            );
        }
    }

    fn add_overlay_stats(into: &mut OverlayDebugStats, next: OverlayDebugStats) {
        into.points += next.points;
        into.sparse_fragments += next.sparse_fragments;
        into.dense_fragments += next.dense_fragments;
        into.run_fragments += next.run_fragments;
        into.covered_len += next.covered_len;
    }

    fn column_overlay_stats(
        sheet: &ArrowSheet,
        col_idx: usize,
        computed: bool,
    ) -> OverlayDebugStats {
        let mut stats = OverlayDebugStats::default();
        let Some(column) = sheet.columns.get(col_idx) else {
            return stats;
        };
        for chunk in &column.chunks {
            add_overlay_stats(
                &mut stats,
                if computed {
                    chunk.computed_overlay.debug_stats()
                } else {
                    chunk.overlay.debug_stats()
                },
            );
        }
        for chunk in column.sparse_chunks.values() {
            add_overlay_stats(
                &mut stats,
                if computed {
                    chunk.computed_overlay.debug_stats()
                } else {
                    chunk.overlay.debug_stats()
                },
            );
        }
        stats
    }

    fn assert_column_overlays_normalized(sheet: &ArrowSheet, col_idx: usize) {
        let column = &sheet.columns[col_idx];
        for chunk in &column.chunks {
            assert!(chunk.overlay.debug_is_normalized());
            assert!(chunk.computed_overlay.debug_is_normalized());
            assert_eq!(
                chunk.overlay.estimated_bytes(),
                chunk.overlay.debug_recomputed_estimated_bytes()
            );
            assert_eq!(
                chunk.computed_overlay.estimated_bytes(),
                chunk.computed_overlay.debug_recomputed_estimated_bytes()
            );
        }
        for chunk in column.sparse_chunks.values() {
            assert!(chunk.overlay.debug_is_normalized());
            assert!(chunk.computed_overlay.debug_is_normalized());
            assert_eq!(
                chunk.overlay.estimated_bytes(),
                chunk.overlay.debug_recomputed_estimated_bytes()
            );
            assert_eq!(
                chunk.computed_overlay.estimated_bytes(),
                chunk.computed_overlay.debug_recomputed_estimated_bytes()
            );
        }
    }

    fn column_computed_overlay_estimated_bytes(sheet: &ArrowSheet, col_idx: usize) -> usize {
        let Some(column) = sheet.columns.get(col_idx) else {
            return 0;
        };
        column
            .chunks
            .iter()
            .map(|chunk| chunk.computed_overlay.estimated_bytes())
            .chain(
                column
                    .sparse_chunks
                    .values()
                    .map(|chunk| chunk.computed_overlay.estimated_bytes()),
            )
            .fold(0usize, usize::saturating_add)
    }

    #[derive(Debug, Clone, Copy)]
    enum Phase4ProbeFixture {
        PointNumeric,
        DenseNumeric,
        RunNumeric,
        SparseNumeric,
        EmptyRun,
        MixedDense,
    }

    impl Phase4ProbeFixture {
        fn name(self) -> &'static str {
            match self {
                Phase4ProbeFixture::PointNumeric => "point_numeric",
                Phase4ProbeFixture::DenseNumeric => "dense_numeric",
                Phase4ProbeFixture::RunNumeric => "run_numeric",
                Phase4ProbeFixture::SparseNumeric => "sparse_numeric",
                Phase4ProbeFixture::EmptyRun => "empty_run",
                Phase4ProbeFixture::MixedDense => "mixed_dense",
            }
        }
    }

    #[derive(Debug, serde::Serialize)]
    struct Phase4ProbeOp {
        ms: f64,
        segments: usize,
        arrays: usize,
        rows_scanned: usize,
        checksum: f64,
        non_null: usize,
    }

    #[derive(Debug, serde::Serialize)]
    struct Phase4ProbeRow {
        fixture: &'static str,
        rows: usize,
        points: usize,
        sparse_fragments: usize,
        dense_fragments: usize,
        run_fragments: usize,
        covered_len: usize,
        overlay_estimated_bytes: usize,
        numbers: Phase4ProbeOp,
        type_tags: Phase4ProbeOp,
        lowered_text: Phase4ProbeOp,
        get_cell_scan: Phase4ProbeOp,
        select_stats: OverlaySelectStats,
    }

    fn build_phase4_probe_sheet(rows: usize, fixture: Phase4ProbeFixture) -> ArrowSheet {
        let mut builder =
            IngestBuilder::new("S", 1, rows.max(1), crate::engine::DateSystem::Excel1900);
        for row in 0..rows {
            builder
                .append_row(&[LiteralValue::Number((row + 1) as f64)])
                .unwrap();
        }
        let mut sheet = builder.finish();
        let chunk = sheet.columns[0].chunk_mut(0).unwrap();
        match fixture {
            Phase4ProbeFixture::PointNumeric => {
                for row in 0..rows {
                    chunk
                        .computed_overlay
                        .set_scalar(row, OverlayValue::Number((row + 1) as f64));
                }
            }
            Phase4ProbeFixture::DenseNumeric => {
                chunk.computed_overlay.apply_fragment(
                    OverlayFragment::dense_range(
                        0,
                        (0..rows)
                            .map(|row| OverlayValue::Number((row + 1) as f64))
                            .collect(),
                    )
                    .unwrap(),
                );
            }
            Phase4ProbeFixture::RunNumeric => {
                chunk.computed_overlay.apply_fragment(
                    OverlayFragment::run_range(0, vec![OverlayValue::Number(1.0); rows]).unwrap(),
                );
            }
            Phase4ProbeFixture::SparseNumeric => {
                chunk.computed_overlay.apply_fragment(
                    OverlayFragment::sparse_offsets(
                        (0..rows)
                            .step_by(10)
                            .map(|row| (row, OverlayValue::Number(10.0)))
                            .collect(),
                    )
                    .unwrap(),
                );
            }
            Phase4ProbeFixture::EmptyRun => {
                chunk.computed_overlay.apply_fragment(
                    OverlayFragment::run_range(0, vec![OverlayValue::Empty; rows]).unwrap(),
                );
            }
            Phase4ProbeFixture::MixedDense => {
                let pattern = [
                    OverlayValue::Number(1.0),
                    OverlayValue::Boolean(true),
                    OverlayValue::Text(Arc::from("Alpha")),
                    OverlayValue::Empty,
                    OverlayValue::Error(map_error_code(ExcelErrorKind::Div)),
                    OverlayValue::Pending,
                    OverlayValue::DateTime(45000.25),
                    OverlayValue::Duration(0.5),
                ];
                chunk.computed_overlay.apply_fragment(
                    OverlayFragment::dense_range(
                        0,
                        (0..rows)
                            .map(|row| pattern[row % pattern.len()].clone())
                            .collect(),
                    )
                    .unwrap(),
                );
            }
        }
        sheet
    }

    fn measure_probe_numbers(sheet: &ArrowSheet, rows: usize) -> Phase4ProbeOp {
        let view = sheet.range_view(0, 0, rows.saturating_sub(1), 0);
        let start = std::time::Instant::now();
        let mut segments = 0usize;
        let mut arrays = 0usize;
        let mut rows_scanned = 0usize;
        let mut checksum = 0.0;
        let mut non_null = 0usize;
        for segment in view.numbers_slices() {
            let (_row_start, row_len, cols) = segment.unwrap();
            segments += 1;
            rows_scanned += row_len;
            for array in cols {
                arrays += 1;
                for idx in 0..array.len() {
                    if array.is_valid(idx) {
                        checksum += array.value(idx);
                        non_null += 1;
                    }
                }
            }
        }
        Phase4ProbeOp {
            ms: start.elapsed().as_secs_f64() * 1000.0,
            segments,
            arrays,
            rows_scanned,
            checksum,
            non_null,
        }
    }

    fn measure_probe_type_tags(sheet: &ArrowSheet, rows: usize) -> Phase4ProbeOp {
        let view = sheet.range_view(0, 0, rows.saturating_sub(1), 0);
        let start = std::time::Instant::now();
        let mut segments = 0usize;
        let mut arrays = 0usize;
        let mut rows_scanned = 0usize;
        let mut checksum = 0.0;
        let mut non_null = 0usize;
        for segment in view.type_tags_slices() {
            let (_row_start, row_len, cols) = segment.unwrap();
            segments += 1;
            rows_scanned += row_len;
            for array in cols {
                arrays += 1;
                for idx in 0..array.len() {
                    if array.is_valid(idx) {
                        checksum += array.value(idx) as f64;
                        non_null += 1;
                    }
                }
            }
        }
        Phase4ProbeOp {
            ms: start.elapsed().as_secs_f64() * 1000.0,
            segments,
            arrays,
            rows_scanned,
            checksum,
            non_null,
        }
    }

    fn measure_probe_lowered_text(sheet: &ArrowSheet, rows: usize) -> Phase4ProbeOp {
        let view = sheet.range_view(0, 0, rows.saturating_sub(1), 0);
        let start = std::time::Instant::now();
        let mut segments = 0usize;
        let mut arrays = 0usize;
        let mut rows_scanned = 0usize;
        let mut checksum = 0.0;
        let mut non_null = 0usize;
        for segment in view.lowered_text_slices() {
            let (_row_start, row_len, cols) = segment.unwrap();
            segments += 1;
            rows_scanned += row_len;
            for array in cols {
                arrays += 1;
                for idx in 0..array.len() {
                    if array.is_valid(idx) {
                        checksum += array.value(idx).len() as f64;
                        non_null += 1;
                    }
                }
            }
        }
        Phase4ProbeOp {
            ms: start.elapsed().as_secs_f64() * 1000.0,
            segments,
            arrays,
            rows_scanned,
            checksum,
            non_null,
        }
    }

    fn literal_probe_weight(value: LiteralValue) -> f64 {
        match value {
            LiteralValue::Empty => 0.0,
            LiteralValue::Int(value) => value as f64,
            LiteralValue::Number(value) => value,
            LiteralValue::Boolean(value) => {
                if value {
                    1.0
                } else {
                    0.0
                }
            }
            LiteralValue::Text(value) => value.len() as f64,
            LiteralValue::Error(_) => -1.0,
            LiteralValue::Date(value) => value.num_days_from_ce() as f64,
            LiteralValue::DateTime(value) => value.and_utc().timestamp() as f64,
            LiteralValue::Time(value) => value.num_seconds_from_midnight() as f64,
            LiteralValue::Duration(value) => value.num_seconds() as f64,
            LiteralValue::Array(values) => values.len() as f64,
            LiteralValue::Pending => -2.0,
        }
    }

    fn measure_probe_get_cell(sheet: &ArrowSheet, rows: usize) -> Phase4ProbeOp {
        let view = sheet.range_view(0, 0, rows.saturating_sub(1), 0);
        let start = std::time::Instant::now();
        let mut checksum = 0.0;
        for row in 0..rows {
            checksum += literal_probe_weight(view.get_cell(row, 0));
        }
        Phase4ProbeOp {
            ms: start.elapsed().as_secs_f64() * 1000.0,
            segments: 1,
            arrays: 0,
            rows_scanned: rows,
            checksum,
            non_null: rows,
        }
    }

    fn run_phase4_probe_fixture(rows: usize, fixture: Phase4ProbeFixture) -> Phase4ProbeRow {
        let sheet = build_phase4_probe_sheet(rows, fixture);
        assert_column_overlays_normalized(&sheet, 0);
        let stats = column_overlay_stats(&sheet, 0, true);
        reset_overlay_select_stats();
        let numbers = measure_probe_numbers(&sheet, rows);
        let type_tags = measure_probe_type_tags(&sheet, rows);
        let lowered_text = measure_probe_lowered_text(&sheet, rows);
        let select_stats = snapshot_overlay_select_stats();
        let get_cell_scan = measure_probe_get_cell(&sheet, rows);
        Phase4ProbeRow {
            fixture: fixture.name(),
            rows,
            points: stats.points,
            sparse_fragments: stats.sparse_fragments,
            dense_fragments: stats.dense_fragments,
            run_fragments: stats.run_fragments,
            covered_len: stats.covered_len,
            overlay_estimated_bytes: column_computed_overlay_estimated_bytes(&sheet, 0),
            numbers,
            type_tags,
            lowered_text,
            get_cell_scan,
            select_stats,
        }
    }

    #[test]
    #[ignore = "manual Phase 4 observability probe; run with --ignored --nocapture"]
    fn phase4_overlay_rangeview_observability_probe() {
        let rows = std::env::var("FORMUALIZER_OVERLAY_PROBE_ROWS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(100_000)
            .max(1);
        for fixture in [
            Phase4ProbeFixture::PointNumeric,
            Phase4ProbeFixture::DenseNumeric,
            Phase4ProbeFixture::RunNumeric,
            Phase4ProbeFixture::SparseNumeric,
            Phase4ProbeFixture::EmptyRun,
            Phase4ProbeFixture::MixedDense,
        ] {
            let row = run_phase4_probe_fixture(rows, fixture);
            println!("{}", serde_json::to_string(&row).unwrap());
        }
    }

    #[test]
    fn text_past_a_chunks_offset_range_is_refused_and_lanes_stay_aligned() {
        // A text lane's offsets are i32: Arrow's builder panics on the append
        // that passes 2 GiB in one column chunk. The limit is lowered here so
        // the test does not have to allocate that much.
        fn append(b: &mut IngestBuilder, mode: u8, text: &str, n: f64) -> Result<(), ExcelError> {
            match mode {
                0 => b.append_row(&[LiteralValue::Text(text.into()), LiteralValue::Number(n)]),
                1 => b.append_row_cells(&[CellIngest::Text(text), CellIngest::Number(n)]),
                _ => b.append_row_cells_iter(
                    [CellIngest::Text(text), CellIngest::Number(n)].into_iter(),
                ),
            }
        }
        for mode in 0..3 {
            let mut b = IngestBuilder::new("Sheet1", 2, 4, crate::engine::DateSystem::Excel1900);
            b.max_chunk_text_bytes = 10;
            append(&mut b, mode, "12345", 1.0).unwrap();
            // Exactly at the limit is still admitted.
            append(&mut b, mode, "12345", 2.0).unwrap();
            let error = append(&mut b, mode, "x", 3.0).unwrap_err();
            assert_eq!(error.kind, ExcelErrorKind::Value, "mode {mode}");
            assert!(
                error.message().is_some_and(|m| m.contains("Sheet1")),
                "mode {mode}: {error:?}"
            );
            append(&mut b, mode, "", 4.0).unwrap();
            // The limit is per chunk: the next chunk starts from zero.
            append(&mut b, mode, "1234567890", 5.0).unwrap();
            let sheet = b.finish();
            assert_eq!(sheet.nrows, 5, "mode {mode}");
            assert_eq!(
                sheet.get_cell_value(1, 0),
                LiteralValue::Text("12345".into())
            );
            // The refused text is left out; its row and the other lane are intact.
            assert_eq!(sheet.get_cell_value(2, 0), LiteralValue::Empty);
            assert_eq!(sheet.get_cell_value(2, 1), LiteralValue::Number(3.0));
            assert_eq!(
                sheet.get_cell_value(4, 0),
                LiteralValue::Text("1234567890".into())
            );
            assert_eq!(sheet.get_cell_value(4, 1), LiteralValue::Number(5.0));
        }
    }

    #[test]
    fn ingest_mixed_rows_into_lanes_and_tags() {
        let mut b = IngestBuilder::new("Sheet1", 1, 1024, crate::engine::DateSystem::Excel1900);
        let data = vec![
            LiteralValue::Number(42.5),                   // Number
            LiteralValue::Empty,                          // Empty
            LiteralValue::Text(String::new()),            // Empty text (Text lane)
            LiteralValue::Boolean(true),                  // Boolean
            LiteralValue::Error(ExcelError::new_value()), // Error
        ];
        for v in &data {
            b.append_row(std::slice::from_ref(v)).unwrap();
        }
        let sheet = b.finish();
        assert_eq!(sheet.nrows, 5);
        assert_eq!(sheet.columns.len(), 1);
        assert_eq!(sheet.columns[0].chunks.len(), 1);
        let ch = &sheet.columns[0].chunks[0];

        // Type tags
        let tags = ch.type_tag.values();
        assert_eq!(tags.len(), 5);
        assert_eq!(tags[0], TypeTag::Number as u8);
        assert_eq!(tags[1], TypeTag::Empty as u8);
        assert_eq!(tags[2], TypeTag::Text as u8);
        assert_eq!(tags[3], TypeTag::Boolean as u8);
        assert_eq!(tags[4], TypeTag::Error as u8);

        // Numbers lane validity
        let nums = ch.numbers.as_ref().unwrap();
        assert_eq!(nums.len(), 5);
        assert_eq!(nums.null_count(), 4);
        assert!(nums.is_valid(0));

        // Booleans lane validity
        let bools = ch.booleans.as_ref().unwrap();
        assert_eq!(bools.len(), 5);
        assert_eq!(bools.null_count(), 4);
        assert!(bools.is_valid(3));

        // Text lane validity
        let txt = ch.text.as_ref().unwrap();
        assert_eq!(txt.len(), 5);
        assert_eq!(txt.null_count(), 4);
        assert!(txt.is_valid(2)); // ""

        // Errors lane
        let errs = ch.errors.as_ref().unwrap();
        assert_eq!(errs.len(), 5);
        assert_eq!(errs.null_count(), 4);
        assert!(errs.is_valid(4));
    }

    #[test]
    fn range_view_get_cell_and_padding() {
        let mut b = IngestBuilder::new("S", 2, 2, crate::engine::DateSystem::Excel1900);
        b.append_row(&[LiteralValue::Number(1.0), LiteralValue::Text("".into())])
            .unwrap();
        b.append_row(&[LiteralValue::Empty, LiteralValue::Text("x".into())])
            .unwrap();
        b.append_row(&[LiteralValue::Boolean(true), LiteralValue::Empty])
            .unwrap();
        let sheet = b.finish();
        let rv = sheet.range_view(0, 0, 2, 1);
        assert_eq!(rv.dims(), (3, 2));
        // Inside
        assert_eq!(rv.get_cell(0, 0), LiteralValue::Number(1.0));
        assert_eq!(rv.get_cell(0, 1), LiteralValue::Text(String::new())); // empty string
        assert_eq!(rv.get_cell(1, 0), LiteralValue::Empty); // truly Empty
        assert_eq!(rv.get_cell(2, 0), LiteralValue::Boolean(true));
        // OOB padding
        assert_eq!(rv.get_cell(3, 0), LiteralValue::Empty);
        assert_eq!(rv.get_cell(0, 2), LiteralValue::Empty);

        // Numbers slices should produce one 2-row and one 1-row segment
        let nums: Vec<_> = rv.numbers_slices().map(|r| r.unwrap()).collect();
        assert_eq!(nums.len(), 2);
        assert_eq!(nums[0].0, 0);
        assert_eq!(nums[0].1, 2);
        assert_eq!(nums[1].0, 2);
        assert_eq!(nums[1].1, 1);
    }

    #[test]
    fn compaction_preserves_mixed_lanes_and_only_clears_the_selected_layer() {
        let mut builder = IngestBuilder::new("S", 1, 128, crate::engine::DateSystem::Excel1900);
        for row in 0..128 {
            builder
                .append_row(&[mixed_overlay_value(row).to_literal()])
                .unwrap();
        }
        let seed = builder.finish();
        for computed in [false, true] {
            let mut sheet = seed.clone();
            let chunk = &mut sheet.columns[0].chunks[0];
            let (selected, other) = if computed {
                (&mut chunk.computed_overlay, &mut chunk.overlay)
            } else {
                (&mut chunk.overlay, &mut chunk.computed_overlay)
            };
            selected.apply_fragment(
                OverlayFragment::dense_range(5, (6..70).map(mixed_overlay_value).collect())
                    .unwrap(),
            );
            selected.set(125, OverlayValue::Duration(2.5));
            let bytes = selected.estimated_bytes();
            other.set(124, OverlayValue::Boolean(false));
            if computed {
                // A user edit still masks the newly compacted computed result.
                other.set(5, OverlayValue::Text("override".into()));
            }
            let values =
                |s: &ArrowSheet| (0..128).map(|i| s.get_cell_value(i, 0)).collect::<Vec<_>>();
            let before = values(&sheet);
            let freed = if computed {
                sheet.compact_computed_overlay_chunk(0, 0)
            } else {
                // The absolute threshold is strict, even with a zero denominator.
                assert_eq!(sheet.maybe_compact_chunk(0, 0, 65, 0), 0);
                sheet.maybe_compact_chunk(0, 0, 64, 0)
            };
            assert_eq!(freed, bytes);
            assert_eq!(values(&sheet), before);
            let chunk = &sheet.columns[0].chunks[0];
            assert_eq!(chunk.computed_overlay.is_empty(), computed);
            assert_eq!(chunk.overlay.is_empty(), !computed);
        }
    }

    #[test]
    fn overlay_precedence_user_over_computed() {
        let mut b = IngestBuilder::new("S", 1, 8, crate::engine::DateSystem::Excel1900);
        b.append_row(&[LiteralValue::Number(1.0)]).unwrap();
        b.append_row(&[LiteralValue::Empty]).unwrap();
        b.append_row(&[LiteralValue::Empty]).unwrap();
        let mut sheet = b.finish();

        let (ch_i, off) = sheet.chunk_of_row(0).unwrap();
        sheet.columns[0].chunks[ch_i]
            .computed_overlay
            .set(off, OverlayValue::Number(2.0));

        let rv0 = sheet.range_view(0, 0, 0, 0);
        assert_eq!(rv0.get_cell(0, 0), LiteralValue::Number(2.0));
        let nums0: Vec<_> = rv0.numbers_slices().map(|r| r.unwrap()).collect();
        assert_eq!(nums0.len(), 1);
        assert_eq!(nums0[0].2[0].value(0), 2.0);

        sheet.columns[0].chunks[ch_i]
            .overlay
            .set(off, OverlayValue::Number(3.0));

        let rv1 = sheet.range_view(0, 0, 0, 0);
        assert_eq!(rv1.get_cell(0, 0), LiteralValue::Number(3.0));
        let nums1: Vec<_> = rv1.numbers_slices().map(|r| r.unwrap()).collect();
        assert_eq!(nums1.len(), 1);
        assert_eq!(nums1[0].2[0].value(0), 3.0);
    }

    #[test]
    fn overlay_slice_preserves_explicit_empty_and_offsets() {
        let mut overlay = Overlay::new();
        overlay.set(2, OverlayValue::Number(2.0));
        overlay.set(4, OverlayValue::Empty);
        overlay.set(6, OverlayValue::Text(Arc::from("outside")));

        let sliced = overlay.slice(1, 4);
        assert!(sliced.get_scalar(0).is_none());
        assert_eq!(
            sliced.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Number(2.0)
        );
        assert_eq!(
            sliced.get_scalar(3).unwrap().to_literal(),
            LiteralValue::Empty
        );
        assert!(sliced.get_scalar(5).is_none());
    }

    #[test]
    fn overlay_cascade_user_empty_masks_computed_and_base() {
        let mut user = Overlay::new();
        let mut computed = Overlay::new();
        computed.set(1, OverlayValue::Number(42.0));
        user.set(1, OverlayValue::Empty);

        let cascade = OverlayCascade::new(&user, &computed);
        assert_eq!(
            cascade.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Empty
        );
        assert!(cascade.has_any_in_range(1..2));
    }

    #[test]
    fn overlay_storage_pointmap_backward_compat_get_set_remove() {
        let mut overlay = Overlay::new();
        assert!(overlay.is_empty());

        let delta = overlay.set_scalar(1, OverlayValue::Number(10.0));
        assert!(delta > 0);
        assert_eq!(overlay.len(), 1);
        assert_eq!(
            overlay.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Number(10.0)
        );

        let replace_delta = overlay.set_scalar(1, OverlayValue::Text(Arc::from("x")));
        assert_ne!(replace_delta, 0);
        assert_eq!(overlay.len(), 1);
        assert_eq!(
            overlay.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Text("x".into())
        );

        let remove_delta = overlay.remove_scalar(1);
        assert!(remove_delta < 0);
        assert!(overlay.is_empty());
        assert!(overlay.get_scalar(1).is_none());
    }

    #[test]
    fn overlay_remove_range_splits_fragments_and_points() {
        let mut overlay = Overlay::new();
        overlay.set_scalar(2, OverlayValue::Number(20.0));
        overlay.apply_fragment(
            OverlayFragment::dense_range(
                0,
                (0..6)
                    .map(|i| OverlayValue::Number(i as f64))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        overlay.set_scalar(3, OverlayValue::Number(30.0));
        overlay.set_scalar(8, OverlayValue::Number(80.0));

        let delta = overlay.remove_range(2..5);

        assert!(delta < 0);
        assert_eq!(
            overlay.get_scalar(0).unwrap().to_literal(),
            LiteralValue::Number(0.0)
        );
        assert_eq!(
            overlay.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Number(1.0)
        );
        assert!(overlay.get_scalar(2).is_none());
        assert!(overlay.get_scalar(3).is_none());
        assert!(overlay.get_scalar(4).is_none());
        assert_eq!(
            overlay.get_scalar(5).unwrap().to_literal(),
            LiteralValue::Number(5.0)
        );
        assert_eq!(
            overlay.get_scalar(8).unwrap().to_literal(),
            LiteralValue::Number(80.0)
        );
        assert!(overlay.debug_is_normalized());
        assert_eq!(
            overlay.estimated_bytes(),
            overlay.debug_recomputed_estimated_bytes()
        );
    }

    #[test]
    fn overlay_storage_no_fragments_behavior_matches_old_map() {
        let mut overlay = Overlay::new();
        overlay.set_scalar(0, OverlayValue::Number(1.0));
        overlay.set_scalar(3, OverlayValue::Empty);

        assert!(overlay.has_any_in_range(0..1));
        assert!(!overlay.has_any_in_range(1..3));
        assert!(overlay.has_any_in_range(3..4));

        let sliced = overlay.slice(2, 3);
        assert!(sliced.get_scalar(0).is_none());
        assert_eq!(
            sliced.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Empty
        );
    }

    #[test]
    fn overlay_cascade_user_layer_masks_computed_fragment_regardless_of_sequence() {
        let mut user = Overlay::new();
        let mut computed = Overlay::new();

        user.set_scalar(0, OverlayValue::Number(3.0));
        computed.apply_fragment(
            OverlayFragment::dense_range(0, vec![OverlayValue::Number(2.0)]).unwrap(),
        );

        let cascade = OverlayCascade::new(&user, &computed);
        assert_eq!(
            cascade.get_scalar(0).unwrap().to_literal(),
            LiteralValue::Number(3.0)
        );
    }

    #[test]
    fn overlay_same_layer_later_point_replaces_fragment_cell() {
        let mut overlay = Overlay::new();
        overlay.apply_fragment(
            OverlayFragment::dense_range(
                0,
                vec![
                    OverlayValue::Number(1.0),
                    OverlayValue::Number(2.0),
                    OverlayValue::Number(3.0),
                ],
            )
            .unwrap(),
        );

        overlay.set_scalar(1, OverlayValue::Number(99.0));

        assert_eq!(
            overlay.get_scalar(0).unwrap().to_literal(),
            LiteralValue::Number(1.0)
        );
        assert_eq!(
            overlay.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Number(99.0)
        );
        assert_eq!(
            overlay.get_scalar(2).unwrap().to_literal(),
            LiteralValue::Number(3.0)
        );
    }

    #[test]
    fn overlay_same_layer_later_fragment_replaces_point_range() {
        let mut overlay = Overlay::new();
        overlay.set_scalar(0, OverlayValue::Number(1.0));
        overlay.set_scalar(1, OverlayValue::Number(2.0));
        overlay.set_scalar(2, OverlayValue::Number(3.0));

        overlay.apply_fragment(
            OverlayFragment::dense_range(
                0,
                vec![
                    OverlayValue::Number(10.0),
                    OverlayValue::Number(20.0),
                    OverlayValue::Number(30.0),
                ],
            )
            .unwrap(),
        );

        let stats = overlay.debug_stats();
        assert_eq!(stats.points, 0);
        assert_eq!(stats.dense_fragments, 1);
        assert!(overlay.debug_is_normalized());
        assert_eq!(
            overlay.get_scalar(0).unwrap().to_literal(),
            LiteralValue::Number(10.0)
        );
        assert_eq!(
            overlay.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Number(20.0)
        );
        assert_eq!(
            overlay.get_scalar(2).unwrap().to_literal(),
            LiteralValue::Number(30.0)
        );
    }

    #[test]
    fn overlay_sparse_far_apart_replacement_does_not_rewrite_unrelated_dense_fragment() {
        let mut overlay = Overlay::new();
        overlay.apply_fragment(
            OverlayFragment::dense_range(100, vec![OverlayValue::Number(1.0); 10]).unwrap(),
        );

        overlay.apply_fragment(
            OverlayFragment::sparse_offsets(vec![
                (0, OverlayValue::Empty),
                (1000, OverlayValue::Number(1000.0)),
            ])
            .unwrap(),
        );

        let stats = overlay.debug_stats();
        assert_eq!(stats.dense_fragments, 1);
        assert_eq!(stats.sparse_fragments, 1);
        assert_eq!(stats.run_fragments, 0);
        assert!(overlay.debug_is_normalized());
        assert_eq!(
            overlay.get_scalar(105).unwrap().to_literal(),
            LiteralValue::Number(1.0)
        );
        assert_eq!(
            overlay.get_scalar(0).unwrap().to_literal(),
            LiteralValue::Empty
        );
        assert_eq!(
            overlay.get_scalar(1000).unwrap().to_literal(),
            LiteralValue::Number(1000.0)
        );
    }

    #[test]
    fn overlay_sparse_offsets_are_sorted_unique_last_write_wins() {
        let mut overlay = Overlay::new();
        overlay.apply_fragment(
            OverlayFragment::sparse_offsets(vec![
                (3, OverlayValue::Number(3.0)),
                (1, OverlayValue::Number(1.0)),
                (3, OverlayValue::Number(33.0)),
            ])
            .unwrap(),
        );

        let stats = overlay.debug_stats();
        assert_eq!(stats.sparse_fragments, 1);
        assert_eq!(overlay.len(), 2);
        assert_eq!(
            overlay.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Number(1.0)
        );
        assert_eq!(
            overlay.get_scalar(3).unwrap().to_literal(),
            LiteralValue::Number(33.0)
        );
        assert!(overlay.debug_is_normalized());
    }

    #[test]
    fn overlay_dense_point_replacement_shadows_without_splitting() {
        let mut overlay = Overlay::new();
        overlay.apply_fragment(
            OverlayFragment::dense_range(
                0,
                (0..6)
                    .map(|i| OverlayValue::Number(i as f64))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );

        overlay.set_scalar(3, OverlayValue::Number(99.0));

        // The point shadows the fragment (no O(fragment) split per write).
        let stats = overlay.debug_stats();
        assert_eq!(stats.points, 1);
        assert_eq!(stats.dense_fragments, 1);
        assert_eq!(stats.sparse_fragments, 0);
        assert_eq!(stats.covered_len, 6);
        assert!(overlay.debug_is_normalized());
        assert_eq!(
            overlay.get_scalar(2).unwrap().to_literal(),
            LiteralValue::Number(2.0)
        );
        assert_eq!(
            overlay.get_scalar(3).unwrap().to_literal(),
            LiteralValue::Number(99.0)
        );
        assert_eq!(
            overlay.get_scalar(4).unwrap().to_literal(),
            LiteralValue::Number(4.0)
        );
    }

    #[test]
    fn overlay_dense_fragment_replacement_splits_left_and_right_dense() {
        let mut overlay = Overlay::new();
        overlay.apply_fragment(
            OverlayFragment::dense_range(
                0,
                (0..8)
                    .map(|i| OverlayValue::Number(i as f64))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );

        overlay.apply_fragment(
            OverlayFragment::dense_range(
                3,
                vec![OverlayValue::Number(30.0), OverlayValue::Number(40.0)],
            )
            .unwrap(),
        );

        let stats = overlay.debug_stats();
        assert_eq!(stats.points, 0);
        assert_eq!(stats.dense_fragments, 3);
        assert_eq!(stats.sparse_fragments, 0);
        assert!(overlay.debug_is_normalized());
        assert_eq!(
            overlay.get_scalar(2).unwrap().to_literal(),
            LiteralValue::Number(2.0)
        );
        assert_eq!(
            overlay.get_scalar(3).unwrap().to_literal(),
            LiteralValue::Number(30.0)
        );
        assert_eq!(
            overlay.get_scalar(4).unwrap().to_literal(),
            LiteralValue::Number(40.0)
        );
        assert_eq!(
            overlay.get_scalar(5).unwrap().to_literal(),
            LiteralValue::Number(5.0)
        );
    }

    #[test]
    fn overlay_run_point_replacement_shadows_without_splitting() {
        let mut overlay = Overlay::new();
        overlay.apply_fragment(
            OverlayFragment::run_range(0, vec![OverlayValue::Number(1.0); 10]).unwrap(),
        );

        overlay.set_scalar(5, OverlayValue::Number(99.0));

        let stats = overlay.debug_stats();
        assert_eq!(stats.points, 1);
        assert_eq!(stats.run_fragments, 1);
        assert_eq!(stats.sparse_fragments, 0);
        assert_eq!(stats.covered_len, 10);
        assert!(overlay.debug_is_normalized());
        assert_eq!(
            overlay.get_scalar(4).unwrap().to_literal(),
            LiteralValue::Number(1.0)
        );
        assert_eq!(
            overlay.get_scalar(5).unwrap().to_literal(),
            LiteralValue::Number(99.0)
        );
        assert_eq!(
            overlay.get_scalar(6).unwrap().to_literal(),
            LiteralValue::Number(1.0)
        );
    }

    #[test]
    fn overlay_point_removal_splits_dense_and_run_zero_copy() {
        for run in [false, true] {
            let values: Vec<_> = (0..1000)
                .map(|i| OverlayValue::Number(if run { (i / 10) as f64 } else { i as f64 }))
                .collect();
            let fragment = if run {
                OverlayFragment::run_range(0, values).unwrap()
            } else {
                OverlayFragment::dense_range(0, values).unwrap()
            };
            let mut overlay = Overlay::new();
            overlay.apply_fragment(fragment);
            overlay.remove_scalar(400);
            overlay.remove_scalar(10);
            let stats = overlay.debug_stats();
            assert_eq!(stats.points, 0);
            assert_eq!(stats.covered_len, 998);
            assert!(overlay.debug_is_normalized());
            assert_eq!(
                overlay.estimated_bytes(),
                overlay.debug_recomputed_estimated_bytes()
            );
            for i in 0..1000usize {
                let got = overlay.get_scalar(i).map(|v| v.to_literal());
                if i == 400 || i == 10 {
                    assert!(got.is_none(), "{run} {i}");
                } else {
                    let want = if run { (i / 10) as f64 } else { i as f64 };
                    assert_eq!(got, Some(LiteralValue::Number(want)), "{run} {i}");
                }
            }
            // Pieces of a split share the parent's lanes; a small piece
            // (under a quarter of them) is copied.
            let mut pieces: Vec<_> = overlay
                .fragments
                .iter()
                .map(|f| {
                    let p = match f {
                        OverlayFragment::DenseRange { payload, .. }
                        | OverlayFragment::RunRange { payload, .. } => payload,
                        OverlayFragment::SparseOffsets { .. } => unreachable!(),
                    };
                    (f.coverage_len(), p.root_len)
                })
                .collect();
            pieces.sort();
            let root = if run { 100 } else { 1000 };
            let small = if run { 1 } else { 10 };
            assert_eq!(pieces[0], (10, small), "{run}");
            assert!(
                pieces[1..].iter().all(|(_, r)| *r == root),
                "{run} {pieces:?}"
            );
        }
    }

    /// A value of every lane type, distinguishable by `i`.
    fn mixed_overlay_value(i: usize) -> OverlayValue {
        match i % 5 {
            0 => OverlayValue::Text(Arc::from(format!("text {i}"))),
            1 => OverlayValue::Boolean(i.is_multiple_of(2)),
            2 => OverlayValue::Error(map_error_code(ExcelErrorKind::Na)),
            3 => OverlayValue::Empty,
            _ => OverlayValue::Number(i as f64),
        }
    }

    /// `len` entries at every third offset, with their reference map.
    fn sparse_overlay(len: usize) -> (Overlay, BTreeMap<usize, OverlayValue>) {
        let cells: BTreeMap<_, _> = (0..len).map(|i| (i * 3, mixed_overlay_value(i))).collect();
        let mut overlay = Overlay::new();
        overlay.apply_fragment(
            OverlayFragment::sparse_offsets(cells.clone().into_iter().collect()).unwrap(),
        );
        (overlay, cells)
    }

    #[track_caller]
    fn assert_overlay_matches(overlay: &Overlay, expected: &BTreeMap<usize, OverlayValue>) {
        assert!(overlay.debug_is_normalized());
        assert_eq!(overlay.len(), expected.len());
        assert!(overlay.iter().eq(expected.clone()));
        assert_eq!(
            overlay.estimated_bytes(),
            overlay.debug_recomputed_estimated_bytes()
        );
    }

    /// Entries in the buffers each sparse fragment keeps alive, next to its own
    /// entry count.
    fn sparse_fragment_sizes(overlay: &Overlay) -> Vec<(usize, usize)> {
        overlay
            .fragments
            .iter()
            .filter_map(|fragment| match fragment {
                OverlayFragment::SparseOffsets { offsets, payload } => {
                    assert_eq!(offsets.len(), payload.len());
                    Some((payload.root_len, offsets.len()))
                }
                _ => None,
            })
            .collect()
    }

    #[test]
    fn overlay_sparse_skewed_text_is_charged_or_released() {
        let big: Arc<str> = Arc::from("x".repeat(1 << 20));
        for n in [64, 65] {
            for keep in [true, false] {
                let mut layer = Overlay::new();
                let mut items = vec![(0, OverlayValue::Text(big.clone()))];
                items.extend((1..n).map(|i| (i * 3, OverlayValue::Number(i as f64))));
                layer.apply_fragment(OverlayFragment::sparse_offsets(items).unwrap());
                let before = layer.estimated_bytes();
                let delta = layer.remove_range(if keep { 3..n * 3 } else { 0..(n - 1) * 3 });
                assert_eq!(delta, layer.estimated_bytes() as isize - before as isize);
                let [OverlayFragment::SparseOffsets { payload, .. }] = layer.fragments.as_slice()
                else {
                    panic!("expected one sparse remainder");
                };
                assert_eq!(payload.len(), 1);
                if keep {
                    assert!(layer.estimated_bytes() >= big.len());
                    assert_eq!(payload.text_at(0), Some(big.as_ref()));
                } else {
                    assert!(payload.text.is_none());
                    assert!(layer.estimated_bytes() < 4096);
                }
            }
        }
    }

    #[test]
    fn partial_overlay_text_releases_overwritten_bytes() {
        let big = "Z".repeat(1 << 20);
        let base = StringArray::from(vec!["prefix", &big, "tail"]).slice(1, 2);
        let mut user = Overlay::new();
        user.apply_fragment(OverlayFragment::dense_range(1, vec![OverlayValue::Empty]).unwrap());
        let computed = Overlay::new();
        let layers = OverlayCascade::new(&user, &computed);
        let text = layers.select_text(1..3, &base);
        let lowered = layers.select_lowered_text(1..3, &base);
        for lane in [
            text.as_any().downcast_ref::<StringArray>().unwrap(),
            lowered.as_ref(),
        ] {
            assert!(lane.is_null(0));
            assert_eq!(lane.value(1), "tail");
            assert!(lane.values().capacity() < 4096);
        }
    }

    #[test]
    fn overlay_sparse_removal_splits_zero_copy() {
        let len = 3_000;
        // First, last and middle entry, and an offset between two entries.
        for (off, pieces) in [
            (0, vec![(len, len - 1)]),
            ((len - 1) * 3, vec![(len, len - 1)]),
            (1_500 * 3, vec![(len, 1_500), (len, 1_499)]),
            (1_500 * 3 + 1, vec![(len, len)]),
        ] {
            let (mut overlay, mut expected) = sparse_overlay(len);
            let before = overlay.estimated_bytes();
            let delta = overlay.remove(off);
            expected.remove(&off);
            assert_eq!(sparse_fragment_sizes(&overlay), pieces, "offset {off}");
            assert_overlay_matches(&overlay, &expected);
            // Pieces divide the estimate of the shared buffers between them.
            assert!(overlay.estimated_bytes() <= before + OVERLAY_FRAGMENT_BASE_BYTES);
            assert_eq!(overlay.estimated_bytes() as isize - before as isize, delta);
        }
    }

    #[test]
    fn overlay_sparse_range_removal_copies_only_small_remainders() {
        let len = 3_000;
        let (mut overlay, mut expected) = sparse_overlay(len);
        // Neither end of the range is a stored offset.
        overlay.remove_range(1_000 * 3 - 1..1_100 * 3 - 1);
        expected.retain(|off, _| !(2_999..3_299).contains(off));
        assert_eq!(
            sparse_fragment_sizes(&overlay),
            vec![(len, 1_000), (len, 1_900)]
        );
        assert_overlay_matches(&overlay, &expected);

        // Ten remaining entries must not keep 3000 alive.
        overlay.remove_range(30..usize::MAX);
        expected.retain(|off, _| *off < 30);
        assert_eq!(sparse_fragment_sizes(&overlay), vec![(10, 10)]);
        assert_overlay_matches(&overlay, &expected);

        overlay.remove_range(0..30);
        assert!(overlay.is_empty());
        assert_eq!(overlay.estimated_bytes(), 0);
    }

    #[test]
    fn overlay_sparse_fragment_splits_at_a_few_holes_and_compacts_many() {
        let len = 4_000;
        let source = {
            let cells = (0..len).map(|i| (i * 3, mixed_overlay_value(i))).collect();
            OverlayFragment::sparse_offsets(cells).unwrap()
        };
        let hole_at = |entries: &[usize]| -> Vec<u32> {
            // Also ask for an offset that the fragment does not hold.
            let mut offsets: Vec<u32> = entries.iter().map(|i| *i as u32 * 3).collect();
            offsets.push(len as u32 * 3 + 1);
            offsets
        };
        let cases: [(Vec<usize>, usize); 4] = [
            (vec![], 1),
            (vec![0, 1, len - 1], 1),
            (vec![1_000, 2_000, 3_000], 4),
            ((0..len).step_by(100).collect(), 1),
        ];
        for (holes, pieces) in cases {
            let split = source.subtract_sparse_offsets(&hole_at(&holes));
            assert_eq!(split.len(), pieces, "holes {holes:?}");
            let kept: Vec<_> = split.iter().flat_map(OverlayFragment::cells).collect();
            let expected: Vec<_> = (0..len)
                .filter(|i| holes.binary_search(i).is_err())
                .map(|i| (i * 3, mixed_overlay_value(i)))
                .collect();
            assert_eq!(kept, expected, "holes {holes:?}");
        }
        let all: Vec<usize> = (0..len).collect();
        assert!(source.subtract_sparse_offsets(&hole_at(&all)).is_empty());
    }

    #[test]
    fn overlay_scattered_sparse_removals_keep_few_fragments() {
        let len = 2_000;
        let (mut overlay, mut expected) = sparse_overlay(len);
        for i in 0..1_500 {
            let off = (i * 7 % len) * 3;
            overlay.remove(off);
            expected.remove(&off);
            assert!(overlay.debug_stats().sparse_fragments <= Overlay::MAX_SPARSE_FRAGMENTS);
            if i % 50 == 0 {
                assert_overlay_matches(&overlay, &expected);
            }
        }
        assert_overlay_matches(&overlay, &expected);
    }

    #[test]
    fn sorted_offset_matches_agrees_with_a_set_lookup() {
        let multiples = |step: usize, len: u32| -> Vec<u32> { (0..len).step_by(step).collect() };
        let lists = [
            vec![],
            vec![0],
            vec![299],
            vec![1_000],
            multiples(1, 300),
            multiples(2, 300),
            multiples(7, 300),
            multiples(97, 2_000),
        ];
        for a in &lists {
            for b in &lists {
                let expected: Vec<usize> = (0..a.len()).filter(|i| b.contains(&a[*i])).collect();
                let got: Vec<usize> = OverlayFragment::sorted_offset_matches(a, b).collect();
                assert_eq!(got, expected, "{a:?} in {b:?}");
            }
        }
    }

    #[test]
    fn overlay_shadowed_points_fold_into_fragments() {
        for run in [false, true] {
            let n = 400usize;
            let base = |i: usize| if run { 7.0 } else { i as f64 };
            let values: Vec<_> = (0..n).map(|i| OverlayValue::Number(base(i))).collect();
            let fragment = if run {
                OverlayFragment::run_range(0, values).unwrap()
            } else {
                OverlayFragment::dense_range(0, values).unwrap()
            };
            let mut overlay = Overlay::new();
            overlay.apply_fragment(fragment);
            overlay.set_scalar(n + 5, OverlayValue::Number(-1.0));
            let mut delta_sum = 0isize;
            let start_bytes = overlay.estimated_bytes() as isize;
            // Threshold is max(32, 400 / 8) = 50 shadowed points.
            for k in 0..49usize {
                delta_sum += overlay.set_scalar(k * 7, OverlayValue::Number(1000.0 + k as f64));
            }
            assert_eq!(overlay.debug_stats().points, 50);
            assert!(overlay.debug_is_normalized());
            delta_sum += overlay.set_scalar(49 * 7, OverlayValue::Text(Arc::from("t")));
            let stats = overlay.debug_stats();
            assert_eq!(stats.points, 1, "only the unshadowed point stays");
            assert_eq!(stats.covered_len, n + 1);
            assert!(overlay.debug_is_normalized());
            assert_eq!(
                overlay.estimated_bytes(),
                overlay.debug_recomputed_estimated_bytes()
            );
            assert_eq!(overlay.estimated_bytes() as isize, start_bytes + delta_sum);
            for i in 0..n {
                let want = if i % 7 == 0 && i / 7 < 49 {
                    LiteralValue::Number(1000.0 + (i / 7) as f64)
                } else if i == 49 * 7 {
                    LiteralValue::Text("t".into())
                } else {
                    LiteralValue::Number(base(i))
                };
                assert_eq!(
                    overlay.get_scalar(i).unwrap().to_literal(),
                    want,
                    "{run} {i}"
                );
            }
            // Re-setting a shadowed offset, then applying a covering fragment,
            // keeps the shadow count exact.
            overlay.set_scalar(3, OverlayValue::Number(3.5));
            overlay.set_scalar(3, OverlayValue::Number(4.5));
            assert!(overlay.debug_is_normalized());
            overlay.apply_fragment(
                OverlayFragment::dense_range(0, vec![OverlayValue::Number(0.0); 8]).unwrap(),
            );
            assert!(overlay.debug_is_normalized());
            overlay.set_scalar(20, OverlayValue::Number(1.0));
            overlay.remove_range(15..25);
            assert!(overlay.debug_is_normalized());
            assert!(overlay.get_scalar(20).is_none());
            overlay.set_scalar(30, OverlayValue::Number(1.0));
            overlay.remove_scalar(30);
            assert!(overlay.get_scalar(30).is_none());
            assert!(overlay.debug_is_normalized());
            assert_eq!(
                overlay.estimated_bytes(),
                overlay.debug_recomputed_estimated_bytes()
            );
        }
    }

    #[test]
    fn overlay_run_fragment_replacement_splits_left_and_right_run() {
        let mut overlay = Overlay::new();
        let values = [
            vec![OverlayValue::Number(1.0); 4],
            vec![OverlayValue::Number(2.0); 4],
            vec![OverlayValue::Number(3.0); 4],
        ]
        .concat();
        overlay.apply_fragment(OverlayFragment::run_range(0, values).unwrap());

        overlay.apply_fragment(
            OverlayFragment::dense_range(
                5,
                vec![OverlayValue::Number(50.0), OverlayValue::Number(60.0)],
            )
            .unwrap(),
        );

        let stats = overlay.debug_stats();
        assert_eq!(stats.run_fragments, 2);
        assert_eq!(stats.dense_fragments, 1);
        assert_eq!(stats.sparse_fragments, 0);
        assert!(overlay.debug_is_normalized());
        assert_eq!(
            overlay.get_scalar(4).unwrap().to_literal(),
            LiteralValue::Number(2.0)
        );
        assert_eq!(
            overlay.get_scalar(5).unwrap().to_literal(),
            LiteralValue::Number(50.0)
        );
        assert_eq!(
            overlay.get_scalar(6).unwrap().to_literal(),
            LiteralValue::Number(60.0)
        );
        assert_eq!(
            overlay.get_scalar(7).unwrap().to_literal(),
            LiteralValue::Number(2.0)
        );
    }

    #[test]
    fn overlay_slice_preserves_dense_and_run_encodings() {
        let mut overlay = Overlay::new();
        overlay.apply_fragment(
            OverlayFragment::dense_range(
                10,
                (0..5)
                    .map(|i| OverlayValue::Number(i as f64))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        overlay.apply_fragment(
            OverlayFragment::run_range(
                20,
                [
                    vec![OverlayValue::Number(1.0); 3],
                    vec![OverlayValue::Number(2.0); 3],
                ]
                .concat(),
            )
            .unwrap(),
        );

        let dense_slice = overlay.slice(12, 2);
        let dense_stats = dense_slice.debug_stats();
        assert_eq!(dense_stats.dense_fragments, 1);
        assert_eq!(dense_stats.sparse_fragments, 0);
        assert_eq!(
            dense_slice.get_scalar(0).unwrap().to_literal(),
            LiteralValue::Number(2.0)
        );
        assert_eq!(
            dense_slice.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Number(3.0)
        );
        assert!(dense_slice.debug_is_normalized());

        let run_slice = overlay.slice(22, 3);
        let run_stats = run_slice.debug_stats();
        assert_eq!(run_stats.run_fragments, 1);
        assert_eq!(run_stats.sparse_fragments, 0);
        assert_eq!(
            run_slice.get_scalar(0).unwrap().to_literal(),
            LiteralValue::Number(1.0)
        );
        assert_eq!(
            run_slice.get_scalar(1).unwrap().to_literal(),
            LiteralValue::Number(2.0)
        );
        assert_eq!(
            run_slice.get_scalar(2).unwrap().to_literal(),
            LiteralValue::Number(2.0)
        );
        assert!(run_slice.debug_is_normalized());
    }

    #[test]
    fn overlay_computed_empty_run_masks_non_empty_base() {
        let mut b = IngestBuilder::new("S", 1, 8, crate::engine::DateSystem::Excel1900);
        b.append_row(&[LiteralValue::Number(1.0)]).unwrap();
        b.append_row(&[LiteralValue::Number(2.0)]).unwrap();
        b.append_row(&[LiteralValue::Number(3.0)]).unwrap();
        let mut sheet = b.finish();

        let (ch_i, _) = sheet.chunk_of_row(0).unwrap();
        sheet.columns[0].chunks[ch_i]
            .computed_overlay
            .apply_fragment(
                OverlayFragment::run_range(
                    0,
                    vec![
                        OverlayValue::Empty,
                        OverlayValue::Empty,
                        OverlayValue::Empty,
                    ],
                )
                .unwrap(),
            );

        assert_eq!(sheet.get_cell_value(0, 0), LiteralValue::Empty);
        assert_eq!(sheet.get_cell_value(1, 0), LiteralValue::Empty);
        assert_eq!(sheet.get_cell_value(2, 0), LiteralValue::Empty);
    }

    #[test]
    fn function_panic_payload_survives_fragments_splits_and_compaction() {
        let error = ExcelError::from_function_panic("FN", &"payload");
        let value = OverlayValue::from_literal_value(
            &LiteralValue::Error(error.clone()),
            crate::engine::DateSystem::Excel1900,
        );
        for run in [false, true] {
            let mut overlay = Overlay::new();
            let values = vec![value.clone(); 128];
            let fragment = if run {
                OverlayFragment::run_range(0, values)
            } else {
                OverlayFragment::dense_range(0, values)
            }
            .unwrap();
            overlay.apply_fragment(fragment);
            overlay.remove_range(20..40);
            for i in [0, 19, 40, 127] {
                assert_eq!(
                    overlay.get_scalar(i).unwrap().to_literal(),
                    LiteralValue::Error(error.clone())
                );
            }
            assert!(overlay.get_scalar(30).is_none());
        }
        let mut builder =
            IngestBuilder::new("Sheet1", 1, 128, crate::engine::DateSystem::Excel1900);
        for _ in 0..128 {
            builder.append_row(&[LiteralValue::Number(1.)]).unwrap();
        }
        let mut sheet = builder.finish();
        sheet.columns[0].chunks[0]
            .computed_overlay
            .apply_fragment(OverlayFragment::dense_range(0, vec![value.clone(); 128]).unwrap());
        assert_eq!(sheet.compact_computed_overlay_chunk(0, 0), 0);
        assert_eq!(
            sheet.get_cell_value(50, 0),
            LiteralValue::Error(error.clone())
        );
        sheet.columns[0].chunks[0].overlay.set(50, value);
        assert_eq!(sheet.maybe_compact_chunk(0, 0, 1, 0), 0);
        assert_eq!(sheet.get_cell_value(50, 0), LiteralValue::Error(error));
    }

    #[test]
    fn overlay_fragments_reconstruct_scalars_from_typed_lanes() {
        let values = vec![
            OverlayValue::Empty,
            OverlayValue::Number(1.5),
            OverlayValue::DateTime(45000.25),
            OverlayValue::Duration(0.5),
            OverlayValue::Boolean(true),
            OverlayValue::Text(Arc::from("Hello")),
            OverlayValue::Error(map_error_code(ExcelErrorKind::Div)),
            OverlayValue::Pending,
        ];

        let mut dense = Overlay::new();
        dense.apply_fragment(OverlayFragment::dense_range(0, values.clone()).unwrap());
        for (idx, expected) in values.iter().enumerate() {
            assert_eq!(
                dense.get_scalar(idx).unwrap().to_overlay_value(),
                expected.clone()
            );
        }

        let mut sparse = Overlay::new();
        sparse.apply_fragment(
            OverlayFragment::sparse_offsets(
                values
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(idx, value)| (idx * 2, value))
                    .collect(),
            )
            .unwrap(),
        );
        for (idx, expected) in values.iter().enumerate() {
            assert_eq!(
                sparse.get_scalar(idx * 2).unwrap().to_overlay_value(),
                expected.clone()
            );
        }

        let mut run = Overlay::new();
        run.apply_fragment(
            OverlayFragment::run_range(
                0,
                vec![
                    OverlayValue::Number(7.0),
                    OverlayValue::Number(7.0),
                    OverlayValue::Text(Arc::from("run")),
                    OverlayValue::Text(Arc::from("run")),
                ],
            )
            .unwrap(),
        );
        assert_eq!(
            run.get_scalar(0).unwrap().to_overlay_value(),
            OverlayValue::Number(7.0)
        );
        assert_eq!(
            run.get_scalar(2).unwrap().to_overlay_value(),
            OverlayValue::Text(Arc::from("run"))
        );
    }

    #[test]
    fn overlay_iter_returns_complete_logical_entries() {
        let mut overlay = Overlay::new();
        overlay.apply_fragment(
            OverlayFragment::dense_range(
                2,
                vec![OverlayValue::Number(2.0), OverlayValue::Number(3.0)],
            )
            .unwrap(),
        );
        overlay.set_scalar(5, OverlayValue::Text(Arc::from("point")));

        let entries: Vec<_> = overlay.iter().collect();
        assert_eq!(
            entries,
            vec![
                (2, OverlayValue::Number(2.0)),
                (3, OverlayValue::Number(3.0)),
                (5, OverlayValue::Text(Arc::from("point"))),
            ]
        );
        assert_eq!(overlay.iter_points().count(), 1);
    }

    #[test]
    fn overlay_fragment_estimates_follow_encoded_shapes() {
        let mut points = Overlay::new();
        for idx in 0..512 {
            points.set_scalar(idx, OverlayValue::Number(idx as f64));
        }

        let mut dense = Overlay::new();
        dense.apply_fragment(
            OverlayFragment::dense_range(
                0,
                (0..512)
                    .map(|idx| OverlayValue::Number(idx as f64))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        assert_eq!(
            dense.estimated_bytes(),
            dense.debug_recomputed_estimated_bytes()
        );
        assert!(
            dense.estimated_bytes() < points.estimated_bytes(),
            "dense fragment should account like encoded lanes, not point-map entries"
        );

        let mut short_run = Overlay::new();
        short_run.apply_fragment(
            OverlayFragment::run_range(0, vec![OverlayValue::Number(1.0); 8]).unwrap(),
        );
        let mut long_run = Overlay::new();
        long_run.apply_fragment(
            OverlayFragment::run_range(0, vec![OverlayValue::Number(1.0); 4096]).unwrap(),
        );
        assert_eq!(
            short_run.estimated_bytes(),
            short_run.debug_recomputed_estimated_bytes()
        );
        assert_eq!(
            long_run.estimated_bytes(),
            long_run.debug_recomputed_estimated_bytes()
        );
        assert_eq!(
            short_run.estimated_bytes(),
            long_run.estimated_bytes(),
            "single-run estimate should scale with run count, not covered rows"
        );

        let sparse10 = OverlayFragment::sparse_offsets(
            (0..10)
                .map(|idx| (idx * 3, OverlayValue::Number(idx as f64)))
                .collect(),
        )
        .unwrap();
        let sparse20 = OverlayFragment::sparse_offsets(
            (0..20)
                .map(|idx| (idx * 3, OverlayValue::Number(idx as f64)))
                .collect(),
        )
        .unwrap();
        assert!(sparse20.estimated_bytes() > sparse10.estimated_bytes());
    }

    #[test]
    fn overlay_estimated_bytes_stay_consistent_after_split_and_clear() {
        let mut overlay = Overlay::new();
        overlay.apply_fragment(
            OverlayFragment::dense_range(
                0,
                (0..16)
                    .map(|idx| OverlayValue::Number(idx as f64))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        assert_eq!(
            overlay.estimated_bytes(),
            overlay.debug_recomputed_estimated_bytes()
        );

        overlay.set_scalar(8, OverlayValue::Text(Arc::from("split")));
        assert!(overlay.debug_is_normalized());
        assert_eq!(
            overlay.estimated_bytes(),
            overlay.debug_recomputed_estimated_bytes()
        );

        overlay.apply_fragment(
            OverlayFragment::sparse_offsets(vec![
                (0, OverlayValue::Empty),
                (15, OverlayValue::Boolean(true)),
            ])
            .unwrap(),
        );
        assert!(overlay.debug_is_normalized());
        assert_eq!(
            overlay.estimated_bytes(),
            overlay.debug_recomputed_estimated_bytes()
        );

        let freed = overlay.clear_all();
        assert!(freed > 0);
        assert_eq!(overlay.estimated_bytes(), 0);
        assert_eq!(overlay.debug_recomputed_estimated_bytes(), 0);
        assert!(overlay.is_empty());
    }

    #[test]
    fn overlay_segment_numbers_masks_base_for_non_numeric_overlays() {
        let mut user = Overlay::new();
        user.set(1, OverlayValue::Text(Arc::from("x")));
        user.set(2, OverlayValue::Empty);
        user.set(3, OverlayValue::Error(map_error_code(ExcelErrorKind::Div)));
        user.set(4, OverlayValue::Pending);
        let computed = Overlay::new();
        let cascade = OverlayCascade::new(&user, &computed);

        let base = Float64Array::from(vec![10.0, 20.0, 30.0, 40.0, 50.0]);
        let selected = cascade.select_numbers(0..5, &base);
        assert_eq!(selected.value(0), 10.0);
        assert!(selected.is_null(1));
        assert!(selected.is_null(2));
        assert!(selected.is_null(3));
        assert!(selected.is_null(4));
    }

    #[test]
    fn overlay_segment_type_tags_preserve_temporal_tags() {
        let mut computed = Overlay::new();
        computed.set(0, OverlayValue::DateTime(45000.5));
        computed.set(1, OverlayValue::Duration(0.25));
        let user = Overlay::new();
        let cascade = OverlayCascade::new(&user, &computed);

        let base = UInt8Array::from(vec![TypeTag::Empty as u8; 2]);
        let selected = cascade.select_type_tags(0..2, &base);
        assert_eq!(selected.value(0), TypeTag::DateTime as u8);
        assert_eq!(selected.value(1), TypeTag::Duration as u8);
    }

    #[test]
    fn overlay_lowered_text_matches_existing_overlay_semantics() {
        let mut user = Overlay::new();
        user.set(0, OverlayValue::Text(Arc::from("HeLLo")));
        user.set(1, OverlayValue::Number(1.5));
        user.set(2, OverlayValue::Boolean(true));
        user.set(3, OverlayValue::Empty);
        let computed = Overlay::new();
        let cascade = OverlayCascade::new(&user, &computed);

        let base = StringArray::from(vec![Some("A"), Some("B"), Some("C"), Some("D")]);
        let selected = cascade.select_lowered_text(0..4, &base);
        assert_eq!(selected.value(0), "hello");
        assert_eq!(selected.value(1), "1.5");
        assert_eq!(selected.value(2), "true");
        assert!(selected.is_null(3));
    }

    fn numeric_sheet(rows: usize) -> ArrowSheet {
        let mut b = IngestBuilder::new("S", 1, rows.max(1), crate::engine::DateSystem::Excel1900);
        for row in 0..rows {
            b.append_row(&[LiteralValue::Number((row + 1) as f64)])
                .unwrap();
        }
        b.finish()
    }

    fn numbers_for_range(sheet: &ArrowSheet, sr: usize, er: usize) -> Arc<Float64Array> {
        let view = sheet.range_view(sr, 0, er, 0);
        let segments: Vec<_> = view.numbers_slices().map(|res| res.unwrap()).collect();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].2.len(), 1);
        segments[0].2[0].clone()
    }

    fn type_tags_for_range(sheet: &ArrowSheet, sr: usize, er: usize) -> Arc<UInt8Array> {
        let view = sheet.range_view(sr, 0, er, 0);
        let segments: Vec<_> = view.type_tags_slices().map(|res| res.unwrap()).collect();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].2.len(), 1);
        segments[0].2[0].clone()
    }

    fn lowered_for_range(sheet: &ArrowSheet, sr: usize, er: usize) -> Arc<StringArray> {
        let view = sheet.range_view(sr, 0, er, 0);
        let segments: Vec<_> = view.lowered_text_slices().map(|res| res.unwrap()).collect();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].2.len(), 1);
        segments[0].2[0].clone()
    }

    #[test]
    fn rangeview_dense_text_masks_base_numbers() {
        let mut sheet = numeric_sheet(4);
        sheet.columns[0].chunks[0].computed_overlay.apply_fragment(
            OverlayFragment::dense_range(
                0,
                vec![
                    OverlayValue::Text(Arc::from("x")),
                    OverlayValue::Text(Arc::from("y")),
                    OverlayValue::Text(Arc::from("z")),
                    OverlayValue::Text(Arc::from("w")),
                ],
            )
            .unwrap(),
        );

        reset_overlay_select_stats();
        let numbers = numbers_for_range(&sheet, 0, 3);
        assert_eq!(numbers.null_count(), 4);
        let stats = snapshot_overlay_select_stats();
        assert_eq!(stats.direct_dense_slices, 1);
        assert_eq!(stats.zip_select_calls, 0);
    }

    #[test]
    fn rangeview_empty_dense_masks_base_all_selectors() {
        let mut sheet = numeric_sheet(3);
        sheet.columns[0].chunks[0]
            .computed_overlay
            .apply_fragment(OverlayFragment::dense_range(0, vec![OverlayValue::Empty; 3]).unwrap());

        reset_overlay_select_stats();
        let numbers = numbers_for_range(&sheet, 0, 2);
        let type_tags = type_tags_for_range(&sheet, 0, 2);
        let lowered = lowered_for_range(&sheet, 0, 2);
        assert_eq!(numbers.null_count(), 3);
        assert_eq!(lowered.null_count(), 3);
        assert_eq!(type_tags.values(), &[TypeTag::Empty as u8; 3]);
        let stats = snapshot_overlay_select_stats();
        assert_eq!(stats.direct_dense_slices, 3);
        assert_eq!(stats.zip_select_calls, 0);
    }

    #[test]
    fn rangeview_pending_masks_base_type_tag_present_lanes_null() {
        let mut sheet = numeric_sheet(2);
        sheet.columns[0].chunks[0].computed_overlay.apply_fragment(
            OverlayFragment::dense_range(0, vec![OverlayValue::Pending; 2]).unwrap(),
        );

        reset_overlay_select_stats();
        let numbers = numbers_for_range(&sheet, 0, 1);
        let type_tags = type_tags_for_range(&sheet, 0, 1);
        let lowered = lowered_for_range(&sheet, 0, 1);
        assert_eq!(numbers.null_count(), 2);
        assert_eq!(lowered.null_count(), 2);
        assert_eq!(type_tags.values(), &[TypeTag::Pending as u8; 2]);
        let stats = snapshot_overlay_select_stats();
        assert_eq!(stats.direct_dense_slices, 3);
        assert_eq!(stats.zip_select_calls, 0);
    }

    #[test]
    fn rangeview_subrange_inside_dense_fragment_uses_direct_path() {
        let mut sheet = numeric_sheet(10);
        sheet.columns[0].chunks[0].computed_overlay.apply_fragment(
            OverlayFragment::dense_range(
                0,
                (0..10)
                    .map(|row| OverlayValue::Number((row + 10) as f64))
                    .collect(),
            )
            .unwrap(),
        );

        reset_overlay_select_stats();
        let numbers = numbers_for_range(&sheet, 2, 6);
        assert_eq!(numbers.len(), 5);
        assert_eq!(numbers.value(0), 12.0);
        assert_eq!(numbers.value(4), 16.0);
        let stats = snapshot_overlay_select_stats();
        assert_eq!(stats.direct_dense_slices, 1);
        assert_eq!(stats.zip_select_calls, 0);
    }

    #[test]
    fn rangeview_subrange_inside_run_fragment_uses_direct_path() {
        let mut sheet = numeric_sheet(10);
        sheet.columns[0].chunks[0].computed_overlay.apply_fragment(
            OverlayFragment::run_range(0, vec![OverlayValue::Number(7.0); 10]).unwrap(),
        );

        reset_overlay_select_stats();
        let numbers = numbers_for_range(&sheet, 2, 6);
        assert_eq!(numbers.len(), 5);
        for idx in 0..numbers.len() {
            assert_eq!(numbers.value(idx), 7.0);
        }
        let stats = snapshot_overlay_select_stats();
        assert_eq!(stats.direct_run_materializations, 1);
        assert_eq!(stats.zip_select_calls, 0);
    }

    #[test]
    fn rangeview_user_partial_wrong_type_masks_computed_numeric() {
        let mut sheet = numeric_sheet(5);
        let chunk = &mut sheet.columns[0].chunks[0];
        chunk.computed_overlay.apply_fragment(
            OverlayFragment::dense_range(
                0,
                (0..5)
                    .map(|row| OverlayValue::Number((row + 10) as f64))
                    .collect(),
            )
            .unwrap(),
        );
        chunk.overlay.apply_fragment(
            OverlayFragment::dense_range(2, vec![OverlayValue::Text(Arc::from("mask"))]).unwrap(),
        );

        reset_overlay_select_stats();
        let numbers = numbers_for_range(&sheet, 0, 4);
        assert_eq!(numbers.value(0), 10.0);
        assert_eq!(numbers.value(1), 11.0);
        assert!(numbers.is_null(2));
        assert_eq!(numbers.value(3), 13.0);
        assert_eq!(numbers.value(4), 14.0);
        let stats = snapshot_overlay_select_stats();
        assert_eq!(stats.direct_dense_slices, 0);
        assert_eq!(stats.partial_overlay_builds, 1);
        assert_eq!(stats.zip_select_calls, 0);
        assert_eq!(stats.partial_dense_intersections, 2);
    }

    #[test]
    fn rangeview_computed_full_cover_user_no_overlap_uses_computed_direct() {
        let mut sheet = numeric_sheet(5);
        let chunk = &mut sheet.columns[0].chunks[0];
        chunk.computed_overlay.apply_fragment(
            OverlayFragment::dense_range(0, vec![OverlayValue::Number(3.0); 5]).unwrap(),
        );
        chunk
            .overlay
            .set_scalar(10, OverlayValue::Text(Arc::from("outside")));

        reset_overlay_select_stats();
        let numbers = numbers_for_range(&sheet, 0, 4);
        assert_eq!(numbers.value(0), 3.0);
        assert_eq!(numbers.value(4), 3.0);
        let stats = snapshot_overlay_select_stats();
        assert_eq!(stats.direct_dense_slices, 1);
        assert_eq!(stats.zip_select_calls, 0);
    }

    #[test]
    fn rangeview_user_full_cover_ignores_computed() {
        let mut sheet = numeric_sheet(4);
        let chunk = &mut sheet.columns[0].chunks[0];
        chunk.computed_overlay.apply_fragment(
            OverlayFragment::dense_range(0, vec![OverlayValue::Number(99.0); 4]).unwrap(),
        );
        chunk.overlay.apply_fragment(
            OverlayFragment::dense_range(0, vec![OverlayValue::Text(Arc::from("user")); 4])
                .unwrap(),
        );

        reset_overlay_select_stats();
        let numbers = numbers_for_range(&sheet, 0, 3);
        assert_eq!(numbers.null_count(), 4);
        let stats = snapshot_overlay_select_stats();
        assert_eq!(stats.direct_dense_slices, 1);
        assert_eq!(stats.zip_select_calls, 0);
    }

    #[test]
    fn rangeview_point_overlay_still_matches_legacy_scalar_path() {
        let mut sheet = numeric_sheet(3);
        sheet.columns[0].chunks[0]
            .computed_overlay
            .set_scalar(1, OverlayValue::Text(Arc::from("point")));

        reset_overlay_select_stats();
        let numbers = numbers_for_range(&sheet, 0, 2);
        assert_eq!(numbers.value(0), 1.0);
        assert!(numbers.is_null(1));
        assert_eq!(numbers.value(2), 3.0);
        let stats = snapshot_overlay_select_stats();
        // A short point-only range is merged per offset (Program 2), not
        // through the builders and zip.
        assert_eq!(stats.small_point_selects, 1);
        assert_eq!(stats.zip_select_calls, 0);
        assert_eq!(stats.point_entries_applied, 1);
        assert_eq!(stats.row_scalar_fallbacks, 0);
    }

    #[test]
    fn points_only_patch_matches_per_offset_layering() {
        use rand::{Rng, SeedableRng, rngs::SmallRng};
        let mut rng = SmallRng::seed_from_u64(0x5eed);
        let pick = |rng: &mut SmallRng| match rng.random_range(0..7) {
            0 => OverlayValue::Number(rng.random_range(-5.0..5.0)),
            1 => OverlayValue::DateTime(rng.random_range(0.0..5.0)),
            2 => OverlayValue::Text(Arc::from("t")),
            3 => OverlayValue::Empty,
            4 => OverlayValue::Error(rng.random_range(1..8)),
            5 => OverlayValue::Boolean(rng.random_bool(0.5)),
            _ => OverlayValue::Number(-0.0),
        };
        reset_overlay_select_stats();
        for case in 0..400 {
            let n = rng.random_range(17..300);
            let total = n + 10;
            let base_nulls = case % 2 == 0;
            let nums: Vec<Option<f64>> = (0..total)
                .map(|i| (!base_nulls || !rng.random_bool(0.3)).then_some(i as f64 + 0.5))
                .collect();
            let errs: Vec<Option<u8>> = (0..total)
                .map(|i| (!base_nulls || rng.random_bool(0.3)).then_some((i % 7) as u8 + 1))
                .collect();
            let (nums, errs) = (Float64Array::from(nums), UInt8Array::from(errs));
            let start = rng.random_range(0..10);
            let range = start..start + n;
            let (mut user, mut computed) = (Overlay::new(), Overlay::new());
            for _ in 0..rng.random_range(1..40) {
                let off = rng.random_range(0..total);
                let v = pick(&mut rng);
                if rng.random_bool(0.5) {
                    user.set_scalar(off, v);
                } else {
                    computed.set_scalar(off, v);
                }
            }
            let cascade = OverlayCascade::new(&user, &computed);
            let point = |off: usize| user.points.get(&off).or(computed.points.get(&off));
            let base = nums.slice(start, n);
            let got = cascade.select_numbers(range.clone(), &base);
            assert_eq!(got.len(), n);
            for i in 0..n {
                let want = match point(start + i) {
                    Some(v) => v.numeric_lane_value(),
                    None => base.is_valid(i).then(|| base.value(i)),
                };
                let have = got.is_valid(i).then(|| got.value(i));
                assert_eq!(
                    have.map(f64::to_bits),
                    want.map(f64::to_bits),
                    "case {case} row {i}"
                );
            }
            let base = errs.slice(start, n);
            let got = cascade.select_errors(range.clone(), &base);
            for i in 0..n {
                let want = match point(start + i) {
                    Some(v) => v.error_lane_value(),
                    None => base.is_valid(i).then(|| base.value(i)),
                };
                assert_eq!(
                    got.is_valid(i).then(|| got.value(i)),
                    want,
                    "case {case} row {i}"
                );
            }
        }
        let stats = snapshot_overlay_select_stats();
        assert!(stats.point_patch_selects > 400, "{stats:?}");
        assert_eq!(stats.zip_select_calls, 0);
    }

    /// Every lane read over random points and fragments in both layers, on
    /// sliced bases with and without nulls, equals the per-cell cascade.
    #[test]
    fn partial_overlay_selects_match_per_offset_layering() {
        use rand::{Rng, SeedableRng, rngs::SmallRng};

        const TEXTS: [&str; 5] = ["", "Ab", "ÜNÏ", "五", "A longer Text value"];
        let pick = |rng: &mut SmallRng| match rng.random_range(0..9) {
            0 => OverlayValue::Number(rng.random_range(-5.0..5.0)),
            1 => OverlayValue::DateTime(rng.random_range(0.0..5.0)),
            2 => OverlayValue::Duration(0.25),
            3 => OverlayValue::Empty,
            4 => OverlayValue::Error(rng.random_range(1..8)),
            5 => OverlayValue::Boolean(rng.random_bool(0.5)),
            6 => OverlayValue::Pending,
            _ => OverlayValue::Text(Arc::from(TEXTS[rng.random_range(0..TEXTS.len())])),
        };
        let mut rng = SmallRng::seed_from_u64(0x0f_5e1ec7);
        reset_overlay_select_stats();
        for case in 0..400 {
            let n = rng.random_range(1..200);
            let total = n + 10;
            let start = rng.random_range(0..10);
            let range = start..start + n;
            let nulls = case % 2 == 0;
            let mut keep = |_: &usize| !nulls || rng.random_bool(0.7);
            let nums: Float64Array = (0..total)
                .map(|i| keep(&i).then_some(i as f64 + 0.5))
                .collect();
            let bools: BooleanArray = (0..total).map(|i| keep(&i).then_some(i % 3 == 0)).collect();
            let bytes: UInt8Array = (0..total)
                .map(|i| keep(&i).then_some((i % 7) as u8 + 1))
                .collect();
            let texts: StringArray = (0..total)
                .map(|i| keep(&i).then_some(TEXTS[i % TEXTS.len()]))
                .collect();

            let (mut user, mut computed) = (Overlay::new(), Overlay::new());
            for _ in 0..rng.random_range(1..12) {
                let at = rng.random_range(0..total);
                let len = rng.random_range(1..=(total - at).min(40));
                let layer = if rng.random_bool(0.5) {
                    &mut user
                } else {
                    &mut computed
                };
                let fragment = match rng.random_range(0..4) {
                    0 => {
                        layer.set_scalar(at, pick(&mut rng));
                        continue;
                    }
                    1 => {
                        OverlayFragment::dense_range(at, (0..len).map(|_| pick(&mut rng)).collect())
                    }
                    2 => OverlayFragment::sparse_offsets(
                        (at..at + len)
                            .step_by(3)
                            .map(|off| (off, pick(&mut rng)))
                            .collect(),
                    ),
                    _ => {
                        let mut run = vec![pick(&mut rng); len.div_ceil(2)];
                        run.resize(len, pick(&mut rng));
                        OverlayFragment::run_range(at, run)
                    }
                };
                if let Some(fragment) = fragment {
                    layer.apply_fragment(fragment);
                }
            }

            let cascade = OverlayCascade::new(&user, &computed);
            let overlaid = |i: usize| cascade.get_scalar(start + i);
            macro_rules! check {
                ($select:ident, $base:expr, $lane:expr) => {{
                    let base = $base.slice(start, n);
                    let got = cascade.$select(range.clone(), &base);
                    assert_eq!(got.len(), n);
                    for i in 0..n {
                        let want = match overlaid(i) {
                            Some(value) => $lane(value),
                            None => base.is_valid(i).then(|| base.value(i).to_owned()),
                        };
                        let have = got.is_valid(i).then(|| got.value(i).to_owned());
                        assert_eq!(have, want, "{} case {case} row {i}", stringify!($select));
                    }
                }};
            }
            check!(select_numbers, nums, |v: OverlayScalar<'_>| v
                .numeric_lane_value());
            check!(select_booleans, bools, |v: OverlayScalar<'_>| v
                .boolean_lane_value());
            check!(select_errors, bytes, |v: OverlayScalar<'_>| v
                .error_lane_value());
            check!(select_type_tags, bytes, |v: OverlayScalar<'_>| Some(
                v.type_tag() as u8
            ));
            check!(select_lowered_text, texts, |v: OverlayScalar<'_>| v
                .lowered_text_value());

            let base = texts.slice(start, n);
            let got = cascade.select_text(range.clone(), &base);
            let got = got.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(got.len(), n);
            for i in 0..n {
                let want = match overlaid(i) {
                    Some(value) => value.text_lane_value().map(str::to_owned),
                    None => base.is_valid(i).then(|| base.value(i).to_owned()),
                };
                let have = got.is_valid(i).then(|| got.value(i).to_owned());
                assert_eq!(have, want, "select_text case {case} row {i}");
            }
        }
        let stats = snapshot_overlay_select_stats();
        assert!(stats.partial_overlay_builds > 1_000, "{stats:?}");
        assert!(stats.partial_sparse_intersections > 100, "{stats:?}");
        assert!(stats.partial_dense_intersections > 100, "{stats:?}");
        assert!(stats.partial_run_intersections > 100, "{stats:?}");
        assert!(stats.point_entries_applied > 100, "{stats:?}");
    }

    #[test]
    fn rangeview_multi_fragment_full_union_does_not_use_direct_path() {
        let mut sheet = numeric_sheet(4);
        let chunk = &mut sheet.columns[0].chunks[0];
        chunk.computed_overlay.apply_fragment(
            OverlayFragment::dense_range(0, vec![OverlayValue::Number(10.0); 2]).unwrap(),
        );
        chunk.computed_overlay.apply_fragment(
            OverlayFragment::dense_range(2, vec![OverlayValue::Number(20.0); 2]).unwrap(),
        );

        reset_overlay_select_stats();
        let numbers = numbers_for_range(&sheet, 0, 3);
        assert_eq!(numbers.value(0), 10.0);
        assert_eq!(numbers.value(1), 10.0);
        assert_eq!(numbers.value(2), 20.0);
        assert_eq!(numbers.value(3), 20.0);
        let stats = snapshot_overlay_select_stats();
        assert_eq!(stats.direct_dense_slices, 0);
        assert_eq!(stats.partial_overlay_builds, 1);
        assert_eq!(stats.zip_select_calls, 0);
        assert_eq!(stats.partial_dense_intersections, 2);
    }

    #[test]
    fn rangeview_lowered_text_fragment_semantics_match_scalar_semantics() {
        let mut sheet = numeric_sheet(8);
        sheet.columns[0].chunks[0].computed_overlay.apply_fragment(
            OverlayFragment::dense_range(
                0,
                vec![
                    OverlayValue::Text(Arc::from("HeLLo")),
                    OverlayValue::Number(1.5),
                    OverlayValue::DateTime(45000.25),
                    OverlayValue::Duration(0.5),
                    OverlayValue::Boolean(true),
                    OverlayValue::Empty,
                    OverlayValue::Error(map_error_code(ExcelErrorKind::Div)),
                    OverlayValue::Pending,
                ],
            )
            .unwrap(),
        );

        reset_overlay_select_stats();
        let lowered = lowered_for_range(&sheet, 0, 7);
        assert_eq!(lowered.value(0), "hello");
        assert_eq!(lowered.value(1), "1.5");
        assert_eq!(lowered.value(2), "45000.25");
        assert_eq!(lowered.value(3), "0.5");
        assert_eq!(lowered.value(4), "true");
        assert!(lowered.is_null(5));
        assert!(lowered.is_null(6));
        assert!(lowered.is_null(7));
        let stats = snapshot_overlay_select_stats();
        assert_eq!(stats.direct_dense_slices, 1);
        assert_eq!(stats.zip_select_calls, 0);
    }

    #[test]
    fn row_chunk_slices_shape() {
        // chunk_rows=2 leads to two slices for 3 rows
        let mut b = IngestBuilder::new("S", 2, 2, crate::engine::DateSystem::Excel1900);
        b.append_row(&[LiteralValue::Text("a".into()), LiteralValue::Number(1.0)])
            .unwrap();
        b.append_row(&[LiteralValue::Text("b".into()), LiteralValue::Number(2.0)])
            .unwrap();
        b.append_row(&[LiteralValue::Text("c".into()), LiteralValue::Number(3.0)])
            .unwrap();
        let sheet = b.finish();
        let rv = sheet.range_view(0, 0, 2, 1);
        let slices: Vec<_> = rv.iter_row_chunks().map(|r| r.unwrap()).collect();
        assert_eq!(slices.len(), 2);
        assert_eq!(slices[0].row_start, 0);
        assert_eq!(slices[0].row_len, 2);
        assert_eq!(slices[0].cols.len(), 2);
        assert_eq!(slices[1].row_start, 2);
        assert_eq!(slices[1].row_len, 1);
        assert_eq!(slices[1].cols.len(), 2);
    }

    #[test]
    fn oob_columns_are_padded() {
        // Build with 2 columns; request 3 columns (ec beyond last col)
        let mut b = IngestBuilder::new("S", 2, 2, crate::engine::DateSystem::Excel1900);
        b.append_row(&[LiteralValue::Number(1.0), LiteralValue::Text("a".into())])
            .unwrap();
        b.append_row(&[LiteralValue::Number(2.0), LiteralValue::Text("b".into())])
            .unwrap();
        let sheet = b.finish();
        // Request cols [0..=2] → 3 columns with padding
        let rv = sheet.range_view(0, 0, 1, 2);
        assert_eq!(rv.dims(), (2, 3));
        let slices: Vec<_> = rv.iter_row_chunks().map(|r| r.unwrap()).collect();
        assert!(!slices.is_empty());
        for cs in &slices {
            assert_eq!(cs.cols.len(), 3);
        }
        // Also validate typed slices return 3 entries per segment
        for res in rv.numbers_slices() {
            let (_rs, _rl, cols) = res.unwrap();
            assert_eq!(cols.len(), 3);
        }
        for res in rv.booleans_slices() {
            let (_rs, _rl, cols) = res.unwrap();
            assert_eq!(cols.len(), 3);
        }
        for res in rv.text_slices() {
            let (_rs, _rl, cols) = res.unwrap();
            assert_eq!(cols.len(), 3);
        }
        for res in rv.errors_slices() {
            let (_rs, _rl, cols) = res.unwrap();
            assert_eq!(cols.len(), 3);
        }
        for res in rv.lowered_text_slices() {
            let (_rs, _rl, cols) = res.unwrap();
            assert_eq!(cols.len(), 3);
        }
    }

    #[test]
    fn reversed_range_is_empty() {
        let mut b = IngestBuilder::new("S", 1, 4, crate::engine::DateSystem::Excel1900);
        b.append_row(&[LiteralValue::Number(1.0)]).unwrap();
        b.append_row(&[LiteralValue::Number(2.0)]).unwrap();
        let sheet = b.finish();
        let rv = sheet.range_view(3, 0, 1, 0); // er < sr
        assert_eq!(rv.dims(), (0, 0));
        assert!(rv.iter_row_chunks().next().is_none());
        assert_eq!(rv.get_cell(0, 0), LiteralValue::Empty);
    }

    #[test]
    fn chunk_alignment_invariant() {
        let mut b = IngestBuilder::new("S", 3, 2, crate::engine::DateSystem::Excel1900);
        // 5 rows, 2-row chunks => 3 chunks (2,2,1)
        for r in 0..5 {
            b.append_row(&[
                LiteralValue::Number(r as f64),
                LiteralValue::Text(format!("{r}")),
                if r % 2 == 0 {
                    LiteralValue::Empty
                } else {
                    LiteralValue::Boolean(true)
                },
            ])
            .unwrap();
        }
        let sheet = b.finish();
        // chunk_starts should be [0,2,4]
        assert_eq!(sheet.chunk_starts, vec![0, 2, 4]);
        // All columns must share per-chunk lengths equal to [2,2,1]
        let lens0: Vec<usize> = sheet.columns[0]
            .chunks
            .iter()
            .map(|ch| ch.type_tag.len())
            .collect();
        for col in &sheet.columns[1..] {
            let lens: Vec<usize> = col.chunks.iter().map(|ch| ch.type_tag.len()).collect();
            assert_eq!(lens, lens0);
        }
    }

    #[test]
    fn chunking_splits_rows() {
        // Two columns, chunk size 2 → expect two chunks
        let mut b = IngestBuilder::new("S", 2, 2, crate::engine::DateSystem::Excel1900);
        let rows = vec![
            vec![LiteralValue::Number(1.0), LiteralValue::Text("a".into())],
            vec![LiteralValue::Empty, LiteralValue::Text("b".into())],
            vec![LiteralValue::Boolean(true), LiteralValue::Empty],
        ];
        for r in rows {
            b.append_row(&r).unwrap();
        }
        let sheet = b.finish();
        assert_eq!(sheet.columns[0].chunks.len(), 2);
        assert_eq!(sheet.columns[1].chunks.len(), 2);
        assert_eq!(sheet.columns[0].chunks[0].numbers_or_null().len(), 2);
        assert_eq!(sheet.columns[0].chunks[1].numbers_or_null().len(), 1);
    }

    #[test]
    fn pending_is_not_error() {
        let mut b = IngestBuilder::new("S", 1, 8, crate::engine::DateSystem::Excel1900);
        b.append_row(&[LiteralValue::Pending]).unwrap();
        let sheet = b.finish();
        let ch = &sheet.columns[0].chunks[0];
        // tag is Pending
        assert_eq!(ch.type_tag.values()[0], super::TypeTag::Pending as u8);
        // errors lane is effectively null
        let errs = ch.errors_or_null();
        assert_eq!(errs.null_count(), 1);
    }

    #[test]
    fn all_null_numeric_lane_uses_null_array() {
        // Only text values in first column → numbers lane should be all null with correct dtype
        let mut b = IngestBuilder::new("S", 1, 16, crate::engine::DateSystem::Excel1900);
        b.append_row(&[LiteralValue::Text("a".into())]).unwrap();
        b.append_row(&[LiteralValue::Text("".into())]).unwrap();
        b.append_row(&[LiteralValue::Text("b".into())]).unwrap();
        let sheet = b.finish();
        let ch = &sheet.columns[0].chunks[0];
        let nums = ch.numbers_or_null();
        assert_eq!(nums.len(), 3);
        assert_eq!(nums.null_count(), 3);
        assert_eq!(nums.data_type(), &DataType::Float64);
    }

    #[test]
    fn row_insert_delete_across_chunk_boundaries_with_overlays() {
        // Build 1 column, chunk size 4, 10 rows -> chunks at [0..4],[4..8],[8..10]
        let mut b = IngestBuilder::new("S", 1, 4, crate::engine::DateSystem::Excel1900);
        for _ in 0..10 {
            b.append_row(&[LiteralValue::Empty]).unwrap();
        }
        let mut sheet = b.finish();
        // Add overlays at row 3 and row 4
        {
            let (c0, o0) = sheet.chunk_of_row(3).unwrap();
            sheet.columns[0].chunks[c0]
                .overlay
                .set(o0, OverlayValue::Number(30.0));
            let (c1, o1) = sheet.chunk_of_row(4).unwrap();
            sheet.columns[0].chunks[c1]
                .overlay
                .set(o1, OverlayValue::Number(40.0));
        }
        // Insert 2 rows before row 4 (at chunk boundary)
        sheet.insert_rows(4, 2);
        assert_eq!(sheet.nrows, 12);
        // Validate overlays moved correctly: 3 stays, 4 becomes Empty, 6 has 40
        let av = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 0);
        assert_eq!(av.get_cell(3, 0), LiteralValue::Number(30.0));
        assert_eq!(av.get_cell(4, 0), LiteralValue::Empty);
        assert_eq!(av.get_cell(6, 0), LiteralValue::Number(40.0));

        // Now delete 3 rows starting at 3: removes rows 3,4,5 → moves 40.0 from 6 → 3
        sheet.delete_rows(3, 3);
        assert_eq!(sheet.nrows, 9);
        let av2 = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 0);
        assert_eq!(av2.get_cell(3, 0), LiteralValue::Number(40.0));
        // All columns share chunk lengths; chunk_starts monotonic and cover nrows
        let lens0: Vec<usize> = sheet.columns[0]
            .chunks
            .iter()
            .map(|ch| ch.type_tag.len())
            .collect();
        for col in &sheet.columns {
            let lens: Vec<usize> = col.chunks.iter().map(|ch| ch.type_tag.len()).collect();
            assert_eq!(lens, lens0);
        }
        // chunk_starts should be monotonic and final chunk end == nrows
        assert!(sheet.chunk_starts.windows(2).all(|w| w[0] < w[1]));
        let last_start = *sheet.chunk_starts.last().unwrap_or(&0);
        let last_len = sheet.columns[0]
            .chunks
            .last()
            .map(|c| c.type_tag.len())
            .unwrap_or(0);
        assert_eq!(last_start + last_len, sheet.nrows as usize);
    }

    #[test]
    fn row_insert_delete_preserves_user_dense_fragments() {
        let mut b = IngestBuilder::new("S", 1, 4, crate::engine::DateSystem::Excel1900);
        for _ in 0..10 {
            b.append_row(&[LiteralValue::Empty]).unwrap();
        }
        let mut sheet = b.finish();

        let (ch_idx, off) = sheet.chunk_of_row(1).unwrap();
        sheet.columns[0]
            .chunk_mut(ch_idx)
            .unwrap()
            .overlay
            .apply_fragment(
                OverlayFragment::dense_range(
                    off,
                    vec![
                        OverlayValue::Number(10.0),
                        OverlayValue::Number(20.0),
                        OverlayValue::Number(30.0),
                    ],
                )
                .unwrap(),
            );

        let before = column_overlay_stats(&sheet, 0, false);
        assert_eq!(before.dense_fragments, 1);
        assert_eq!(before.sparse_fragments, 0);
        assert_column_overlays_normalized(&sheet, 0);

        sheet.insert_rows(2, 2);
        assert_eq!(sheet.nrows, 12);
        let av = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 0);
        assert_eq!(av.get_cell(1, 0), LiteralValue::Number(10.0));
        assert_eq!(av.get_cell(2, 0), LiteralValue::Empty);
        assert_eq!(av.get_cell(3, 0), LiteralValue::Empty);
        assert_eq!(av.get_cell(4, 0), LiteralValue::Number(20.0));
        assert_eq!(av.get_cell(5, 0), LiteralValue::Number(30.0));
        let after_insert = column_overlay_stats(&sheet, 0, false);
        assert_eq!(after_insert.sparse_fragments, 0);
        assert!(after_insert.dense_fragments >= 2);
        assert_column_overlays_normalized(&sheet, 0);

        sheet.delete_rows(2, 2);
        assert_eq!(sheet.nrows, 10);
        let av = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 0);
        assert_eq!(av.get_cell(1, 0), LiteralValue::Number(10.0));
        assert_eq!(av.get_cell(2, 0), LiteralValue::Number(20.0));
        assert_eq!(av.get_cell(3, 0), LiteralValue::Number(30.0));
        let after_delete = column_overlay_stats(&sheet, 0, false);
        assert_eq!(after_delete.sparse_fragments, 0);
        assert!(after_delete.dense_fragments >= 1);
        assert_column_overlays_normalized(&sheet, 0);
    }

    #[test]
    fn row_insert_delete_preserves_computed_empty_run_fragments() {
        let mut b = IngestBuilder::new("S", 1, 4, crate::engine::DateSystem::Excel1900);
        for row in 0..8 {
            b.append_row(&[LiteralValue::Number((row + 1) as f64)])
                .unwrap();
        }
        let mut sheet = b.finish();

        let (ch_idx, off) = sheet.chunk_of_row(1).unwrap();
        sheet.columns[0]
            .chunk_mut(ch_idx)
            .unwrap()
            .computed_overlay
            .apply_fragment(
                OverlayFragment::run_range(
                    off,
                    vec![
                        OverlayValue::Empty,
                        OverlayValue::Empty,
                        OverlayValue::Empty,
                    ],
                )
                .unwrap(),
            );

        let before = column_overlay_stats(&sheet, 0, true);
        assert_eq!(before.run_fragments, 1);
        assert_eq!(before.sparse_fragments, 0);
        assert_column_overlays_normalized(&sheet, 0);

        sheet.insert_rows(2, 1);
        assert_eq!(sheet.nrows, 9);
        let av = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 0);
        assert_eq!(av.get_cell(1, 0), LiteralValue::Empty);
        assert_eq!(av.get_cell(2, 0), LiteralValue::Empty);
        assert_eq!(av.get_cell(3, 0), LiteralValue::Empty);
        assert_eq!(av.get_cell(4, 0), LiteralValue::Empty);
        assert_eq!(av.get_cell(5, 0), LiteralValue::Number(5.0));
        let after_insert = column_overlay_stats(&sheet, 0, true);
        assert_eq!(after_insert.sparse_fragments, 0);
        assert!(after_insert.run_fragments >= 2);
        assert_column_overlays_normalized(&sheet, 0);

        sheet.delete_rows(2, 1);
        assert_eq!(sheet.nrows, 8);
        let av = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 0);
        assert_eq!(av.get_cell(1, 0), LiteralValue::Empty);
        assert_eq!(av.get_cell(2, 0), LiteralValue::Empty);
        assert_eq!(av.get_cell(3, 0), LiteralValue::Empty);
        assert_eq!(av.get_cell(4, 0), LiteralValue::Number(5.0));
        let after_delete = column_overlay_stats(&sheet, 0, true);
        assert_eq!(after_delete.sparse_fragments, 0);
        assert!(after_delete.run_fragments >= 1);
        assert_column_overlays_normalized(&sheet, 0);
    }

    #[test]
    fn column_insert_delete_retains_chunk_alignment() {
        let mut b = IngestBuilder::new("S", 3, 3, crate::engine::DateSystem::Excel1900);
        for _ in 0..5 {
            b.append_row(&[
                LiteralValue::Empty,
                LiteralValue::Empty,
                LiteralValue::Empty,
            ])
            .unwrap();
        }
        let mut sheet = b.finish();
        // Record reference chunk lengths of first column
        let ref_lens: Vec<usize> = sheet.columns[0]
            .chunks
            .iter()
            .map(|ch| ch.type_tag.len())
            .collect();
        // Insert 2 columns before index 1
        sheet.insert_columns(1, 2);
        assert_eq!(sheet.columns.len(), 5);
        for col in &sheet.columns {
            let lens: Vec<usize> = col.chunks.iter().map(|ch| ch.type_tag.len()).collect();
            assert_eq!(lens, ref_lens);
        }
        let starts_before = sheet.chunk_starts.clone();
        // Delete 2 columns starting at index 2 → back to 3 columns
        sheet.delete_columns(2, 2);
        assert_eq!(sheet.columns.len(), 3);
        for col in &sheet.columns {
            let lens: Vec<usize> = col.chunks.iter().map(|ch| ch.type_tag.len()).collect();
            assert_eq!(lens, ref_lens);
        }
        // chunk_starts unchanged by column operations
        assert_eq!(sheet.chunk_starts, starts_before);
    }

    #[test]
    fn multiple_adjacent_row_ops_overlay_mixed_types() {
        use formualizer_common::ExcelErrorKind;
        // Two columns to ensure alignment preserved across columns
        let mut b = IngestBuilder::new("S", 2, 3, crate::engine::DateSystem::Excel1900);
        for _ in 0..9 {
            b.append_row(&[LiteralValue::Empty, LiteralValue::Empty])
                .unwrap();
        }
        let mut sheet = b.finish();
        // Overlays at rows (0-based): 2->Number, 3->Text, 5->Boolean, 6->Error, 8->Empty
        // Column 0 only
        let set_ov = |sh: &mut ArrowSheet, row: usize, ov: OverlayValue| {
            let (ch_i, off) = sh.chunk_of_row(row).unwrap();
            let _ = sh.columns[0].chunks[ch_i].overlay.set(off, ov);
        };
        set_ov(&mut sheet, 2, OverlayValue::Number(12.5));
        set_ov(&mut sheet, 3, OverlayValue::Text(Arc::from("hello")));
        set_ov(&mut sheet, 5, OverlayValue::Boolean(true));
        set_ov(
            &mut sheet,
            6,
            OverlayValue::Error(map_error_code(ExcelErrorKind::Div)),
        );
        set_ov(&mut sheet, 8, OverlayValue::Empty);

        // Insert 1 row before index 3
        sheet.insert_rows(3, 1);
        // Expected new positions: 2->2 (unchanged), 3->4, 5->6, 6->7, 8->9
        let av1 = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 0);
        assert_eq!(av1.get_cell(2, 0), LiteralValue::Number(12.5));
        assert_eq!(av1.get_cell(4, 0), LiteralValue::Text("hello".into()));
        assert_eq!(av1.get_cell(6, 0), LiteralValue::Boolean(true));
        match av1.get_cell(7, 0) {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Div),
            other => panic!("expected error at row 7, got {other:?}"),
        }
        assert_eq!(av1.get_cell(9, 0), LiteralValue::Empty);

        // Insert 2 rows before index 4 (adjacent to previous region)
        sheet.insert_rows(4, 2);
        // Now positions: 2->2, 4->6, 6->8, 7->9, 9->11
        let av2 = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 0);
        assert_eq!(av2.get_cell(2, 0), LiteralValue::Number(12.5));
        assert_eq!(av2.get_cell(6, 0), LiteralValue::Text("hello".into()));
        assert_eq!(av2.get_cell(8, 0), LiteralValue::Boolean(true));
        match av2.get_cell(9, 0) {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Div),
            other => panic!("expected error at row 9, got {other:?}"),
        }
        assert_eq!(av2.get_cell(11, 0), LiteralValue::Empty);

        // Delete 2 rows starting at index 6 → removes the text at 6 and one empty row
        sheet.delete_rows(6, 2);
        let av3 = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 0);
        // Remaining expected: 2->Number 12.5, 6 (was 8)->true, 7 (was 9)->#DIV/0!, 9 (was 11)->Empty
        assert_eq!(av3.get_cell(2, 0), LiteralValue::Number(12.5));
        assert_eq!(av3.get_cell(6, 0), LiteralValue::Boolean(true));
        match av3.get_cell(7, 0) {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Div),
            other => panic!("expected error at row 8, got {other:?}"),
        }
        assert_eq!(av3.get_cell(9, 0), LiteralValue::Empty);

        // Alignment checks
        let lens0: Vec<usize> = sheet.columns[0]
            .chunks
            .iter()
            .map(|ch| ch.type_tag.len())
            .collect();
        for col in &sheet.columns {
            let lens: Vec<usize> = col.chunks.iter().map(|ch| ch.type_tag.len()).collect();
            assert_eq!(lens, lens0);
        }
        // chunk_starts monotonically increasing and cover nrows
        assert!(sheet.chunk_starts.windows(2).all(|w| w[0] < w[1]));
        let last_start = *sheet.chunk_starts.last().unwrap_or(&0);
        let last_len = sheet.columns[0]
            .chunks
            .last()
            .map(|c| c.type_tag.len())
            .unwrap_or(0);
        assert_eq!(last_start + last_len, sheet.nrows as usize);
    }

    #[test]
    fn multiple_adjacent_column_ops_alignment() {
        // Start with 2 columns, chunk_rows=2, rows=5
        let mut b = IngestBuilder::new("S", 2, 2, crate::engine::DateSystem::Excel1900);
        for _ in 0..5 {
            b.append_row(&[LiteralValue::Empty, LiteralValue::Empty])
                .unwrap();
        }
        let mut sheet = b.finish();
        let ref_lens: Vec<usize> = sheet.columns[0]
            .chunks
            .iter()
            .map(|ch| ch.type_tag.len())
            .collect();
        // Insert 1 at start, then 2 at index 2 → columns = 5
        sheet.insert_columns(0, 1);
        sheet.insert_columns(2, 2);
        assert_eq!(sheet.columns.len(), 5);
        for col in &sheet.columns {
            let lens: Vec<usize> = col.chunks.iter().map(|ch| ch.type_tag.len()).collect();
            assert_eq!(lens, ref_lens);
        }
        let starts_before = sheet.chunk_starts.clone();
        // Delete 1 at index 1, then 2 at the end if available
        sheet.delete_columns(1, 1);
        let remain = sheet.columns.len();
        if remain >= 3 {
            sheet.delete_columns(remain - 2, 2);
        }
        for col in &sheet.columns {
            let lens: Vec<usize> = col.chunks.iter().map(|ch| ch.type_tag.len()).collect();
            assert_eq!(lens, ref_lens);
        }
        assert_eq!(sheet.chunk_starts, starts_before);
    }

    #[test]
    fn overlays_on_multiple_columns_row_col_ops() {
        // 3 columns, chunk_rows=3, rows=6 → chunks [0..3), [3..6)
        let mut b = IngestBuilder::new("S", 3, 3, crate::engine::DateSystem::Excel1900);
        for _ in 0..6 {
            b.append_row(&[
                LiteralValue::Empty,
                LiteralValue::Empty,
                LiteralValue::Empty,
            ])
            .unwrap();
        }
        let mut sheet = b.finish();
        // Overlays at row2 and row3 across columns with different types
        let set_ov = |sh: &mut ArrowSheet, col: usize, row: usize, ov: OverlayValue| {
            let (ch_i, off) = sh.chunk_of_row(row).unwrap();
            let _ = sh.columns[col].chunks[ch_i].overlay.set(off, ov);
        };
        set_ov(&mut sheet, 0, 2, OverlayValue::Number(12.0));
        set_ov(&mut sheet, 1, 2, OverlayValue::Text(Arc::from("xx")));
        set_ov(&mut sheet, 2, 2, OverlayValue::Boolean(true));
        set_ov(&mut sheet, 0, 3, OverlayValue::Number(33.0));
        set_ov(&mut sheet, 1, 3, OverlayValue::Text(Arc::from("yy")));
        set_ov(&mut sheet, 2, 3, OverlayValue::Boolean(false));

        // Insert a row at boundary (before row index 3)
        sheet.insert_rows(3, 1);
        // Now original row>=3 shift down by 1
        let av = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 2);
        // Row 2 values unchanged
        assert_eq!(av.get_cell(2, 0), LiteralValue::Number(12.0));
        assert_eq!(av.get_cell(2, 1), LiteralValue::Text("xx".into()));
        assert_eq!(av.get_cell(2, 2), LiteralValue::Boolean(true));
        // Row 3 became Empty (inserted)
        assert_eq!(av.get_cell(3, 0), LiteralValue::Empty);
        // Row 4 holds old row 3 overlays
        assert_eq!(av.get_cell(4, 0), LiteralValue::Number(33.0));
        assert_eq!(av.get_cell(4, 1), LiteralValue::Text("yy".into()));
        assert_eq!(av.get_cell(4, 2), LiteralValue::Boolean(false));

        // Delete column 1 (middle), values shift left
        sheet.delete_columns(1, 1);
        let av2 = sheet.range_view(0, 0, (sheet.nrows - 1) as usize, 1);
        assert_eq!(av2.get_cell(2, 0), LiteralValue::Number(12.0));
        // Column 1 now was old column 2
        assert_eq!(av2.get_cell(2, 1), LiteralValue::Boolean(true));
        assert_eq!(av2.get_cell(4, 0), LiteralValue::Number(33.0));
        assert_eq!(av2.get_cell(4, 1), LiteralValue::Boolean(false));

        // Alignment preserved
        let lens0: Vec<usize> = sheet.columns[0]
            .chunks
            .iter()
            .map(|ch| ch.type_tag.len())
            .collect();
        for col in &sheet.columns {
            let lens: Vec<usize> = col.chunks.iter().map(|ch| ch.type_tag.len()).collect();
            assert_eq!(lens, lens0);
        }
    }

    #[test]
    fn effective_slices_overlay_precedence_numbers_text() {
        // 1 column, chunk_rows=3, rows=6. Base numbers in lane; overlays include text on row1 and number on row4.
        let mut b = IngestBuilder::new("S", 1, 3, crate::engine::DateSystem::Excel1900);
        for i in 0..6 {
            b.append_row(&[LiteralValue::Number((i + 1) as f64)])
                .unwrap();
        }
        let mut sheet = b.finish();
        // Overlays: row1 -> Text("X"), row4 -> Number(99)
        let (c1, o1) = sheet.chunk_of_row(1).unwrap();
        sheet.columns[0].chunks[c1]
            .overlay
            .set(o1, OverlayValue::Text(Arc::from("X")));
        let (c4, o4) = sheet.chunk_of_row(4).unwrap();
        sheet.columns[0].chunks[c4]
            .overlay
            .set(o4, OverlayValue::Number(99.0));

        let av = sheet.range_view(0, 0, 5, 0);
        // Validate numbers_slices: row1 should be null (text overlay), row4 should be 99.0, others base
        let mut numeric: Vec<Option<f64>> = vec![None; 6];
        for res in av.numbers_slices() {
            let (row_start, row_len, cols) = res.unwrap();
            let a = &cols[0];
            for i in 0..row_len {
                let idx = row_start + i;
                numeric[idx] = if a.is_null(i) { None } else { Some(a.value(i)) };
            }
        }
        assert_eq!(numeric[0], Some(1.0));
        assert_eq!(numeric[1], None); // overshadowed by text overlay
        assert_eq!(numeric[2], Some(3.0));
        assert_eq!(numeric[3], Some(4.0));
        assert_eq!(numeric[4], Some(99.0));
        assert_eq!(numeric[5], Some(6.0));

        // Validate text_slices: row1 has "X", others null
        let mut texts: Vec<Option<String>> = vec![None; 6];
        for res in av.text_slices() {
            let (row_start, row_len, cols) = res.unwrap();
            let a = cols[0].as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..row_len {
                let idx = row_start + i;
                texts[idx] = if a.is_null(i) {
                    None
                } else {
                    Some(a.value(i).to_string())
                };
            }
        }
        assert_eq!(texts[1].as_deref(), Some("X"));
        assert!(texts[0].is_none());
        assert!(texts[2].is_none());
        assert!(texts[3].is_none());
        assert!(texts[4].is_none());
        assert!(texts[5].is_none());
    }

    #[test]
    fn effective_slices_overlay_precedence_booleans() {
        // Base booleans over 1 column; overlays include boolean and non-boolean types.
        let mut b = IngestBuilder::new("S", 1, 4, crate::engine::DateSystem::Excel1900);
        for i in 0..6 {
            let v = if i % 2 == 0 {
                LiteralValue::Boolean(true)
            } else {
                LiteralValue::Boolean(false)
            };
            b.append_row(&[v]).unwrap();
        }
        let mut sheet = b.finish();
        // Overlays: row1 -> Boolean(true), row2 -> Text("T")
        let (c1, o1) = sheet.chunk_of_row(1).unwrap();
        sheet.columns[0].chunks[c1]
            .overlay
            .set(o1, OverlayValue::Boolean(true));
        let (c2, o2) = sheet.chunk_of_row(2).unwrap();
        sheet.columns[0].chunks[c2]
            .overlay
            .set(o2, OverlayValue::Text(Arc::from("T")));

        let av = sheet.range_view(0, 0, 5, 0);
        // Validate booleans_slices: row1 should be true (overlay), row2 should be null (text overlay), others base
        let mut bools: Vec<Option<bool>> = vec![None; 6];
        for res in av.booleans_slices() {
            let (row_start, row_len, cols) = res.unwrap();
            let a = &cols[0];
            for i in 0..row_len {
                let idx = row_start + i;
                bools[idx] = if a.is_null(i) { None } else { Some(a.value(i)) };
            }
        }
        assert_eq!(bools[0], Some(true));
        assert_eq!(bools[1], Some(true)); // overlay to true
        assert_eq!(bools[2], None); // overshadowed by text overlay
        // spot-check others remain base
        assert_eq!(bools[3], Some(false));
    }

    #[test]
    fn effective_slices_overlay_precedence_errors() {
        // Base numbers; overlay an error at one row and ensure errors_slices reflect it.
        let mut b = IngestBuilder::new("S", 1, 3, crate::engine::DateSystem::Excel1900);
        for i in 0..6 {
            b.append_row(&[LiteralValue::Number((i + 1) as f64)])
                .unwrap();
        }
        let mut sheet = b.finish();
        // Overlay error at row 4
        let (c4, o4) = sheet.chunk_of_row(4).unwrap();
        sheet.columns[0].chunks[c4]
            .overlay
            .set(o4, OverlayValue::Error(map_error_code(ExcelErrorKind::Div)));

        let av = sheet.range_view(0, 0, 5, 0);
        let mut errs: Vec<Option<u8>> = vec![None; 6];
        for res in av.errors_slices() {
            let (row_start, row_len, cols) = res.unwrap();
            let a = &cols[0];
            for i in 0..row_len {
                let idx = row_start + i;
                errs[idx] = if a.is_null(i) { None } else { Some(a.value(i)) };
            }
        }
        assert_eq!(errs[4], Some(map_error_code(ExcelErrorKind::Div)));
        assert!(errs[3].is_none());
    }

    #[test]
    fn insert_columns_on_zero_column_multi_chunk_sheet_matches_chunk_starts() {
        let mut sheet = ArrowSheet {
            name: Arc::from("S"),
            date_system: crate::engine::DateSystem::Excel1900,
            columns: Vec::new(),
            nrows: 0,
            chunk_starts: Vec::new(),
            chunk_rows: 4,
        };
        sheet.ensure_row_capacity(10);
        assert_eq!(sheet.chunk_starts, vec![0, 4, 8]);

        sheet.insert_columns(0, 2);
        assert_eq!(sheet.columns.len(), 2);
        for col in &sheet.columns {
            let lens: Vec<usize> = col.chunks.iter().map(|ch| ch.type_tag.len()).collect();
            assert_eq!(lens, vec![4, 4, 2]);
        }
        assert_eq!(sheet.chunk_starts, vec![0, 4, 8]);
    }

    #[test]
    fn ensure_column_capacity_lazy_works_with_row_structural_ops() {
        let mut b = IngestBuilder::new("S", 1, 4, crate::engine::DateSystem::Excel1900);
        for i in 0..8 {
            b.append_row(&[LiteralValue::Number(i as f64)]).unwrap();
        }
        let mut sheet = b.finish();
        sheet.ensure_column_capacity_lazy(50);
        assert_eq!(sheet.columns.len(), 50);
        for col in &sheet.columns[1..] {
            assert_eq!(col.total_chunk_count(), 0);
        }

        // Write a single far-right cell and apply row insert/delete across mixed dense+lazy columns.
        let (ch_idx, off) = sheet.chunk_of_row(5).unwrap();
        sheet
            .ensure_column_chunk_mut(49, ch_idx)
            .unwrap()
            .overlay
            .set(off, OverlayValue::Number(99.0));
        assert_eq!(sheet.get_cell_value(5, 49), LiteralValue::Number(99.0));

        sheet.insert_rows(2, 3);
        assert_eq!(sheet.get_cell_value(8, 49), LiteralValue::Number(99.0));
        assert_eq!(sheet.get_cell_value(5, 0), LiteralValue::Number(2.0));

        sheet.delete_rows(2, 3);
        assert_eq!(sheet.get_cell_value(5, 49), LiteralValue::Number(99.0));
        assert_eq!(sheet.get_cell_value(5, 0), LiteralValue::Number(5.0));

        // Untouched intermediate columns stay completely lazy through structural row ops.
        for col in &sheet.columns[1..49] {
            assert_eq!(col.total_chunk_count(), 0);
        }
    }

    #[test]
    fn ensure_column_chunk_mut_promotes_contiguous_prefix_and_pulls_forward_sparse_chunks() {
        let mut sheet = ArrowSheet {
            name: Arc::from("S"),
            date_system: crate::engine::DateSystem::Excel1900,
            columns: Vec::new(),
            nrows: 0,
            chunk_starts: Vec::new(),
            chunk_rows: 4,
        };
        sheet.ensure_row_capacity(14);
        sheet.ensure_column_capacity_lazy(5);
        assert_eq!(sheet.chunk_starts, vec![0, 4, 8, 12]);

        // Writing chunks 1 and 2 out of order parks them in sparse_chunks while chunk 0 is missing.
        sheet
            .ensure_column_chunk_mut(0, 1)
            .unwrap()
            .overlay
            .set(1, OverlayValue::Number(11.0));
        sheet
            .ensure_column_chunk_mut(0, 2)
            .unwrap()
            .overlay
            .set(2, OverlayValue::Number(22.0));
        assert!(sheet.columns[0].chunks.is_empty());
        assert_eq!(sheet.columns[0].sparse_chunks.len(), 2);

        // Writing chunk 0 promotes chunk 0 and pulls contiguous chunks 1 and 2 into the dense prefix.
        sheet
            .ensure_column_chunk_mut(0, 0)
            .unwrap()
            .overlay
            .set(0, OverlayValue::Number(1.0));
        assert_eq!(sheet.columns[0].chunks.len(), 3);
        assert!(sheet.columns[0].sparse_chunks.is_empty());
        let lens: Vec<usize> = sheet.columns[0]
            .chunks
            .iter()
            .map(|ch| ch.type_tag.len())
            .collect();
        assert_eq!(lens, vec![4, 4, 4]);
        assert_eq!(sheet.get_cell_value(0, 0), LiteralValue::Number(1.0));
        assert_eq!(sheet.get_cell_value(5, 0), LiteralValue::Number(11.0));
        assert_eq!(sheet.get_cell_value(10, 0), LiteralValue::Number(22.0));

        // Appending chunk 3 extends the dense prefix cleanly while neighbor columns remain lazy.
        sheet
            .ensure_column_chunk_mut(0, 3)
            .unwrap()
            .overlay
            .set(1, OverlayValue::Number(33.0));
        assert_eq!(sheet.columns[0].chunks.len(), 4);
        assert!(sheet.columns[0].sparse_chunks.is_empty());
        assert_eq!(sheet.columns[0].chunks[3].type_tag.len(), 2);
        assert_eq!(sheet.get_cell_value(13, 0), LiteralValue::Number(33.0));
        for col in &sheet.columns[1..] {
            assert_eq!(col.total_chunk_count(), 0);
        }
    }

    #[test]
    fn overlay_replace_point_is_in_place_and_never_inserts_or_folds() {
        let mut ov = Overlay::new();
        // Create a dense fragment covering 0..64, then shadow 31 points (one below threshold 32).
        let frag = OverlayFragment::dense_range(
            0,
            (0..64).map(|i| OverlayValue::Number(i as f64)).collect(),
        )
        .unwrap();
        let _ = ov.apply_fragment(frag);
        for off in 0..31 {
            let _ = ov.set_scalar(off, OverlayValue::Number((off + 100) as f64));
        }
        assert!(!ov.fold_due());
        assert_eq!(ov.fold_count(), 0);
        let before = ov.raw_snapshot();

        // Missing offset must refuse without mutating anything (not even epoch, format, or bytes).
        let epoch_before = ov.epoch;
        assert_eq!(
            ov.replace_point(40, OverlayValue::Number(999.0), Some(FormatId(7))),
            Err(NotReplaceable)
        );
        assert_eq!(ov.epoch, epoch_before);
        assert!(!ov.has_point(40));
        assert!(!ov.has_format_map());
        assert_eq!(ov.raw_snapshot(), before);

        // Replacing an existing shadowed point never increments shadowed, never folds, and round-trips cleanly.
        let (old_val, old_fmt, delta) = ov
            .replace_point(
                5,
                OverlayValue::Text(Arc::from("longer-text")),
                Some(FormatId(3)),
            )
            .expect("point exists");
        assert!(matches!(old_val, OverlayValue::Number(n) if n == 105.0));
        assert_eq!(old_fmt, None);
        assert!(delta > 0);
        assert!(ov.has_format_map());
        assert_eq!(ov.fold_count(), 0);
        assert!(!ov.fold_due());

        let (mid_val, mid_fmt, undo_delta) = ov
            .replace_point(5, old_val, old_fmt)
            .expect("point still exists");
        assert!(matches!(mid_val, OverlayValue::Text(_)));
        assert_eq!(mid_fmt, Some(FormatId(3)));
        assert_eq!(delta + undo_delta, 0);
        ov.drop_format_map_if_empty();
        assert!(!ov.has_format_map());
        assert_eq!(ov.raw_snapshot(), before);
    }

    #[test]
    fn overlay_fold_counter_is_per_overlay_and_raw_snapshot_captures_fragment_encodings() {
        let mut a = Overlay::new();
        let mut b = Overlay::new();
        let _ = a.apply_fragment(
            OverlayFragment::run_range(0, vec![OverlayValue::Number(1.0); 40]).unwrap(),
        );
        let _ = b.apply_fragment(
            OverlayFragment::sparse_offsets(vec![
                (0, OverlayValue::Number(1.0)),
                (10, OverlayValue::Boolean(true)),
            ])
            .unwrap(),
        );
        // Trigger a fold on `a` (32 shadowed points).
        for off in 0..32 {
            let _ = a.set_scalar(off, OverlayValue::Number((off + 10) as f64));
        }
        assert_eq!(a.fold_count(), 1);
        assert_eq!(b.fold_count(), 0);

        let snap_a = a.raw_snapshot();
        let snap_b = b.raw_snapshot();
        assert_eq!(snap_a.fold_count, 1);
        assert_eq!(snap_b.fold_count, 0);
        assert!(matches!(
            snap_a.fragments[0].encoding,
            RawFragmentEncoding::RunRange {
                start: 0,
                len: 40,
                ..
            }
        ));
        assert!(matches!(
            snap_b.fragments[0].encoding,
            RawFragmentEncoding::SparseOffsets { ref offsets, .. } if offsets == &[0, 10]
        ));
    }
}

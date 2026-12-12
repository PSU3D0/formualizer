//! Merges a partial overlay onto a base lane.
//!
//! An edited column usually has a few overlaid cells over a long base lane
//! (the overlay is compacted once it grows), so the merges here copy the base
//! buffers once and write only the overlaid cells: a `memcpy` of the lane plus
//! O(overlaid cells), with no per-row builders.
//!
//! A cell may be set more than once, lower layer first; the last value wins.
//! An overlaid cell with no value in the lane (text over a numeric lane) is
//! null.

use std::borrow::Cow;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::types::ArrowPrimitiveType;
use arrow_array::{Array, BooleanArray, PrimitiveArray, StringArray};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, OffsetBuffer, ScalarBuffer};

/// The overlaid cells of one lane, by offset from the start of the lane.
pub(super) trait LanePatch<V> {
    fn set(&mut self, idx: usize, value: Option<V>);
}

/// A lane's validity, copied from the base. An all-valid lane needs a bitmap
/// only once a cell is null.
struct Validity {
    len: usize,
    bits: Option<BooleanBufferBuilder>,
}

impl Validity {
    fn new(len: usize, nulls: Option<&NullBuffer>) -> Self {
        let bits = nulls.map(|nulls| {
            let mut bits = BooleanBufferBuilder::new(len);
            bits.append_buffer(nulls.inner());
            bits
        });
        Self { len, bits }
    }

    #[inline]
    fn set(&mut self, idx: usize, valid: bool) {
        if let Some(bits) = self.bits.as_mut() {
            bits.set_bit(idx, valid);
        } else if !valid {
            let mut bits = BooleanBufferBuilder::new(self.len);
            bits.append_n(self.len, true);
            bits.set_bit(idx, false);
            self.bits = Some(bits);
        }
    }

    fn finish(self) -> Option<NullBuffer> {
        self.bits
            .map(|mut bits| NullBuffer::new(bits.finish()))
            .filter(|nulls| nulls.null_count() > 0)
    }
}

pub(super) struct PrimitivePatch<T: ArrowPrimitiveType> {
    values: Vec<T::Native>,
    validity: Validity,
}

impl<T: ArrowPrimitiveType> PrimitivePatch<T> {
    pub(super) fn new(base: &PrimitiveArray<T>) -> Self {
        Self {
            values: base.values().to_vec(),
            validity: Validity::new(base.len(), base.nulls()),
        }
    }

    pub(super) fn finish(self) -> Arc<PrimitiveArray<T>> {
        Arc::new(PrimitiveArray::new(
            self.values.into(),
            self.validity.finish(),
        ))
    }
}

impl<T: ArrowPrimitiveType> LanePatch<T::Native> for PrimitivePatch<T> {
    #[inline]
    fn set(&mut self, idx: usize, value: Option<T::Native>) {
        if let Some(slot) = self.values.get_mut(idx) {
            *slot = value.unwrap_or_default();
            self.validity.set(idx, value.is_some());
        }
    }
}

pub(super) struct BooleanPatch {
    values: BooleanBufferBuilder,
    validity: Validity,
}

impl BooleanPatch {
    pub(super) fn new(base: &BooleanArray) -> Self {
        let mut values = BooleanBufferBuilder::new(base.len());
        values.append_buffer(base.values());
        Self {
            values,
            validity: Validity::new(base.len(), base.nulls()),
        }
    }

    pub(super) fn finish(mut self) -> Arc<BooleanArray> {
        Arc::new(BooleanArray::new(
            self.values.finish(),
            self.validity.finish(),
        ))
    }
}

impl LanePatch<bool> for BooleanPatch {
    #[inline]
    fn set(&mut self, idx: usize, value: Option<bool>) {
        if idx < self.values.len() {
            self.values.set_bit(idx, value.unwrap_or_default());
            self.validity.set(idx, value.is_some());
        }
    }
}

/// Text has no fixed-width slot to write in place: the overlaid cells are
/// collected, then spliced between the byte runs of the base.
#[derive(Default)]
pub(super) struct TextPatch<'a> {
    cells: Vec<(usize, Option<Cow<'a, str>>)>,
}

impl<'a> LanePatch<Cow<'a, str>> for TextPatch<'a> {
    #[inline]
    fn set(&mut self, idx: usize, value: Option<Cow<'a, str>>) {
        self.cells.push((idx, value));
    }
}

impl TextPatch<'_> {
    pub(super) fn finish(mut self, base: &StringArray) -> Arc<StringArray> {
        // Stable, so the last value set for a cell is the last of its run.
        self.cells.sort_by_key(|(idx, _)| *idx);
        self.cells.dedup_by(|later, kept| {
            let same = later.0 == kept.0;
            if same {
                kept.1 = later.1.take();
            }
            same
        });

        let mut out = TextSplice::new(base);
        for (idx, value) in &self.cells {
            if *idx >= base.len() {
                break;
            }
            out.copy_base(out.next_row..*idx);
            out.push(value.as_deref());
        }
        out.copy_base(out.next_row..base.len());
        Arc::new(out.finish())
    }
}

/// A text lane under construction, filled in row order.
struct TextSplice<'b> {
    base: &'b StringArray,
    bytes: Vec<u8>,
    offsets: Vec<i32>,
    validity: Validity,
    next_row: usize,
}

impl<'b> TextSplice<'b> {
    fn new(base: &'b StringArray) -> Self {
        let offsets = base.value_offsets();
        // Only the bytes of these rows: `base` may be a slice of a larger lane.
        let live = match (offsets.first(), offsets.last()) {
            (Some(first), Some(last)) => last.abs_diff(*first) as usize,
            _ => 0,
        };
        let mut out = Vec::with_capacity(base.len().saturating_add(1));
        out.push(0);
        Self {
            base,
            bytes: Vec::with_capacity(live),
            offsets: out,
            validity: Validity::new(base.len(), base.nulls()),
            next_row: 0,
        }
    }

    /// Length so far as an offset. Every offset is at most the length, so
    /// checking the length bounds them all.
    fn end(&self) -> i32 {
        i32::try_from(self.bytes.len()).expect("text lane exceeds i32 offsets")
    }

    /// Copy `rows` of the base (starting at `next_row`) as one byte run.
    fn copy_base(&mut self, rows: Range<usize>) {
        debug_assert_eq!(rows.start, self.next_row);
        if rows.is_empty() {
            return;
        }
        let offsets = &self.base.value_offsets()[rows.start..=rows.end];
        let (first, last) = (offsets[0], offsets[rows.len()]);
        let start = self.end();
        self.bytes
            .extend_from_slice(&self.base.value_data()[first as usize..last as usize]);
        self.end();
        self.offsets
            .extend(offsets[1..].iter().map(|offset| offset - first + start));
        self.next_row = rows.end;
    }

    /// Append an overlaid cell in place of the next base row.
    fn push(&mut self, value: Option<&str>) {
        self.bytes
            .extend_from_slice(value.unwrap_or_default().as_bytes());
        self.offsets.push(self.end());
        self.validity.set(self.next_row, value.is_some());
        self.next_row += 1;
    }

    fn finish(self) -> StringArray {
        StringArray::new(
            OffsetBuffer::new(ScalarBuffer::from(self.offsets)),
            self.bytes.into(),
            self.validity.finish(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Float64Array;

    fn text<'a>(value: &'a str) -> Option<Cow<'a, str>> {
        Some(Cow::Borrowed(value))
    }

    #[test]
    fn the_last_value_set_for_a_cell_wins_in_every_lane() {
        let mut patch = PrimitivePatch::new(&Float64Array::from(vec![Some(1.0), None, Some(3.0)]));
        patch.set(0, None);
        patch.set(1, None);
        patch.set(1, Some(2.0));
        patch.set(3, Some(9.0)); // past the lane
        assert_eq!(
            patch.finish().as_ref(),
            &Float64Array::from(vec![None, Some(2.0), Some(3.0)])
        );

        let mut patch = BooleanPatch::new(&BooleanArray::from(vec![Some(true), None, Some(false)]));
        patch.set(0, None);
        patch.set(1, Some(false));
        patch.set(1, Some(true));
        patch.set(3, Some(true));
        assert_eq!(
            patch.finish().as_ref(),
            &BooleanArray::from(vec![None, Some(true), Some(false)])
        );

        let mut patch = TextPatch::default();
        patch.set(2, text("lower"));
        patch.set(0, text("first"));
        patch.set(2, None);
        patch.set(1, None);
        patch.set(1, text("ü"));
        patch.set(3, text("past the lane"));
        assert_eq!(
            patch
                .finish(&StringArray::from(vec![Some("a"), None, Some("c")]))
                .as_ref(),
            &StringArray::from(vec![Some("first"), Some("ü"), None])
        );
    }

    #[test]
    fn null_buffers_are_dropped_once_every_cell_is_valid() {
        let mut patch = PrimitivePatch::new(&Float64Array::from(vec![None, Some(2.0)]));
        patch.set(0, Some(1.0));
        assert!(patch.finish().nulls().is_none());
    }

    #[test]
    fn text_runs_of_a_sliced_lane_are_copied_between_cells() {
        let big = "x".repeat(64 * 1024);
        let lane = StringArray::from(vec![
            Some(big.as_str()),
            Some("alpha"),
            None,
            Some("五"),
            Some(""),
            Some("zeta"),
            Some(big.as_str()),
        ]);
        let base = lane.slice(1, 5);
        assert_eq!(TextPatch::default().finish(&base).as_ref(), &base);

        let mut patch = TextPatch::default();
        patch.set(3, text("patched"));
        let out = patch.finish(&base);
        assert_eq!(
            out.as_ref(),
            &StringArray::from(vec![
                Some("alpha"),
                None,
                Some("五"),
                Some("patched"),
                Some("zeta"),
            ])
        );
        // Sized for the slice, not for the lane it was cut from.
        assert!(out.values().capacity() < 1024);
    }

    #[test]
    fn text_patch_of_an_empty_lane_is_empty() {
        let mut patch = TextPatch::default();
        patch.set(0, text("past the lane"));
        let empty = StringArray::from(Vec::<Option<&str>>::new());
        assert!(patch.finish(&empty).is_empty());
    }
}

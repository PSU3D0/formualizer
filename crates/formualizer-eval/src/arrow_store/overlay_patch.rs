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

use std::sync::Arc;

use arrow_array::types::ArrowPrimitiveType;
use arrow_array::{Array, BooleanArray, PrimitiveArray};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer};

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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Float64Array;

    #[test]
    fn the_last_value_set_for_a_cell_wins_in_primitive_and_boolean_lanes() {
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
    }

    #[test]
    fn null_buffers_are_dropped_once_every_cell_is_valid() {
        let mut patch = PrimitivePatch::new(&Float64Array::from(vec![None, Some(2.0)]));
        patch.set(0, Some(1.0));
        assert!(patch.finish().nulls().is_none());
    }
}

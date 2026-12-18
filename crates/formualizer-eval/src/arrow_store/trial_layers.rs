//! Trial points take precedence over the existing chunk overlays and base lanes.

use super::{
    Array, ArrayRef, BooleanArray, BooleanPatch, ColumnChunk, Float64Array, LanePatch, Overlay,
    OverlayCascade, OverlayScalar, OverlayValue, PrimitivePatch, StringArray, StringBuilder,
    UInt8Array,
};
use arrow_array::{PrimitiveArray, types::ArrowPrimitiveType};
use core::ops::Range;
use std::sync::Arc;

pub(crate) struct ChunkLayers<'a> {
    cascade: OverlayCascade<'a>,
    trial: Option<&'a Overlay>,
}

impl<'a> ChunkLayers<'a> {
    #[inline]
    pub(crate) fn new(chunk: &'a ColumnChunk, trial: Option<&'a Overlay>) -> Self {
        Self {
            cascade: OverlayCascade::new(&chunk.overlay, &chunk.computed_overlay),
            trial,
        }
    }

    #[inline]
    pub(crate) fn get_scalar(&self, off: usize) -> Option<OverlayScalar<'a>> {
        self.trial
            .and_then(|trial| trial.get_scalar(off))
            .or_else(|| self.cascade.get_scalar(off))
    }

    #[inline]
    pub(crate) fn has_any_in_range(&self, range: Range<usize>) -> bool {
        self.trial_in(&range).is_some() || self.cascade.has_any_in_range(range)
    }

    #[inline]
    fn trial_in(&self, range: &Range<usize>) -> Option<&'a Overlay> {
        self.trial
            .filter(|trial| trial.has_any_in_range(range.clone()))
    }

    fn patch_primitive<T: ArrowPrimitiveType>(
        &self,
        lower: Arc<PrimitiveArray<T>>,
        range: Range<usize>,
        value: impl Fn(&OverlayValue) -> Option<T::Native>,
    ) -> Arc<PrimitiveArray<T>> {
        let Some(trial) = self.trial_in(&range) else {
            return lower;
        };
        let mut patch = PrimitivePatch::new(&lower);
        let start = range.start;
        trial.for_each_point_in_range(range, |off, point| patch.set(off - start, value(point)));
        patch.finish()
    }

    #[inline]
    pub(crate) fn select_numbers(
        &self,
        range: Range<usize>,
        base: &Float64Array,
    ) -> Arc<Float64Array> {
        self.patch_primitive(
            self.cascade.select_numbers(range.clone(), base),
            range,
            OverlayValue::numeric_lane_value,
        )
    }

    #[inline]
    pub(crate) fn select_errors(&self, range: Range<usize>, base: &UInt8Array) -> Arc<UInt8Array> {
        self.patch_primitive(
            self.cascade.select_errors(range.clone(), base),
            range,
            OverlayValue::error_lane_value,
        )
    }

    #[inline]
    pub(crate) fn select_type_tags(
        &self,
        range: Range<usize>,
        base: &UInt8Array,
    ) -> Arc<UInt8Array> {
        self.patch_primitive(
            self.cascade.select_type_tags(range.clone(), base),
            range,
            |v| Some(v.type_tag() as u8),
        )
    }

    #[inline]
    pub(crate) fn select_booleans(
        &self,
        range: Range<usize>,
        base: &BooleanArray,
    ) -> Arc<BooleanArray> {
        let lower = self.cascade.select_booleans(range.clone(), base);
        let Some(trial) = self.trial_in(&range) else {
            return lower;
        };
        let mut patch = BooleanPatch::new(&lower);
        let start = range.start;
        trial.for_each_point_in_range(range, |off, point| {
            patch.set(off - start, point.boolean_lane_value());
        });
        patch.finish()
    }

    #[inline]
    pub(crate) fn select_text(&self, range: Range<usize>, base: &StringArray) -> ArrayRef {
        let lower = self.cascade.select_text(range.clone(), base);
        let Some(trial) = self.trial_in(&range) else {
            return lower;
        };
        Arc::new(Self::patch_text(
            lower
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("text lane"),
            trial,
            range,
            false,
        ))
    }

    #[inline]
    pub(crate) fn select_lowered_text(
        &self,
        range: Range<usize>,
        base: &StringArray,
    ) -> Arc<StringArray> {
        let lower = self.cascade.select_lowered_text(range.clone(), base);
        let Some(trial) = self.trial_in(&range) else {
            return lower;
        };
        Arc::new(Self::patch_text(&lower, trial, range, true))
    }

    fn patch_text(
        lower: &StringArray,
        trial: &Overlay,
        range: Range<usize>,
        lowered: bool,
    ) -> StringArray {
        let offsets = lower.value_offsets();
        let bytes = (offsets[lower.len()] - offsets[0]) as usize;
        let mut out = StringBuilder::with_capacity(lower.len(), bytes);
        for (index, off) in range.enumerate() {
            if let Some(point) = trial.get_scalar(off) {
                if lowered {
                    out.append_option(point.lowered_text_value());
                } else {
                    out.append_option(point.text_lane_value());
                }
            } else if lower.is_valid(index) {
                out.append_value(lower.value(index));
            } else {
                out.append_null();
            }
        }
        out.finish()
    }
}

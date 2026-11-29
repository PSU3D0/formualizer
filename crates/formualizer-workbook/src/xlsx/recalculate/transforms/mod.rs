//! Evaluation-only formula text transformations.
//! Source marks and text remain immutable; publication always patches original bytes.
pub(in crate::xlsx) mod legacy;
pub(super) mod source_errors;
pub(in crate::xlsx) mod tables;

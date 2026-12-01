//! Enum and `bool` arguments cross the C ABI as integers. A value the header
//! does not declare is reported through `fz_status`; nothing is read as a Rust
//! `enum` or `bool` before it is checked.
use formualizer_cffi::*;
use std::ffi::CString;

fn error_of(status: &mut fz_status) -> String {
    assert_eq!(status.code, fz_status_code::FZ_STATUS_ERROR);
    let buffer = std::mem::replace(&mut status.error, fz_buffer::empty());
    let text =
        String::from_utf8(unsafe { std::slice::from_raw_parts(buffer.data, buffer.len) }.to_vec())
            .unwrap();
    unsafe { fz_buffer_free(buffer) };
    text
}

/// The C signatures, with every enum and `bool` as the integer C passes.
mod raw {
    use formualizer_cffi::{fz_buffer, fz_status, fz_workbook_h};
    use std::ffi::c_char;

    #[repr(C)]
    pub struct ParseOptions {
        pub include_spans: u8,
        pub dialect: u32,
    }
    unsafe extern "C" {
        pub fn fz_parse_tokenize(
            formula: *const c_char,
            options: ParseOptions,
            format: u32,
            status: *mut fz_status,
        ) -> fz_buffer;
        pub fn fz_parse_canonical_formula(
            formula: *const c_char,
            dialect: u32,
            status: *mut fz_status,
        ) -> fz_buffer;
        pub fn fz_common_parse_range_a1(
            range: *const c_char,
            format: u32,
            status: *mut fz_status,
        ) -> fz_buffer;
        pub fn fz_workbook_sheet_names(
            wb: fz_workbook_h,
            format: u32,
            status: *mut fz_status,
        ) -> fz_buffer;
        pub fn fz_workbook_open_xlsx_with_span_evaluation(
            path: *const c_char,
            span_evaluation: u8,
            status: *mut fz_status,
        ) -> fz_workbook_h;
    }
}

#[test]
fn undeclared_enum_and_bool_values_are_error_statuses() {
    let formula = CString::new("=1+1").unwrap();
    let range = CString::new("A1:B2").unwrap();
    let mut status = fz_status::ok();
    let options = |include_spans, dialect| raw::ParseOptions {
        include_spans,
        dialect,
    };
    unsafe {
        for format in [2u32, 7, u32::MAX] {
            let out = raw::fz_parse_tokenize(formula.as_ptr(), options(0, 0), format, &mut status);
            assert!(out.data.is_null());
            assert!(error_of(&mut status).contains("invalid fz_encoding_format"));
            let out = raw::fz_common_parse_range_a1(range.as_ptr(), format, &mut status);
            assert!(out.data.is_null());
            assert!(error_of(&mut status).contains("invalid fz_encoding_format"));
            let wb = fz_workbook_create(&mut status);
            let out = raw::fz_workbook_sheet_names(wb, format, &mut status);
            assert!(out.data.is_null());
            assert!(error_of(&mut status).contains("invalid fz_encoding_format"));
            fz_workbook_free(wb);
        }
        for dialect in [2u32, 9, u32::MAX] {
            let out = raw::fz_parse_tokenize(formula.as_ptr(), options(0, dialect), 0, &mut status);
            assert!(out.data.is_null());
            assert!(error_of(&mut status).contains("invalid fz_formula_dialect"));
            let out = raw::fz_parse_canonical_formula(formula.as_ptr(), dialect, &mut status);
            assert!(out.data.is_null());
            assert!(error_of(&mut status).contains("invalid fz_formula_dialect"));
        }
        for flag in [2u8, 0x80, u8::MAX] {
            let out = raw::fz_parse_tokenize(formula.as_ptr(), options(flag, 0), 0, &mut status);
            assert!(out.data.is_null());
            assert!(error_of(&mut status).contains("include_spans"));
            let path = CString::new("does-not-exist.xlsx").unwrap();
            let wb =
                raw::fz_workbook_open_xlsx_with_span_evaluation(path.as_ptr(), flag, &mut status);
            assert!(wb.0.is_null());
            assert!(error_of(&mut status).contains("span_evaluation"));
        }
        // The declared values still work through the integer signatures.
        for (flag, dialect, format) in [(0u8, 0u32, 0u32), (1, 1, 1)] {
            let out = raw::fz_parse_tokenize(
                formula.as_ptr(),
                options(flag, dialect),
                format,
                &mut status,
            );
            assert_eq!(status.code, fz_status_code::FZ_STATUS_OK);
            assert!(out.len > 0);
            fz_buffer_free(out);
        }
    }
}

use formualizer::common::error::{
    ErrorContext, ExcelError as RustExcelError, ExcelErrorExtra, ExcelErrorKind,
};
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::PyDict;
#[cfg(not(target_os = "emscripten"))]
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

// Create custom exception types
pyo3::create_exception!(formualizer, CalculationDeferred, PyException);
pyo3::create_exception!(formualizer, TokenizerError, PyException);
pyo3::create_exception!(formualizer, ParserError, PyException);
pyo3::create_exception!(formualizer, FormualizerHostError, PyException);
// Raised when evaluating a cell returns an Excel error value
pyo3::create_exception!(formualizer, ExcelEvaluationError, PyException);
pyo3::create_exception!(formualizer, RecalcJobError, PyException);
pyo3::create_exception!(formualizer, NoActiveJobError, RecalcJobError);
pyo3::create_exception!(formualizer, RecalcAlreadyPendingError, RecalcJobError);
pyo3::create_exception!(formualizer, EnginePoisonedError, RecalcJobError);
pyo3::create_exception!(formualizer, RecalcJobActiveError, ExcelEvaluationError);
pyo3::create_exception!(formualizer, InspectionError, PyException);
pyo3::create_exception!(formualizer, SheetNotFoundError, InspectionError);
pyo3::create_exception!(formualizer, InvalidInspectionAddressError, InspectionError);
pyo3::create_exception!(formualizer, InvalidInspectionOptionsError, InspectionError);
pyo3::create_exception!(
    formualizer,
    DependencyStateUnavailableError,
    InspectionError
);
pyo3::create_exception!(
    formualizer,
    InspectionRevisionMismatchError,
    InspectionError
);
pyo3::create_exception!(
    formualizer,
    InspectionResourceExhaustedError,
    InspectionError
);

type PyObject = pyo3::Py<pyo3::PyAny>;

fn error_context_to_py(py: Python<'_>, context: &ErrorContext) -> PyObject {
    let dict = PyDict::new(py);
    let _ = dict.set_item("row", context.row);
    let _ = dict.set_item("col", context.col);
    let _ = dict.set_item("origin_row", context.origin_row);
    let _ = dict.set_item("origin_col", context.origin_col);
    let _ = dict.set_item("origin_sheet", &context.origin_sheet);
    dict.into_any().unbind()
}

pub(crate) fn error_extra_to_py(py: Python<'_>, extra: &ExcelErrorExtra) -> Option<PyObject> {
    let dict = PyDict::new(py);
    match extra {
        ExcelErrorExtra::None => return None,
        ExcelErrorExtra::Spill {
            expected_rows,
            expected_cols,
        } => {
            let _ = dict.set_item("expected_rows", expected_rows);
            let _ = dict.set_item("expected_cols", expected_cols);
        }
        ExcelErrorExtra::Resource { detail } => {
            let _ = dict.set_item("resource_reason", detail.reason.as_str());
            let _ = dict.set_item("limit", detail.limit);
            let _ = dict.set_item("observed", detail.observed);
            let _ = dict.set_item("request_id", detail.request_id);
        }
        ExcelErrorExtra::PreparationStale { reason } => {
            let _ = dict.set_item("preparation_stale_reason", reason.as_str());
        }
        ExcelErrorExtra::FunctionPanicked { function, message } => {
            let _ = dict.set_item("kind", "FunctionPanicked");
            let _ = dict.set_item("function", function);
            let _ = dict.set_item("message", message);
        }
        ExcelErrorExtra::RecalcJobActive => {
            let _ = dict.set_item("kind", "RecalcJobActive");
        }
        ExcelErrorExtra::EnginePoisoned => {
            let _ = dict.set_item("kind", "EnginePoisoned");
        }
        ExcelErrorExtra::PlanStale { reason } => {
            let _ = dict.set_item("plan_stale_reason", reason.as_str());
        }
        _ => return None,
    }
    Some(dict.into_any().unbind())
}

/// Map a canonical engine error to the Python evaluation exception without
/// flattening its structured Excel-domain fields.
pub(crate) fn excel_error_to_pyerr(error: RustExcelError) -> PyErr {
    let pyerr = match error.extra() {
        ExcelErrorExtra::RecalcJobActive => RecalcJobActiveError::new_err(error.to_string()),
        ExcelErrorExtra::EnginePoisoned => EnginePoisonedError::new_err(error.to_string()),
        _ => ExcelEvaluationError::new_err(error.to_string()),
    };
    Python::attach(|py| {
        let value = pyerr.value(py);
        let kind = format!("{:?}", error.kind);
        let _ = value.setattr("kind", &kind);
        let _ = value.setattr("excel_kind", kind);
        let _ = value.setattr("message", error.message().map(str::to_owned));
        let _ = value.setattr("excel_message", error.message().map(str::to_owned));

        let context = error
            .context()
            .map(|context| error_context_to_py(py, context));
        let _ = value.setattr("context", context);
        if let Some(context) = error.context() {
            let _ = value.setattr("row", context.row);
            let _ = value.setattr("col", context.col);
            let _ = value.setattr("origin_row", context.origin_row);
            let _ = value.setattr("origin_col", context.origin_col);
            let _ = value.setattr("origin_sheet", &context.origin_sheet);
        }

        let extra = error_extra_to_py(py, error.extra());
        let _ = value.setattr("extra", extra.as_ref().map(|extra| extra.bind(py)));
        if let ExcelErrorExtra::Resource { detail } = error.extra() {
            let _ = value.setattr("resource_reason", detail.reason.as_str());
            let _ = value.setattr("limit", detail.limit);
            let _ = value.setattr("observed", detail.observed);
            let _ = value.setattr("request_id", detail.request_id);
        }
        if let ExcelErrorExtra::PreparationStale { reason } = error.extra() {
            let _ = value.setattr("preparation_stale_reason", reason.as_str());
        }
        if let ExcelErrorExtra::PlanStale { reason } = error.extra() {
            let _ = value.setattr("plan_stale_reason", reason.as_str());
        }
    });
    pyerr
}

pub(crate) fn workbook_error_to_pyerr(error: formualizer::workbook::IoError) -> PyErr {
    match error {
        formualizer::workbook::IoError::Engine(error) => excel_error_to_pyerr(error),
        formualizer::workbook::IoError::CalculationDeferred { reason, context } => {
            let error =
                CalculationDeferred::new_err(format!("Calculation deferred: {reason} ({context})"));
            Python::attach(|py| {
                let value = error.value(py);
                let _ = value.setattr("kind", "CalculationDeferred");
                let _ = value.setattr("reason", format!("{reason:?}"));
                let _ = value.setattr("context", context);
            });
            error
        }
        formualizer::workbook::IoError::InvalidOptions { field, message } => {
            pyo3::exceptions::PyValueError::new_err(format!("{field}: {message}"))
        }
        other => PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(other.to_string()),
    }
}

/// Preserve the source-recalc OSError contract for package/output failures,
/// while retaining structured engine errors and typed calculation deferral.
pub(crate) fn recalculate_error_to_pyerr(error: formualizer::workbook::IoError) -> PyErr {
    use formualizer::workbook::IoError;
    match error {
        IoError::Engine(_)
        | IoError::CalculationDeferred { .. }
        | IoError::InvalidOptions { .. } => workbook_error_to_pyerr(error),
        other => pyo3::exceptions::PyIOError::new_err(format!("recalculate XLSX failed: {other}")),
    }
}

/// Errors of a source-preserving workbook's own methods. A state error (no
/// source attached, no completed full pass, a released source) is a
/// `RuntimeError` carrying the reason alone. With `io_action` set (opening
/// and saving) a refused package or a failed write is an `OSError`, as from
/// the one-shot recalculation; without it (cell edits) a refusal is the
/// `RuntimeError` `Workbook.set_value` raises for the same cell.
pub(crate) fn preserving_error_to_pyerr(
    io_action: Option<&str>,
    error: formualizer::workbook::IoError,
) -> PyErr {
    use formualizer::workbook::IoError;
    let (action, error) = match (io_action, error) {
        (_, IoError::Backend { backend, message }) if backend == "xlsx-preserving" => {
            return pyo3::exceptions::PyRuntimeError::new_err(message);
        }
        (Some(action), error) => (action, error),
        (None, error) => return workbook_error_to_pyerr(error),
    };
    match error {
        IoError::Engine(_)
        | IoError::CalculationDeferred { .. }
        | IoError::InvalidOptions { .. } => workbook_error_to_pyerr(error),
        // The workbook lock and the re-entrancy guard report through
        // `Backend` too; they stay the `RuntimeError` every method raises.
        IoError::Backend { ref backend, .. } if matches!(backend.as_str(), "lock" | "workbook") => {
            workbook_error_to_pyerr(error)
        }
        // The OS error keeps its errno and its Python subclass.
        IoError::Io(error) => error.into(),
        other => pyo3::exceptions::PyIOError::new_err(format!("{action} failed: {other}")),
    }
}

#[cfg(test)]
mod source_error_transport_tests {
    use super::*;
    use formualizer::workbook::{CalculationDeferredReason, IoError};

    #[test]
    fn source_deferral_cancel_resource_and_output_remain_distinct() {
        Python::initialize();
        Python::attach(|py| {
            let error = recalculate_error_to_pyerr(IoError::CalculationDeferred {
                reason: CalculationDeferredReason::KnownCoverageIncomplete,
                context: "S!A1".into(),
            });
            assert!(error.is_instance_of::<CalculationDeferred>(py));
            assert_eq!(
                error
                    .value(py)
                    .getattr("reason")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "KnownCoverageIncomplete"
            );
            assert_eq!(
                error
                    .value(py)
                    .getattr("context")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "S!A1"
            );
            let cancelled = recalculate_error_to_pyerr(IoError::Engine(RustExcelError::new(
                ExcelErrorKind::Cancelled,
            )));
            assert!(cancelled.is_instance_of::<ExcelEvaluationError>(py));
            assert_eq!(
                cancelled
                    .value(py)
                    .getattr("kind")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "Cancelled"
            );
            use formualizer::common::error::{ResourceExhaustionDetail, ResourceExhaustionReason};
            for reason in [
                ResourceExhaustionReason::OperationEvidenceRoots,
                ResourceExhaustionReason::OperationEvidenceTextBytes,
                ResourceExhaustionReason::WorkUnits,
                ResourceExhaustionReason::DependencyClosureOutputItems,
                ResourceExhaustionReason::ScratchMemory,
            ] {
                let mut resource = RustExcelError::new(ExcelErrorKind::Calc);
                resource.set_extra(ExcelErrorExtra::Resource {
                    detail: Box::new(ResourceExhaustionDetail {
                        reason,
                        limit: 0,
                        observed: u64::MAX,
                        request_id: Some(17),
                    }),
                });
                let resource = recalculate_error_to_pyerr(IoError::Engine(resource));
                assert!(resource.is_instance_of::<ExcelEvaluationError>(py));
                let value = resource.value(py);
                assert_eq!(
                    value
                        .getattr("resource_reason")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    reason.as_str()
                );
                assert_eq!(
                    value.getattr("observed").unwrap().extract::<u64>().unwrap(),
                    u64::MAX
                );
                assert_eq!(
                    value
                        .getattr("request_id")
                        .unwrap()
                        .extract::<u64>()
                        .unwrap(),
                    17
                );
            }
            let output =
                recalculate_error_to_pyerr(IoError::Io(std::io::Error::other("output failed")));
            assert!(output.is_instance_of::<pyo3::exceptions::PyIOError>(py));
            assert!(!output.is_instance_of::<CalculationDeferred>(py));
        });
    }
}

fn inspection_error_with_code<T>(message: impl Into<String>, code: &str) -> PyErr
where
    T: pyo3::PyTypeInfo,
{
    let pyerr = PyErr::new::<T, _>(message.into());
    Python::attach(|py| {
        let value = pyerr.value(py);
        let _ = value.setattr("code", code);
    });
    pyerr
}

pub(crate) fn invalid_inspection_address(message: impl Into<String>) -> PyErr {
    inspection_error_with_code::<InvalidInspectionAddressError>(message, "invalid_address")
}

pub(crate) fn unknown_inspection_variant(name: &str) -> PyErr {
    inspection_error_with_code::<InspectionError>(
        format!("unknown inspection variant: {name}"),
        "unknown_variant",
    )
}

/// Convert engine inspection failures into a stable, distinguishable exception
/// hierarchy. Every exception also carries a short `code` attribute.
pub(crate) fn inspect_error_to_pyerr(
    error: formualizer::eval::engine::inspect::InspectError,
) -> PyErr {
    use formualizer::eval::engine::inspect::InspectError;

    let (pyerr, code) = match &error {
        InspectError::SheetNotFound { .. } => (
            SheetNotFoundError::new_err(error.to_string()),
            "sheet_not_found",
        ),
        InspectError::InvalidAddress { .. } => (
            InvalidInspectionAddressError::new_err(error.to_string()),
            "invalid_address",
        ),
        InspectError::InvalidOptions { .. } => (
            InvalidInspectionOptionsError::new_err(error.to_string()),
            "invalid_options",
        ),
        InspectError::DependencyStateUnavailable { .. } => (
            DependencyStateUnavailableError::new_err(error.to_string()),
            "dependency_state_unavailable",
        ),
        InspectError::RevisionMismatch { .. } => (
            InspectionRevisionMismatchError::new_err(error.to_string()),
            "revision_mismatch",
        ),
        InspectError::ResourceExhausted { .. } => (
            InspectionResourceExhaustedError::new_err(error.to_string()),
            "resource_exhausted",
        ),
        _ => (InspectionError::new_err(error.to_string()), "unknown"),
    };
    Python::attach(|py| {
        let _ = pyerr.value(py).setattr("code", code);
        if let InspectError::SheetNotFound { sheet } = &error {
            let _ = pyerr.value(py).setattr("sheet", sheet);
        }
        if let InspectError::RevisionMismatch { expected, actual } = &error {
            let _ = pyerr
                .value(py)
                .setattr("expected", crate::inspect::PyStateStamp::from(*expected));
            let _ = pyerr
                .value(py)
                .setattr("actual", crate::inspect::PyStateStamp::from(*actual));
        }
    });
    pyerr
}

// Helper functions to create errors with position information
impl TokenizerError {
    pub fn new_with_pos(message: String, pos: Option<usize>) -> PyErr {
        let error_msg = if let Some(p) = pos {
            format!("TokenizerError at position {p}: {message}")
        } else {
            format!("TokenizerError: {message}")
        };
        PyErr::new::<TokenizerError, _>(error_msg)
    }
}

impl ParserError {
    pub fn new_with_pos(message: String, pos: Option<usize>) -> PyErr {
        let error_msg = if let Some(p) = pos {
            format!("ParserError at position {p}: {message}")
        } else {
            format!("ParserError: {message}")
        };
        PyErr::new::<ParserError, _>(error_msg)
    }
}

/// Python representation of Excel domain errors
#[cfg_attr(not(target_os = "emscripten"), gen_stub_pyclass)]
#[pyclass(
    name = "ExcelError",
    module = "formualizer.formualizer_py",
    from_py_object
)]
#[derive(Clone, Debug)]
pub struct PyExcelError {
    pub(crate) inner: RustExcelError,
}

#[cfg_attr(not(target_os = "emscripten"), gen_stub_pymethods)]
#[pymethods]
impl PyExcelError {
    /// Create a new Excel error
    #[new]
    pub fn new(
        kind: &str,
        message: Option<String>,
        row: Option<u32>,
        col: Option<u32>,
        spill_rows: Option<u32>,
        spill_cols: Option<u32>,
    ) -> PyResult<Self> {
        let error_kind = match kind {
            "Div" | "Div0" => ExcelErrorKind::Div,
            "Ref" => ExcelErrorKind::Ref,
            "Name" => ExcelErrorKind::Name,
            "Value" => ExcelErrorKind::Value,
            "Num" => ExcelErrorKind::Num,
            "Null" => ExcelErrorKind::Null,
            "Na" => ExcelErrorKind::Na,
            "Spill" => ExcelErrorKind::Spill,
            "Calc" => ExcelErrorKind::Calc,
            "Circ" => ExcelErrorKind::Circ,
            "Cancelled" => ExcelErrorKind::Cancelled,
            "Error" => ExcelErrorKind::Error,
            "NImpl" => ExcelErrorKind::NImpl,
            _ => {
                return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
                    "Invalid error kind: {kind}"
                )));
            }
        };

        let context = if row.is_some() || col.is_some() {
            Some(ErrorContext {
                row,
                col,
                origin_row: None,
                origin_col: None,
                origin_sheet: None,
            })
        } else {
            None
        };

        let extra = if error_kind == ExcelErrorKind::Spill {
            if let (Some(rows), Some(cols)) = (spill_rows, spill_cols) {
                ExcelErrorExtra::Spill {
                    expected_rows: rows,
                    expected_cols: cols,
                }
            } else {
                ExcelErrorExtra::None
            }
        } else {
            ExcelErrorExtra::None
        };

        let mut inner = RustExcelError::new(error_kind).with_extra(extra);
        inner.set_message(message);
        inner.set_context(context);
        Ok(PyExcelError { inner })
    }

    /// Get the error kind
    #[getter]
    pub fn kind(&self) -> String {
        format!("{:?}", self.inner.kind)
    }

    /// Get the error message
    #[getter]
    pub fn message(&self) -> Option<String> {
        self.inner.message().map(str::to_owned)
    }

    /// Get error row (if set)
    #[getter]
    pub fn row(&self) -> Option<u32> {
        self.inner.context().and_then(|c| c.row)
    }

    /// Get error column (if set)
    #[getter]
    pub fn col(&self) -> Option<u32> {
        self.inner.context().and_then(|c| c.col)
    }

    /// Get extra error data
    #[getter]
    pub fn extra(&self, py: Python) -> Option<PyObject> {
        error_extra_to_py(py, self.inner.extra())
    }

    /// Check if this is a #DIV/0! error
    #[getter]
    pub fn is_div(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Div)
    }

    /// Check if this is a #REF! error
    #[getter]
    pub fn is_ref(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Ref)
    }

    /// Check if this is a #NAME? error
    #[getter]
    pub fn is_name(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Name)
    }

    /// Check if this is a #VALUE! error
    #[getter]
    pub fn is_value(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Value)
    }

    /// Check if this is a #NUM! error
    #[getter]
    pub fn is_num(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Num)
    }

    /// Check if this is a #NULL! error
    #[getter]
    pub fn is_null(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Null)
    }

    /// Check if this is a #N/A error
    #[getter]
    pub fn is_na(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Na)
    }

    /// Check if this is a #SPILL! error
    #[getter]
    pub fn is_spill(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Spill)
    }

    /// Check if this is a #CALC! error
    #[getter]
    pub fn is_calc(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Calc)
    }

    /// Check if this is a circular reference error
    #[getter]
    pub fn is_circ(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Circ)
    }

    /// Check if this is a cancellation error
    #[getter]
    pub fn is_cancelled(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Cancelled)
    }

    /// Check if this is a #ERROR! error
    #[getter]
    pub fn is_error(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::Error)
    }

    /// Check if this is a #N/IMPL! error
    #[getter]
    pub fn is_nimpl(&self) -> bool {
        matches!(self.inner.kind, ExcelErrorKind::NImpl)
    }

    fn __repr__(&self) -> String {
        if let Some(msg) = self.inner.message() {
            format!("ExcelError({:?}, {:?})", self.inner.kind, msg)
        } else {
            format!("ExcelError({:?})", self.inner.kind)
        }
    }

    fn __str__(&self) -> String {
        match self.inner.kind {
            ExcelErrorKind::Div => "#DIV/0!".to_string(),
            ExcelErrorKind::Ref => "#REF!".to_string(),
            ExcelErrorKind::Name => "#NAME?".to_string(),
            ExcelErrorKind::Value => "#VALUE!".to_string(),
            ExcelErrorKind::Num => "#NUM!".to_string(),
            ExcelErrorKind::Null => "#NULL!".to_string(),
            ExcelErrorKind::Na => "#N/A".to_string(),
            ExcelErrorKind::Spill => "#SPILL!".to_string(),
            ExcelErrorKind::Calc => "#CALC!".to_string(),
            ExcelErrorKind::Circ => "#CIRC!".to_string(),
            ExcelErrorKind::Cancelled => "#CANCELLED!".to_string(),
            ExcelErrorKind::Error => "#ERROR!".to_string(),
            ExcelErrorKind::NImpl => "#N/IMPL!".to_string(),
            _ => self.inner.kind.to_string(),
        }
    }
}

impl From<RustExcelError> for PyExcelError {
    fn from(error: RustExcelError) -> Self {
        PyExcelError { inner: error }
    }
}

pub(crate) fn recalc_error_to_pyerr(error: formualizer::eval::engine::RecalcJobError) -> PyErr {
    use formualizer::eval::engine::RecalcJobError as E;
    match error {
        E::NoActiveJob => NoActiveJobError::new_err(error.to_string()),
        E::AlreadyPending { explicit } => {
            let exc = RecalcAlreadyPendingError::new_err(error.to_string());
            Python::attach(|py| {
                let _ = exc.value(py).setattr("explicit", explicit);
            });
            exc
        }
        E::Poisoned => EnginePoisonedError::new_err(error.to_string()),
        E::Evaluation(e) => excel_error_to_pyerr(e),
        _ => RecalcJobError::new_err(error.to_string()),
    }
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("RecalcJobError", m.py().get_type::<RecalcJobError>())?;
    m.add("NoActiveJobError", m.py().get_type::<NoActiveJobError>())?;
    m.add(
        "RecalcAlreadyPendingError",
        m.py().get_type::<RecalcAlreadyPendingError>(),
    )?;
    m.add(
        "EnginePoisonedError",
        m.py().get_type::<EnginePoisonedError>(),
    )?;
    m.add(
        "RecalcJobActiveError",
        m.py().get_type::<RecalcJobActiveError>(),
    )?;
    m.add(
        "CalculationDeferred",
        m.py().get_type::<CalculationDeferred>(),
    )?;
    m.add("TokenizerError", m.py().get_type::<TokenizerError>())?;
    m.add("ParserError", m.py().get_type::<ParserError>())?;
    m.add(
        "FormualizerHostError",
        m.py().get_type::<FormualizerHostError>(),
    )?;
    m.add(
        "ExcelEvaluationError",
        m.py().get_type::<ExcelEvaluationError>(),
    )?;
    m.add("InspectionError", m.py().get_type::<InspectionError>())?;
    m.add(
        "SheetNotFoundError",
        m.py().get_type::<SheetNotFoundError>(),
    )?;
    m.add(
        "InvalidInspectionAddressError",
        m.py().get_type::<InvalidInspectionAddressError>(),
    )?;
    m.add(
        "InvalidInspectionOptionsError",
        m.py().get_type::<InvalidInspectionOptionsError>(),
    )?;
    m.add(
        "DependencyStateUnavailableError",
        m.py().get_type::<DependencyStateUnavailableError>(),
    )?;
    m.add(
        "InspectionRevisionMismatchError",
        m.py().get_type::<InspectionRevisionMismatchError>(),
    )?;
    m.add(
        "InspectionResourceExhaustedError",
        m.py().get_type::<InspectionResourceExhaustedError>(),
    )?;
    m.add_class::<PyExcelError>()?;
    Ok(())
}

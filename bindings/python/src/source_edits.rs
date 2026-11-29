//! The `decide` step of `recalculate_xlsx_file`: a Python callable reads the
//! first evaluation through a short-lived view and returns cell edits.
use crate::value::literal_to_py;
use formualizer::workbook::{XlsxCellContent, XlsxCellEdit, XlsxRecalcView};
use pyo3::prelude::*;
use std::cell::Cell;
use std::rc::Rc;

/// The first evaluation's values, readable only while `decide` runs.
#[cfg_attr(not(target_os = "emscripten"), pyo3_stub_gen::derive::gen_stub_pyclass)]
#[pyclass(
    name = "SourceRecalcView",
    module = "formualizer.formualizer_py",
    unsendable
)]
pub struct PySourceRecalcView {
    view: *const XlsxRecalcView<'static>,
    alive: Rc<Cell<bool>>,
}

impl PySourceRecalcView {
    fn view(&self) -> PyResult<&XlsxRecalcView<'static>> {
        if !self.alive.get() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "the view is only valid while decide runs",
            ));
        }
        // SAFETY: `alive` is true only while the view `decide` was given is
        // on the stack of the call that created this object.
        Ok(unsafe { &*self.view })
    }
}

#[cfg_attr(
    not(target_os = "emscripten"),
    pyo3_stub_gen::derive::gen_stub_pymethods
)]
#[pymethods]
impl PySourceRecalcView {
    /// A cell's value (one-based row and column); `None` for a missing sheet.
    fn value(
        &self,
        py: Python<'_>,
        sheet: &str,
        row: u32,
        col: u32,
    ) -> PyResult<Option<Py<PyAny>>> {
        self.view()?
            .value(sheet, row, col)
            .map(|v| literal_to_py(py, &v))
            .transpose()
    }

    /// The value of the single cell a workbook-scoped name refers to.
    fn name(&self, py: Python<'_>, name: &str) -> PyResult<Option<Py<PyAny>>> {
        self.view()?
            .name_value(name)
            .map(|v| literal_to_py(py, &v))
            .transpose()
    }

    /// Worksheet names in workbook order.
    fn sheets(&self) -> PyResult<Vec<String>> {
        Ok(self.view()?.sheet_names().to_vec())
    }
}

/// Call `decide(view)` and read its edits: `(sheet, cell, kind, value)` with
/// `cell` an A1 address and `kind` one of `n` (number), `s` (text), `b`
/// (boolean), `f` (formula) or `e` (empty).
pub(crate) fn decide(
    callable: &Py<PyAny>,
    view: &XlsxRecalcView<'_>,
) -> PyResult<Vec<XlsxCellEdit>> {
    Python::attach(|py| {
        let alive = Rc::new(Cell::new(true));
        let object = Py::new(
            py,
            PySourceRecalcView {
                view: view as *const XlsxRecalcView<'_> as *const XlsxRecalcView<'static>,
                alive: alive.clone(),
            },
        )?;
        let returned = callable.call1(py, (object,));
        alive.set(false);
        let mut edits = Vec::new();
        for item in returned?.bind(py).try_iter()? {
            let (sheet, cell, kind, value): (String, String, String, Bound<'_, PyAny>) =
                item?.extract()?;
            let (row, col) = formualizer::common::coord::parse_a1_1based(&cell)
                .map(|(r, c, _, _)| (r, c))
                .map_err(|_| {
                    pyo3::exceptions::PyValueError::new_err(format!("bad cell address {cell:?}"))
                })?;
            let content = match kind.as_str() {
                "n" => XlsxCellContent::Number(match value.extract::<f64>() {
                    Ok(n) => n,
                    Err(_) => value.extract::<String>()?.trim().parse().map_err(|_| {
                        pyo3::exceptions::PyValueError::new_err(format!("bad number for {cell}"))
                    })?,
                }),
                "s" => XlsxCellContent::Text(value.extract()?),
                "b" => XlsxCellContent::Boolean(value.is_truthy()?),
                "f" => XlsxCellContent::Formula(value.extract()?),
                "e" => XlsxCellContent::Empty,
                other => {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "edit kind must be n, s, b, f or e, got {other:?}"
                    )));
                }
            };
            edits.push(XlsxCellEdit {
                sheet,
                row,
                col,
                content,
            });
        }
        Ok(edits)
    })
}

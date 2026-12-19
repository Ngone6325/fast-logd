#[cfg(not(PyPy))]
use std::ptr;

use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyString, PyTuple};

/// Read the exact Python caller line number via CPython C-API (`PyEval_GetFrame` + `PyFrame_GetBack`
/// + `PyFrame_GetLineNumber`), avoiding `sys._getframe` + `os.path.normcase` overhead (~30-80ns).
///
/// - `skip_frames == 0`: line number of the immediate Python frame invoking the Rust function.
/// - `skip_frames == 1`: caller of a 1-level Python wrapper (e.g. `FastLogger.info`).
#[cfg(not(PyPy))]
#[inline]
pub fn caller_lineno(_py: Python<'_>, skip_frames: usize) -> u32 {
    // SAFETY: Holding `Python<'_>` guarantees the GIL is held and CPython frame APIs are safe.
    unsafe {
        let cur = ffi::PyEval_GetFrame();
        if cur.is_null() {
            return 0;
        }
        if skip_frames == 0 {
            return ffi::PyFrame_GetLineNumber(cur).max(0) as u32;
        }

        let mut owned = ffi::PyFrame_GetBack(cur);
        for _ in 1..skip_frames {
            if owned.is_null() {
                return 0;
            }
            let next = ffi::PyFrame_GetBack(owned);
            ffi::Py_DECREF(owned as *mut ffi::PyObject);
            owned = next;
        }
        if owned.is_null() {
            return 0;
        }
        let lineno = ffi::PyFrame_GetLineNumber(owned).max(0) as u32;
        ffi::Py_DECREF(owned as *mut ffi::PyObject);
        lineno
    }
}

/// PyPy fallback using `sys._getframe(skip_frames).f_lineno`.
#[cfg(PyPy)]
#[inline]
pub fn caller_lineno(py: Python<'_>, skip_frames: usize) -> u32 {
    py.import("sys")
        .and_then(|sys| sys.getattr("_getframe"))
        .and_then(|getframe| getframe.call1((skip_frames,)))
        .and_then(|frame| frame.getattr("f_lineno"))
        .and_then(|lineno| lineno.extract::<u32>())
        .unwrap_or(0)
}

/// Read a string value from a Python `contextvars.ContextVar` directly via CPython C-API
/// (`PyContextVar_Get`), avoiding Python method dispatch when fetching trace IDs.
#[cfg(not(PyPy))]
#[inline]
pub fn read_contextvar_str(py: Python<'_>, ctx_var: Option<&Py<PyAny>>) -> String {
    let Some(var) = ctx_var else {
        return String::new();
    };
    // SAFETY: `var` is a valid Python object and GIL is held via `py`.
    unsafe {
        let mut out_ptr: *mut ffi::PyObject = ptr::null_mut();
        let rc = ffi::PyContextVar_Get(var.as_ptr(), ptr::null_mut(), &mut out_ptr);
        if rc != 0 {
            ffi::PyErr_Clear();
            return String::new();
        }
        if out_ptr.is_null() {
            return String::new();
        }
        let bound = Bound::from_owned_ptr(py, out_ptr);
        if let Ok(s) = bound.cast::<PyString>() {
            if let Ok(rs) = s.to_str() {
                return rs.to_string();
            }
        }
        bound
            .str()
            .ok()
            .and_then(|s| s.to_str().ok().map(str::to_string))
            .unwrap_or_default()
    }
}

/// PyPy fallback calling `ContextVar.get("")`.
#[cfg(PyPy)]
#[inline]
pub fn read_contextvar_str(py: Python<'_>, ctx_var: Option<&Py<PyAny>>) -> String {
    let Some(var) = ctx_var else {
        return String::new();
    };
    var.bind(py)
        .call_method1("get", ("",))
        .ok()
        .and_then(|val| val.str().ok())
        .and_then(|s| s.to_str().ok().map(str::to_string))
        .unwrap_or_default()
}

/// Format a stdlib `logging` message + `%`-style args cleanly inside CPython C-API,
/// matching `logging.LogRecord.getMessage()` semantics (including single-dict mapping args).
pub fn format_logging_message(
    py: Python<'_>,
    msg: &Bound<'_, PyAny>,
    args: Option<&Bound<'_, PyTuple>>,
) -> PyResult<String> {
    let msg_py_str = if let Ok(s) = msg.cast::<PyString>() {
        s.clone()
    } else {
        msg.str()?
    };

    let Some(args_tuple) = args else {
        return Ok(msg_py_str.to_str()?.to_string());
    };
    if args_tuple.is_empty() {
        return Ok(msg_py_str.to_str()?.to_string());
    }

    // Match stdlib `LogRecord.getMessage()`: single non-empty dict arg is unwrapped for `%(key)s`.
    let rhs_ptr = if args_tuple.len() == 1 {
        let first = args_tuple.get_item(0)?;
        if let Ok(dict) = first.cast::<PyDict>() {
            if !dict.is_empty() {
                dict.as_ptr()
            } else {
                args_tuple.as_ptr()
            }
        } else {
            args_tuple.as_ptr()
        }
    } else {
        args_tuple.as_ptr()
    };

    // SAFETY: Both pointers are valid Python objects and GIL is held.
    let formatted_ptr = unsafe { ffi::PyNumber_Remainder(msg_py_str.as_ptr(), rhs_ptr) };
    if formatted_ptr.is_null() {
        unsafe {
            ffi::PyErr_Clear();
        }
        return Ok(msg_py_str.to_str()?.to_string());
    }
    let formatted = unsafe { Bound::from_owned_ptr(py, formatted_ptr) };
    if let Ok(s) = formatted.cast::<PyString>() {
        return Ok(s.to_str()?.to_string());
    }
    Ok(formatted.str()?.to_str()?.to_string())
}

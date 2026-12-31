/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#![allow(unsafe_op_in_unsafe_fn)]

use hyperactor_telemetry::end_user_span;
use hyperactor_telemetry::sinks::perfetto::USER_TELEMETRY_PREFIX;
use hyperactor_telemetry::start_user_span;
use hyperactor_telemetry::trace_dispatcher::FieldValue;
use opentelemetry::global;
use opentelemetry::metrics;
use pyo3::prelude::*;
use pyo3::types::PyString;

use crate::proc::PyActorAddr;

/// Get the current span ID from the active span
#[pyfunction]
pub fn get_current_span_id() -> PyResult<u64> {
    Ok(tracing::Span::current().id().map_or(0, |id| id.into_u64()))
}

/// Log a message with the given metaata
#[pyfunction]
pub fn forward_to_tracing(py: Python, record: Py<PyAny>) -> PyResult<()> {
    let level: i32 = record.getattr(py, "levelno")?.extract(py)?;
    let tracing_level = match level {
        40 | 50 => tracing::Level::ERROR,
        30 => tracing::Level::WARN,
        10 => tracing::Level::DEBUG,
        _ => tracing::Level::INFO,
    };
    if !tracing::level_enabled!(tracing_level) {
        return Ok(());
    }
    let message = record.call_method0(py, "getMessage")?;
    let message: &str = message.extract(py)?;
    let lineno: i64 = record.getattr(py, "lineno")?.extract(py)?;
    let file = record.getattr(py, "filename")?;
    let file: &str = file.extract(py)?;
    let logger = record
        .getattr(py, "name")
        .ok()
        .and_then(|attr| attr.extract::<String>(py).ok());
    let record_actor_id = record
        .getattr(py, "actor_id")
        .ok()
        .and_then(|attr| attr.extract::<String>(py).ok());
    let stacktrace = format_record_exc_info(py, &record);

    // Enter the actor's recording span (if present) and read best-effort
    // actor identity independently so contexts without a recording span
    // (e.g., root-client / bootstrap) still attach actor_id and actor_name.
    // The span is entered synchronously for the duration of the tracing
    // emit only — no cross-contamination in shared-asyncio mode.
    let (_recording_guard, identity) = extract_actor_context(py);
    let (actor_id, actor_name) = match (record_actor_id, identity) {
        (Some(rec_id), Some((ctx_id, ctx_name))) if rec_id == ctx_id => {
            (Some(rec_id), Some(ctx_name))
        }
        (Some(rec_id), _) => (Some(rec_id), None),
        (None, Some((ctx_id, ctx_name))) => (Some(ctx_id), Some(ctx_name)),
        (None, None) => (None, None),
    };

    // `tracing::event!` requires a compile-time constant `Level` for its static callsite.
    macro_rules! emit_log {
        ($lvl:expr) => {
            tracing::event!(
                target: "log_events",
                $lvl,
                file = file,
                lineno = lineno,
                logger = logger.as_deref(),
                actor_id = actor_id.as_deref(),
                actor_name = actor_name.as_deref(),
                stacktrace = stacktrace.as_deref(),
                message,
            )
        };
    }

    match tracing_level {
        tracing::Level::ERROR => emit_log!(tracing::Level::ERROR),
        tracing::Level::WARN => emit_log!(tracing::Level::WARN),
        tracing::Level::DEBUG => emit_log!(tracing::Level::DEBUG),
        _ => emit_log!(tracing::Level::INFO),
    }
    Ok(())
}

fn format_record_exc_info(py: Python<'_>, record: &Py<PyAny>) -> Option<String> {
    let exc = record.getattr(py, "exc_info").ok()?;
    if exc.is_none(py) {
        return None;
    }
    let (exc_type, exc_val, tb): (Py<PyAny>, Py<PyAny>, Py<PyAny>) = exc.extract(py).ok()?;
    // `traceback.format_exception` formats `type(exc_val)` when `exc_val` is `None`
    // (producing `"NoneType: None\n"` for `(None, None, None)` or `(ExcType, None, None)`).
    if exc_val.is_none(py) {
        return None;
    }
    let formatted = py
        .import("traceback")
        .ok()?
        .call_method1("format_exception", (exc_type, exc_val, tb))
        .ok()?;
    let text: String = PyString::new(py, "")
        .call_method1("join", (formatted,))
        .ok()?
        .extract()
        .ok()?;
    (!text.is_empty()).then_some(text)
}

/// Look up the `_context` ContextVar in `monarch._src.actor.actor_mesh` and
/// downcast it to `PyContext`.
///
/// Checks `sys.modules` rather than importing so early log records cannot
/// trigger a recursive import of `actor_mesh`. Returns `None` on any failure —
/// missing module, absent context, or unexpected type. This function is called
/// from arbitrary Python logging contexts (import-time, client-side, non-actor
/// threads) and must never fail.
fn current_py_context(py: Python<'_>) -> Option<PyRef<'_, crate::context::PyContext>> {
    let sys = py.import("sys").ok()?;
    let modules = sys.getattr("modules").ok()?;
    let actor_mesh = modules.get_item("monarch._src.actor.actor_mesh").ok()?;
    let ctx_var = actor_mesh.getattr("_context").ok()?;
    let ctx_obj = ctx_var.call_method1("get", (py.None(),)).ok()?;
    if ctx_obj.is_none() {
        return None;
    }
    ctx_obj
        .extract::<PyRef<'_, crate::context::PyContext>>()
        .ok()
}

/// Extract the recording span and `(actor_id, actor_name)` independently from
/// the current Python actor context. Returns `(None, None)` on any failure —
/// missing module, absent context, or unexpected type.
fn extract_actor_context(
    py: Python<'_>,
) -> (Option<tracing::span::EnteredSpan>, Option<(String, String)>) {
    let Some(py_ctx) = current_py_context(py) else {
        return (None, None);
    };
    let span_guard = py_ctx.recording_span().cloned().map(|s| s.entered());
    let identity = py_ctx.actor_identity(py);
    (span_guard, identity)
}

/// Get the current execution ID
#[pyfunction]
pub fn get_execution_id() -> PyResult<String> {
    Ok(hyperactor_telemetry::env::execution_id())
}

#[pyfunction]
pub fn instant_event(message: &str) -> PyResult<()> {
    tracing::info!(message);
    Ok(())
}

/// Effective Python `logging` level enabled for `log_events` by the OTLP log
/// filter (`MONARCH_FILE_LOG`), or `None` when `log_events` is `OFF`.
#[pyfunction]
pub fn otlp_log_events_level() -> Option<i32> {
    use tracing::level_filters::LevelFilter;
    match hyperactor_telemetry::otlp_log_events_level() {
        LevelFilter::TRACE | LevelFilter::DEBUG => Some(10),
        LevelFilter::INFO => Some(20),
        LevelFilter::WARN => Some(30),
        LevelFilter::ERROR => Some(40),
        LevelFilter::OFF => None,
    }
}

// opentelemetry requires that the names of counters etc are static for the lifetime of the program.
// Since we are binding these classes from python to rust, we have to leak these strings in order to
// ensure they live forever. This is fine, as these classes aren't dynamically created.
fn as_static_str(to_leak: &str) -> &'static str {
    String::from(to_leak).leak()
}

#[pyclass(
    frozen,
    subclass,
    module = "monarch._rust_bindings.monarch_hyperactor.telemetry"
)]
struct PyCounter {
    inner: metrics::Counter<u64>,
}

#[pymethods]
impl PyCounter {
    #[new]
    fn new(name: &str) -> Self {
        Self {
            inner: global::meter("monarch")
                .u64_counter(as_static_str(name))
                .build(),
        }
    }

    fn add(&self, value: u64, attributes: Option<std::collections::HashMap<String, String>>) {
        let kv_attributes: Vec<opentelemetry::KeyValue> = match attributes {
            Some(attrs) => attrs
                .into_iter()
                .map(|(k, v)| opentelemetry::KeyValue::new(k, v))
                .collect(),
            None => vec![],
        };
        self.inner.add(value, &kv_attributes);
    }
}

#[pyclass(frozen, module = "monarch._rust_bindings.monarch_hyperactor.telemetry")]
struct PyGauge {
    inner: metrics::Gauge<f64>,
}

#[pymethods]
impl PyGauge {
    #[new]
    #[pyo3(signature = (name, unit="", description=""))]
    fn new(name: &str, unit: &str, description: &str) -> Self {
        Self {
            inner: global::meter("monarch")
                .f64_gauge(name.to_owned())
                .with_unit(unit.to_owned())
                .with_description(description.to_owned())
                .build(),
        }
    }

    fn set(&self, value: f64, attributes: Option<std::collections::HashMap<String, String>>) {
        let attributes: Vec<_> = attributes
            .unwrap_or_default()
            .into_iter()
            .map(|(key, value)| opentelemetry::KeyValue::new(key, value))
            .collect();
        self.inner.record(value, &attributes);
    }
}

#[pyclass(
    frozen,
    subclass,
    module = "monarch._rust_bindings.monarch_hyperactor.telemetry"
)]
struct PyHistogram {
    inner: metrics::Histogram<f64>,
}

#[pymethods]
impl PyHistogram {
    #[new]
    fn new(name: &str) -> Self {
        Self {
            inner: global::meter("monarch")
                .f64_histogram(as_static_str(name))
                .build(),
        }
    }

    fn record(&self, value: f64, attributes: Option<std::collections::HashMap<String, String>>) {
        let kv_attributes: Vec<opentelemetry::KeyValue> = match attributes {
            Some(attrs) => attrs
                .into_iter()
                .map(|(k, v)| opentelemetry::KeyValue::new(k, v))
                .collect(),
            None => vec![],
        };
        self.inner.record(value, &kv_attributes);
    }
}

#[pyclass(
    frozen,
    subclass,
    module = "monarch._rust_bindings.monarch_hyperactor.telemetry"
)]
struct PyUpDownCounter {
    inner: metrics::UpDownCounter<i64>,
}

#[pymethods]
impl PyUpDownCounter {
    #[new]
    fn new(name: &str) -> Self {
        Self {
            inner: global::meter("monarch")
                .i64_up_down_counter(as_static_str(name))
                .build(),
        }
    }

    fn add(&self, value: i64, attributes: Option<std::collections::HashMap<String, String>>) {
        let kv_attributes: Vec<opentelemetry::KeyValue> = match attributes {
            Some(attrs) => attrs
                .into_iter()
                .map(|(k, v)| opentelemetry::KeyValue::new(k, v))
                .collect(),
            None => vec![],
        };
        self.inner.add(value, &kv_attributes);
    }
}

#[pyclass(
    subclass,
    module = "monarch._rust_bindings.monarch_hyperactor.telemetry"
)]
struct PySpan {
    id: Option<u64>,
}

#[pymethods]
impl PySpan {
    #[new]
    #[pyo3(signature = (name, actor_id = None, correlation_id = None, message_id = None))]
    fn new(
        name: &str,
        actor_id: Option<&PyActorAddr>,
        correlation_id: Option<u64>,
        message_id: Option<u64>,
    ) -> Self {
        let mut fields = vec![("name", FieldValue::Str(name.to_string()))];
        if let Some(actor_id) = actor_id {
            fields.push(("actor_id", FieldValue::Str(actor_id.inner.to_string())));
        }
        if let Some(cid) = correlation_id {
            fields.push(("correlation_id", FieldValue::U64(cid)));
        }
        if let Some(message_id) = message_id {
            fields.push(("message_id", FieldValue::U64(message_id)));
        }
        let id = start_user_span("python_user_span", USER_TELEMETRY_PREFIX, fields);

        Self {
            id: (id != 0).then_some(id),
        }
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __exit__(
        &mut self,
        _exc_type: Option<Py<PyAny>>,
        _exc_value: Option<Py<PyAny>>,
        _traceback: Option<Py<PyAny>>,
    ) -> PyResult<bool> {
        if let Some(id) = self.id.take() {
            end_user_span(id);
        }
        Ok(false)
    }
}

impl Drop for PySpan {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            end_user_span(id);
        }
    }
}

pub fn register_python_bindings(module: &Bound<'_, PyModule>) -> PyResult<()> {
    // Register the forward_to_tracing function
    let f = wrap_pyfunction!(forward_to_tracing, module)?;
    f.setattr(
        "__module__",
        "monarch._rust_bindings.monarch_hyperactor.telemetry",
    )?;
    module.add_function(f)?;

    // Register the span-related functions
    let get_current_span_id_fn = wrap_pyfunction!(get_current_span_id, module)?;
    get_current_span_id_fn.setattr(
        "__module__",
        "monarch._rust_bindings.monarch_hyperactor.telemetry",
    )?;
    module.add_function(get_current_span_id_fn)?;

    let get_execution_id_fn = wrap_pyfunction!(get_execution_id, module)?;
    get_execution_id_fn.setattr(
        "__module__",
        "monarch._rust_bindings.monarch_hyperactor.telemetry",
    )?;
    module.add_function(get_execution_id_fn)?;

    let instant_event_fn = wrap_pyfunction!(instant_event, module)?;
    instant_event_fn.setattr(
        "__module__",
        "monarch._rust_bindings.monarch_hyperactor.telemetry",
    )?;
    module.add_function(instant_event_fn)?;

    let otlp_log_events_level_fn = wrap_pyfunction!(otlp_log_events_level, module)?;
    otlp_log_events_level_fn.setattr(
        "__module__",
        "monarch._rust_bindings.monarch_hyperactor.telemetry",
    )?;
    module.add_function(otlp_log_events_level_fn)?;

    module.add_class::<PySpan>()?;
    module.add_class::<PyCounter>()?;
    module.add_class::<PyGauge>()?;
    module.add_class::<PyHistogram>()?;
    module.add_class::<PyUpDownCounter>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use pyo3::ffi::c_str;

    use super::*;
    use crate::runtime::GilSite;
    use crate::runtime::monarch_with_gil_blocking;

    fn init_python() {
        pyo3::Python::initialize();
    }

    /// Helper: create a Python logging.LogRecord with the given message.
    fn make_log_record(py: Python, message: &str) -> Py<PyAny> {
        let locals = pyo3::types::PyDict::new(py);
        locals.set_item("msg", message).unwrap();
        py.run(
            c_str!(
                "import logging\n\
                 record = logging.LogRecord('test', logging.INFO, 'test.py', 1, msg, (), None)"
            ),
            None,
            Some(&locals),
        )
        .unwrap();
        locals.get_item("record").unwrap().unwrap().into()
    }

    /// forward_to_tracing returns Ok when _context is absent.
    /// Must never crash in non-actor logging contexts.
    #[test]
    fn forward_to_tracing_without_context_does_not_crash() {
        init_python();
        monarch_with_gil_blocking(GilSite::Test, |py| {
            let record = make_log_record(py, "no context marker");
            let result = forward_to_tracing(py, record);
            assert!(result.is_ok());
        });
    }

    /// When a recording span is entered on the current thread,
    /// events emitted by forward_to_tracing are captured in the
    /// recording's ring buffer.
    #[test]
    fn forward_to_tracing_captures_when_recording_span_entered() {
        init_python();
        hyperactor_telemetry::initialize_logging_for_test();

        let recording = hyperactor_telemetry::recorder().record(64);
        let span = recording.span("test");

        monarch_with_gil_blocking(GilSite::Test, |py| {
            let record = make_log_record(py, "recorder marker");
            let _guard = span.enter();
            let result = forward_to_tracing(py, record);
            assert!(result.is_ok());
        });

        let events = recording.tail();
        assert!(
            !events.is_empty(),
            "expected at least one event in recording"
        );
        let last = events.last().unwrap();
        let fields = format!("{:?}", last);
        assert!(
            fields.contains("recorder marker"),
            "expected 'recorder marker' in event fields, got: {fields}"
        );
    }

    /// extract_actor_context returns (None, None) when _context is absent.
    #[test]
    fn extract_actor_context_returns_none_without_context() {
        init_python();
        monarch_with_gil_blocking(GilSite::Test, |py| {
            let (span, identity) = extract_actor_context(py);
            assert!(span.is_none());
            assert!(identity.is_none());
        });
    }

    #[test]
    fn forward_to_tracing_emits_logger_without_actor_context() {
        init_python();
        hyperactor_telemetry::initialize_logging_for_test();

        let recording = hyperactor_telemetry::recorder().record(64);
        let span = recording.span("test");

        monarch_with_gil_blocking(GilSite::Test, |py| {
            let locals = pyo3::types::PyDict::new(py);
            py.run(
                c_str!(
                    "import logging\n\
                     record = logging.LogRecord('my.module', logging.WARNING, 'f.py', 42, 'outside actor', (), None)"
                ),
                None,
                Some(&locals),
            )
            .unwrap();
            let record: Py<PyAny> = locals.get_item("record").unwrap().unwrap().into();
            let _guard = span.enter();
            assert!(forward_to_tracing(py, record).is_ok());
        });

        let events = recording.tail();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].metadata.level(), &tracing::Level::WARN);
        assert_eq!(
            events[0].metadata.module_path(),
            Some("monarch_hyperactor::telemetry")
        );
        let fields = events[0].json_fields();
        assert_eq!(fields.get("logger"), Some(&serde_json::json!("my.module")));
        assert!(fields.get("actor_id").is_none());
        assert!(fields.get("actor_name").is_none());
    }

    #[test]
    fn forward_to_tracing_formats_exc_info_across_levels() {
        init_python();
        hyperactor_telemetry::initialize_logging_for_test();

        let recording = hyperactor_telemetry::recorder().record(64);
        let span = recording.span("test");

        monarch_with_gil_blocking(GilSite::Test, |py| {
            let locals = pyo3::types::PyDict::new(py);
            py.run(
                c_str!(
                    "import logging, sys
try:
    try:
        raise RuntimeError('root cause')
    except RuntimeError as e:
        raise ValueError('outer boom') from e
except ValueError:
    exc = sys.exc_info()
rec_err = logging.LogRecord('m', logging.ERROR, 'f.py', 1, 'err', (), exc)
rec_warn = logging.LogRecord('m', logging.WARNING, 'f.py', 2, 'warn', (), exc)
rec_info = logging.LogRecord('m', logging.INFO, 'f.py', 3, 'info', (), exc)
rec_none_tuple = logging.LogRecord('m', logging.WARNING, 'f.py', 4, 'empty', (), (None, None, None))
rec_type_only = logging.LogRecord('m', logging.WARNING, 'f.py', 5, 'typeonly', (), (ValueError, None, None))
rec_no_tb = logging.LogRecord('m', logging.ERROR, 'f.py', 6, 'notb', (), (ValueError, ValueError('tb stripped'), None))
rec_val_only = logging.LogRecord('m', logging.INFO, 'f.py', 7, 'valonly', (), (None, ValueError('value only'), None))"
                ),
                None,
                Some(&locals),
            )
            .unwrap();
            let _guard = span.enter();
            for key in [
                "rec_err",
                "rec_warn",
                "rec_info",
                "rec_none_tuple",
                "rec_type_only",
                "rec_no_tb",
                "rec_val_only",
            ] {
                let record: Py<PyAny> = locals.get_item(key).unwrap().unwrap().into();
                assert!(forward_to_tracing(py, record).is_ok());
            }
        });

        let events = recording.tail();
        assert_eq!(events.len(), 7);
        for (idx, expected_level) in [
            (0, tracing::Level::ERROR),
            (1, tracing::Level::WARN),
            (2, tracing::Level::INFO),
        ] {
            assert_eq!(events[idx].metadata.level(), &expected_level);
            let fields = events[idx].json_fields();
            let st = fields
                .get("stacktrace")
                .and_then(|v| v.as_str())
                .expect("expected formatted stacktrace");
            assert!(st.contains("RuntimeError: root cause"), "got: {st}");
            assert!(st.contains("ValueError: outer boom"), "got: {st}");
        }
        assert!(
            events[3].json_fields().get("stacktrace").is_none(),
            "(None, None, None) exc_info must not emit stacktrace"
        );
        assert!(
            events[4].json_fields().get("stacktrace").is_none(),
            "(ExcType, None, None) exc_info must not emit 'NoneType: None'"
        );
        let no_tb = events[5].json_fields();
        let no_tb_st = no_tb
            .get("stacktrace")
            .and_then(|v| v.as_str())
            .expect("traceback-less exc_info should still format exception");
        assert!(
            no_tb_st.contains("ValueError: tb stripped"),
            "got: {no_tb_st}"
        );
        let val_only = events[6].json_fields();
        let val_only_st = val_only
            .get("stacktrace")
            .and_then(|v| v.as_str())
            .expect("(None, exc_val, None) should still format exception");
        assert!(
            val_only_st.contains("ValueError: value only"),
            "got: {val_only_st}"
        );
    }
}

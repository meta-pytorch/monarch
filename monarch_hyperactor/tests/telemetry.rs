/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Integration test for the Python actor-context bridge used by
//! `forward_to_tracing`.
//!
//! Verifies that when `_context` holds a real `PyContext`, the
//! emitted tracing event is captured in that actor's flight recorder.
//!
//! Requires the real `monarch` Python package via `py_deps` on
//! `test_monarch_hyperactor`.

use anyhow::Result;
use hyperactor_telemetry::recorder::Event;
use hyperactor_telemetry::recorder::Value;
use monarch_hyperactor::context::PyContext;
use monarch_hyperactor::context::PyInstance;
use monarch_hyperactor::runtime::GilSite;
use monarch_hyperactor::runtime::monarch_with_gil_blocking;
use pyo3::ffi::c_str;
use pyo3::prelude::*;

fn field_str(event: &Event, key: &str) -> Option<String> {
    event
        .fields()
        .into_iter()
        .find_map(|(k, v)| match (k == key, v) {
            (true, Value::String(s)) => Some(s),
            _ => None,
        })
}

/// Verifies that `forward_to_tracing` uses the current `PyContext`'s
/// recording span, causing the emitted event to be captured in the
/// actor's flight recorder with `actor_id`, `actor_name`, and `logger`.
///
/// Exercises the `_context -> PyContext -> recording_span` bridge.
#[tokio::test]
#[cfg_attr(not(fbcode_build), ignore)]
async fn forward_to_tracing_captures_via_extract_recording_span() -> Result<()> {
    pyo3::Python::initialize();
    hyperactor_telemetry::initialize_logging_for_test();

    monarch_with_gil_blocking(GilSite::Test, |py| {
        py.run(c_str!("import monarch._rust_bindings"), None, None)
    })?;

    let recording = hyperactor_telemetry::recorder().record(64);
    let span = recording.span("test");

    let (expected_id, expected_name) = monarch_with_gil_blocking(GilSite::Test, |py| {
        // Build a PyContext carrying our recording span.
        let py_ctx = PyContext::for_test(py, Some(span))?;
        let py_ctx_obj = Py::new(py, py_ctx)?;
        let py_inst: Py<PyInstance> = py_ctx_obj.bind(py).getattr("actor_instance")?.extract()?;
        let (expected_id, expected_name) = {
            let inst = py_inst.borrow(py);
            let addr = inst.self_addr();
            (addr.to_string(), addr.log_name().to_string())
        };

        // Set _context ContextVar to our test context.
        let actor_mesh = py.import("monarch._src.actor.actor_mesh")?;
        let ctx_var = actor_mesh.getattr("_context")?;
        let token = ctx_var.call_method1("set", (py_ctx_obj,))?;

        // Call forward_to_tracing through Python — exercises the
        // full extract_actor_context path.
        let locals = pyo3::types::PyDict::new(py);
        let run_res = py.run(
            c_str!(
                "import logging
from monarch._rust_bindings.monarch_hyperactor.telemetry import forward_to_tracing
record = logging.LogRecord('test.logger', logging.INFO, 'test.py', 1, 'extract marker', (), None)
forward_to_tracing(record)"
            ),
            None,
            Some(&locals),
        );

        // Restore _context.
        ctx_var.call_method1("reset", (token,))?;
        run_res?;
        Ok::<_, PyErr>((expected_id, expected_name))
    })?;

    let events = recording.tail();
    assert_eq!(
        events.len(),
        1,
        "expected one event in recording via extract_actor_context path"
    );
    let event = &events[0];
    assert_eq!(
        field_str(event, "message").as_deref(),
        Some("extract marker")
    );
    assert_eq!(field_str(event, "logger").as_deref(), Some("test.logger"));
    assert_eq!(
        field_str(event, "actor_id").as_deref(),
        Some(expected_id.as_str())
    );
    assert_eq!(
        field_str(event, "actor_name").as_deref(),
        Some(expected_name.as_str())
    );
    Ok(())
}

/// Verifies that a `PyContext` with `recording_span = None` (e.g., root-client
/// or bootstrap contexts) still attaches `actor_id` and `actor_name`.
#[tokio::test]
#[cfg_attr(not(fbcode_build), ignore)]
async fn forward_to_tracing_extracts_actor_identity_without_recording_span() -> Result<()> {
    pyo3::Python::initialize();
    hyperactor_telemetry::initialize_logging_for_test();

    monarch_with_gil_blocking(GilSite::Test, |py| {
        py.run(c_str!("import monarch._rust_bindings"), None, None)
    })?;

    let recording = hyperactor_telemetry::recorder().record(64);
    let ambient_span = recording.span("ambient");

    let (expected_id, expected_name) = monarch_with_gil_blocking(GilSite::Test, |py| {
        let py_ctx = PyContext::for_test(py, None)?;
        let py_ctx_obj = Py::new(py, py_ctx)?;
        let py_inst: Py<PyInstance> = py_ctx_obj.bind(py).getattr("actor_instance")?.extract()?;
        let (expected_id, expected_name) = {
            let inst = py_inst.borrow(py);
            let addr = inst.self_addr();
            (addr.to_string(), addr.log_name().to_string())
        };

        let actor_mesh = py.import("monarch._src.actor.actor_mesh")?;
        let ctx_var = actor_mesh.getattr("_context")?;
        let token = ctx_var.call_method1("set", (py_ctx_obj,))?;

        let _ambient_guard = ambient_span.enter();
        let locals = pyo3::types::PyDict::new(py);
        locals.set_item("ctx_actor_id", &expected_id)?;
        let run_res = py.run(
            c_str!(
                "import logging
from monarch._rust_bindings.monarch_hyperactor.telemetry import forward_to_tracing
rec_ctx = logging.LogRecord('client.logger', logging.WARNING, 'client.py', 7, 'client warn', (), None)
forward_to_tracing(rec_ctx)
rec_same = logging.LogRecord('client.logger', logging.WARNING, 'client.py', 8, 'same id', (), None)
rec_same.actor_id = ctx_actor_id
forward_to_tracing(rec_same)
rec_other = logging.LogRecord('client.logger', logging.WARNING, 'client.py', 9, 'other id', (), None)
rec_other.actor_id = 'other_actor[0]'
forward_to_tracing(rec_other)"
            ),
            None,
            Some(&locals),
        );
        ctx_var.call_method1("reset", (token,))?;
        run_res?;
        Ok::<_, PyErr>((expected_id, expected_name))
    })?;

    let events = recording.tail();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].metadata.level().as_str(), "WARN");
    assert_eq!(
        field_str(&events[0], "logger").as_deref(),
        Some("client.logger")
    );
    assert_eq!(
        field_str(&events[0], "actor_id").as_deref(),
        Some(expected_id.as_str())
    );
    assert_eq!(
        field_str(&events[0], "actor_name").as_deref(),
        Some(expected_name.as_str())
    );
    // Explicit record.actor_id matching PyContext keeps actor_name.
    assert_eq!(
        field_str(&events[1], "actor_id").as_deref(),
        Some(expected_id.as_str())
    );
    assert_eq!(
        field_str(&events[1], "actor_name").as_deref(),
        Some(expected_name.as_str())
    );
    // Explicit record.actor_id differing from PyContext omits actor_name rather than mismatching.
    assert_eq!(
        field_str(&events[2], "actor_id").as_deref(),
        Some("other_actor[0]")
    );
    assert!(field_str(&events[2], "actor_name").is_none());
    Ok(())
}

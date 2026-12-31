# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

import asyncio
import logging
import os
import sys
from unittest.mock import MagicMock, patch

import pytest
from isolate_in_subprocess import isolate_in_subprocess
from monarch._src.actor import actor_mesh, bootstrap, bootstrap_main, telemetry
from monarch._src.actor.actor_mesh import Actor
from monarch._src.actor.endpoint import endpoint
from monarch._src.actor.host_mesh import this_host
from monarch.actor import configure_logger


@pytest.fixture
def clean_forwarding(monkeypatch):
    records = []

    def forward(record):
        records.append((record.levelno, record.getMessage()))

    monkeypatch.setattr(telemetry, "forward_to_tracing", forward)
    monkeypatch.setattr(telemetry, "_forwarding_installed", False)
    factory = logging.getLogRecordFactory()
    logging.setLogRecordFactory(logging.LogRecord)
    try:
        yield records
    finally:
        logging.setLogRecordFactory(factory)


@pytest.fixture
def forwarded(monkeypatch):
    records = []

    def forward(record):
        records.append(record.getMessage())

    monkeypatch.setattr(telemetry, "forward_to_tracing", forward)
    monkeypatch.setattr(telemetry, "_forwarding_installed", False)
    factory = logging.getLogRecordFactory()
    logging.setLogRecordFactory(logging.LogRecord)
    try:
        telemetry.forward_logs_to_tracing()
        yield records
    finally:
        logging.setLogRecordFactory(factory)


@pytest.mark.parametrize("prefix", ["", "[actor=<root>] "])
def test_every_record_is_forwarded_once(forwarded, prefix):
    logger = logging.getLogger("test_log_forwarding")
    handler = telemetry.TracingForwarder()

    def add_prefix(record):
        record.msg = f"{prefix}{record.msg}"
        return True

    handler.addFilter(add_prefix)
    logger.addHandler(handler)
    try:
        logger.warning("plain %s", 1)
        telemetry.log_with_tracing(logging.WARNING, "direct", logger=logger)
    finally:
        logger.removeHandler(handler)
    assert forwarded == ["plain 1", "direct"]


def test_placeholder_records_are_not_forwarded(forwarded):
    logging.makeLogRecord({"name": "remote", "msg": "received over a socket"})
    assert forwarded == []


def test_logging_while_forwarding_is_not_forwarded_again(monkeypatch, forwarded):
    logger = logging.getLogger("test_log_forwarding")

    def forward_and_log(record):
        forwarded.append(record.getMessage())
        logger.warning("nested")

    monkeypatch.setattr(telemetry, "forward_to_tracing", forward_and_log)
    logger.warning("outer")
    assert forwarded == ["outer"]


def test_installing_twice_forwards_once(forwarded):
    telemetry.forward_logs_to_tracing()
    logging.getLogger("test_log_forwarding").warning("once")
    assert forwarded == ["once"]


def test_tracing_forwarder_propagating_to_parent_forwards_once(
    clean_forwarding, monkeypatch
):
    parent = logging.getLogger("test_tf_parent")
    child = logging.getLogger("test_tf_parent.child")
    parent.setLevel(logging.DEBUG)
    child.setLevel(logging.DEBUG)
    monkeypatch.setattr(parent, "propagate", False)
    parent_handler = telemetry.TracingForwarder(level=logging.WARNING)
    child_handler = telemetry.TracingForwarder(level=logging.WARNING)
    parent.addHandler(parent_handler)
    child.addHandler(child_handler)
    try:
        child.warning("propagated_once")
        parent.warning("parent_only")
    finally:
        child.removeHandler(child_handler)
        parent.removeHandler(parent_handler)
    assert clean_forwarding == [
        (logging.WARNING, "propagated_once"),
        (logging.WARNING, "parent_only"),
    ]


def test_tracing_forwarder_and_log_with_tracing_forwards_once(
    clean_forwarding, monkeypatch
):
    logger = logging.getLogger("test_tf_direct")
    logger.setLevel(logging.DEBUG)
    monkeypatch.setattr(logger, "propagate", False)
    handler = telemetry.TracingForwarder(level=logging.INFO)
    logger.addHandler(handler)
    try:
        logger.info("via_handler")
        telemetry.log_with_tracing(logging.INFO, "via_log_with_tracing", logger=logger)
    finally:
        logger.removeHandler(handler)
    assert clean_forwarding == [
        (logging.INFO, "via_handler"),
        (logging.INFO, "via_log_with_tracing"),
    ]


def test_tracing_forwarder_respects_handler_level(clean_forwarding, monkeypatch):
    logger = logging.getLogger("test_tf_level")
    logger.setLevel(logging.DEBUG)
    monkeypatch.setattr(logger, "propagate", False)
    handler = telemetry.TracingForwarder(level=logging.WARNING)
    logger.addHandler(handler)
    try:
        logger.debug("dbg")
        logger.info("inf")
        logger.warning("warn")
        logger.error("err")
    finally:
        logger.removeHandler(handler)
    assert clean_forwarding == [
        (logging.WARNING, "warn"),
        (logging.ERROR, "err"),
    ]


def test_tracing_forwarder_reentrancy_does_not_recurse(clean_forwarding, monkeypatch):
    logger = logging.getLogger("test_tf_reentrant")
    logger.setLevel(logging.DEBUG)
    monkeypatch.setattr(logger, "propagate", False)
    handler = telemetry.TracingForwarder(level=logging.WARNING)
    logger.addHandler(handler)

    def forward_and_log(record):
        clean_forwarding.append((record.levelno, record.getMessage()))
        logger.warning("nested")

    monkeypatch.setattr(telemetry, "forward_to_tracing", forward_and_log)
    try:
        logger.warning("outer")
    finally:
        logger.removeHandler(handler)
    assert clean_forwarding == [(logging.WARNING, "outer")]


def test_actor_filter_not_attached_to_tracing_forwarder(monkeypatch):
    actor_mesh._init_context_log_handler()
    logger = logging.getLogger("test_tf_no_actor_filter")
    monkeypatch.setattr(logger, "propagate", False)
    tf_handler = telemetry.TracingForwarder()
    stream_handler = logging.StreamHandler()
    logger.addHandler(tf_handler)
    logger.addHandler(stream_handler)
    try:
        assert not any(
            isinstance(f, actor_mesh._ActorFilter) for f in tf_handler.filters
        )
        assert any(
            isinstance(f, actor_mesh._ActorFilter) for f in stream_handler.filters
        )
    finally:
        logger.removeHandler(tf_handler)
        logger.removeHandler(stream_handler)


def test_configure_logger_idempotent_and_preserves_logger_state(monkeypatch):
    logger = logging.getLogger("test_configure_logger_state")
    logger.setLevel(logging.DEBUG)
    orig_propagate = logger.propagate
    existing_handler = logging.NullHandler()
    formatter = logging.Formatter("%(levelname)s:%(message)s")
    existing_handler.setFormatter(formatter)

    def sample_filter(record):
        return True

    logger.addHandler(existing_handler)
    logger.addFilter(sample_filter)
    monkeypatch.setattr(telemetry, "otlp_log_events_level", lambda: logging.WARNING)
    try:
        configure_logger(logger)
        configure_logger(logger)

        tf_handlers = [
            h for h in logger.handlers if isinstance(h, telemetry.TracingForwarder)
        ]
        assert len(tf_handlers) == 1
        assert tf_handlers[0].level == logging.WARNING

        # Explicit level updates the existing handler without adding another.
        configure_logger(logger, level=logging.INFO)
        tf_handlers = [
            h for h in logger.handlers if isinstance(h, telemetry.TracingForwarder)
        ]
        assert len(tf_handlers) == 1
        assert tf_handlers[0].level == logging.INFO

        # A subsequent default call preserves the explicit level.
        configure_logger(logger)
        assert tf_handlers[0].level == logging.INFO

        assert logger.level == logging.DEBUG
        assert logger.propagate is orig_propagate
        assert logger.filters == [sample_filter]
        assert existing_handler.formatter is formatter
    finally:
        for h in list(logger.handlers):
            logger.removeHandler(h)
        logger.removeFilter(sample_filter)


def test_configure_logger_noop_when_log_events_off(monkeypatch):
    logger = logging.getLogger("test_configure_logger_off")
    monkeypatch.setattr(telemetry, "otlp_log_events_level", lambda: None)
    try:
        configure_logger(logger)
        assert not any(
            isinstance(h, telemetry.TracingForwarder) for h in logger.handlers
        )
    finally:
        for h in list(logger.handlers):
            logger.removeHandler(h)


def test_configure_logger_respects_filters_propagation_and_dedups_root(
    clean_forwarding, monkeypatch
):
    root = logging.getLogger()
    monarch_logger = logging.getLogger("monarch")
    monarch_child = logging.getLogger("monarch._src.test_child")
    filtered_logger = logging.getLogger("test_filtered_app")
    non_prop_logger = logging.getLogger("test_non_propagating")

    monkeypatch.setattr(telemetry, "otlp_log_events_level", lambda: logging.WARNING)
    monkeypatch.setattr(monarch_child, "level", logging.DEBUG)
    monkeypatch.setattr(filtered_logger, "level", logging.DEBUG)
    monkeypatch.setattr(non_prop_logger, "level", logging.DEBUG)
    monkeypatch.setattr(non_prop_logger, "propagate", False)

    def redact_or_drop(record):
        if "drop_me" in record.getMessage():
            return False
        if "secret" in str(record.msg):
            record.msg = "redacted"
            record.args = ()
        return True

    filtered_logger.addFilter(redact_or_drop)
    orig_root_handlers = list(root.handlers)
    orig_monarch_handlers = list(monarch_logger.handlers)
    try:
        configure_logger(monarch_logger)
        configure_logger(root)

        monarch_child.info("monarch_info_ignored")
        monarch_child.warning("monarch_warn_once")
        filtered_logger.warning("drop_me")
        filtered_logger.warning("contains secret token")
        non_prop_logger.warning("stopped_by_propagate")
    finally:
        filtered_logger.removeFilter(redact_or_drop)
        for h in list(root.handlers):
            if h not in orig_root_handlers:
                root.removeHandler(h)
        for h in list(monarch_logger.handlers):
            if h not in orig_monarch_handlers:
                monarch_logger.removeHandler(h)

    assert clean_forwarding == [
        (logging.WARNING, "monarch_warn_once"),
        (logging.WARNING, "redacted"),
    ]


@pytest.mark.parametrize(
    "env_val, otlp_level, expected_level",
    [
        (None, logging.WARNING, logging.WARNING),
        ("1", logging.WARNING, logging.WARNING),
        ("1", logging.INFO, logging.INFO),
        ("1", None, None),
        ("0", logging.INFO, None),
    ],
)
def test_configure_default_logging_targets_only_monarch_logger(
    monkeypatch, env_val, otlp_level, expected_level
):
    if env_val is None:
        monkeypatch.delenv("MONARCH_PYTHON_LOG_TRACING", raising=False)
    else:
        monkeypatch.setenv("MONARCH_PYTHON_LOG_TRACING", env_val)

    monarch_logger = logging.getLogger("monarch")
    root = logging.getLogger()
    orig_monarch = list(monarch_logger.handlers)
    orig_root = list(root.handlers)
    orig_factory = logging.getLogRecordFactory()
    for h in list(monarch_logger.handlers):
        if isinstance(h, telemetry.TracingForwarder):
            monarch_logger.removeHandler(h)

    monkeypatch.setattr(telemetry, "otlp_log_events_level", lambda: otlp_level)
    try:
        telemetry._configure_default_logging()
        monarch_tf = [
            h
            for h in monarch_logger.handlers
            if isinstance(h, telemetry.TracingForwarder)
        ]
        if expected_level is not None:
            assert len(monarch_tf) == 1
            assert monarch_tf[0].level == expected_level
        else:
            assert monarch_tf == []
        assert list(root.handlers) == orig_root
        assert logging.getLogRecordFactory() is orig_factory
    finally:
        for h in list(monarch_logger.handlers):
            if h not in orig_monarch:
                monarch_logger.removeHandler(h)
        for h in orig_monarch:
            if h not in monarch_logger.handlers:
                monarch_logger.addHandler(h)


def test_entrypoints_wire_configure_default_logging(monkeypatch):
    configure_mock = MagicMock()
    monkeypatch.setattr(telemetry, "_configure_default_logging", configure_mock)
    monkeypatch.setattr(actor_mesh, "_configure_default_logging", configure_mock)
    monkeypatch.setattr(bootstrap, "_configure_default_logging", configure_mock)

    orig_breakpointhook = sys.breakpointhook

    def fake_run(coro):
        coro.close()

    try:
        with (
            patch.object(sys, "stdout", MagicMock()),
            patch.object(asyncio, "run", side_effect=fake_run),
        ):
            bootstrap_main.invoke_main()
    finally:
        sys.breakpointhook = orig_breakpointhook
    assert configure_mock.call_count == 1

    class _StopBootstrap(Exception):
        pass

    with (
        patch.object(actor_mesh, "ensure_peer_policy_installed"),
        patch(
            "monarch._rust_bindings.monarch_hyperactor.host_mesh.bootstrap_host",
            side_effect=_StopBootstrap,
        ),
        pytest.raises(_StopBootstrap),
    ):
        actor_mesh._init_client_context()
    assert configure_mock.call_count == 2

    fake_future = MagicMock()
    with (
        patch.object(bootstrap, "ensure_peer_policy_installed"),
        patch.object(bootstrap, "_native_start_worker_loop_forever"),
        patch.object(bootstrap.Future, "_from_handle", return_value=fake_future),
    ):
        bootstrap._start_worker_loop_forever("ipc://test_worker_forever")
    assert configure_mock.call_count == 3

    with (
        patch.object(bootstrap, "ensure_peer_policy_installed"),
        patch.object(bootstrap, "_is_in_tokio_runtime", return_value=False),
        patch.object(bootstrap, "_native_start_worker_loop_until_shutdown"),
    ):
        bootstrap.run_worker_loop_until_shutdown(
            ca="trust_all_connections",
            address="ipc://test_worker_shutdown",
        )
    assert configure_mock.call_count == 4


class _LoggerProbeActor(Actor):
    @endpoint
    async def probe(self) -> dict[str, object]:
        monarch_tf = [
            h
            for h in logging.getLogger("monarch").handlers
            if isinstance(h, telemetry.TracingForwarder)
        ]
        root_tf = [
            h
            for h in logging.getLogger().handlers
            if isinstance(h, telemetry.TracingForwarder)
        ]
        self_tf = [
            h for h in self.logger.handlers if isinstance(h, telemetry.TracingForwarder)
        ]
        return {
            "factory_is_default": logging.getLogRecordFactory() is logging.LogRecord,
            "monarch_levels": [h.level for h in monarch_tf],
            "root_levels": [h.level for h in root_tf],
            "self_logger_levels": [h.level for h in self_tf],
        }


@isolate_in_subprocess
def test_controller_and_spawned_proc_configure_monarch_logger_only():
    os.environ.pop("MONARCH_PYTHON_LOG_TRACING", None)
    proc_mesh = this_host().spawn_procs(per_host={"procs": 1})
    try:
        assert logging.getLogRecordFactory() is logging.LogRecord
        assert [
            h.level
            for h in logging.getLogger("monarch").handlers
            if isinstance(h, telemetry.TracingForwarder)
        ] == [logging.WARNING]
        assert not any(
            isinstance(h, telemetry.TracingForwarder)
            for h in logging.getLogger().handlers
        )

        probe = proc_mesh.spawn("probe", _LoggerProbeActor)
        info = probe.probe.call_one().get()
        assert info == {
            "factory_is_default": True,
            "monarch_levels": [logging.WARNING],
            "root_levels": [],
            "self_logger_levels": [logging.WARNING],
        }
    finally:
        proc_mesh.stop().get()


@isolate_in_subprocess(env={"MONARCH_FILE_LOG": "warn,log_events=info"})
def test_configure_logger_respects_monarch_file_log_override():
    os.environ.pop("MONARCH_PYTHON_LOG_TRACING", None)
    proc_mesh = this_host().spawn_procs(per_host={"procs": 1})
    try:
        assert [
            h.level
            for h in logging.getLogger("monarch").handlers
            if isinstance(h, telemetry.TracingForwarder)
        ] == [logging.INFO]

        configure_logger(logging.getLogger())
        assert [
            h.level
            for h in logging.getLogger().handlers
            if isinstance(h, telemetry.TracingForwarder)
        ] == [logging.INFO]

        probe = proc_mesh.spawn("probe", _LoggerProbeActor)
        info = probe.probe.call_one().get()
        assert info == {
            "factory_is_default": True,
            "monarch_levels": [logging.INFO],
            "root_levels": [],
            "self_logger_levels": [logging.INFO],
        }
    finally:
        proc_mesh.stop().get()

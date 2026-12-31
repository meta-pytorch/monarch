# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

import logging

import pytest
from monarch._src.actor import actor_mesh, telemetry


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

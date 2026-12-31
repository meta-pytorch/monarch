# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

# pyre-strict


import functools
import inspect
import logging
import os
import threading
from typing import Any, Callable, Dict, Optional, overload, Sequence, TypeVar

import opentelemetry.metrics as metrics  # @manual=fbsource//third-party/pypi/opentelemetry-api:opentelemetry-api
import opentelemetry.trace as trace  # @manual=fbsource//third-party/pypi/opentelemetry-api:opentelemetry-api
from monarch._rust_bindings.monarch_hyperactor.proc import ActorAddr
from monarch._rust_bindings.monarch_hyperactor.telemetry import (  # @manual=//monarch/monarch_extension:monarch_extension
    forward_to_tracing,
    otlp_log_events_level,
    PyCounter,
    PyGauge,
    PyHistogram,
    PySpan,
    PyUpDownCounter,
)
from opentelemetry.context import Context
from opentelemetry.metrics import CallbackT
from opentelemetry.util.types import Attributes
from typing_extensions import ParamSpec


def _current_actor_id() -> ActorAddr | None:
    from monarch._src.actor.actor_mesh import _context

    ctx = _context.get(None)
    return None if ctx is None else ctx.actor_instance.actor_id


def _span(name: str, correlation_id: int | None = None) -> PySpan:
    from monarch._src.actor.actor_mesh import _context

    ctx = _context.get(None)
    if ctx is None:
        return PySpan(name, None, correlation_id)
    return PySpan(name, ctx.actor_instance.actor_id, correlation_id, ctx._message_id)


def span(name: str) -> PySpan:
    return _span(name)


_P = ParamSpec("_P")
_R = TypeVar("_R")


@overload
def traced(fn: Callable[_P, _R]) -> Callable[_P, _R]: ...


@overload
def traced(*, name: str) -> Callable[[Callable[_P, _R]], Callable[_P, _R]]: ...


def traced(
    fn: Callable[_P, _R] | None = None, *, name: str | None = None
) -> Callable[_P, _R] | Callable[[Callable[_P, _R]], Callable[_P, _R]]:
    """Decorator that wraps a function in a telemetry span.

    Works with both sync and async functions. The span is automatically
    associated with the current actor context, if any. When no name is
    provided, the function's ``__name__`` is used as the span name.

    Usage::

        @traced
        async def do_work():
            ...

        @traced(name="custom_name")
        def compute():
            ...
    """

    def decorator(fn: Callable[_P, _R]) -> Callable[_P, _R]:
        span_name: str = name if name is not None else fn.__name__

        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            # pyrefly: ignore [bad-return]
            async def async_wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
                with span(span_name):
                    return await fn(*args, **kwargs)  # type: ignore[misc]

            return async_wrapper  # type: ignore[return-value]
        else:

            @functools.wraps(fn)
            # pyrefly: ignore [bad-return]
            def sync_wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
                with span(span_name):
                    return fn(*args, **kwargs)

            return sync_wrapper

    if fn is not None:
        return decorator(fn)
    return decorator


def span_with_correlation_id(name: str, correlation_id: int | None = None) -> PySpan:
    return _span(name, correlation_id)


def log_with_tracing(
    level: int,
    msg: object,
    *args: object,
    stack_info: bool = False,
    stacklevel: int = 1,
    extra: Dict[str, object] | None = None,
    logger: logging.Logger | None = None,
) -> None:
    """Emit a log record through the normal `logging` handler chain and also
    forward it directly to Rust tracing.

    Use this in library code that must guarantee the event reaches the
    tracing backend even when no `TracingForwarder` handler is attached to
    the calling process's loggers (e.g., a non-actor driver process).
    `stacklevel=1` attributes the record's pathname/lineno/funcName to the
    immediate caller of `log_with_tracing`.
    """
    logger = logger or logging.getLogger(__name__)

    fn, lno, func, sinfo = logger.findCaller(
        stack_info=stack_info,
        stacklevel=stacklevel + 1,
    )

    record = logger.makeRecord(
        logger.name,
        level,
        fn,
        lno,
        msg,
        args,
        None,
        func,
        extra=extra,
        sinfo=sinfo,
    )
    logger.handle(record)
    if not getattr(record, "_forwarded_to_tracing", False):
        forward_to_tracing(record)


_forwarding = threading.local()
_forwarding_installed = False


def forward_logs_to_tracing() -> None:
    """Forward every log record this process creates to Rust tracing.

    Records are forwarded when they are created, so this leaves the logging
    handler chain untouched: `logging.basicConfig` and Python's last-resort
    stderr handler behave as if it were not installed. Records created while
    a record is being forwarded on the same thread are not forwarded, and
    neither are the empty placeholders `logging.makeLogRecord` fills in later.
    Installing more than once has no further effect.
    """
    global _forwarding_installed
    if _forwarding_installed:
        return
    _forwarding_installed = True
    make_record = logging.getLogRecordFactory()

    def make_forwarded_record(*args: Any, **kwargs: Any) -> logging.LogRecord:
        record = make_record(*args, **kwargs)
        if record.name is None or getattr(_forwarding, "active", False):
            return record
        _forwarding.active = True
        try:
            forward_to_tracing(record)
            record._forwarded_to_tracing = True  # type: ignore[attr-defined]
        except Exception:
            pass
        finally:
            _forwarding.active = False
        return record

    logging.setLogRecordFactory(make_forwarded_record)


_configure_lock = threading.Lock()


def configure_logger(
    logger: logging.Logger,
    *,
    level: int | None = None,
) -> None:
    """Attach Monarch's tracing handler to ``logger`` idempotently.

    Leaves ``logger``'s level, propagation, filters, and formatters untouched.
    When ``level`` is ``None``, the handler threshold is derived from
    ``MONARCH_FILE_LOG`` via :func:`otlp_log_events_level`; if
    ``log_events=off``, no handler is attached.
    """
    resolved_level = otlp_log_events_level() if level is None else level
    with _configure_lock:
        existing = next(
            (h for h in logger.handlers if isinstance(h, TracingForwarder)),
            None,
        )
        if existing is not None:
            if level is not None:
                existing.setLevel(level)
            return
        if resolved_level is None:
            return
        logger.addHandler(TracingForwarder(level=resolved_level))


def _configure_default_logger(logger: logging.Logger) -> None:
    if os.environ.get("MONARCH_PYTHON_LOG_TRACING", "1") != "1":
        return
    configure_logger(logger)


def _configure_default_logging() -> None:
    """Attach tracing forwarding to the ``monarch`` logger by default."""
    _configure_default_logger(logging.getLogger("monarch"))


class TracingForwarder(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        if getattr(record, "_forwarded_to_tracing", False) or getattr(
            _forwarding, "active", False
        ):
            return
        _forwarding.active = True
        try:
            # Try to add actor_id from the current context to the logging record
            try:
                actor_id = _current_actor_id()
                if actor_id is not None:
                    # Add actor_id as an attribute to the logging record
                    record.actor_id = str(actor_id)  # type: ignore[attr-defined]
            except Exception:
                # If we can't get the context or actor_id for any reason, just continue
                # without adding the actor_id field
                pass

            forward_to_tracing(record)
            record._forwarded_to_tracing = True  # type: ignore[attr-defined]
        except Exception:
            pass
        finally:
            _forwarding.active = False


class Counter(metrics.Counter):
    inner: PyCounter

    def __init__(self, name: str) -> None:
        # pyrefly: ignore [abstract-method-call, missing-attribute]
        super().__init__(name)
        self.inner = PyCounter(name)

    def add(
        self,
        amount: int | float,
        attributes: Optional[Attributes] = None,
        context: Optional[Context] = None,
    ) -> None:
        rust_attributes = None
        if attributes:
            rust_attributes = {str(k): str(v) for k, v in attributes.items()}
        return self.inner.add(int(amount), attributes=rust_attributes)


class UpDownCounter(metrics.UpDownCounter):
    inner: PyUpDownCounter

    def __init__(self, name: str) -> None:
        # pyrefly: ignore [abstract-method-call, missing-attribute]
        super().__init__(name)
        self.inner = PyUpDownCounter(name)

    def add(
        self,
        amount: int | float,
        attributes: Optional[Attributes] = None,
        context: Optional[Context] = None,
    ) -> None:
        rust_attributes = None
        if attributes:
            rust_attributes = {str(k): str(v) for k, v in attributes.items()}
        self.inner.add(int(amount), attributes=rust_attributes)


class Histogram(metrics.Histogram):
    inner: PyHistogram

    def __init__(self, name: str) -> None:
        # pyrefly: ignore [abstract-method-call, missing-attribute]
        super().__init__(name)
        self.inner = PyHistogram(name)

    def record(
        self,
        amount: int | float,
        attributes: Optional[Attributes] = None,
        context: Optional[Context] = None,
    ) -> None:
        rust_attributes = None
        if attributes:
            rust_attributes = {str(k): str(v) for k, v in attributes.items()}
        self.inner.record(amount, attributes=rust_attributes)


class Gauge(metrics._Gauge):
    inner: PyGauge

    def __init__(self, name: str, unit: str = "", description: str = "") -> None:
        self.inner = PyGauge(name, unit, description)

    def set(
        self,
        amount: int | float,
        attributes: Optional[Attributes] = None,
        context: Optional[Context] = None,
    ) -> None:
        rust_attributes = (
            {str(k): str(v) for k, v in attributes.items()} if attributes else None
        )
        self.inner.set(float(amount), attributes=rust_attributes)


class Meter(metrics.Meter):
    def create_counter(
        self,
        name: str,
        unit: str = "",
        description: str = "",
    ) -> metrics.Counter:
        return Counter(name)

    def create_up_down_counter(
        self,
        name: str,
        unit: str = "",
        description: str = "",
    ) -> metrics.UpDownCounter:
        return UpDownCounter(name)

    def create_observable_counter(
        self,
        name: str,
        callbacks: Optional[Sequence[CallbackT]] = None,
        unit: str = "",
        description: str = "",
    ) -> metrics.ObservableCounter:
        raise NotImplementedError()

    def create_histogram(
        self,
        name: str,
        unit: str = "",
        description: str = "",
        *,
        explicit_bucket_boundaries_advisory: Optional[Sequence[float]] = None,
    ) -> metrics.Histogram:
        return Histogram(name)

    def create_gauge(
        self,
        name: str,
        unit: str = "",
        description: str = "",
    ) -> metrics._Gauge:
        return Gauge(name, unit, description)

    def create_observable_gauge(
        self,
        name: str,
        callbacks: Optional[Sequence[CallbackT]] = None,
        unit: str = "",
        description: str = "",
    ) -> metrics.ObservableGauge:
        raise NotImplementedError()

    def create_observable_up_down_counter(
        self,
        name: str,
        callbacks: Optional[Sequence[CallbackT]] = None,
        unit: str = "",
        description: str = "",
    ) -> metrics.ObservableUpDownCounter:
        raise NotImplementedError()


class MeterProvider(metrics.MeterProvider):
    def get_meter(
        self,
        name: str,
        version: Optional[str] = None,
        schema_url: Optional[str] = None,
        attributes: Optional[Attributes] = None,
    ) -> metrics.Meter:
        return Meter(name, version, schema_url)


_TRACER: trace.Tracer = trace.NoOpTracer()


def get_monarch_tracer() -> trace.Tracer:
    """
    Return a no-op OTEL tracer for compatibility with older call sites.
    Prefer `span()` for new code.
    """

    return _TRACER


_INSTALLED = False

METER: metrics.Meter = Meter("monarch")


def get_meter() -> metrics.Meter:
    """Return Monarch's process-global OpenTelemetry meter."""

    return METER


def install() -> None:
    global _INSTALLED
    if _INSTALLED:
        return

    metrics.set_meter_provider(MeterProvider())

    global METER
    METER = metrics.get_meter("monarch")
    _INSTALLED = True

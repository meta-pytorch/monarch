# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Shared actor helpers for Self-Play RL training."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import fields
from typing import Any, cast

from monarch.actor import endpoint, Port

from ..monarch_private import SupervisionError


class ActorStatus:
    """Base for dataclass status snapshots rendered as one compact log line.

    Fields with repr=False stay out of the line. Public properties on the
    concrete status class are included; fields can set status_precision metadata
    to control float formatting. This object does not collect or reset counters.
    """

    def format(self) -> str:
        """Return a labelled status line from visible fields and public properties."""

        class_name = type(self).__name__.removesuffix("Status")
        label = re.sub(r"(?<!^)(?=[A-Z])", "-", class_name).lower()
        items: list[tuple[str, object, int]] = []

        for status_field in fields(cast(Any, self)):
            if not status_field.repr:
                continue

            items.append(
                (
                    status_field.name,
                    getattr(self, status_field.name),
                    status_field.metadata.get("status_precision", 3),
                )
            )

        for name, descriptor in vars(type(self)).items():
            if not name.startswith("_") and isinstance(descriptor, property):
                items.append((name, getattr(self, name), 3))

        values = " | ".join(
            f"{name}={self._format_value(value, precision)}"
            for name, value, precision in items
        )

        return f"[{label}] | {values}"

    @staticmethod
    def _format_value(value: object, precision: int) -> str:
        """Render None as 'none', floats with fixed precision, and other values as text."""

        if value is None:
            return "none"

        if isinstance(value, float):
            return f"{value:.{precision}f}"

        return str(value)


class StatusSourceMixin:
    """Adds the common status endpoint to an actor without changing its base class."""

    @endpoint(explicit_response_port=True)
    async def status(self, port: Port[ActorStatus]) -> None:
        """Send the actor's snapshot without treating a dropped receiver as failure.

        Subclasses decide whether _take_status resets reporting counters. The
        endpoint does not wait for the caller to consume the response.
        """

        port.return_undeliverable = False
        port.send(self._take_status())

    def _take_status(self) -> ActorStatus:
        """Return a subclass-specific status snapshot; subclasses must implement this."""

        raise NotImplementedError


def raise_fanout_error(results: Iterable[object]) -> None:
    """Raise an RPC result error, preferring application errors over supervision.

    Use with gather(return_exceptions=True). Successful results are ignored;
    when all errors are SupervisionError, raise the first so callers can wait
    for dependency replacement. No error is suppressed.
    """

    errors = tuple(result for result in results if isinstance(result, BaseException))

    for error in errors:
        if not isinstance(error, SupervisionError):
            raise error

    if errors:
        raise errors[0]

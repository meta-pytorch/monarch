# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""The private Monarch APIs that this example uses, in one place.

Monarch has no public export for any name in this module yet. The rest of
``application/`` imports them only from here, so a later public Monarch API
replaces one import, not many.

- ``SupervisionError``: an RPC to a failed actor raises it. Actors catch it to
  wait for the client to replace the failed dependency instead of failing too.
- ``UndeliverableMessageEnvelope``: the argument type of the actor hooks
  ``_handle_undeliverable_message`` and ``_handle_invalid_reference``. Actors
  read its destination to ignore messages to a mesh that is being replaced.
- ``TracingForwarder``: the logging handler that sends Python log records to
  Monarch telemetry. ``forward_application_logs`` installs it.
- ``actor_mesh_names``: reads ``ActorMesh._mesh_name`` and ``ActorMesh._name``.
  Supervision reports (``MeshFailure.mesh_name``) and delivery failures name a
  mesh with these values, and the client and actors compare them to attribute
  a failure to a training role.
"""

from __future__ import annotations

import logging
from typing import Any

from monarch._rust_bindings.monarch_hyperactor.mailbox import (
    UndeliverableMessageEnvelope,
)
from monarch._rust_bindings.monarch_hyperactor.supervision import SupervisionError
from monarch._src.actor.telemetry import TracingForwarder

__all__ = [
    "actor_mesh_names",
    "forward_application_logs",
    "SupervisionError",
    "UndeliverableMessageEnvelope",
]


async def actor_mesh_names(mesh: Any) -> tuple[str, str]:
    """Return an actor mesh's spawn name and its native name.

    The spawn name is the ``name`` argument of ``ProcMesh.spawn``. The native
    name adds a unique suffix and is known only after Monarch creates the
    mesh, so this coroutine waits for creation. ``mesh`` must be an
    ``ActorMesh`` or one of its slices.
    """

    return str(mesh._mesh_name), str(await mesh._name)


def forward_application_logs() -> None:
    """Send INFO and higher records of every ``application`` module logger to Monarch.

    Install one ``TracingForwarder`` on the package logger; module loggers
    inherit it through propagation. Each training actor calls this once in its
    constructor; repeated calls do not add a second handler. The client
    process does not call it: its launcher logs to the console, and Monarch
    prefixes the actor name once per handler, so a second handler would
    repeat the prefix.
    """

    package_logger = logging.getLogger(__package__)
    package_logger.setLevel(logging.INFO)

    if not any(
        isinstance(handler, TracingForwarder) for handler in package_logger.handlers
    ):
        package_logger.addHandler(TracingForwarder())

# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""
Monarch Actor API - Public interface for actor functionality.
"""

from monarch._rust_bindings.monarch_hyperactor.bootstrap import (
    AttachError,
    AttachFailure,
)
from monarch._rust_bindings.monarch_hyperactor.channel import ChannelTransport
from monarch._rust_bindings.monarch_hyperactor.mailbox import (
    DeliveryFailure,
    DeliveryFailureKind,
    InvalidReferenceReason,
    TransportFailureReason,
    UndeliverableMessageEnvelope,
    UndeliverableReason,
)
from monarch._rust_bindings.monarch_hyperactor.proc import ProcId, Uid
from monarch._rust_bindings.monarch_hyperactor.shape import Extent
from monarch._rust_bindings.monarch_hyperactor.supervision import (
    ActorFailedError,
    ActorGoneError,
    ActorStoppedError,
    ActorUnreachableError,
    MeshFailure,
    ProcessExitedError,
    SupervisionError,
    SupervisionHandlerError,
)
from monarch._src.actor import config
from monarch._src.actor.actor_mesh import (
    Accumulator,
    Actor,
    ActorError,
    as_endpoint,
    attach,
    Channel,
    ClientHooks,
    context,
    Context,
    current_actor_name,
    current_rank,
    current_size,
    enable_transport,
    Endpoint,
    Point,
    Port,
    PortReceiver,
    send,
    set_client_hooks,
    shutdown_context,
    ValueMesh,
)
from monarch._src.actor.bootstrap import (
    attach_to_workers,
    run_worker_loop_forever,
    run_worker_loop_until_shutdown,
    start_worker_loop_forever,
)
from monarch._src.actor.debugger.debug_controller import debug_controller
from monarch._src.actor.endpoint import endpoint
from monarch._src.actor.future import Future
from monarch._src.actor.host_mesh import (
    default_bootstrap_cmd,
    HostMesh,
    this_host,
    this_proc,
)
from monarch._src.actor.pickle import RemoteException
from monarch._src.actor.proc_mesh import get_or_spawn_controller, ProcMesh
from monarch._src.actor.returns_future import returns_future
from monarch._src.actor.supervision import unhandled_fault_hook
from monarch._src.actor.telemetry import configure_logger, get_meter, span, traced
from monarch.actor.concurrent import concurrent_endpoint

__all__ = [
    "Accumulator",
    "Actor",
    "ActorError",
    "RemoteException",
    "DeliveryFailure",
    "DeliveryFailureKind",
    "InvalidReferenceReason",
    "TransportFailureReason",
    "UndeliverableMessageEnvelope",
    "UndeliverableReason",
    "current_actor_name",
    "as_endpoint",
    "current_rank",
    "current_size",
    "concurrent_endpoint",
    "endpoint",
    "Future",
    "returns_future",
    "Point",
    "ProcMesh",
    "ProcId",
    "Channel",
    "send",
    "shutdown_context",
    "ValueMesh",
    "debug_controller",
    "get_or_spawn_controller",
    "this_host",
    "this_proc",
    "default_bootstrap_cmd",
    "HostMesh",
    "context",
    "Port",
    "PortReceiver",
    "Endpoint",
    "Extent",
    "run_worker_loop_forever",
    "run_worker_loop_until_shutdown",
    "start_worker_loop_forever",
    "attach_to_workers",
    "AttachError",
    "AttachFailure",
    "attach",
    "enable_transport",
    "Context",
    "ChannelTransport",
    "unhandled_fault_hook",
    "ClientHooks",
    "set_client_hooks",
    "MeshFailure",
    "SupervisionError",
    "ActorFailedError",
    "SupervisionHandlerError",
    "ProcessExitedError",
    "ActorUnreachableError",
    "ActorGoneError",
    "ActorStoppedError",
    "config",
    "configure_logger",
    "get_meter",
    "span",
    "traced",
    "Uid",
]

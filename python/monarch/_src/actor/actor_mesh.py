# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import abc
import asyncio
import collections
import contextlib
import contextvars
import functools
import importlib
import inspect
import logging
import math
import sys
import threading
import warnings
from abc import abstractmethod
from dataclasses import dataclass
from functools import cache
from pprint import pformat
from textwrap import indent
from traceback import TracebackException
from typing import (
    Any,
    Awaitable,
    Callable,
    cast,
    Concatenate,
    Dict,
    Generic,
    Iterable,
    Iterator,
    List,
    Literal,
    Optional,
    overload,
    ParamSpec,
    Tuple,
    Type,
    TYPE_CHECKING,
    TypeVar,
)

from monarch._rust_bindings.monarch_hyperactor.actor import (
    ActorKind,
    DroppingPort,
    MethodSpecifier,
    PythonMessage,
    PythonMessageKind,
    QueuedSupervision,
    QueuedUndeliverable,
    SyncCleanup,
)
from monarch._rust_bindings.monarch_hyperactor.actor_mesh import PythonActorMesh
from monarch._rust_bindings.monarch_hyperactor.buffers import FrozenBuffer
from monarch._rust_bindings.monarch_hyperactor.channel import BindSpec, ChannelTransport
from monarch._rust_bindings.monarch_hyperactor.config import configure
from monarch._rust_bindings.monarch_hyperactor.context import Instance as HyInstance
from monarch._rust_bindings.monarch_hyperactor.endpoint import ActorEndpoint
from monarch._rust_bindings.monarch_hyperactor.handle import WouldBlockRuntime
from monarch._rust_bindings.monarch_hyperactor.logging import log_endpoint_exception
from monarch._rust_bindings.monarch_hyperactor.mailbox import (
    DeliveryFailureKind,
    Mailbox,
    OncePortRef,
    PortRef,
    UndeliverableMessageEnvelope,
)
from monarch._rust_bindings.monarch_hyperactor.pickle import (
    PendingMessage,
    pickle,
    PicklingState,
)
from monarch._rust_bindings.monarch_hyperactor.proc import ActorAddr
from monarch._rust_bindings.monarch_hyperactor.runtime import _is_in_tokio_runtime
from monarch._rust_bindings.monarch_hyperactor.shape import (
    Extent,
    Point as HyPoint,
    Region,
    Shape,
)
from monarch._rust_bindings.monarch_hyperactor.supervision import MeshFailure
from monarch._src.actor import config
from monarch._src.actor.debugger.pdb_wrapper import PdbWrapper
from monarch._src.actor import pass_by_reference
from monarch._src.actor.endpoint import (
    Endpoint,
    EndpointProperty,
    NotAnEndpoint,
    Propagator,
    Selection,
)
from monarch._src.actor.future import Future
from monarch._src.actor.mpsc import Receiver  # noqa: F401 - used in annotations
from monarch._src.actor.peer_policy import ensure_peer_policy_installed
from monarch._src.actor.python_extension_methods import rust_struct
from monarch._src.actor.returns_future import returns_future
from monarch._src.actor.shape import MeshTrait, NDSlice
from monarch._src.actor.sync_state import fake_sync_state
from monarch._src.actor.telemetry import METER, span_with_correlation_id
from monarch._src.actor.tensor_engine_shim import actor_rref, create_actor_message_kind
from opentelemetry.metrics import Counter
from typing_extensions import Self

if TYPE_CHECKING:
    from monarch._rust_bindings.monarch_hyperactor.actor import (
        CallbacksPending,
        PanicFlag,
        PortProtocol,
        QueuedMessage,
        SyncInbox,
    )
    from monarch._rust_bindings.monarch_hyperactor.actor_mesh import ActorMeshProtocol
    from monarch._rust_bindings.monarch_hyperactor.mailbox import PortReceiverBase
    from monarch._src.actor.proc_mesh import _ControllerController, DeviceMesh, ProcMesh

    def _assert_implements_endpoint(x: Endpoint[..., Any]) -> None: ...

    def _check_actor_endpoint_satisfies_protocol(ep: ActorEndpoint[..., Any]) -> None:
        # pyrefly: ignore [bad-argument-type]
        _assert_implements_endpoint(ep)


logger: logging.Logger = logging.getLogger(__name__)

# `@rust_struct` (see `python_extension_methods.rust_struct`) attaches Python
# methods to a Rust pyclass as a side effect of importing the module that
# declares them. The queue-dispatch loop below calls `Receiver.recv` (from
# `mpsc`), which awaits `Event.wait`/`Event.clear` (from `waker`); all three are
# such patched methods. Under lazy imports (native-python builds) a plain
# `from ... import` is deferred until the imported *symbol* is used, but the
# loop only calls these methods on Rust-created *instances* and never touches
# the symbols, so the patches never run and the calls fail with `AttributeError:
# 'Receiver' object has no attribute 'recv'`. Force the modules to load here so
# their patches are applied before any actor dispatches a message.
#
# TODO: ideally `@rust_struct` would make a patched method resolve (and run) its
# defining module on first access, removing the need for these explicit imports.
# That likely requires a change to the lazy-import machinery outside monarch.
importlib.import_module("monarch._src.actor.mpsc")
importlib.import_module("monarch._src.actor.waker")

try:
    from __manifest__ import fbmake  # noqa

    IN_PAR = bool(fbmake.get("par_style"))
except ImportError:
    IN_PAR = False

T1 = TypeVar("T1")
T2 = TypeVar("T2")


class Point(HyPoint, collections.abc.Mapping):
    """A coordinate within a mesh.

    A ``Point`` maps each mesh dimension label (for example ``"hosts"`` or
    ``"gpus"``) to its integer index along that dimension. It behaves as a
    read-only mapping, so ``point["gpus"]`` is the index along the ``"gpus"``
    dimension. ``current_rank`` and ``Context.message_rank`` return the
    ``Point`` that locates the current actor within the mesh that received the
    message.
    """

    pass


@rust_struct("monarch_hyperactor::context::Instance")
class Instance(abc.ABC):
    # Optional tensor engine factory for mocking. When set, this is used
    # instead of the real tensor engine when spawning device meshes.
    _mock_tensor_engine_factory: Optional[Callable[["ProcMesh"], "DeviceMesh"]] = None

    def spawn_tensor_engine(self, proc_mesh: "ProcMesh") -> "DeviceMesh":
        """
        Spawn a tensor engine for this actor.

        If a mock tensor engine factory is set, use it. Otherwise, use the
        real tensor engine from mesh_controller.
        """
        if self._mock_tensor_engine_factory is not None:
            return self._mock_tensor_engine_factory(proc_mesh)

        # pyre-ignore[21]: mesh_controller may not be visible to pyre in this target
        from monarch.mesh_controller import spawn_tensor_engine as real_spawn

        return real_spawn(proc_mesh)

    @property
    @abstractmethod
    def _mailbox(self) -> Mailbox:
        """
        This can be removed once we fix all the uses of mailbox to just use context instead.
        """
        ...

    @property
    def proc_id(self) -> str:
        """
        The proc_id of the current actor.
        """
        return self.actor_id.proc_id

    @property
    @abstractmethod
    def actor_id(self) -> ActorAddr:
        """
        The actor_id of the current actor.
        """
        ...

    @property
    def proc(self) -> "ProcMesh":
        """
        The singleton proc mesh that corresponds to just this actor.
        """

        return self.proc_mesh.slice(**self.rank)

    """
    Every actor is spawned over some mesh of processes. This identifies the point in that mesh where
    the current actor was spawned. In other words, it is the `monarch.current_rank()` of
    The actors __init__ message.
    """
    rank: Point
    proc_mesh: "ProcMesh"
    _controller_controller: "_ControllerController"
    name: str  # the name this actor was given on spawn
    actor_class: "Optional[type[Actor]]"  # the actor's class, recorded at init.

    @property
    def class_name(self) -> Optional[str]:
        """The fully qualified name of the actor's class, once it is recorded."""
        cls = self.actor_class
        return None if cls is None else f"{cls.__module__}.{cls.__qualname__}"

    creator: Optional[
        "CreatorInstance"
    ]  # information about the actor who spawned this actor
    # None if this actor is the spawning actor.

    # this property is used to hold the handles to actors and processes launched by this actor
    # in order to keep them alive until this actor exits.
    _children: "Optional[List[ActorMesh[Any] | ProcMesh]]"

    def _add_child(self, child: "ActorMesh[Any] | ProcMesh") -> None:
        if self._children is None:
            self._children = [child]
        else:
            self._children.append(child)

    @property
    def region(self) -> Region:
        """The one-rank region this instance occupies.

        That is its own proc's region: its proc mesh selected at its
        coordinates with a length-one slice in each dimension, which keeps
        each label, the physical offset and the strides. Integer selection
        would drop the dimensions. The root client's proc is a single proc,
        so its region is the scalar region. An instance with no proc mesh
        also has the scalar region.
        """
        proc_mesh = self.proc_mesh
        if proc_mesh is None:
            return Extent([], []).region
        # Select on the shape by label, not through keyword arguments, which
        # a dimension named like a parameter (`self`) would break.
        shape = proc_mesh._region.as_shape()
        for label, coordinate in self.rank.items():
            shape = shape.select(label, slice(coordinate, coordinate + 1))
        return shape.region

    def _as_rust(self) -> HyInstance:
        return cast(HyInstance, self)

    @staticmethod
    def _as_py(ins: HyInstance) -> "Instance":
        return cast(Instance, ins)

    def _as_creator(self) -> "CreatorInstance":
        return CreatorInstance(
            self.rank,
            self.proc_mesh,
            self.proc,
            self.name,
            self.class_name,
            self.creator,
        )

    def __repr__(self) -> str:
        return _qualified_name(self)

    @abstractmethod
    def abort(self, reason: Optional[str] = None) -> None:
        """
        Abort the current actor. This will cause the actor to terminate
        with a failure, and a supervision error will propagate to its creator.
        """
        ...

    @abstractmethod
    def _inject_failure(self, reason: Optional[str] = None) -> None:
        """
        Abort this actor with a reason that marks the failure as injected,
        so ``MeshFailure.is_injected`` is true for it.
        """
        ...

    @abstractmethod
    def _execution_start(self, name: str) -> int:
        """
        Producer write-side for the mesh `execution` field: record the start
        of a handler invocation, returning its in-flight token. Returns 0
        (a no-op sentinel) when this instance has no execution tracker.
        """
        ...

    @abstractmethod
    def _execution_finish(self, token: int) -> None:
        """
        End the handler invocation started by `_execution_start`. A no-op
        for the 0 sentinel. Called from the `finally` of `_Actor.handle` and
        `_Actor.handle_sync`.
        """
        ...

    @abstractmethod
    def kill(self, reason: Optional[str] = None) -> None:
        """
        Terminate the current actor with a failure. A supervision error
        propagates to its creator.
        """
        ...

    @abstractmethod
    def _kill_with_exception(self, report: str, error: "ActorError") -> None:
        """
        Terminate this actor because ``error`` escaped its code. Supervisors
        receive ``report`` as the failure's text and ``error`` as
        ``MeshFailure.actor_error``.
        """
        ...

    @abstractmethod
    def stop(self, reason: Optional[str] = None) -> None:
        """
        Stop this actor instance and its children gracefully. The
        actor drains pending messages and transitions to stopped status.

        An actor stopping itself when its work is done is a normal
        lifecycle pattern (map-reduce shards, batch processing,
        worker pools, etc.; see ``sleep_actors.py`` for an example).

        This is observable in the mesh: on exit the actor emits
        ``Signal::ChildStopped`` to its parent (always), so
        ProcAgent *does* see the stop, and terminated snapshots
        preserve post‑mortem state for introspection.

        Use ``ActorMesh.stop()`` when you need coordinated, mesh-wide
        shutdown.
        """
        ...

    @abstractmethod
    def set_system(self) -> None:
        """Mark this actor as system/infrastructure."""
        ...


@dataclass
class CreatorInstance:
    """
    An instance that can be serialized so it can be passed around
    to describe the creation hierarchy of an actor instance.
    """

    rank: Point
    proc_mesh: "ProcMesh"
    proc: "ProcMesh"
    name: str
    class_name: Optional[str]
    creator: Optional["CreatorInstance"]

    def __repr__(self) -> str:
        return _qualified_name(self)


def _qualified_name(ins: "CreatorInstance | Instance | None") -> str:
    root_client = f"{RootClientActor.__module__}.{RootClientActor.__qualname__}"
    names = []
    while ins:
        class_name = ins.class_name
        # The root client's context never runs init, so it keeps the default
        # name `root`, and is shown by that name alone, as `<root>`. The root
        # client actor's own instance runs init as `client` and keeps its class.
        root_context = ins.name == "root" and class_name == root_client
        class_prefix = f"{class_name} " if class_name and not root_context else ""
        rank_postfix = str(ins.rank) if len(ins.rank) > 0 else ""
        names.append(f"<{class_prefix}{ins.name}{rank_postfix}>")
        ins = ins.creator
    return ".".join(reversed(names))


@rust_struct("monarch_hyperactor::context::Context")
class Context:
    """Runtime information about the currently executing actor.

    A ``Context`` is returned by ``context()`` from within an endpoint. It
    exposes the running actor through ``actor_instance`` and the position of the
    current message within its broadcast through ``message_rank``.
    """

    @property
    def actor_instance(self) -> Instance:
        """
        Information about the actor currently running in this context.
        """
        ...

    @property
    def message_rank(self) -> Point:
        """
        Every message is sent as some broadcast of messages. This call identifies the
        point in this space where the current actor is participating.

        This is not the same self.actor_instance.rank: if the message was sent to some slice of
        actors this identifies where the actor appears in the slice and not the identity of the actor.

        These Point objects always exist. For singletons it will have 0 dimensions.
        """
        ...

    @property
    def _message_id(self) -> Optional[int]:
        """Telemetry id of the message being handled, if any."""
        ...

    @staticmethod
    def _root_client_context() -> "Context": ...

    @staticmethod
    def _from_instance(instance: Instance) -> "Context": ...


_context: contextvars.ContextVar[Optional[Context]] = contextvars.ContextVar(
    "monarch.actor_mesh._context", default=None
)


class _ActorFilter(logging.Filter):
    """
    Logging filter that adds actor context to log messages.

    This filter is automatically added to all logging handlers when code runs
    inside a Monarch actor. It prefixes log messages with the actor's identity,
    e.g. "[actor=<root>.MyActor] my log message".

    We skip empty messages because torch.compile uses them for structured trace
    logging. If we modify those, torch's formatter fails with "expected empty
    string for trace".
    """

    def __init__(self) -> None:
        super().__init__()

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            if not config.prefix_python_logs_with_actor:
                return True
            ctx = _context.get()
            if ctx is not None:
                actor_prefix = f"[actor={ctx.actor_instance}] "
                record.actor_prefix = actor_prefix  # type: ignore[attr-defined]
                # Skip empty messages (used for structured logging, e.g. torch.compile)
                if record.msg:
                    record.msg = f"{actor_prefix}{record.msg}"
        except Exception as e:
            warnings.warn(
                f"failed to add monarch actor information to python logs: {e}",
                stacklevel=2,
            )
        return True


@cache
def _init_context_log_handler() -> None:
    af: _ActorFilter = _ActorFilter()
    logger = logging.getLogger()
    for handler in logger.handlers:
        handler.addFilter(af)

    _original_addHandler: Any = logging.Logger.addHandler

    def _patched_addHandler(self: logging.Logger, hdlr: logging.Handler) -> None:
        _original_addHandler(self, hdlr)
        if af not in hdlr.filters:
            hdlr.addFilter(af)

    logging.Logger.addHandler = _patched_addHandler


def _set_context(c: Context) -> contextvars.Token[Optional[Context]]:
    _init_context_log_handler()
    return _context.set(c)


def _reset_context(c: contextvars.Token[Optional[Context]]) -> None:
    _context.reset(c)


T = TypeVar("T")


class _Lazy(Generic[T]):
    def __init__(self, init: Callable[[], T]) -> None:
        self._lock = threading.Lock()
        self._val: Optional[T] = None
        self._init = init

    def get(self) -> T:
        with self._lock:
            if not self._val:
                self._val = self._init()
            return self._val

    def try_get(self) -> Optional[T]:
        return self._val


# Client-fork invariants:
#
# A Monarch client belongs to the process that begins its bootstrap. Fork
# copies Python objects, locks and file descriptors into the child, but not the
# Tokio and actor threads that own them, so once bootstrap has begun the child
# must treat the inherited state as unusable. The supported child avoids Python
# finalization entirely through `os._exit()`. Normal child interpreter exit can
# run both inherited Monarch atexit callbacks, `shutdown_context` registered by
# `_init_client_context` and the Rust `shutdown_tokio_runtime`, and is not
# supported. These invariants do not make Monarch generally fork-safe, and they
# do not govern a Monarch worker process that forks after its own bootstrap.
#
# CF-1 (no-client-shutdown-is-inert): if this process has no client,
#   `shutdown_context()` does nothing: it returns a finished Future, creates
#   no client and leaves `_shutdown_claimed` false so a later client still shuts
#   down. It first takes `_client_context._lock`, so a bootstrap in progress on
#   another thread finishes before it decides; if that bootstrap produced a
#   client, shutdown proceeds normally. Enforced by `shutdown_context()`;
#   witnessed by the three tests in `test_shutdown_without_client.py` (the
#   produced-client case is untested).
# CF-2 (client-state-is-process-local): once client bootstrap has begun, the
#   client context, host, proc and actor meshes and references, and Monarch
#   Futures and Handles may be used only by the process that began it. A forked
#   child inherits unusable copies, possibly including a held
#   `_client_context._lock`, and must not drive them. Importing modules and
#   using pure data helpers is allowed. An unenforced caller obligation: nothing
#   resets, reconstructs or cleans up inherited state.
# CF-3 (post-client-fork-children-hard-exit): a child forked after client
#   bootstrap has begun, such as a multiprocessing or DataLoader worker, may
#   run non-Monarch work and must exit through `os._exit()` or an equivalent,
#   which runs neither inherited atexit callback. Normal interpreter
#   finalization may drive copied Python, Tokio or actor state. An unenforced
#   caller obligation.


def _init_client_context(via: Optional[str] = None) -> Context:
    """
    Start this Python process's Monarch client and return the context of its
    root client actor.

    Monarch creates one root client actor for the user's Python controller
    process. This builds it in-process: it starts a local Monarch host,
    creates the client's proc on that host, creates the root client actor
    there, and returns a ``Context`` holding that actor. ``context()``
    returns this ``Context`` when called outside an actor, and the meshes the
    controller creates belong to this client. It runs once per process, the
    first time a client is needed (``context()``, ``this_host()``,
    ``this_proc()`` or ``attach()``); ``shutdown_context()`` stops what it
    starts.

    Starting the client blocks the calling thread until native start-up
    finishes, and releases the GIL while it waits. So start it before entering
    Tokio: called from any Tokio thread, including the blocking pool, this
    raises ``WouldBlockRuntime`` rather than block a runtime thread. Code
    running on Tokio can still use a client that already exists; it just
    cannot start the first one.

    When ``via`` is a non-empty ZMQ-style address, the local client's
    gateway is connected to the gateway serving that address: outbound
    traffic forwards over the duplex, and the remote gateway routes
    return traffic back over the same duplex. ``this_host()`` still
    names the current machine; attach only controls how the host's
    procs are reached, not the host's identity. Use ``attach``
    to supply ``via`` before the client context is first used.
    """
    if _is_in_tokio_runtime():
        raise WouldBlockRuntime(
            "cannot bootstrap a root client from inside the Tokio runtime; "
            "call context(), this_host(), or attach(addr) before entering "
            "Tokio. An already-initialized client can still be reused."
        )

    import atexit

    from monarch._rust_bindings.monarch_hyperactor.host_mesh import bootstrap_host
    from monarch._src.actor.host_mesh import default_bootstrap_cmd, HostMesh
    from monarch._src.actor.proc_mesh import _get_controller_controller, ProcMesh

    # An attached client advertises the gateway route, not this local frontend.
    # macOS corporate hostnames are not necessarily resolvable, so bind only the
    # Mac frontend to loopback without replacing the process-wide transport. The
    # latter is inherited by Kubernetes workers and must stay routable between
    # pods (RemoteMount's worker chain relies on that distinction).
    bind_addr = (
        "tcp://127.0.0.1:0" if via is not None and sys.platform == "darwin" else None
    )
    # PI-5 in peer_policy.py.
    ensure_peer_policy_installed()
    hy_host_mesh, hy_proc_mesh, hy_instance = bootstrap_host(
        default_bootstrap_cmd(), via=via, bind_addr=bind_addr
    )

    ctx = Context._from_instance(cast(Instance, hy_instance))  # type: ignore
    # Set the context here to avoid recursive context creation:
    token = _set_context(ctx)
    try:
        py_host_mesh = HostMesh._from_rust(hy_host_mesh)
        py_proc_mesh = ProcMesh._from_rust(hy_proc_mesh, py_host_mesh)
        py_proc_mesh._start_root_logging()
        ctx.actor_instance.proc_mesh = py_proc_mesh
        ctx.actor_instance.actor_class = RootClientActor
        # Set the controller before other threads can borrow the root instance.
        _, ctx.actor_instance._controller_controller = _get_controller_controller()
    finally:
        _reset_context(token)

    # Register shutdown_context as an atexit handler. Python atexit handlers
    # run in LIFO order. shutdown_tokio_runtime was registered earlier (during
    # module init), so this handler runs first — ensuring the actor system is
    # cleanly shut down (connections flushed, acks delivered) before the tokio
    # runtime is torn down.
    #
    # The timeout must be short enough that the process exits before
    # the test executor's SIGTERM grace period (~2s). Combined with
    # the 1s shutdown_tokio_runtime timeout, total atexit budget is
    # ~2s, so we allow 1s here. host_timeout bounds each of the two
    # sequential gateway flushes (host, then root client), which otherwise
    # wait out FORWARDER_FLUSH_TIMEOUT when the peer is already gone (e.g.
    # after job.kill() on an attached client). It also bounds how long
    # the root client waits for owned children to clean up, so cleanup
    # is attempted inside this budget rather than abandoned mid-wait.
    def _shutdown_at_exit() -> None:
        try:
            shutdown_context(host_timeout=0.3).get(timeout=1.0)
        except TimeoutError:
            # Best effort only: native shutdown keeps running until the
            # runtime is torn down, and an atexit traceback cannot help.
            pass

    atexit.register(_shutdown_at_exit)

    return ctx


# TODO(T292126430): `_client_context._lock` is not reentrant. A signal handler
# that calls `shutdown_context()` or `context()` while the main thread holds it,
# for example during client bootstrap, deadlocks.
_client_context: _Lazy[Context] = _Lazy(_init_client_context)
_client_attach_to: Optional[str] = None


def _client_attached_to() -> Optional[str]:
    """Return the address used to attach the process-global client."""
    with _client_context._lock:
        return _client_attach_to


def attach(addr: str) -> None:
    """Bootstrap this process's client by attaching its gateway to the
    remote duplex server at ``addr`` (a ZMQ-style address, e.g.
    ``"ipc:///tmp/sock"`` or ``"tcp://host:port"``).

    Outbound client traffic is forwarded over the duplex and the remote
    gateway routes return traffic back, so the client need not be
    directly reachable by the procs in the mesh — e.g. a client running
    outside a Kubernetes cluster whose procs run inside it.

    Must be called before the client context is bootstrapped — i.e.
    before the first ``context()`` / ``this_host()`` / ``this_proc()``
    on the client — because actor and port refs snapshot their
    location when they are created. Repeating the same attachment is a
    no-op. We are working to remove this sequencing dependency so attach
    can be configured independently of first client-context use. Raises
    ``RuntimeError`` if the client context was initialized locally or was
    attached through a different address. ``this_host()`` still names the
    current machine — attach only changes how this host's procs are reached.
    Raises ``WouldBlockRuntime`` if called from inside a Tokio runtime before
    the client has been initialized.
    """
    global _client_attach_to
    with _client_context._lock:
        if _client_context._val is not None:
            if _client_attach_to == addr:
                return
            if _client_attach_to is not None:
                raise RuntimeError(
                    "client is already attached through "
                    f"{_client_attach_to}, not {addr}; detaching is not supported, "
                    "so use a new process to attach through a different address"
                )
            raise RuntimeError(
                "client was initialized without a remote attachment; call "
                "attach(addr) before the first context()/this_host()/this_proc()"
            )
        _client_context._val = _init_client_context(via=addr)
        _client_attach_to = addr


# True once a caller claims shutdown of this process's Monarch client.
# This prevents repeat shutdowns; it does not mean shutdown has finished.
_shutdown_claimed = False


def shutdown_context(host_timeout: float | None = None) -> "Future[None]":
    """Shut down this Python process's Monarch client.

    Call this from the user's Python controller program when it has finished
    using Monarch, not to stop one actor or mesh. Monarch also calls it
    automatically at normal Python interpreter exit. Once shut down, the
    client cannot be restarted in the same process. This does not exit the
    controller program.

    Monarch creates one root client actor for the user's Python controller
    process. The controller's meshes share that root client; it is not created
    once per host or worker. The root client runs on a local Monarch host.
    That host may also have user procs created through
    ``this_host().spawn_procs(...)``. This shuts down those procs, then stops
    the root client, attempts its final flush and closes the transports.
    It does not send a shutdown request to each host in an arbitrary HostMesh.

    Shutdown makes these guarantees about actors:

    * The root client's proc, ``this_proc()``, is destroyed: every actor on it
      is told to stop so it can run ``__cleanup__``.
    * Shutdown waits on all actors at once, for a bounded time derived from
      ``host_timeout`` and capped at 0.5 seconds for each of its waits. If an
      actor is still cleaning up after that, shutdown stops waiting for it and
      continues.
    * Some of those actors own meshes of other actors, local or remote. Their
      cleanup sends those actors a stop without waiting for it to be
      acknowledged. Once the stop is delivered, which the final flush attempts,
      each owned actor is stopping or already terminal, and handles no further
      messages other than status queries.

    This uses the process's initialized client, not the current actor returned
    by ``context()``. There is no controller-only caller check. A worker with
    no initialized client gets an already-completed future without creating
    a client or stopping its current actor. If a worker separately initializes
    its own client, this operation applies to that client. A no-client call
    does not prevent a client created later from being shut down.

    With an initialized client, the first call starts shutdown before it
    returns. Keep that returned future and call ``.get()`` or await it if you
    need to wait for completion. Dropping it does not cancel native shutdown.
    Later calls return already-completed futures, even while the first
    shutdown is still running; calling again is not a way to wait for it.

    Args:
        host_timeout: Timeout in seconds passed to the local host's user-proc
            shutdown. The host and root client's final gateway flushes are
            also capped by this value, as are the root client's waits for
            actors to clean up (each also capped at 0.5 seconds to keep
            process exit prompt). Defaults to a fixed 10 seconds, the same
            as the default ``HYPERACTOR_MESH_TERMINATE_TIMEOUT``, but not
            read from that or any other setting. This is not an overall
            time limit on waiting for shutdown to finish. A supplied
            timeout must be finite, non-negative and less than 2**64
            seconds; an invalid timeout does not claim shutdown.

    Returns:
        Future[None]: Reports completion for the call that starts shutdown.
            Already complete if no client exists or shutdown was already
            claimed. Final flushes are best-effort; completion does not
            guarantee that every message was delivered.
    """
    global _shutdown_claimed
    from monarch._src.actor.future import Future

    # Shutdown has already been claimed. Return immediately without starting
    # another shutdown or waiting for the first to finish.
    if _shutdown_claimed:
        return Future._resolved(None)

    # Wait for any other thread creating the client to finish before checking
    # whether a client exists. The same lock ensures that only one caller
    # starts shutdown.
    with _client_context._lock:
        if _client_context._val is None:
            # CF-1: No client exists yet. Leave the flag false so a client
            # created later can still be shut down.
            return Future._resolved(None)
        # Another caller may have claimed shutdown while we waited for the lock.
        if _shutdown_claimed:
            # Return immediately rather than wait for that shutdown to finish.
            return Future._resolved(None)
        # Reject invalid input before taking responsibility for shutdown. The
        # native binding uses a Duration with u64 seconds and rejects these
        # values before starting work; a rejected call must not prevent a later
        # valid call from shutting down the client.
        if host_timeout is not None and (
            not math.isfinite(host_timeout) or host_timeout < 0 or host_timeout >= 2**64
        ):
            raise ValueError(
                "host_timeout must be finite, non-negative and less than 2**64 seconds"
            )
        # This caller takes responsibility for starting shutdown. The flag
        # records that decision, not completion; the native shutdown starts
        # below, after we release the lock.
        _shutdown_claimed = True

    # Only the call starting shutdown needs this binding. Calls with no client,
    # or with shutdown already claimed, return above without importing it.
    from monarch._rust_bindings.monarch_hyperactor.host_mesh import (
        shutdown_local_host_mesh,
    )

    # This native call shuts down the host's user procs, e.g. those created by
    # this_host().spawn_procs(...). It then stops the root client and attempts
    # its final flush before closing the transports.
    return Future._from_handle(shutdown_local_host_mesh(host_timeout))


def context() -> Context:
    """Return the ``Context`` for the currently executing actor.

    Call this from within an endpoint to inspect the running actor and the
    current message's position in the mesh. Outside an actor (on the client) it
    returns the root client context. Raises ``WouldBlockRuntime`` rather than
    attempting fresh root-client bootstrap from inside a Tokio runtime; an
    already-initialized client can still be reused there.

    ``shutdown_context()`` always targets the process's client; it does not
    use this function to select an actor to stop.
    """
    c = _context.get()
    if c is None:
        c = _client_context.get()
        _set_context(c)
    return c


_transport: Optional[BindSpec] = None
_transport_lock = threading.Lock()


def enable_transport(transport: "ChannelTransport | str") -> None:
    """
    Allow monarch to communicate with transport type 'transport'
    This must be called before any other calls in the monarch API.
    If it isn't called, we will implicitly call
    `monarch.enable_transport(ChannelTransport.Unix)` on the first monarch call.

    Currently only one transport type may be enabled at one time.
    In the future we may allow multiple to be enabled.

    Supported transport values:
        - ChannelTransport enum: ChannelTransport.Unix, ChannelTransport.TcpWithHostname, etc.
        - string short cuts for the ChannelTransport enum:
            - "tcp": ChannelTransport.TcpWithHostname
            - "ipc": ChannelTransport.Unix
            - "metatls": ChannelTransport.MetaTlsWithIpV6
            - "metatls-hostname": ChannelTransport.MetaTlsWithHostname
            - "tls": ChannelTransport.Tls (uses configurable TLS certs)
        - ZMQ-style URL format string for explicit address, e.g.:
            - "tcp://127.0.0.1:8080"

    For Meta usage, use metatls-hostname
    """
    if isinstance(transport, str):
        # Handle string shortcuts for the ChannelTransport enum,
        resolved = {
            "tcp": ChannelTransport.TcpWithHostname,
            "ipc": ChannelTransport.Unix,
            "metatls": ChannelTransport.MetaTlsWithIpV6,
            "metatls-hostname": ChannelTransport.MetaTlsWithHostname,
            "tls": ChannelTransport.Tls,
        }.get(transport)
        if resolved is not None:
            transport_config = BindSpec(resolved)
        else:
            transport_config = BindSpec(transport)
    else:
        # ChannelTransport enum
        transport_config = BindSpec(transport)

    global _transport

    if _context.get() is not None:
        # Context already initialized. It is only an error to enable a *different* transport;
        # re-enabling the same transport is a no-op.
        with _transport_lock:
            if _transport == transport_config:
                return
        raise RuntimeError(
            "`enable_transport()` must be called before any other calls in the monarch API. "
            "If it isn't called, we will implicitly call `monarch.enable_transport(ChannelTransport.Unix)` "
            "on the first monarch call."
        )
    with _transport_lock:
        if _transport is not None and _transport != transport_config:
            raise RuntimeError(
                f"Only one transport type may be enabled at one time. "
                f"Currently enabled transport type is `{_transport}`. "
                f"Attempted to enable transport type `{transport_config}`."
            )
        _transport = transport_config
    # pyre-ignore[6]: BindSpec is accepted by configure. We just do not expose
    # it in the method's signature since BindSpec is not a public type.
    configure(default_transport=transport_config)


@dataclass
class DebugContext:
    pdb_wrapper: Optional[PdbWrapper] = None

    @staticmethod
    def get() -> "DebugContext":
        return _debug_context.get()

    @staticmethod
    def set(debug_context: "DebugContext") -> None:
        _debug_context.set(debug_context)


_debug_context: contextvars.ContextVar[DebugContext] = contextvars.ContextVar(
    "monarch.actor_mesh._debug_context"
)

T = TypeVar("T")
P = ParamSpec("P")
R = TypeVar("R")
A = TypeVar("A")


def _check_endpoint_arguments(
    method_name: MethodSpecifier,
    signature: inspect.Signature,
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
) -> None:
    """
    Check that the arguments match the expected signature for the endpoint.

    For Init methods, the message args contain an ActorInitArgs wrapper, so we
    unpack it and validate the actual constructor arguments.
    For ExplicitPort methods, the signature expects (self, port, *args, **kwargs),
    so we bind with two None placeholders for self and port.
    For other methods, the signature expects (self, *args, **kwargs),
    so we bind with one None placeholder for self.
    """
    match method_name:
        # pyrefly: ignore [invalid-pattern]
        case MethodSpecifier.Init():
            # For Init, args[0] is ActorInitArgs which wraps the real constructor args
            if len(args) != 1 or not isinstance(args[0], ActorInitArgs):
                raise TypeError("Init message must contain exactly one ActorInitArgs")
            init_args = args[0]
            # Validate the actual constructor arguments against the signature
            signature.bind(None, *init_args.args, **kwargs)
        # pyrefly: ignore [invalid-pattern]
        case MethodSpecifier.ExplicitPort():
            signature.bind(None, None, *args, **kwargs)
        case _:
            signature.bind(None, *args, **kwargs)


def _create_endpoint_message(
    method_name: MethodSpecifier,
    signature: inspect.Signature,
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    port_ref: "Optional[PortRef | OncePortRef]",
    proc_mesh: "Optional[ProcMesh]",
    correlation_id: int | None = None,
) -> PendingMessage:
    """
    Create a PythonMessage for sending to an actor endpoint.

    Checks arguments, flattens them, and creates the appropriate message based on
    whether the arguments contain monarch references.

    Returns:
        PythonMessage ready to be sent to the actor mesh
    """
    _check_endpoint_arguments(method_name, signature, args, kwargs)
    referenced = None
    if pass_by_reference.signature_passes_by_reference(signature):
        referenced = pass_by_reference.reference_arguments(
            signature, args, kwargs, proc_mesh
        )
    if referenced is not None:
        args, kwargs, tokens = referenced
        try:
            pickling_state = pickle(
                (args, kwargs),
                allow_tensor_engine_references=True,
                allow_mesh_references=True,
            )
        except BaseException:
            pass_by_reference._release(tokens)
            raise
    else:
        pickling_state = pickle(
            (args, kwargs),
            allow_tensor_engine_references=True,
            allow_mesh_references=True,
        )
    objects = pickling_state.tensor_engine_references()
    if not objects:
        # `PythonMessageKind.CallMethod` is a pyo3 complex-enum variant; both type
        # checkers model it as the classmethod-property getter, not the constructor.
        # pyrefly: ignore [bad-argument-count]
        message_kind = PythonMessageKind.CallMethod(
            method_name,  # pyre-ignore[19]
            port_ref,
            correlation_id,
        )
    else:
        message_kind = create_actor_message_kind(
            method_name, proc_mesh, objects, port_ref, correlation_id
        )

    # pyrefly: ignore [bad-argument-type]
    return PendingMessage(message_kind, pickling_state)


def _dispatch_actor_rref(
    endpoint: Any,
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
) -> Any:
    _check_endpoint_arguments(endpoint._name, endpoint._signature, args, kwargs)
    state = pickle((args, kwargs))
    return actor_rref(endpoint, state)


@overload
def as_endpoint(
    not_an_endpoint: Callable[P, R],
    *,
    propagate: Propagator = None,
    explicit_response_port: Literal[False] = False,
) -> Endpoint[P, R]: ...


@overload
def as_endpoint(
    not_an_endpoint: Callable[Concatenate["PortProtocol[R]", P], None],
    *,
    propagate: Propagator = None,
    explicit_response_port: Literal[True],
) -> Endpoint[P, R]: ...


def as_endpoint(
    not_an_endpoint: Any,
    *,
    propagate: Propagator = None,
    explicit_response_port: bool = False,
) -> Any:
    """Treat an actor method that is not an ``@endpoint`` as one.

    Use this to call a plain method of a spawned actor through the messaging
    adverbs when the method was not decorated with ``@endpoint``, for example
    ``as_endpoint(actor.method).call(...)``. The options match those of
    ``endpoint``. On an actor whose endpoints are all ``def``, the method must
    be a plain ``def`` as well: the actor has no event loop, so an ``async def``
    method fails with ``TypeError``.

    Args:
        not_an_endpoint: An unannotated method of a spawned actor.
        propagate: Tensor-shape propagation for ``rref``; see ``endpoint``.
        explicit_response_port: When ``True``, the method receives a ``Port``
            as its first argument and sends its result through it; see
            ``endpoint``.

    Returns:
        An ``Endpoint`` exposing the messaging adverbs.

    Raises:
        ValueError: If ``not_an_endpoint`` is not a method of a spawned actor.
    """
    if not isinstance(not_an_endpoint, NotAnEndpoint):
        raise ValueError("expected an method of a spawned actor")
    kind = (
        MethodSpecifier.ExplicitPort
        if explicit_response_port
        else MethodSpecifier.ReturnsResponse
    )
    return not_an_endpoint._ref._endpoint(
        # pyrefly: ignore [bad-argument-count, bad-argument-type]
        kind(not_an_endpoint._name),
        getattr(not_an_endpoint._ref, not_an_endpoint._name),
        propagate,
    )


class Accumulator(Generic[P, R, A]):
    """
    Accumulate the result of a broadcast invocation of an endpoint
    across a sliced mesh.

    Usage:
            >>> counter = Accumulator(Actor.increment, 0, lambda x, y: x + y)
    """

    def __init__(
        self, endpoint: Endpoint[P, R], identity: A, combine: Callable[[A, R], A]
    ) -> None:
        """
        Args:
            endpoint: Endpoint to accumulate the result of.
            identity: Initial value of the accumulated value before the first combine invocation.
            combine: Lambda invoked for combining the result of the endpoint with the accumulated value.
        """
        self._endpoint: Endpoint[P, R] = endpoint
        self._identity: A = identity
        self._combine: Callable[[A, R], A] = combine

    def accumulate(self, *args: P.args, **kwargs: P.kwargs) -> "Future[A]":
        """
        Accumulate the result of the endpoint invocation.

        The endpoint invocation starts when this method is called; a failure to
        start it raises here. The fold remains lazy and begins when the returned
        Future is first observed.

        An ``await`` runs the fold on the awaiting loop. ``.get()`` runs it on
        a private loop on the calling thread. This keeps a sync actor's endpoint
        and nested Monarch Future work on its driver thread, without creating a
        helper thread. Inside an ``@returns_future`` body, nested Futures must
        instead be awaited; calling ``.get()`` raises ``WouldBlockRuntime``.
        Other code that calls ``.get()`` from a thread already running an event
        loop warns and falls back to a short-lived helper thread, while still
        blocking the caller's loop.

        Args:
            args: Arguments to pass to the endpoint.
            kwargs: Keyword arguments to pass to the endpoint.

        Returns:
            Future that resolves to the accumulated value.
        """
        return self._fold(self._endpoint.stream(*args, **kwargs))

    @returns_future
    async def _fold(self, results: Iterator[Future[R]]) -> A:
        value = self._identity
        for result in results:
            value = self._combine(value, await result)
        return value


@rust_struct("monarch_hyperactor::value_mesh::ValueMesh")
class ValueMesh(MeshTrait, Generic[R]):
    """
    A mesh that holds the result of an endpoint invocation.

    ValueMesh is returned when calling `.get()` on a Future from an endpoint
    invocation on an ActorMesh or ProcMesh, or by awaiting the Future directly.
    It contains the return values from all actors in the mesh, organized by
    their coordinates.

    Iteration:
        The most efficient way to iterate over a ValueMesh is using `.items()`,
        which yields (point, value) tuples:

        >>> for point, result in value_mesh.items():
        ...     rank = point["hosts"] * gpus_per_host + point["gpus"]
        ...     print(f"Rank {rank}: {result}")

        You can also iterate over just values:

        >>> for result in value_mesh.values():
        ...     process(result)

    Accessing specific values:
        Use `.item()` to extract a single value from a singleton mesh:

        >>> single_value = value_mesh.slice(hosts=0, gpus=0).item()

        Or with keyword arguments for multi-dimensional access:

        >>> value = value_mesh.item(hosts=0, gpus=0)

    Mesh operations:
        ValueMesh supports the same operations as other MeshTrait types:

        - `.flatten(dimension)`: Flatten to a single dimension
        - `.slice(**coords)`: Select a subset of the mesh

    Examples:
        >>> # Sync API - Get results from all actors
        >>> results = actor_mesh.endpoint.call(arg).get()
        >>> for point, result in results.items():
        ...     print(f"Actor at {point}: {result}")
        >>>
        >>> # Async API - Await the future directly
        >>> results = await actor_mesh.endpoint.call(arg)
        >>> for point, result in results.items():
        ...     print(f"Actor at {point}: {result}")
        >>>
        >>> # Access a specific actor's result
        >>> result_0 = results.item(hosts=0, gpus=0)
        >>>
        >>> # Flatten and iterate
        >>> for point, result in results.flatten("rank").items():
        ...     print(f"Rank {point.rank}: {result}")
    """

    def __init__(self, shape: Shape, values: List[R]) -> None: ...
    def __len__(self) -> int: ...

    @property
    def _shape(self) -> Shape: ...

    def get(self, rank: int) -> R: ...

    def _new_with_shape(self, shape: Shape) -> "ValueMesh[R]":
        # Build a map from current global ranks -> local indices.
        cur_ranks = list(self._shape.ranks())
        pos = {g: i for i, g in enumerate(cur_ranks)}
        # For each global rank of the target shape, pull from our
        # current local index.
        remapped = [self.get(pos[g]) for g in shape.ranks()]
        return ValueMesh(shape, remapped)

    def item(self, **kwargs: int) -> R:
        """
        Get the value at the given coordinates.

        Args:
            kwargs: Coordinates to get the value at.

        Returns:
            Value at the given coordinate.

        Raises:
            KeyError: If invalid coordinates are provided.
        """
        coordinates = [kwargs.pop(label) for label in self._labels]
        if kwargs:
            raise KeyError(f"item has extra dimensions: {list(kwargs.keys())}")

        global_rank = self._ndslice.nditem(coordinates)  # May include offset.
        # Map global -> local (position in this shape's rank order).
        ranks = list(self._shape.ranks())
        try:
            local_idx = ranks.index(global_rank)
        except ValueError:
            # Shouldn't happen if Shape is consistent, but keep a clear
            # error.
            raise IndexError(f"rank {global_rank} not in current shape")
        try:
            # pyre-ignore[21]: monarch.common only exists with tensor engine
            from monarch.common.device_mesh import no_mesh
        except ImportError:
            return self.get(local_idx)
        with no_mesh.activate():
            return self.get(local_idx)

    def items(self) -> Iterable[Tuple[Point, R]]:
        """
        Generator that returns values for the provided coordinates.

        Returns:
            Values at all coordinates.
        """
        extent = self._shape.extent
        for i, _global_rank in enumerate(self._shape.ranks()):
            # pyrefly: ignore [invalid-yield]
            yield Point(i, extent), self.get(i)

    def values(self) -> Iterable[R]:
        """
        Generator that iterates over just the values in the mesh.

        Returns:
            Values at all coordinates.
        """
        ...

    def __iter__(self) -> Iterator[Tuple[Point, R]]:
        return iter(self.items())

    def __repr__(self) -> str:
        body = indent(pformat(tuple(self.items())), "  ")
        return f"ValueMesh({self._shape.extent}):\n{body}"

    @property
    def _ndslice(self) -> NDSlice:
        return self._shape.ndslice

    @property
    # pyrefly: ignore [bad-override]
    def _labels(self) -> Iterable[str]:
        return self._shape.labels

    def __reduce__(self) -> Tuple[Type["ValueMesh[R]"], Tuple[Shape, List[R]]]:
        return (ValueMesh, (self._shape, list(self.values())))


def send(
    endpoint: Endpoint[P, R],
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    port: "Optional[Port[R]]" = None,
    selection: Selection = "all",
) -> None:
    """
        Fire-and-forget broadcast invocation of the endpoint across a given selection of the mesh.

        This sends the message to all actors but does not wait for any result. Use the port provided to
        send the response back to the caller.

    Args:
        endpoint: Endpoint to invoke.
        args: Arguments to pass to the endpoint.
        kwargs: Keyword arguments to pass to the endpoint.
        port: Handle to send the response to.
        selection: Selection query representing a subset of the mesh.
    """
    endpoint._send(
        args, kwargs, port._port_ref if port is not None else None, selection
    )


@rust_struct("monarch_hyperactor::actor::Port")
class Port(Generic[R]):
    """
    Handle used to send reliable in-order messages through a channel to
    a PortReceiver.
    """

    def __init__(
        self,
        port_ref: PortRef | OncePortRef,
        instance: HyInstance,
        rank: Optional[int],
    ) -> None: ...

    def send(self, obj: R) -> None:
        """
            Fire-and-forget send R-typed objects in order
            through a channel to its corresponding PortReceiver.

        Args:
            obj: R-typed object to send.
        """
        ...

    def _send_message(self, message: PythonMessage) -> None: ...

    def _pending_result(self, result: object) -> PendingMessage:
        state = pickle(
            result,
            allow_tensor_engine_references=False,
            allow_mesh_references=True,
        )
        kind = cast(PythonMessageKind, cast(Any, PythonMessageKind.Result)(self._rank))
        return PendingMessage(kind, state)

    async def _resolve_and_send(self, result: object) -> None:
        # This is Port.send with mesh-reference resolution inserted before the
        # already-serialized Result message is posted.
        message = self._pending_result(result)
        resolved = message.try_resolve_now()
        if resolved is None:
            resolved = await message.resolve()
        self._send_message(resolved)

    def _resolve_and_send_blocking(self, result: object) -> None:
        """Resolve and send from a sync actor's driver, blocking until any
        pending mesh-reference resolution completes."""
        message = self._pending_result(result)
        resolved = message.try_resolve_now()
        if resolved is None:
            resolved = message.resolve().get()
        self._send_message(resolved)

    def exception(self, obj: Exception) -> None: ...

    def __reduce__(self) -> Tuple[Any, Tuple[Any, ...]]:
        """
        When Port is sent over the wire, we do not want to send the actor instance
        from the current context. Instead, we want to reconstruct the Port with
        the receiver's context, since that is where the message will be sent
        from through this port.
        """

        def _reconstruct_port(
            port_ref: PortRef | OncePortRef, rank: Optional[int]
        ) -> "Port[R]":
            # Bind to the actor whose context is current. Decoding an endpoint
            # reply installs the calling actor's, whether unpickling runs on an
            # observer's thread, on Tokio or from a lazy cell (REPLY-1, see
            # `pickle.rs`), so a worker without Monarch context never
            # bootstraps a client here.
            return Port(port_ref, context().actor_instance._as_rust(), rank)

        return (
            _reconstruct_port,
            (self._port_ref, self._rank),
        )

    @property
    def return_undeliverable(self) -> bool:
        """Whether to return undeliverable messages to the sender. By default, this is True.
        Setting to False means that if the user of this port cannot deliver the message, it will
        not be returned to the sender and will be dropped. Use this sparingly as
        it could lead to unexpected hangs instead of errors that propagate back
        to the owner of the actor"""
        ...

    @return_undeliverable.setter
    def return_undeliverable(self, value: bool) -> None: ...

    @property
    def _port_ref(self) -> PortRef | OncePortRef: ...

    @property
    def _rank(self) -> Optional[int]: ...


R = TypeVar("R")

T = TypeVar("T")


# advance lower-level API for sending messages. This is intentially
# not part of the Endpoint API because they way it accepts arguments
# and handles concerns is different.
class Channel(Generic[R]):
    """
    An advanced low level API for a communication channel used for message passing
    between actors.

    Provides static methods to create communication channels with port pairs
    for sending and receiving messages of type R.
    """

    @staticmethod
    def open(once: bool = False) -> Tuple["Port[R]", "PortReceiver[R]"]:
        """ """
        actor_instance = context().actor_instance
        mailbox = actor_instance._mailbox
        handle, receiver = mailbox.open_once_port() if once else mailbox.open_port()
        port_ref = handle.bind()
        hy_instance = actor_instance._as_rust()
        port = Port(port_ref, hy_instance, None)
        return (
            port,
            PortReceiver(mailbox, receiver),
        )

    @staticmethod
    def open_ranked(once: bool = False) -> Tuple["Port[R]", "RankedPortReceiver[R]"]:
        send, recv = Channel[R].open()
        return (send, recv.ranked())


class PortReceiver(Generic[R]):
    """
    Receiver for messages sent through a communication channel.

    Handles receiving R-typed objects sent from a corresponding Port.
    """

    _ranked: bool = False

    def __init__(
        self,
        mailbox: Mailbox,
        receiver: "PortReceiverBase",
    ) -> None:
        self._mailbox: Mailbox = mailbox
        self._receiver = receiver

    def recv(self) -> "Future[R]":
        """Return a Future for one message from this receiver, decoded to its value.

        The receive starts when the Future is first observed; a Future that is
        never observed takes nothing. Every observer of the Future shares its one
        result, and a timed-out or interrupted ``get()`` leaves the receive
        running; observe the same Future again to obtain its result.

        Once an observation has started the receive, dropping the Future requests
        a stop once no observer remains. This is cooperative: a message arriving
        before the stop is processed can still be taken. Cancelling ``await`` or
        ``as_asyncio()`` leaves an internal native waiter alive, so that receive
        continues until a message arrives or receiving fails.
        """
        return Future._from_handle(self._receiver.recv(self._ranked))

    def ranked(self) -> "RankedPortReceiver[R]":
        return RankedPortReceiver[R](self._mailbox, self._receiver)


class RankedPortReceiver(PortReceiver[Tuple[int, R]]):
    _ranked = True


singleton_shape = Shape([], NDSlice(offset=0, sizes=[], strides=[]))


MESSAGES_HANDLED: Counter = METER.create_counter("py_mesages_handled")


@dataclass
class ActorInitArgs:
    Class: Type["Actor"]
    proc_mesh: Optional["ProcMesh"]
    controller_controller: Optional["_ControllerController"]
    name: str
    creator: Optional[CreatorInstance]
    args: Tuple[Any, ...]


class _QueuePanicFlag:
    """Store a panic so the dispatch loop can re-raise it after cleanup.

    Re-raising after ``handle()`` returns ensures its cleanup runs first.
    """

    def __init__(self) -> None:
        self.panic_exception: BaseException | None = None

    def signal_panic(self, ex: BaseException) -> None:
        self.panic_exception = ex


# Queue-dispatch invariants:
#
# QD-1 (bounded-dispatch-streak): `_dispatch_loop` dispatches at most
#   `_DISPATCH_BATCH` messages between two of its own yields to the event loop,
#   and only those yields reset the count: a handler's suspensions and an
#   empty-receiver wait in `recv()` do not. It yields before taking the next
#   message, so cancelling it during the yield leaves that message queued. It
#   bounds completed dispatches, not how long one handler runs. Enforced by the
#   streak counter in `_dispatch_loop`.
# QD-2 (dispatch-order): messages are dispatched in queue order, and a yield
#   between batches does not reorder them. Enforced by the single FIFO receiver
#   and asyncio's FIFO ready queue.

# Messages `_dispatch_loop` dispatches back to back before it yields (QD-1).
_DISPATCH_BATCH = 64


async def _yield_to_loop() -> None:
    """Give every ready task on the actor's loop a chance to run (QD-1)."""
    await asyncio.sleep(0)


# HOT PATH: Be mindful of performance when making changes here.
# To test how performance is affected by a change, run the RPC benchmarks in
# `monarch/python/benches/`.
async def _dispatch_loop(
    actor: Any,
    receiver: "Receiver[QueuedMessage]",
    self_instance: "Instance",
    callbacks_pending: "CallbacksPending",
) -> None:
    """
    Message loop for queue-dispatch mode. Called from Rust Actor::init.

    Yields to the event loop after at most `_DISPATCH_BATCH` messages
    dispatched back to back, so a backlog cannot hold the loop indefinitely
    (QD-1).

    Args:
        actor: The Python actor object that implements ``handle``.
        receiver: Channel receiver for queued messages.
        self_instance: The actor's own Instance, used to kill self on
            an unhandled exception.
        callbacks_pending: Truthy while ``_callback_loop`` has work pending.
    """
    # Messages dispatched since this loop last yielded (QD-1).
    streak = 0
    while True:
        msg = None
        try:
            # QD-1: yield before taking the next message, so a cancellation
            # here leaves it queued. Only this yield resets the count, not a
            # wait inside `recv()` or a handler's suspension.
            if streak == _DISPATCH_BATCH:
                await _yield_to_loop()
                streak = 0
            msg = await receiver.recv()
            streak += 1
            # `recv` doesn't yield when a message is already queued, and an
            # endpoint that never awaits doesn't either, so a backlog would
            # starve `_callback_loop` without this.
            if callbacks_pending:
                await asyncio.sleep(0)
            await _handle_queued_message(actor, msg)
        except asyncio.CancelledError:
            return
        except BaseException as e:
            _fail(self_instance, e, None if msg is None else msg.method.name)
            raise


async def _callback_loop(
    actor: Any,
    receiver: "Receiver[QueuedSupervision | QueuedUndeliverable]",
    self_instance: "Instance",
) -> None:
    """
    Runs ``__supervise__`` for each supervision event and
    delivery-failure hooks for each undeliverable message, one at a
    time, as a task beside ``_dispatch_loop`` on the actor's event loop.
    Called from Rust Actor::init.

    This lets these callbacks run at any await point of an endpoint, or between
    endpoints, without blocking the Rust actor from handling messages. The
    verdict is reported back to the Rust actor, which acts on it if the
    callback did not handle the event.
    """
    while True:
        try:
            item = await receiver.recv()
            if isinstance(item, QueuedSupervision):
                callback = actor.__supervise__(item.context, item.failure)
            else:
                callback = actor._handle_delivery_failure_event(
                    item.context, item.envelope
                )
            # A separate task, so a `CancelledError` raised by the callback is
            # reported as its verdict rather than stopping this loop. Only
            # cancelling this task, as stop does, interrupts the wait.
            task = asyncio.ensure_future(callback)
            try:
                await asyncio.wait((task,))
            except asyncio.CancelledError:
                task.cancel()
                raise
            try:
                handled = bool(task.result())
            except (Exception, asyncio.CancelledError) as e:
                item._raised(e)
            else:
                item._handled(handled)
        except asyncio.CancelledError:
            return
        except BaseException as e:
            _fail(self_instance, e, None)
            raise


# HOT PATH: Be mindful of performance when making changes here.
# To test how performance is affected by a change, run the RPC benchmarks in
# `monarch/python/benches/`.
async def _handle_queued_message(actor: Any, msg: "QueuedMessage") -> None:
    """Handle a single queued message."""

    panic_flag = _QueuePanicFlag()
    try:
        await actor.handle(
            msg.context,
            msg.method,
            msg.bytes,
            panic_flag,
            msg.local_state,
            msg.refs,
            msg.response_port,
            msg.correlation_id,
        )
    except BaseException:
        msg._report_failed()
        raise
    _finish_queued_message(msg, panic_flag)


def _finish_queued_message(msg: "QueuedMessage", panic_flag: _QueuePanicFlag) -> None:
    """Report a message whose handler returned: failed, re-raising the panic it
    signalled, or complete."""
    if panic_flag.panic_exception is not None:
        msg._report_failed()
        raise panic_flag.panic_exception
    msg._report_complete()


# Sync-actor invariants (SA-*):
#
# SA-1 (no loop): Monarch creates no persistent event loop for a sync actor,
#   and enters its `__init__`, endpoints, `__supervise__` and `__cleanup__` with
#   no running loop. A nested `.get()` may run the driver thread's private loop
#   for its duration.
# SA-2 (one thread): a sync actor's user code runs on its driver thread, one
#   item at a time.
# SA-3 (control first): a queued control item runs before the next queued
#   message; enforced by SI-1. The driver claims a callback when it dequeues it
#   and then reads `SyncInbox.stopping()` as false; SI-6 drops a callback it has
#   not claimed when cleanup sets the flag, without reporting a verdict.
# SA-4 (stop order): while the inbox remains usable, stop runs `__cleanup__`
#   on the driver after any active item and before queued messages, which are
#   discarded. Rust `Actor::cleanup` joins the driver exactly once before
#   returning, with the GIL released while it waits, unless hyperactor's
#   cleanup timeout cancels `Actor::cleanup`; the driver then runs the queued
#   `__cleanup__` after its active item and exits unjoined. If
#   `SyncInbox.next()` fails, the driver kills the actor, reporting the
#   failure, and ends; cleanup joins it and returns a driver-exited or
#   producer-lost error without running `__cleanup__`.
# SA-5 (class checked before use): `_MeshInterface.of` checks an actor class
#   before any native side effect that spawns it on the ProcMesh route,
#   installs it as a proc launcher, or joins a mesh of it. It rejects a class
#   that doesn't subclass `Actor` or that has an endpoint whose name a mesh
#   already uses. Through `_actor_kind`, it decides the class's kind and
#   rejects a class whose endpoints mix kinds or whose hooks don't match it:
#   a sync actor's `__cleanup__`, `__supervise__`, and delivery-failure hooks
#   must be sync, and an async-endpoint actor's `__cleanup__` must be async.
#   An `ActorMesh` is built only from the record `of` returns, so no mesh
#   wraps an unchecked class; unpickling prepares the record in the
#   receiving process. The root-client and low-level routes state
#   `ActorKind.ASYNC`.


# HOT PATH: Be mindful of performance when making changes here.
# To test how performance is affected by a change, run the RPC benchmarks in
# `monarch/python/benches/`.
def _sync_dispatch_loop(
    actor: "_Actor",
    inbox: "SyncInbox",
    self_instance: "Instance",
) -> None:
    """
    Message loop of a sync actor's driver thread, which Rust `Actor::init`
    starts (SA-1, SA-2).

    Runs control items before messages (SA-3) and returns after running
    `__cleanup__` (SA-4), or once the inbox closes. After an exception escapes
    a message's handling, or a callback raises a `BaseException` that is not an
    `Exception`, it kills the actor and serves only control items until cleanup.
    A failure to receive kills the actor and ends the loop (SA-4).
    """
    failed = False
    while True:
        try:
            item = inbox.next()
        # Return rather than re-raise: a retained traceback would keep this
        # frame, and with it the inbox, alive, so cleanup would wait on a queue
        # nobody reads. `kill` carries the diagnostic.
        except BaseException as e:  # noqa: B036
            self_instance.kill("".join(TracebackException.from_exception(e).format()))
            return
        if item is None:
            return
        if isinstance(item, SyncCleanup):
            actor._run_cleanup(item)
            return
        try:
            if isinstance(item, (QueuedSupervision, QueuedUndeliverable)):
                # SA-3: reading the flag claims the item; an unclaimed item
                # is dropped, which reports no verdict.
                if not inbox.stopping():
                    if isinstance(item, QueuedSupervision):
                        actor._run_supervise(item)
                    else:
                        actor._run_undeliverable(item)
            elif not failed:
                _handle_queued_message_sync(actor, item)
            else:
                # Received after the actor was killed: never handled.
                item._report_failed()
        except BaseException as e:  # noqa: B036 - kill, then drain until cleanup
            callback = isinstance(item, (QueuedSupervision, QueuedUndeliverable))
            _fail(self_instance, e, None if callback else item.method.name)
            failed = True


# HOT PATH: Be mindful of performance when making changes here.
# To test how performance is affected by a change, run the RPC benchmarks in
# `monarch/python/benches/`.
def _handle_queued_message_sync(actor: "_Actor", msg: "QueuedMessage") -> None:
    """Handle a single queued message on a sync actor's driver thread."""
    panic_flag = _QueuePanicFlag()
    try:
        actor.handle_sync(
            msg.context,
            msg.method,
            msg.bytes,
            panic_flag,
            msg.local_state,
            msg.refs,
            msg.response_port,
            msg.correlation_id,
        )
    except BaseException:
        msg._report_failed()
        raise
    _finish_queued_message(msg, panic_flag)


class _Actor:
    """
    This is the message handling implementation of a Python actor.

    The layering goes:
        Rust `PythonActor` -> `_Actor` -> user-provided `Actor` instance

    Messages are received from the Rust backend, and forwarded to the `handle`
    methods on this class.

    This class wraps the actual `Actor` instance provided by the user, and
    routes messages to it, managing argument serialization/deserialization and
    error handling.
    """

    def __init__(self) -> None:
        self.instance: object | None = None
        # TODO: (@pzhang) remove this with T229200522
        self._saved_error: ActorError | None = None
        self._method_cache: Dict[str, Tuple[Callable[..., Any], bool, bool]] = {}

    # HOT PATH: Be mindful of performance when making changes here.
    # To test how performance is affected by a change, run the RPC benchmarks in
    # `monarch/python/benches/`.
    async def handle(
        self,
        ctx: Context,
        method: MethodSpecifier,
        message: FrozenBuffer,
        panic_flag: PanicFlag,
        local_state: List[Any],
        mesh_references: List[Any],
        response_port: "PortProtocol[Any]",
        correlation_id: int | None = None,
    ) -> None:
        """Handle a message for an async actor, on its event loop."""
        MESSAGES_HANDLED.add(1)

        # Initialize method_name before try block so it's always defined
        method_name = method.name

        # response_port can be None. If so, then sending to port will drop the response,
        # and raise any exceptions to the caller.

        try:
            prepared = self._prepare(
                ctx, method, message, local_state, mesh_references, response_port
            )
            if prepared is None:
                return
            args, kwargs, response_port = prepared
            the_method, should_instrument, is_coro = self._lookup(ctx, method_name)

            # Bracket the real user-method invocation so the actor reports it
            # as in-flight (PE-2: only the invocation, never Init/plumbing).
            # The finally drains on normal return, exception, panic, and
            # cancellation; `_execution_start` returns 0 (a no-op token) when
            # the instance has no tracker.
            token = ctx.actor_instance._execution_start(method_name)
            try:
                if is_coro:
                    if should_instrument:
                        with span_with_correlation_id(method_name, correlation_id):
                            result = await the_method(*args, **kwargs)
                    else:
                        result = await the_method(*args, **kwargs)
                    self._maybe_exit_debugger()
                else:
                    # A plain method called through `as_endpoint`; an async
                    # actor's own endpoints are all coroutines.
                    with fake_sync_state():
                        if should_instrument:
                            with span_with_correlation_id(method_name, correlation_id):
                                result = the_method(*args, **kwargs)
                        else:
                            result = the_method(*args, **kwargs)
                        self._maybe_exit_debugger()
            finally:
                ctx.actor_instance._execution_finish(token)

            result = _maybe_reply_by_reference(self, method_name, response_port, result)
            response = response_port._resolve_and_send(result)
            # LocalPort and DroppingPort complete synchronously; Port returns a
            # coroutine because mesh references may require async resolution.
            if response is not None:
                await response
        except Exception as e:
            self._report_exception(e, ctx, method_name, response_port)
        except BaseException as e:
            self._report_panic(e, ctx, method_name, panic_flag)
            raise

    # HOT PATH: Be mindful of performance when making changes here.
    # To test how performance is affected by a change, run the RPC benchmarks in
    # `monarch/python/benches/`.
    def handle_sync(
        self,
        ctx: Context,
        method: MethodSpecifier,
        message: FrozenBuffer,
        panic_flag: PanicFlag,
        local_state: List[Any],
        mesh_references: List[Any],
        response_port: "PortProtocol[Any]",
        correlation_id: int | None = None,
    ) -> None:
        """Handle a message for a sync actor, on its driver thread. Differs from
        `handle` in calling the body and sending the reply inline, and in
        rejecting a coroutine method, which has no event loop to run on."""
        MESSAGES_HANDLED.add(1)
        method_name = method.name
        try:
            prepared = self._prepare(
                ctx, method, message, local_state, mesh_references, response_port
            )
            if prepared is None:
                return
            args, kwargs, response_port = prepared
            the_method, should_instrument, is_coro = self._lookup(ctx, method_name)
            if is_coro:
                # Only `as_endpoint` can reach one: a sync actor's own
                # endpoints are all plain `def`.
                raise TypeError(
                    f"{ctx.actor_instance.name}.{method_name} is an async def method, "
                    "but its actor's endpoints are all def, so it has no event "
                    "loop to run on"
                )

            token = ctx.actor_instance._execution_start(method_name)
            try:
                if should_instrument:
                    with span_with_correlation_id(method_name, correlation_id):
                        result = the_method(*args, **kwargs)
                else:
                    result = the_method(*args, **kwargs)
                self._maybe_exit_debugger()
            finally:
                ctx.actor_instance._execution_finish(token)

            result = _maybe_reply_by_reference(self, method_name, response_port, result)
            response_port._resolve_and_send_blocking(result)
        except Exception as e:
            self._report_exception(e, ctx, method_name, response_port)
        except BaseException as e:
            self._report_panic(e, ctx, method_name, panic_flag)
            raise

    def _prepare(
        self,
        ctx: Context,
        method: MethodSpecifier,
        message: FrozenBuffer,
        local_state: List[Any],
        mesh_references: List[Any],
        response_port: "PortProtocol[Any]",
    ) -> "Tuple[Tuple[Any, ...], Dict[str, Any], PortProtocol[Any]] | None":
        """The steps before a message's body runs. Returns the body's arguments
        and the port its result goes to, or None once an `Init` message has
        constructed the actor and replied."""
        _set_context(ctx)

        DebugContext.set(DebugContext())

        args, kwargs = PicklingState(message, local_state, mesh_references).unpickle()

        match method:
            # pyrefly: ignore [invalid-pattern]
            case MethodSpecifier.Init():
                ins = ctx.actor_instance
                (args,) = args
                init_args = cast(ActorInitArgs, args)
                Class = init_args.Class
                ins.proc_mesh = cast("ProcMesh", init_args.proc_mesh)
                ins._controller_controller = cast(
                    "_ControllerController", init_args.controller_controller
                )
                ins.name = init_args.name
                ins.creator = init_args.creator
                args = init_args.args
                ins.rank = ctx.message_rank
                ins.actor_class = Class
                try:
                    self.instance = Class(*args, **kwargs)
                    # Check if there's a tensor engine mock registered for this actor class.
                    # If so, set _mock_tensor_engine_factory on the Instance for use by
                    # Instance.spawn_tensor_engine().
                    from monarch._src.actor.mock import get_tensor_engine_factory

                    mock_factory = get_tensor_engine_factory(Class)
                    if mock_factory is not None:
                        ins._mock_tensor_engine_factory = (
                            lambda proc_mesh: mock_factory(proc_mesh)
                        )
                    # PY-SYS-2: If Class._is_system_actor is true,
                    # ins.set_system() must run during
                    # MethodSpecifier::Init before first
                    # introspection publish.
                    if getattr(Class, "_is_system_actor", False):
                        ins.set_system()
                    self._maybe_exit_debugger()
                except Exception as e:
                    self._saved_error = ActorError.from_call(
                        e, f"{ins.name}.{method.name}", ins.actor_id
                    )
                    raise
                response_port.send(None)
                return None
            # pyrefly: ignore [invalid-pattern]
            case MethodSpecifier.ReturnsResponse():
                pass
            # pyrefly: ignore [invalid-pattern]
            case MethodSpecifier.ExplicitPort():
                if self._passes_by_reference(
                    method.name
                ) and pass_by_reference.caller_is_current_process(response_port):
                    args = (pass_by_reference.ReferencePort(response_port), *args)
                else:
                    args = (response_port, *args)
                response_port = DroppingPort()

        return args, kwargs, response_port

    def _passes_by_reference(self, method_name: str) -> bool:
        if self.instance is None:
            return False
        method = getattr(self.instance, method_name, None)
        return isinstance(method, EndpointProperty) and bool(
            getattr(method, "_pass_by_reference", False)
        )

    def _lookup(
        self, ctx: Context, method_name: str
    ) -> Tuple[Callable[..., Any], bool, bool]:
        """The bound user method for `method_name`, whether to instrument it,
        and whether it is a coroutine function."""
        if self.instance is None:
            assert self._saved_error is not None
            error_message = (
                f'Actor object is missing when executing method "{method_name}" on actor {ctx.actor_instance.actor_id}. '
                f"This is due to an earlier error: {self._saved_error}."
            )
            raise AssertionError(error_message)

        if method_name not in self._method_cache:
            the_method = getattr(self.instance, method_name)
            should_instrument = False

            if isinstance(the_method, EndpointProperty):
                should_instrument = the_method._instrument
                the_method = functools.partial(the_method._method, self.instance)

            self._method_cache[method_name] = (
                the_method,
                should_instrument,
                inspect.iscoroutinefunction(the_method),
            )

        return self._method_cache[method_name]

    def _report_exception(
        self,
        e: Exception,
        ctx: Context,
        method_name: str,
        response_port: "PortProtocol[Any]",
    ) -> None:
        """Send an `Exception` from a message to its caller."""
        log_endpoint_exception(e, method_name, ctx.actor_instance.actor_id)
        self._post_mortem_debug(e.__traceback__)
        response_port.exception(
            ActorError.from_call(
                e,
                f"{ctx.actor_instance.name}.{method_name}",
                ctx.actor_instance.actor_id,
            )
        )

    def _report_panic(
        self,
        e: BaseException,
        ctx: Context,
        method_name: str,
        panic_flag: PanicFlag,
    ) -> None:
        """Signal a `BaseException` from a message to Rust; the caller re-raises it."""
        self._post_mortem_debug(e.__traceback__)
        # A BaseException can be thrown in the case of a Rust panic.
        # In this case, we need a way to signal the panic to the Rust side.
        # See [Panics in async endpoints]
        try:
            panic_flag.signal_panic(
                ActorError.from_call(
                    e,
                    f"{ctx.actor_instance.name}.{method_name}",
                    ctx.actor_instance.actor_id,
                )
            )
        except Exception:
            # The channel might be closed if the Rust side has already detected the error
            pass

    def _maybe_exit_debugger(self, do_continue: bool = True) -> None:
        if (pdb_wrapper := DebugContext.get().pdb_wrapper) is not None:
            if do_continue:
                pdb_wrapper.clear_all_breaks()
                pdb_wrapper.do_continue("")
            pdb_wrapper.end_debug_session()
        DebugContext.set(DebugContext())

    def _post_mortem_debug(self, exc_tb: Any) -> None:
        from monarch._src.actor.debugger.debug_controller import debug_controller

        if (pdb_wrapper := DebugContext.get().pdb_wrapper) is not None:
            with fake_sync_state():
                ctx = context()
                msg_rank = ctx.message_rank
                pdb_wrapper = PdbWrapper(
                    msg_rank.rank,
                    {k: msg_rank[k] for k in msg_rank},
                    ctx.actor_instance.actor_id,
                    debug_controller(),
                )
                DebugContext.set(DebugContext(pdb_wrapper))
                pdb_wrapper.post_mortem(exc_tb)
                self._maybe_exit_debugger(do_continue=False)

    async def _handle_delivery_failure_event(
        self, cx: Context, message: UndeliverableMessageEnvelope
    ) -> bool:
        """Dispatch a delivery-failure hook on an async actor."""
        handle_undeliverable = self._user_handle_delivery_failure(cx, message)
        if handle_undeliverable is None:
            return False
        if inspect.iscoroutinefunction(handle_undeliverable):
            return await handle_undeliverable(message)
        with fake_sync_state():
            return handle_undeliverable(message)

    def _user_handle_delivery_failure(
        self, cx: Context, message: UndeliverableMessageEnvelope
    ) -> Callable[[UndeliverableMessageEnvelope], Any] | None:
        """Select the generic override, or the hook for the root failure kind."""
        _set_context(cx)
        return _delivery_failure_hook(self.instance, message)

    def _run_undeliverable(self, item: QueuedUndeliverable) -> None:
        """Run a sync actor's undeliverable-message callback on its driver and
        report the verdict on ``item``."""
        try:
            callback = self._user_handle_delivery_failure(item.context, item.envelope)
            handled = callback is not None and bool(callback(item.envelope))
        except Exception as e:
            item._raised(e)
        else:
            item._handled(handled)

    def _user_supervise(self, cx: Context) -> Callable[..., Any] | None:
        """The user's ``__supervise__``, or None if it has no override."""
        _set_context(cx)
        instance = self.instance
        if instance is None:
            # This could happen because of the following reasons. Both
            # indicates a possible bug in the framework:
            # 1. the execution of the previous message for "__init__" failed,
            #    but that error is not surfaced to the caller.
            #      - TODO(T229200522): there is a known bug. fix it.
            # 2. this message is delivered to this actor before the previous
            #    message of "__init__" is delivered. Out-of-order delivery
            #    should never happen. It indicates either a bug in the
            #    message delivery mechanism, or the framework accidentally
            #    mixed the usage of cast and direct send.

            error_message = f"Actor object is missing when executing method __supervise__ on actor {cx.actor_instance.actor_id}."
            if self._saved_error is not None:
                error_message += (
                    f" This is likely due to an earlier error: {self._saved_error}"
                )
            raise AssertionError(error_message)

        supervise = getattr(instance, "__supervise__", None)
        # If there is no __supervise__ override, the default is to return
        # None. The supervision error is not handled here and will propagate
        # to the next owner.
        return supervise if _is_user_override(supervise) else None

    async def __supervise__(self, cx: Context, *args: Any, **kwargs: Any) -> object:
        """Dispatch an async actor's ``__supervise__``.

        Mirrors ``__cleanup__``: both sync and async user methods are
        supported. An ``async def`` user method is awaited on the actor's
        asyncio event loop; a sync one runs under :func:`fake_sync_state` so
        it cannot observe a running loop.
        """
        supervise = self._user_supervise(cx)
        if supervise is None:
            return None
        if inspect.iscoroutinefunction(supervise):
            return await supervise(*args, **kwargs)
        else:
            with fake_sync_state():
                return supervise(*args, **kwargs)

    def _run_supervise(self, item: QueuedSupervision) -> None:
        """Run a sync actor's ``__supervise__`` on its driver thread and report
        the verdict on ``item``. A `BaseException` that is not an `Exception`
        propagates to the driver, which kills the actor."""
        try:
            supervise = self._user_supervise(item.context)
            handled = supervise is not None and bool(supervise(item.failure))
        except Exception as e:
            item._raised(e)
        else:
            item._handled(handled)

    def _user_cleanup(
        self, cx: Context, exc: str | Exception | None
    ) -> Tuple[Callable[..., Any], Exception | None] | None:
        """The user's ``__cleanup__`` and the exception to pass it, or None if
        there is nothing to clean up."""
        _context.set(cx)
        instance = self.instance
        if instance is None:
            # If there is no instance, there's nothing to clean up, the actor
            # was never constructed
            return None

        # Forward a call to cleanup on this actor to the user-provided instance.
        cleanup = getattr(instance, "__cleanup__", None)
        if cleanup is None or not _is_user_override(cleanup):
            return None

        if isinstance(exc, str):
            # Wrap the string in an exception object so the main API of __cleanup__
            # is to take an optional exception object.
            # The raw string is used for wider compatibility with other error
            # types for now.
            exc = Exception(exc)
        return cleanup, exc

    async def __cleanup__(self, cx: Context, exc: str | Exception | None) -> None:
        """Cleans up any resources owned by an async Actor before stopping.
        Automatically called even if there is an error"""
        found = self._user_cleanup(cx, exc)
        if found is None:
            return None
        cleanup, exc = found
        if inspect.iscoroutinefunction(cleanup):
            return await cleanup(exc)
        else:
            with fake_sync_state():
                return cleanup(exc)

    def _run_cleanup(self, item: SyncCleanup) -> None:
        """Run a sync actor's ``__cleanup__`` on its driver thread, and complete
        ``item`` with its outcome."""
        try:
            found = self._user_cleanup(item.context, item.error)
            if found is not None:
                cleanup, exc = found
                cleanup(exc)
        # Rust waits on the item's Handle, so every outcome must settle it.
        except BaseException as e:  # noqa: B036
            item.completer.set_exception(e)
        else:
            item.completer.set_result(None)

    def __repr__(self) -> str:
        return f"_Actor(instance={self.instance!r})"


F = TypeVar("F", bound=Callable[..., Any])


def _maybe_reply_by_reference(
    actor: "_Actor",
    method_name: str,
    response_port: Any,
    result: Any,
) -> Any:
    """Return a pass-by-reference token for `result` when the endpoint opted in
    and the caller runs in this process; otherwise return `result` unchanged."""
    if not actor._passes_by_reference(method_name):
        return result
    if not pass_by_reference.caller_is_current_process(response_port):
        return result
    return pass_by_reference.reference_reply(result)


def _doc_stub(fn: F) -> F:
    """Mark a hook that ``Actor`` or ``ClientHooks`` declares only for its
    documentation, so that :func:`_is_user_override` does not count it as an
    override."""
    # pyre-ignore[16]: function attributes are dynamic
    fn._monarch_doc_stub = True
    return fn


def _is_user_override(method: Any) -> bool:
    """Return True if ``method`` is a real user override, not a doc stub."""
    return method is not None and not getattr(method, "_monarch_doc_stub", False)


def _delivery_failure_hook(
    hooks: object, message: UndeliverableMessageEnvelope
) -> Callable[[UndeliverableMessageEnvelope], Any] | None:
    """The generic delivery-failure override on ``hooks``, or its override for
    the root failure kind, or None if it has neither."""
    callback = getattr(hooks, "_handle_delivery_failure_event", None)
    if _is_user_override(callback):
        return callback
    failure = message.root_delivery_failure()
    if failure is None:
        return None
    if failure.kind == DeliveryFailureKind.InvalidReference:
        hook = "_handle_invalid_reference"
    elif failure.kind == DeliveryFailureKind.Expired:
        hook = "_handle_expired_delivery"
    else:
        hook = "_handle_undeliverable_message"
    callback = getattr(hooks, hook, None)
    return callback if _is_user_override(callback) else None


def _actor_kind(Class: type) -> ActorKind:
    """The kind of actor ``Class`` defines: sync when it declares at least one
    endpoint and every endpoint is a plain ``def``, otherwise async. Raise
    ``ValueError`` if its endpoints or hooks don't match that kind (SA-5)."""
    sync_endpoints: list[str] = []
    async_endpoints: list[str] = []
    for attr_name in dir(Class):
        attr_value = getattr(Class, attr_name, None)
        if isinstance(attr_value, EndpointProperty):
            if inspect.iscoroutinefunction(attr_value._method):
                async_endpoints.append(attr_name)
            else:
                sync_endpoints.append(attr_name)
    cleanup = getattr(Class, "__cleanup__", None)
    supervise = getattr(Class, "__supervise__", None)
    # None means there is no override.
    async_cleanup = (
        inspect.iscoroutinefunction(cleanup) if _is_user_override(cleanup) else None
    )
    async_supervise = (
        inspect.iscoroutinefunction(supervise) if _is_user_override(supervise) else None
    )

    if sync_endpoints and async_endpoints:
        raise ValueError(
            f"{Class} mixes both async and sync endpoints."
            "Synchronous endpoints cannot be mixed with async endpoints because they can cause the asyncio loop to deadlock if they wait."
            f"sync: {sync_endpoints} async: {async_endpoints}"
        )
    if sync_endpoints and async_cleanup:
        raise ValueError(
            f"{Class} has sync endpoints, but an async __cleanup__. Make sure __cleanup__ is also synchronous."
            "Synchronous endpoints cannot be mixed with async endpoints because they can cause the asyncio loop to deadlock if they wait."
            f"sync: {sync_endpoints}"
        )
    # Check for False explicitly because None means there is no override.
    if async_endpoints and async_cleanup is False:
        raise ValueError(
            f"{Class} has async endpoints, but a synchronous __cleanup__. Make sure __cleanup__ is also async."
            "Synchronous endpoints cannot be mixed with async endpoints because they can cause the asyncio loop to deadlock if they wait."
            f"async: {async_endpoints}"
        )
    if sync_endpoints and async_supervise:
        raise ValueError(
            f"{Class} has sync endpoints, but an async __supervise__. "
            "Make sure __supervise__ is also synchronous. "
            f"sync: {sync_endpoints}"
        )
    for hook in (
        "_handle_delivery_failure_event",
        "_handle_invalid_reference",
        "_handle_expired_delivery",
        "_handle_undeliverable_message",
    ):
        callback = getattr(Class, hook, None)
        if (
            sync_endpoints
            and _is_user_override(callback)
            and inspect.iscoroutinefunction(callback)
        ):
            raise ValueError(
                f"{Class} has sync endpoints, but an async {hook}. "
                f"Make sure {hook} is also synchronous. sync: {sync_endpoints}"
            )
    return ActorKind.SYNC if sync_endpoints else ActorKind.ASYNC


class Actor(MeshTrait):
    """Base class for actors.

    Subclass ``Actor`` to define an actor, and decorate the methods that form
    its public API with ``@endpoint``. Actors are spawned onto a ``ProcMesh``
    (for example with ``this_proc().spawn(...)``), after which their endpoints
    are invoked remotely through the messaging adverbs. Each actor processes its
    messages sequentially and participates in the supervision tree.

    An endpoint that calls ``os.fork()`` must not let the child return or
    await into the copied event loop; the child must end in ``os._exit()`` or
    ``os.exec*()``, and under asyncio's default event-loop policy may run a
    fresh loop with ``asyncio.run()`` first (WF-3 in
    ``monarch/_src/actor/bootstrap.py``).
    """

    @functools.cached_property
    def logger(cls) -> logging.Logger:
        lgr = logging.getLogger(cls.__class__.__name__)
        lgr.setLevel(logging.DEBUG)
        return lgr

    @property
    def _ndslice(self) -> NDSlice:
        raise NotImplementedError(
            "actor implementations are not meshes, but we can't convince the typechecker of it..."
        )

    @property
    def _labels(self) -> Tuple[str, ...]:
        raise NotImplementedError(
            "actor implementations are not meshes, but we can't convince the typechecker of it..."
        )

    # pyrefly: ignore [not-a-type]
    def _new_with_shape(self, shape: Shape) -> Self:
        raise NotImplementedError(
            "actor implementations are not meshes, but we can't convince the typechecker of it..."
        )

    @property
    def initialized(self) -> Any:
        raise NotImplementedError(
            "actor implementations are not meshes, but we can't convince the typechecker of it..."
        )

    def stop(self, reason: str = "stopped by client") -> "Future[None]":
        raise NotImplementedError(
            "actor implementations are not meshes, but we can't convince the typechecker of it..."
        )

    if TYPE_CHECKING:
        # Declared only for the type checker: runtime properties here would
        # stop an actor from assigning its own `self.region` or
        # `self.actor_class`.
        @property
        def region(self) -> Region: ...

        @property
        def actor_class(self) -> "type[Actor]": ...

    def actor_addrs(self) -> list[ActorAddr]:
        raise NotImplementedError(
            "actor implementations are not meshes, but we can't convince the typechecker of it..."
        )

    # Methods to be (optionally) overridden by user code
    @_doc_stub
    def _handle_delivery_failure_event(
        self, message: UndeliverableMessageEnvelope
    ) -> bool | Awaitable[bool]:
        """Handle any delivery failure, overriding the kind-specific hooks.

        Inspect ``message.root_delivery_failure()`` for its kind and reason.
        Return True to absorb the failure or False to retain the existing
        default directly, without calling a kind-specific Python hook.
        Unhandled metadata-only reports remain fatal; returned messages use
        the Rust default for their failure kind.
        Prefer a kind-specific override when your policy applies to only one
        failure kind. An async actor may use a sync or async override; a sync
        actor requires a sync override. Callbacks share the lifecycle and
        scheduling described by ``_handle_undeliverable_message``.
        """
        return False

    @_doc_stub
    def _handle_invalid_reference(
        self, message: UndeliverableMessageEnvelope
    ) -> bool | Awaitable[bool]:
        """Handle an invalid destination, including a stopped or failed actor.

        ``message.root_delivery_failure().invalid_reference_reason`` gives
        the reason. Return True to absorb the failure; False fails this actor.
        This hook runs when ``_handle_delivery_failure_event`` is not overridden.
        Customize it for expected terminal recipients while preserving errors
        for other invalid references. ``HandlerNotBound`` also occurs when a
        handler was never registered; a dropped reply port is ``PortGone``.
        """
        return False

    @_doc_stub
    def _handle_expired_delivery(
        self, message: UndeliverableMessageEnvelope
    ) -> bool | Awaitable[bool]:
        """Handle a message that exceeded its delivery hop TTL.

        Return True to absorb the failure; False fails this actor. This hook
        runs when ``_handle_delivery_failure_event`` is not overridden.
        Customize it only when the application deliberately tolerates losing
        a message that exhausted its hop TTL.
        """
        return False

    @_doc_stub
    def _handle_undeliverable_message(
        self, message: UndeliverableMessageEnvelope
    ) -> bool | Awaitable[bool]:
        """Handle a transport failure or a destination port whose recipient is gone.

        This hook runs when ``_handle_delivery_failure_event`` is not overridden.
        Return True to absorb the failure or False to retain the existing default
        handling. Inspect ``message.root_delivery_failure()`` for its reason.
        For returned messages, the default absorbs ``PortGone`` and ordinary
        transport failures; ``OversizedFrame`` fails this actor. Unhandled
        metadata-only reports remain fatal. Customize this hook for request
        bookkeeping or diagnostics, or raise to make transport failure fatal.

        This may be sync or async for an async actor; a sync actor requires a
        sync override. It runs one callback at a time alongside
        ``__supervise__``. A pending async-actor call is cancelled if the actor
        stops; a sync actor finishes a callback it has started and drops one it
        has not."""
        # Return False to indicate that the undeliverable message was not handled.
        return False

    @_doc_stub
    def __supervise__(self, failure: MeshFailure) -> bool | Awaitable[bool]:
        """Called when the actor observes a failure in a resource that it
        owns. A resource is a host, proc, actor, or meshes of these.
        If a truthy value is returned, the failure is considered handled and will not
        propagate any further. If a falsey value is returned, the failure will be
        further sent to the owner of this Actor.
        Note that this is *not* called for errors within this Actor.

        Rank failures in an owned ``ActorMesh`` are reported independently. A
        mesh with ``N`` ranks may call this method multiple times for that mesh,
        but it will call at most once per failed rank, for at most ``N`` total
        rank-scoped failure callbacks. Once ``N`` callbacks have arrived for a
        mesh, no more rank-scoped failure callbacks should arrive for that mesh.
        If only some ranks fail, the mesh remains usable through slices that
        exclude the failed ranks.

        Overrides may be declared with either ``def`` or ``async def``, except
        that an actor whose endpoints are all ``def`` needs a ``def`` override.
        An ``async def`` override is awaited on the actor's asyncio event loop --
        the same loop that runs endpoint coroutines -- so it can ``await``
        other endpoints or I/O. A sync override cannot call
        ``asyncio.get_running_loop``: an actor whose endpoints are all ``def``
        runs it on its own thread, which has no event loop, between messages.
        If the override raises, the exception is treated as a new supervision
        event chained to the one being handled, matching the ``__exit__``
        convention of context managers.

        Failures are supervised one at a time. In an async actor this runs in a
        task on the actor's event loop, which may run at any ``await`` that
        suspends, whether in an endpoint (concurrent or not) or in a task the
        actor started, so state this method changes may differ after any such
        ``await``; the actor keeps handling messages while this is pending, so
        messages that arrive after the failure may be handled before it runs.
        In an actor whose endpoints are all ``def``, it runs on the actor's own
        thread after the message in progress and before any queued message.
        Sync code is never interrupted. An ``async def`` override may await the
        actor's own endpoints. The actor only fails once this returns a falsey
        value or raises. If the actor stops first, an async actor's pending
        call is cancelled; an actor whose endpoints are all ``def`` finishes a
        call it has started before cleaning up, and drops one it has not.

        This method is documentation-only on ``Actor``; subclasses provide the
        real implementation.
        """
        ...

    @_doc_stub
    def __cleanup__(self, exc: Exception | None) -> None | Awaitable[None]:
        """Called when the actor stops, normally (via ``ActorMesh.stop()``) or
        because of an error. The same ``__cleanup__`` runs in both cases;
        ``exc`` is ``None`` on a normal stop and carries the exception on an
        error stop. It is *not* called on fatal failures such as OOMs, panics,
        or signals like ``SIGSEGV``. If it exceeds ``HYPERACTOR_CLEANUP_TIMEOUT``,
        the actor is placed in an error state without waiting for it: an async
        override is cancelled, while a sync one in an actor whose endpoints are
        all ``def`` still runs to completion on the actor's thread.

        By the time this runs, every mesh this actor owns has been told to stop,
        so owned actor meshes and proc meshes are no longer usable from this
        method. Stopping does not wait for owned actors to finish: they may
        still be running their own ``__cleanup__``. For shutdown work that
        needs an owned mesh, expose a dedicated endpoint and call it before
        ``stop()``.

        Use ``__cleanup__`` to release resources the actor owns directly: open
        files, network connections, background threads, asyncio tasks, and the
        like -- not other actors or procs.

        Overrides may be declared with either ``def`` or ``async def``; the
        async-ness must match the actor's endpoints. Actors with sync endpoints
        require a sync ``__cleanup__``; actors with async endpoints require an
        async ``__cleanup__``. An ``async def`` override is awaited on the
        actor's asyncio event loop -- the same loop that runs endpoint
        coroutines -- so it can ``await`` other endpoints or I/O. In an actor
        whose endpoints are all ``def``, the override runs on the actor's own
        thread, which has no event loop, after the message in progress;
        messages still queued behind it are discarded. If the override raises,
        the exception becomes a supervision event and will notify the owner.

        This method is documentation-only on ``Actor``; subclasses provide the
        real implementation.
        """
        ...


@dataclass(frozen=True)
class _EndpointSpec:
    """An actor class's endpoint, resolved for attaching to a mesh."""

    # The name the endpoint is attached under.
    name: str
    # How the mesh invokes the endpoint.
    specifier: MethodSpecifier
    # The signature of the endpoint's method.
    signature: inspect.Signature
    # How the endpoint propagates its results.
    propagator: Propagator


@dataclass(frozen=True)
class _MeshInterface(Generic[T]):
    """An actor class checked for use as an actor, with its endpoints
    resolved and its kind decided.

    `of` runs every check that building an `ActorMesh` of the class can fail.
    `ActorMesh` is built only from an interface, so building a mesh can't
    fail on its class, and no mesh wraps an unchecked one. Being usable as a mesh
    is part of being an actor class, so a path that runs a class without
    building a mesh of it, such as installing a proc launcher, checks it
    too. Each path that runs or wraps a class prepares its interface before
    its first side effect (SA-5).
    """

    # The actor class.
    actor_class: Type[T]
    # Its endpoints, in `dir` order.
    endpoints: Tuple[_EndpointSpec, ...]
    # Whether the native actor runs it as a sync or an async actor.
    kind: ActorKind

    @staticmethod
    def of(Class: Type[T]) -> "_MeshInterface[T]":
        """Check `Class` for use as an actor, resolve its endpoints and decide
        its kind. Raise `TypeError` for a non-class. Raise `ValueError` for
        a class that doesn't subclass `Actor`, for an endpoint whose name
        a mesh already uses or whose signature can't be read, or for
        endpoints and hooks that don't match the actor's kind (SA-5)."""
        if not isinstance(Class, type):
            raise TypeError(f"expected an actor class, got {type(Class).__name__}")
        if not issubclass(Class, Actor):
            raise ValueError(f"{Class} must subclass monarch.actor.Actor.")
        endpoints: list[_EndpointSpec] = []
        for attr_name in dir(Class):
            attr_value = getattr(Class, attr_name, None)
            if isinstance(attr_value, EndpointProperty):
                # The ActorMesh builtin methods may clash with user-defined endpoints,
                # check for this and raise an explainable error.
                if ActorMesh._defines(attr_name):
                    existing_attr = getattr(ActorMesh, attr_name, "an instance field")
                    raise ValueError(
                        "ActorMesh has an attribute that collides with an endpoint name: "
                        f"attribute={attr_name}, ActorMesh.{attr_name}={existing_attr}, endpoint={attr_value}"
                    )
                # Convert string method name to appropriate MethodSpecifier
                kind = (
                    MethodSpecifier.ExplicitPort
                    if attr_value._explicit_response_port
                    else MethodSpecifier.ReturnsResponse
                )
                try:
                    signature = inspect.signature(attr_value._method)
                except (TypeError, ValueError) as error:
                    raise ValueError(
                        f"cannot read the signature of endpoint {attr_name} of {Class}: {error}"
                    ) from error
                if getattr(attr_value, "_pass_by_reference", False):
                    signature = pass_by_reference.mark_signature(signature)
                endpoints.append(
                    _EndpointSpec(
                        name=attr_name,
                        # pyrefly: ignore [bad-argument-count, bad-argument-type]
                        specifier=kind(attr_name),
                        signature=signature,
                        propagator=attr_value._propagator,
                    )
                )
        return _MeshInterface(Class, tuple(endpoints), _actor_kind(Class))


class ActorMesh(MeshTrait, Generic[T]):
    """
    A group of actor instances of the same class.

    Represents a collection of T-typed actor instances spawned at most once per process
    that can be communicated with collectively or individually. Provides
    methods for spawning actors, managing their lifecycle, and creating
    endpoints for method invocation across the mesh.
    """

    # The fields `__init__` sets on every mesh. Like the class's own
    # attributes, they are names an endpoint can't use.
    _FIELDS: frozenset[str] = frozenset(
        {
            "__name__",
            "_mesh_name",
            "_interface",
            "_inner",
            "_shape",
            "_proc_mesh",
            "_owner_children",
        }
    )

    def __init__(
        self,
        interface: _MeshInterface[T],
        name: str,
        inner: "ActorMeshProtocol",
        shape: Shape,
        proc_mesh: "Optional[ProcMesh]",
    ) -> None:
        # Class name of the actor.
        self.__name__: str = interface.actor_class.__name__
        # The name user gives when spawning the mesh
        self._mesh_name = name
        # Kept so that slices are built without checking the class again.
        self._interface: _MeshInterface[T] = interface
        self._inner: "ActorMeshProtocol" = inner
        self._shape = shape
        self._proc_mesh = proc_mesh
        # The spawning instance's `_children`, which keeps this mesh alive
        # until it is stopped.
        self._owner_children: "Optional[List[ActorMesh[Any] | ProcMesh]]" = None

        for endpoint in interface.endpoints:
            setattr(
                self,
                endpoint.name,
                self._bind(endpoint.specifier, endpoint.signature, endpoint.propagator),
            )

    @classmethod
    def _defines(cls, name: str) -> bool:
        """Whether every mesh already has an attribute `name`: one of its
        fields, or an attribute of its class."""
        return name in cls._FIELDS or any(name in vars(base) for base in cls.__mro__)

    @property
    def _class(self) -> Type[T]:
        return self._interface.actor_class

    def __getattr__(self, attr: str) -> NotAnEndpoint:
        if attr in dir(self._class):
            return NotAnEndpoint(self, attr)
        raise AttributeError(attr)

    def _endpoint(
        self,
        name: MethodSpecifier,
        impl: Callable[Concatenate[Any, P], Awaitable[R]],
        propagator: Propagator,
    ) -> Any:
        return self._bind(name, inspect.signature(impl), propagator)

    def _bind(
        self,
        name: MethodSpecifier,
        signature: inspect.Signature,
        propagator: Propagator,
    ) -> ActorEndpoint:
        return ActorEndpoint(
            self._inner,
            name,
            self._shape,
            self._mesh_name,
            signature,
            self._proc_mesh,
            propagator,
        )

    def __reduce_ex__(
        self, protocol: Any
    ) -> "Tuple[Callable[..., ActorMesh[T]], Tuple[Any, ...]]":
        return _unpickle_actor_mesh, (
            self._class,
            self._mesh_name,
            self._inner,
            self._shape,
            self._proc_mesh,
        )

    @property
    def _ndslice(self) -> NDSlice:
        return self._shape.ndslice

    @property
    # pyrefly: ignore [bad-override]
    def _labels(self) -> Iterable[str]:
        return self._shape.labels

    def _new_with_shape(self, shape: Shape) -> "ActorMesh[T]":
        sliced = self._inner.new_with_region(shape.region)
        return ActorMesh(
            self._interface, self._mesh_name, sliced, shape, self._proc_mesh
        )

    def __repr__(self) -> str:
        return f"ActorMesh(class={self._class}, shape={self._shape}), inner={type(self._inner)})"

    def stop(self, reason: str = "stopped by client") -> Future[None]:
        """Start stopping this actor mesh and return a Future for completion.

        For every kind of mesh, the Future completes once each actor has
        finished its ``__cleanup__`` and reached a terminal status (stopped or
        failed), or once the wait for an actor that does not respond times out.
        This differs from the stop that an owner's ``__cleanup__`` or
        ``shutdown_context()`` sends to the meshes it owns, which does not wait.
        Dropping the Future or timing out while waiting does not cancel the stop.
        ``reason`` is included in the shutdown message sent to the actors.
        """
        instance = context().actor_instance._as_rust()
        stopping = Future._from_handle(self._inner.stop(instance, reason))
        # The accepted stop runs without this object, so the owner can let go.
        owner, self._owner_children = self._owner_children, None
        if owner is not None:
            try:
                owner.remove(self)
            except ValueError:
                pass
        return stopping

    @property
    def _created(self) -> Future[None]:
        """Wait for Python's deferred native spawn, without waiting for actors
        to start."""
        return Future._from_handle(self._inner._created())

    @property
    def initialized(self) -> Future[None]:
        """Return a Future that waits for the mesh's actors to start.

        This waits for native actor initialization, which precedes the Python
        actor's ``__init__`` message.

        For a pending slice, reading this property starts the work to create
        the native slice, even if the Future is never observed.

        The Future fails if the mesh is stopping or stopped.
        """
        instance = context().actor_instance._as_rust()
        return Future._from_handle(self._inner.initialized(instance))

    @property
    def _name(self) -> Future[str]:
        """Return a Future for the mesh's name. Pending meshes wait for creation."""
        # Not called "name" to avoid clashing with a common endpoint name.
        return Future._from_handle(self._inner.name())

    @property
    def region(self) -> Region:
        """The region of the mesh."""
        return self._shape.region

    def actor_addrs(self) -> list[ActorAddr]:
        """The addresses of this mesh's actors, in rank order.

        A pending mesh raises `ValueError`; wait for `initialized` first.
        """
        return self._python_actor_mesh().actor_addrs()

    @property
    def actor_class(self) -> Type[T]:
        """The actor class Python uses to expose this mesh's endpoints: the
        class it was spawned with, or for a mesh received from elsewhere, the
        class it was received as."""
        return self._class

    def _python_actor_mesh(self) -> PythonActorMesh:
        """The native mesh behind this mesh. Any other inner raises `TypeError`."""
        if not isinstance(self._inner, PythonActorMesh):
            raise TypeError(f"not a native actor mesh: {self._inner!r}")
        return self._inner


def _unpickle_actor_mesh(
    Class: Type[T],
    name: str,
    inner: "ActorMeshProtocol",
    shape: Shape,
    proc_mesh: "Optional[ProcMesh]",
) -> ActorMesh[T]:
    """Rebuild a mesh received by pickle. The record isn't pickled, so the
    class is checked again in this process (SA-5)."""
    return ActorMesh(_MeshInterface.of(Class), name, inner, shape, proc_mesh)


_DEFAULT_ACTOR_ERROR_MESSAGE = "A remote actor call has failed."


class ActorError(Exception):
    """A failed remote actor call, with the remote exception as ``__cause__``.

    Raised by itself, it means the endpoint raised and the actor still runs.
    When an exception kills the actor instead, calls raise
    ``ActorFailedError``, a ``SupervisionError``, with the ``ActorError`` as
    its ``__cause__``.

    The constructor accepts a message or an exception and an optional message.
    ``exception`` exposes the cause and ``exception_formatted`` stores the
    remote traceback text used by ``str()``.
    Remote traceback frames retain only code locations and have empty locals
    and globals; their exceptions are marked ``remote_traceback = True``.
    """

    def __init__(
        self,
        exception: BaseException | str | None = None,
        message: str = _DEFAULT_ACTOR_ERROR_MESSAGE,
    ) -> None:
        if isinstance(exception, str):
            message = exception
        super().__init__(message)
        self.message = message
        self.exception_formatted = ""
        if not isinstance(exception, BaseException):
            return
        self.__cause__ = exception
        self.__context__ = exception
        # A forwarded ActorError already includes its cause in its cached report.
        includes_cause = isinstance(exception, ActorError) and bool(
            exception.exception_formatted
        )
        self.exception_formatted = "".join(
            line.replace(
                "Traceback (most recent call last):",
                "Traceback of where the remote call failed (most recent call last):",
            )
            for line in TracebackException.from_exception(exception).format(
                chain=not includes_cause
            )
        )

    @property
    def exception(self) -> BaseException:
        """The wrapped exception, if this error has a cause."""
        cause = self.__cause__
        if cause is None:
            raise AttributeError("this ActorError has no cause")
        return cause

    def __str__(self) -> str:
        if self.exception_formatted:
            return f"{self.message}\n {self.exception_formatted}"
        return self.message

    @classmethod
    def from_exception(
        cls,
        exception: BaseException,
        message: str = _DEFAULT_ACTOR_ERROR_MESSAGE,
    ) -> Self:
        """Wrap an exception without changing its cause or context chain."""
        return cls(exception, message)

    @classmethod
    def from_call(cls, exception: BaseException, call: str, actor: ActorAddr) -> Self:
        """Wrap an exception raised by an actor call such as ``"trainer.step"``.

        Each raised exception in the chain gets a note naming ``actor``, so
        receivers can tell where its traceback frames ran. A nested
        ``ActorError`` came from another actor, which noted its own chain, so
        the walk does not descend into it.
        """
        outcome = (
            "failed"
            if isinstance(exception, Exception)
            else "failed with BaseException"
        )
        error = cls.from_exception(exception, f"Actor call {call} {outcome}.")
        note = f"[Remote traceback frames above from {actor}]"
        seen = set()
        pending = [exception]
        while pending:
            current = pending.pop()
            if id(current) in seen:
                continue
            seen.add(id(current))
            if current.__traceback__ is not None and note not in getattr(
                current, "__notes__", ()
            ):
                current.add_note(note)
            if not isinstance(current, ActorError):
                pending.extend(
                    link
                    for link in (current.__cause__, current.__context__)
                    if link is not None
                )
        return error


def _kill_with_error(instance: Instance, error: ActorError) -> None:
    """Kill ``instance`` because ``error`` escaped its code. Supervisors receive
    ``error`` as ``MeshFailure.actor_error``, and a caller's
    ``SupervisionError`` has it as ``__cause__``."""
    instance._kill_with_exception(str(error).rstrip(), error)


def _fail(instance: Instance, exception: BaseException, method: str | None) -> None:
    """Kill ``instance`` because ``exception`` escaped its code while it ran
    ``method``, if known. See ``_kill_with_error``."""
    call = instance.name if method is None else f"{instance.name}.{method}"
    _kill_with_error(instance, ActorError.from_call(exception, call, instance.actor_id))


def current_actor_name() -> str:
    """Return the actor id of the currently executing actor as a string."""
    return str(context().actor_instance.actor_id)


def current_rank() -> Point:
    """Return the current message's position within its mesh as a ``Point``."""
    return context().message_rank


def current_size() -> Dict[str, int]:
    """Return the size of each mesh dimension for the current message.

    The result maps each dimension label to the number of actors along it.
    """
    r = context().message_rank.extent
    return {k: r[k] for k in r}


class ClientHooks:
    """Hooks that customize how this process's client handles failures.

    The client is the actor behind code that runs outside any actor: it owns
    the meshes that code spawns and sends the messages that code sends.
    Override the hooks you need, sync or async, and pass an instance to
    :func:`set_client_hooks`. The client keeps its default for any hook you do
    not override, and whenever your hook returns False. Hooks run on the
    client actor's own thread, not yours, so guard any state they share with
    your code. Mark overrides with ``@override`` (from ``typing_extensions``
    before Python 3.12) so that a type checker catches a misspelled name::

        class Hooks(ClientHooks):
            @override
            def _handle_invalid_reference(
                self, message: UndeliverableMessageEnvelope
            ) -> bool:
                failure = message.root_delivery_failure()
                return failure is not None and failure.invalid_reference_reason in (
                    InvalidReferenceReason.ActorStopped,
                    InvalidReferenceReason.ActorFailed,
                )

        set_client_hooks(Hooks())
    """

    @_doc_stub
    def __supervise__(self, failure: MeshFailure) -> bool | Awaitable[bool]:
        """Handle a failure of a mesh the client owns, or of the client itself,
        such as a fatal delivery failure that no delivery hook absorbed. Return
        True if you handled it; otherwise the client passes it to
        :func:`unhandled_fault_hook`. If this raises, the client skips
        :func:`unhandled_fault_hook` and stops, interrupting your main thread as
        an unhandled fault does. See :meth:`Actor.__supervise__`."""
        return False

    @_doc_stub
    def _handle_delivery_failure_event(
        self, message: UndeliverableMessageEnvelope
    ) -> bool | Awaitable[bool]:
        """Handle any delivery failure in place of the kind-specific hooks; see
        :meth:`Actor._handle_delivery_failure_event`."""
        return False

    @_doc_stub
    def _handle_invalid_reference(
        self, message: UndeliverableMessageEnvelope
    ) -> bool | Awaitable[bool]:
        """Handle a message the client sent to an invalid destination, such as
        a stopped or failed actor; see :meth:`Actor._handle_invalid_reference`."""
        return False

    @_doc_stub
    def _handle_expired_delivery(
        self, message: UndeliverableMessageEnvelope
    ) -> bool | Awaitable[bool]:
        """Handle a message the client sent that exceeded its delivery hop TTL;
        see :meth:`Actor._handle_expired_delivery`."""
        return False

    @_doc_stub
    def _handle_undeliverable_message(
        self, message: UndeliverableMessageEnvelope
    ) -> bool | Awaitable[bool]:
        """Handle a transport failure or a destination port whose recipient is
        gone; see :meth:`Actor._handle_undeliverable_message`."""
        return False


async def _call_client_hook(hook: Callable[..., Any], *args: Any) -> Any:
    """Call a sync or async client hook. A `SystemExit` that escaped the
    client's callback task would end its event loop without a verdict, so
    wrap any `BaseException` that is not an `Exception` in
    `UnhandledFaultHookException`."""
    from monarch._src.actor.supervision import UnhandledFaultHookException

    try:
        with fake_sync_state():
            result = hook(*args)
        if inspect.isawaitable(result):
            result = await result
    except (Exception, asyncio.CancelledError):
        raise
    except BaseException as e:  # noqa: B036 - catch SystemExit from sys.exit; re-raised wrapped
        raise UnhandledFaultHookException(repr(e)) from e
    return result


class RootClientActor(Actor):
    name: str = "client"
    _hooks: ClientHooks = ClientHooks()

    async def __supervise__(self, failure: MeshFailure) -> bool:
        import os
        import socket
        import sys
        from datetime import datetime

        from monarch._src.actor import supervision
        from monarch._src.actor.supervision import UnhandledFaultHookException
        from monarch.actor import unhandled_fault_hook  # pyre-ignore

        try:
            if await _call_client_hook(self._hooks.__supervise__, failure):
                return True
            if unhandled_fault_hook is not supervision.unhandled_fault_hook:
                # Under warnings-as-errors, still call the hook.
                with contextlib.suppress(FutureWarning):
                    warnings.warn(
                        "Replacing monarch.actor.unhandled_fault_hook is deprecated "
                        "and will stop working in a future release. Override "
                        "__supervise__ in a ClientHooks subclass and pass an "
                        "instance to monarch.actor.set_client_hooks() instead.",
                        FutureWarning,
                        stacklevel=1,
                    )
            with fake_sync_state():
                unhandled_fault_hook(failure)
        except asyncio.CancelledError:
            raise
        except BaseException as e:  # noqa: B036 - catch SystemExit from sys.exit; re-raised wrapped
            pid = os.getpid()
            hostname = socket.gethostname()
            report = failure.report()
            message = (
                f"Unhandled monarch error on the root actor, "
                f"hostname={hostname}, PID={pid} at time {datetime.now()}:\n"
                f"{report}\n"
            )
            sys.stderr.write(message)
            sys.stderr.flush()

            from monarch._rust_bindings.monarch_hyperactor.telemetry import (
                instant_event,
            )

            instant_event(message)
            if isinstance(e, UnhandledFaultHookException):
                raise
            raise UnhandledFaultHookException(repr(e)) from e
        return True

    async def _handle_delivery_failure_event(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        hook = _delivery_failure_hook(self._hooks, message)
        return hook is not None and bool(await _call_client_hook(hook, message))

    @staticmethod
    def _pickled_init_args() -> FrozenBuffer:
        args = (
            ActorInitArgs(RootClientActor, None, None, RootClientActor.name, None, ()),
        )
        kwargs = {}
        state = pickle(
            (args, kwargs),
            allow_tensor_engine_references=False,
        )
        return state.buffer()


def set_client_hooks(hooks: ClientHooks | None) -> None:
    """Set this process's client hooks, replacing any earlier ones; ``None``
    restores the defaults. You may call this before or after the client starts;
    it does not start the client. See :class:`ClientHooks`."""
    if hooks is None:
        hooks = ClientHooks()
    if not isinstance(hooks, ClientHooks):
        raise TypeError(
            f"set_client_hooks() takes a ClientHooks or None, not {type(hooks).__name__}"
        )
    RootClientActor._hooks = hooks


pass_by_reference.install_selection_tracking()

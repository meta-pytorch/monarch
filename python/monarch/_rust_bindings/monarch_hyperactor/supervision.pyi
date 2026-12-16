# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from typing import final, Optional

from monarch._rust_bindings.monarch_hyperactor.context import Instance

class SupervisionError(RuntimeError):
    """
    A supervision failure: an actor that a call or mesh depends on failed,
    stopped, or could not be reached.

    Subclasses name what Monarch observed: ``ActorFailedError``,
    ``ProcessExitedError``, ``ActorUnreachableError``, ``ActorGoneError``, and
    ``ActorStoppedError``. This class itself covers the remaining failures.

    When a Python exception killed the actor at the root of the failure,
    ``__cause__`` is its ``ActorError``; otherwise there is no cause.

    Constructor arguments are positional and are kept as the exception's
    ``args``, so every subclass and field survives pickling.
    """

    def __init__(
        self,
        message: str,
        endpoint: str | None = None,
        /,
    ) -> None: ...
    @property
    def endpoint(self) -> str | None:
        """The endpoint whose call failed, if any."""
        ...

class ActorFailedError(SupervisionError):
    """
    The actor's own code failed: a Python exception escaped it and killed it.
    ``__cause__`` is the ``ActorError`` that carries the exception.

    Contrast ``ActorError`` raised by itself: an endpoint raised, the exception
    went back to that one caller, and the actor still runs.
    ``ActorFailedError`` means the actor is dead, so every call to it fails,
    and retrying cannot succeed.
    """

class SupervisionHandlerError(ActorFailedError):
    """
    The actor's ``__supervise__`` raised while it handled a failure of one of
    its children. The report includes both the error and the child's failure.
    """

@final
class ProcessExitedError(SupervisionError):
    """
    The process that hosted the actor exited, and its host observed how.

    ``signal`` is set if a signal killed the process; ``core_dumped`` tells
    whether it dumped core. Otherwise ``exit_code`` is the process's nonzero
    exit code. Monarch does not attribute the exit: SIGKILL, for example, may
    come from the kernel's out-of-memory killer, a scheduler preemption, or an
    explicit kill.
    """

    def __init__(
        self,
        message: str,
        endpoint: str | None,
        exit_code: int | None,
        signal: int | None,
        core_dumped: bool,
        /,
    ) -> None: ...
    @property
    def exit_code(self) -> int | None: ...
    @property
    def signal(self) -> int | None: ...
    @property
    def core_dumped(self) -> bool: ...

@final
class ActorUnreachableError(SupervisionError):
    """
    Monarch lost contact with the process that hosts the actor.

    Either the process did not answer status requests in time, the supervision
    link to it stopped delivering keepalives, or its host stopped reporting its
    status. Monarch does not know whether the process is still running: it may
    be frozen, its host may be down, or the network may be partitioned.
    Monarch's runtime, not the actor's message handlers, answers these
    requests, so an actor that is busy in a long-running handler is not, by
    itself, reported as unreachable. A process that Monarch observed exiting
    is reported as ``ProcessExitedError`` instead.
    """

@final
class ActorGoneError(SupervisionError):
    """
    The actor's process answered, but has no such actor: it was never spawned
    there, or it is gone and its record was dropped.
    """

@final
class ActorStoppedError(SupervisionError):
    """
    The actor stopped without failing: it, its mesh, or its process was
    stopped, so calls to it cannot complete.
    """

# TODO: Make this an exception subclass
@final
class MeshFailure:
    """
    Contains details about a failure on a mesh. This can be from an ActorMesh,
    ProcMesh, or HostMesh.
    The __str__ of this failure will provide the origin resource (actor, proc, host)
    of the failure along with the reason.
    """
    @property
    def mesh(self) -> object: ...
    @property
    def mesh_name(self) -> str:
        """The name of the mesh that this failure occurred on. Can be compared
        to existing meshes names to determine identity"""
        ...

    @property
    def is_injected(self) -> bool:
        """Whether the reported actor failed directly through fault injection."""
        ...

    @property
    def actor_error(self) -> Exception | None:
        """The ``ActorError`` for the Python exception that killed the actor at
        the root of this failure, with the exception as its ``__cause__``.
        ``None`` if no Python exception killed it, as when its process died or
        it was aborted with a reason."""
        ...

    @property
    def error(self) -> SupervisionError:
        """The ``SupervisionError`` for this failure: the exception that a
        call to the failed actor raises, of the subclass that names what
        Monarch observed. When a Python exception killed the actor at the root
        of the failure, its ``__cause__`` is that exception's ``ActorError``."""
        ...

    def report(self) -> str:
        """
        User-readable error report for this particular failure.
        """
        ...

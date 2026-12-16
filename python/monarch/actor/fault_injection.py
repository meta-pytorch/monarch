# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Minimal actor fault injection for chaos testing.

Enter the injection context before creating the process meshes that will host
the selected actors: a process mesh created inside the context gets the patches
when its processes start. A patched actor also installs the patches in its own
process before its ``__init__`` runs, so the actors that it spawns are patched
even when its process was created before the context; they then stay installed
in that process. When a patched actor starts, it draws its time to failure
from its policy and arms one timer, on its event loop for an async actor or on
a timer thread for a sync actor, which has no event loop. When the timer fires,
it aborts the actor and reports a supervision error to its owner. A replacement
actor draws a new time. A patched supervisor delegates injected failures to its
normal ``__supervise__`` method and propagates every other failure.

Every time to failure comes from a seeded random number generator. Each actor
incarnation draws from its own generator, keyed by the base seed, the actor
class, its rank, and how many actors with that class and rank this process
started before it. Passing the logged seed back to ``inject_actor_failures``
repeats each incarnation's time to failure; the order in which actors start and
messages arrive can still differ between runs.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import math
import random
import threading
from collections import Counter
from collections.abc import Collection, Generator, Mapping
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass
from enum import auto, Enum
from typing import Any, cast

from monarch._rust_bindings.monarch_hyperactor.supervision import MeshFailure
from monarch._src.actor.actor_mesh import Instance
from monarch._src.actor.mock import (
    _ensure_actor_registered,
    patch_actor,
    set_actor_mock_registry_state,
)
from monarch.actor import Actor, context, current_rank

logger: logging.Logger = logging.getLogger(__name__)

# Actors this process started per class and rank, so that a replacement actor
# draws a different time to failure from the one it replaces.
_incarnations: Counter[tuple[str, int]] = Counter()
_incarnations_lock = threading.Lock()

# The injection configuration whose patches this process installed itself.
_installed_config: _InjectionConfig | None = None
_installed_config_lock = threading.Lock()


class FailureDistribution(Enum):
    """
    How an actor's time to failure is drawn from
    ``ActorFailurePolicy.mean_seconds_to_failure``.

    ``EXPONENTIAL`` draws from an exponential distribution with that mean: the
    actor has the same chance to fail at every moment, the usual model for
    independent faults, and actors that start together fail at different
    times. ``FIXED`` fails every actor after exactly that time, for tests that
    need a known failure time.
    """

    EXPONENTIAL = auto()
    FIXED = auto()


@dataclass(frozen=True)
class ActorFailurePolicy:
    """
    Fail an actor once, ``mean_seconds_to_failure`` after its ``__init__``
    returns on average, with the time drawn as ``distribution`` says.
    ``math.inf`` means that the actor never fails.
    """

    mean_seconds_to_failure: float
    distribution: FailureDistribution = FailureDistribution.EXPONENTIAL

    def __post_init__(self) -> None:
        if (
            isinstance(self.mean_seconds_to_failure, bool)
            or math.isnan(self.mean_seconds_to_failure)
            or self.mean_seconds_to_failure <= 0.0
        ):
            raise ValueError("actor mean seconds to failure must be positive")

    def draw_seconds_to_failure(self, rolls: random.Random) -> float:
        """Return one actor's seconds from start to failure, drawn from ``rolls``."""
        return (
            self.mean_seconds_to_failure
            if (
                math.isinf(self.mean_seconds_to_failure)
                or self.distribution is FailureDistribution.FIXED
            )
            else rolls.expovariate(1.0 / self.mean_seconds_to_failure)
        )


def _roll_generator(seed: int, actor_type: type[Actor], rank: int) -> random.Random:
    """
    Return the random number generator for the next incarnation of
    ``actor_type`` at ``rank`` in this process. The generator depends only on
    ``seed``, the class, the rank, and how many such actors this process
    started before, so the same seed gives the same draws in another run.
    """
    key = (f"{actor_type.__module__}.{actor_type.__qualname__}", rank)
    with _incarnations_lock:
        incarnation = _incarnations[key]
        _incarnations[key] += 1
    return random.Random(f"{seed}:{key[0]}:{rank}:{incarnation}")


@dataclass(frozen=True)
class _InjectionConfig:
    """
    Everything a process needs to build the injection patches. A patched
    actor's class carries it to every process the actor is spawned in. It holds
    the original classes rather than the patched ones, so that a patched class
    does not refer to itself.
    """

    policies: Mapping[type[Actor], ActorFailurePolicy]
    supervisors: tuple[type[Actor], ...]
    seed: int

    def patches(self) -> dict[type[Actor], type[Actor]]:
        """Return the patched class for each selected actor and supervisor class."""
        patches = {
            actor_type: _fault_injected_actor_class(actor_type, policy, self)
            for actor_type, policy in self.policies.items()
        }
        for supervisor_type in self.supervisors:
            patches[supervisor_type] = _chaos_supervisor_class(
                patches.get(supervisor_type, supervisor_type), self
            )
        return patches


def _install_patches(config: _InjectionConfig) -> None:
    """
    Install ``config``'s patches in this process, so that the actors spawned
    from it, and the process meshes it creates, are patched too. Does nothing
    when this process already installed ``config``.
    """
    global _installed_config
    with _installed_config_lock:
        if _installed_config == config:
            return
        set_actor_mock_registry_state(config.patches())
        _ensure_actor_registered()
        _installed_config = config


@dataclass
class _ActorFailureTimer:
    actor_instance: Instance
    actor_name: str
    seconds_to_failure: float

    def arm(self) -> None:
        if math.isinf(self.seconds_to_failure):
            return

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            timer = threading.Timer(self.seconds_to_failure, self.fail)
            timer.daemon = True
            timer.start()
            return

        loop.call_later(self.seconds_to_failure, self.fail)

    def fail(self) -> None:
        reason = (
            f"chaos timer expired after {self.seconds_to_failure:.3f}s "
            f"for actor={self.actor_name}"
        )
        logger.warning("injecting actor failure: %s", reason)
        self.actor_instance._inject_failure(reason)


def _fault_injected_actor_class(
    actor_type: type[Actor],
    policy: ActorFailurePolicy,
    config: _InjectionConfig,
) -> type[Actor]:
    original_init = actor_type.__init__

    @functools.wraps(original_init)
    def injected_init(actor: Actor, *args: object, **kwargs: object) -> None:
        _install_patches(config)
        original_init(actor, *args, **kwargs)

        actor_instance = context().actor_instance

        _ActorFailureTimer(
            actor_instance,
            str(actor_instance.name),
            policy.draw_seconds_to_failure(
                _roll_generator(config.seed, actor_type, current_rank().rank)
            ),
        ).arm()

    namespace: dict[str, object] = {
        "__module__": actor_type.__module__,
        "__qualname__": actor_type.__qualname__,
        "__doc__": actor_type.__doc__,
        "__init__": injected_init,
    }
    return cast(type[Actor], type(actor_type.__name__, (actor_type,), namespace))


def _chaos_supervisor_class(
    supervisor_type: type[Actor],
    config: _InjectionConfig,
) -> type[Actor]:
    original_init = supervisor_type.__init__
    original_supervise = getattr(supervisor_type, "__supervise__", None)

    if original_supervise is None or getattr(
        original_supervise,
        "_monarch_doc_stub",
        False,
    ):
        raise TypeError("chaos supervisors must define __supervise__")

    if inspect.iscoroutinefunction(original_supervise):

        @functools.wraps(original_supervise)
        async def async_supervise(actor: Any, failure: MeshFailure) -> Any:
            if not failure.is_injected:
                return False
            return await original_supervise(actor, failure)

        supervise = async_supervise
    else:

        @functools.wraps(original_supervise)
        def sync_supervise(actor: Any, failure: MeshFailure) -> Any:
            if not failure.is_injected:
                return False
            return original_supervise(actor, failure)

        supervise = sync_supervise

    @functools.wraps(original_init)
    def supervisor_init(actor: Actor, *args: object, **kwargs: object) -> None:
        _install_patches(config)
        original_init(actor, *args, **kwargs)

    namespace: dict[str, object] = {
        "__module__": supervisor_type.__module__,
        "__qualname__": supervisor_type.__qualname__,
        "__doc__": supervisor_type.__doc__,
        "__init__": supervisor_init,
        "__supervise__": supervise,
    }

    return cast(
        type[Actor],
        type(supervisor_type.__name__, (supervisor_type,), namespace),
    )


@contextmanager
def inject_actor_failures(
    policies: Mapping[type[Actor], ActorFailurePolicy],
    *,
    supervisors: Collection[type[Actor]] = (),
    seed: int | None = None,
) -> Generator[int, None, None]:
    """Inject actor crashes and restrict selected supervisors to those crashes.

    Each selected actor fails once, at a time drawn from its policy. A patched
    supervisor calls its original ``__supervise__`` only for a direct injected
    failure. It returns ``False`` for every other failure so that the normal
    supervision chain terminates the job.

    Times are drawn from ``seed``, or from a random seed when ``seed`` is
    ``None``. The seed in use is logged and is the value of the ``with``
    statement, so a run can be repeated by passing it back.
    """
    if seed is None:
        seed = random.SystemRandom().randrange(2**63)
    logger.warning(
        "injecting actor failures with seed=%d; pass it as seed= to repeat these failure times",
        seed,
    )
    config = _InjectionConfig(dict(policies), tuple(supervisors), seed)
    with ExitStack() as stack:
        for actor_type, injected_type in config.patches().items():
            stack.enter_context(patch_actor(actor_type, injected_type))
        yield seed

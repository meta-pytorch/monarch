# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Minimal actor fault injection for chaos testing.

Enter the injection context before creating the process meshes that will host
the selected actors. When a patched actor starts, it draws its time to failure
from its policy and arms one timer, on its event loop for an async actor or on
a timer thread for a sync actor, which has no event loop. When the timer fires,
it aborts the actor and reports a supervision error to its owner. A replacement
actor draws a new time.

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
import logging
import math
import random
import threading
from collections import Counter
from collections.abc import Generator, Mapping
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass
from enum import auto, Enum
from typing import cast

from monarch._src.actor.actor_mesh import Instance
from monarch._src.actor.mock import patch_actor
from monarch.actor import Actor, context, current_rank

logger: logging.Logger = logging.getLogger(__name__)

# Actors this process started per class and rank, so that a replacement actor
# draws a different time to failure from the one it replaces.
_incarnations: Counter[tuple[str, int]] = Counter()
_incarnations_lock = threading.Lock()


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
    seed: int,
) -> type[Actor]:
    original_init = actor_type.__init__

    @functools.wraps(original_init)
    def injected_init(actor: Actor, *args: object, **kwargs: object) -> None:
        original_init(actor, *args, **kwargs)

        actor_instance = context().actor_instance

        _ActorFailureTimer(
            actor_instance,
            str(actor_instance.name),
            policy.draw_seconds_to_failure(
                _roll_generator(seed, actor_type, current_rank().rank)
            ),
        ).arm()

    namespace: dict[str, object] = {
        "__module__": actor_type.__module__,
        "__qualname__": actor_type.__qualname__,
        "__doc__": actor_type.__doc__,
        "__init__": injected_init,
    }
    return cast(type[Actor], type(actor_type.__name__, (actor_type,), namespace))


@contextmanager
def inject_actor_failures(
    policies: Mapping[type[Actor], ActorFailurePolicy],
    *,
    seed: int | None = None,
) -> Generator[int, None, None]:
    """
    Fail each selected actor once, at a time drawn from its policy.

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
    with ExitStack() as stack:
        for actor_type, policy in policies.items():
            injected_type = _fault_injected_actor_class(actor_type, policy, seed)
            stack.enter_context(patch_actor(actor_type, injected_type))
        yield seed

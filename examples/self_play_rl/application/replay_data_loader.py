# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Failure-aware async data loader for distributed replay."""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections import Counter
from dataclasses import dataclass
from typing import cast

from monarch.actor import Accumulator, traced

from ..samples import TrainingBatch
from ..samples.transport import allocate_sample_batch
from ..validation import NonNegativeInt, ValidatedDataclass
from .actors.common import raise_fanout_error
from .actors.mesh_rebind import GenerationGate
from .actors.replay_buffer import ReplayActor, ReplayStatus
from .config import ReplayConfig
from .monarch_private import SupervisionError
from .replay_pacing import ReplayPacingTracker

logger: logging.Logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _ReplaySample:
    """One fetch result tied to the replay mesh that supplied it.

    A None batch means replay was empty or unavailable, not end of iteration.
    The loader checks both generation and mesh identity before yielding data.
    """

    generation: int
    replay_shards: ReplayActor
    batch: TrainingBatch | None


@dataclass(frozen=True)
class ReplaySamplingState(ValidatedDataclass):
    """Replay generation and global indices of non-empty shards observed by the leader.

    Followers draw uniformly from these indices with their own RNG. An empty
    tuple means no shard has samples yet. The state carries neither a batch
    nor permission to debit global pacing credit.
    """

    generation: NonNegativeInt
    available_actors: tuple[NonNegativeInt, ...]


class ReplayDataLoader:
    """Yield fault-tolerant replay batches to a learner.

    On rank zero, ``anext(loader)`` waits for replay warmup and pacing credit
    (see ``ReplayPacingTracker``), reserves the global batch credit, and
    starts the next fetch before returning. Follower ranks load from the
    sampling state selected by rank zero. Replay-mesh replacement cancels
    stale lookahead, waits for the new mesh, and retries the load without
    exposing recovery to the caller.
    Once all shards contain data, cached credits admit steps without status
    queries until they cannot cover a global batch.
    """

    def __init__(
        self,
        replay_shards: ReplayActor,
        replay_generation: int,
        replay_config: ReplayConfig,
        batch_size: int,
        pacing_batch_size: int,
        pacing: ReplayPacingTracker | None,
        seed: int,
        sample_layout: tuple[int, int],
    ) -> None:
        """Configure rank-local sampling and optional leader-only credit admission.

        ``batch_size`` is this rank's sample count; ``pacing_batch_size`` is the
        global count charged once by the leader. The leader passes its pacing
        tracker, which this loader then owns; followers pass None and use
        load_batch with leader state. ``seed`` selects independent shard and
        sample draws. ``sample_layout`` is ``(board_len, policy_len)`` of the
        stored positions, usually ``Game.replay_layout``. Construction starts
        no RPC or prefetch task.
        Replay may retain host dimensions; sampling always uses a global
        flattened view in physical actor order.
        """

        self._replay_shards = replay_shards.flatten("replay_shard")
        self._generation = replay_generation
        self._replay_config = replay_config
        self._batch_size = batch_size
        self._pacing_batch_size = pacing_batch_size
        self._pacing = pacing
        self._rng = random.Random(seed)
        self._rebind_condition = asyncio.Condition()
        self._replay_gate = GenerationGate(
            self._rebind_condition, lambda: self._generation
        )
        self._replay_ready = False
        self._replay_games = 0
        self._observed = False
        self._available_actors: tuple[int, ...] | None = None
        self._last_sampling_state: ReplaySamplingState | None = None
        self._pending_sample: asyncio.Task[_ReplaySample] | None = None
        self._next_empty_sample_log_time = 0.0
        self._next_pacing_log_time = 0.0
        self._sample_layout = sample_layout

    def __aiter__(self) -> ReplayDataLoader:
        """Return this stateful async iterator; concurrent iteration is not supported."""

        return self

    async def __anext__(self) -> TrainingBatch:
        """Wait for leader admission, yield a full rank batch, and debit global credit.

        Start one lookahead fetch before returning. Empty replay or replacement
        waits and retries rather than ending iteration. Followers must call
        load_batch instead; cancellation and non-supervision errors propagate.
        """

        pacing = self.pacing
        sampling_state = await self._wait_for_admission()
        batch = await self.load_batch(sampling_state)
        pacing.debit_batch(self._pacing_batch_size)

        return batch

    @property
    def pacing(self) -> ReplayPacingTracker:
        """Return the leader's pacing tracker; raise RuntimeError on followers.

        The learner actor reads it for status and checkpoints between steps.
        """

        if self._pacing is None:
            raise RuntimeError("only learner rank zero paces replay batches")

        return self._pacing

    @property
    def sampling_state(self) -> ReplaySamplingState:
        """Return the last yielded batch's replay generation and available shard indices.

        The leader sends this state to followers for their independent draws.
        Raise RuntimeError before the first successful load.
        """

        if self._last_sampling_state is None:
            raise RuntimeError("replay data loader has not yielded a batch")

        return self._last_sampling_state

    async def load_batch(
        self,
        sampling_state: ReplaySamplingState,
    ) -> TrainingBatch:
        """Load a full batch using leader shard availability, retrying replay replacement.

        Wait if the supplied generation is newer than the local binding. Discard
        stale or empty fetches, keep available shard indices, record the successful
        generation, and start lookahead before returning. This method does not
        debit pacing credit and is the follower entry point.
        """

        while self._generation < sampling_state.generation:
            await self._replay_gate.wait_newer(after=self._generation)

        while True:
            if self._pacing is not None and (
                sampling_state.generation != self._generation or not self._observed
            ):
                sampling_state = await self._wait_for_admission()

            self._set_sampling_state(sampling_state)
            sample = await self._next_sample(expected_generation=self._generation)

            if sample is not None:
                break

        assert sample.batch is not None
        self._last_sampling_state = ReplaySamplingState(
            generation=sample.generation,
            available_actors=self._sampling_state().available_actors,
        )

        self._prefetch()

        return sample.batch

    async def _next_sample(
        self,
        *,
        expected_generation: int | None = None,
    ) -> _ReplaySample | None:
        """Consume lookahead or fetch directly until current, non-empty data exists.

        Return None if expected_generation changes so the caller can retry its
        sampling state. Cancellation of stale lookahead is internal recovery;
        cancellation of this caller still propagates.
        """

        while True:
            if (
                expected_generation is not None
                and self._generation != expected_generation
            ):
                return None

            if self._pending_sample is None:
                sample = await self._sample_batch()
            else:
                pending_sample = self._pending_sample

                try:
                    sample = await pending_sample
                except asyncio.CancelledError:
                    current_task = asyncio.current_task()

                    if self._pending_sample is pending_sample or (
                        current_task is not None and current_task.cancelling()
                    ):
                        raise

                    continue
                finally:
                    if self._pending_sample is pending_sample:
                        self._pending_sample = None

            if (
                expected_generation is not None
                and self._generation != expected_generation
            ):
                return None

            if not self._sample_is_current(sample):
                continue

            batch = sample.batch

            if batch is None:
                await self._wait_after_empty_sample()

                if self._pacing is not None:
                    self._observed = False
                    return None

                continue

            return sample

    def _prefetch(self) -> None:
        """Start at most one background batch fetch using the current sampling state."""

        if self._pending_sample is None:
            self._pending_sample = asyncio.create_task(
                self._sample_batch(),
                name="learner-replay-sample",
            )

    def _set_sampling_state(self, state: ReplaySamplingState) -> None:
        """Cache leader-selected shard indices without querying replay.

        Reject a state newer than the bound mesh or an index outside it. Older
        state remains usable when its indices exist in the replacement mesh.
        """

        if state.generation > self._generation:
            raise RuntimeError(
                "replay sampling state is newer than the bound replay mesh"
            )

        actor_count = self._replay_shards.size("replay_shard")

        if any(actor >= actor_count for actor in state.available_actors):
            raise ValueError("replay actor index is outside the bound mesh")

        self._observed = True
        self._available_actors = state.available_actors

    def _sample_is_current(self, sample: _ReplaySample) -> bool:
        """Check both replay generation and mesh identity to reject stale lookahead."""

        return (
            sample.generation == self._generation
            and sample.replay_shards is self._replay_shards
        )

    async def rebind(
        self,
        replay_shards: ReplayActor,
        replay_generation: int,
    ) -> None:
        """Replace replay bindings, cancel lookahead, and invalidate cached observations.

        Wake recovery waiters after references and generation are installed.
        Wait for cancelled lookahead cleanup before returning.
        """

        async with self._rebind_condition:
            pending_sample = self._pending_sample
            self._pending_sample = None

            if pending_sample is not None:
                pending_sample.cancel()

            self._replay_shards = replay_shards.flatten("replay_shard")
            self._generation = replay_generation
            self._replay_ready = False
            self._replay_games = 0
            self._observed = False
            self._available_actors = None
            self._rebind_condition.notify_all()

        if pending_sample is not None:
            await asyncio.gather(pending_sample, return_exceptions=True)

    async def _wait_for_admission(self) -> ReplaySamplingState:
        """Use cached credit; poll only for warmup, shard discovery, or insufficient credit.

        Disabled pacing still obtains current shard availability. Followers cannot
        call this method. Polling waits are cancellable and charge no credit.
        """

        while True:
            if (
                not self._observed
                or not self._batch_is_admitted()
                or len(self._available_actors or ())
                < self._replay_shards.size("replay_shard")
            ):
                if not await self._refresh_observation():
                    continue

            if self._batch_is_admitted():
                return self._sampling_state()

            self._log_pacing_wait()
            await asyncio.sleep(1.0)

    def _batch_is_admitted(self) -> bool:
        """Check readiness and global sample credit without reserving or debiting it."""

        return self.pacing.admits_batch(
            self._pacing_batch_size,
            replay_is_ready=self._replay_ready,
        )

    def _sampling_state(self) -> ReplaySamplingState:
        """Snapshot cached shard indices; require an observation of the current mesh."""

        available_actors = self._available_actors

        if not self._observed or available_actors is None:
            raise RuntimeError("current replay sampling state is unavailable")

        return ReplaySamplingState(
            generation=self._generation,
            available_actors=available_actors,
        )

    async def _refresh_observation(self) -> bool:
        """Refresh available shard indices, replay readiness, and leader pacing credit.

        Return False if replay changes while the RPC is pending. Only apply
        results from the current mesh; reject non-ReplayStatus responses.
        Counter rollback after recovery is reconciled by the pacing tracker.
        """

        pacing = self.pacing
        generation = self._generation
        replay_shards = self._replay_shards
        completed, result = await self._replay_gate.call_unless_replaced(
            Accumulator(
                replay_shards.status, ReplayStatus(), ReplayStatus.add
            ).accumulate(),
            after=generation,
        )

        if not completed:
            return False

        assert result is not None

        if generation != self._generation or replay_shards is not self._replay_shards:
            return False

        observation = result.observation()
        replay_is_ready = (
            observation.resident_games >= self._replay_config.initial_replay_games
        )
        rollback_from = pacing.observe(observation, replay_is_ready)

        if rollback_from is not None:
            logger.warning(
                "replay counter rollback; reconciled learner credit "
                f"previous={rollback_from} "
                f"current={observation.total_examples_added} "
                f"credit={pacing.train_sample_credit:.3f}"
            )

        self._replay_games = observation.resident_games
        self._available_actors = tuple(
            actor
            for actor, count in enumerate(observation.resident_examples_by_actor)
            if count > 0
        )
        self._observed = True
        self._replay_ready = replay_is_ready

        return True

    def _log_pacing_wait(self) -> None:
        """Log warmup or credit waits at most once per 30 seconds without changing credit."""

        pacing = self.pacing
        now = time.monotonic()

        if now < self._next_pacing_log_time:
            return

        if not self._replay_ready:
            logger.info(
                "learner replay warmup incomplete; waiting before retry "
                f"games={self._replay_games} "
                f"initial_replay_games={self._replay_config.initial_replay_games}"
            )
        else:
            logger.info(
                "learner pacing credit unavailable; waiting before retry "
                f"credit={pacing.train_sample_credit:.3f} "
                f"batch_size={self._pacing_batch_size} "
                f"target_replay_ratio={pacing.target_replay_ratio} "
                "last_total_examples_added="
                f"{sum(pacing.examples_high_water)}"
            )

        self._next_pacing_log_time = now + 30.0

    async def _wait_after_empty_sample(self) -> None:
        """Delay an empty-batch retry by one second and rate-limit its status message."""

        now = time.monotonic()

        if now >= self._next_empty_sample_log_time:
            logger.info("replay sample unavailable; waiting before retry")
            self._next_empty_sample_log_time = now + 30.0

        await asyncio.sleep(1.0)

    @traced
    async def _sample_batch(self) -> _ReplaySample:
        """Draw uniform non-empty replay actors and fill fresh learner-owned RDMA buffers.

        Divide the rank batch across draws, combining repeats of the same shard.
        Learn tensor widths once from a non-empty shard. Replay writes disjoint
        regions and acknowledges counts; release registrations before returning
        local tensors. Empty or incomplete responses return None data, while
        replacement retries with fresh storage and non-supervision errors fail.
        """

        while True:
            generation = self._generation
            replay_shards = self._replay_shards

            if not self._observed:
                return _ReplaySample(generation, replay_shards, None)

            available_actors = self._available_actors

            if available_actors is None:
                raise RuntimeError("replay observation is unavailable")

            if not available_actors:
                return _ReplaySample(generation, self._replay_shards, None)

            draw_count = min(
                self._replay_config.sample_shards_per_batch,
                self._batch_size,
            )
            selected_actors = self._rng.choices(
                available_actors,
                k=draw_count,
            )
            base_count, extra_count = divmod(self._batch_size, draw_count)
            samples_by_actor: Counter[int] = Counter()

            for index, actor_index in enumerate(selected_actors):
                samples_by_actor[actor_index] += base_count + int(index < extra_count)

            try:
                async with allocate_sample_batch(
                    samples_by_actor, self._sample_layout
                ) as allocation:
                    batch, destinations = allocation.batch, allocation.destinations
                    completed, results = await self._replay_gate.call_unless_replaced(
                        asyncio.gather(
                            *(
                                replay_shards.slice(
                                    replay_shard=actor_index
                                ).sample.call_one(
                                    destinations[actor_index],
                                    self._rng.randrange(1 << 30),
                                )
                                for actor_index in samples_by_actor
                            ),
                            return_exceptions=True,
                        ),
                        after=generation,
                    )
                    allocation.delivered = completed and not any(
                        isinstance(result, BaseException) for result in results or ()
                    )

                if not completed:
                    continue

                assert results is not None
                raise_fanout_error(results)

                if (
                    generation != self._generation
                    or replay_shards is not self._replay_shards
                ):
                    self._observed = False
                    continue

                counts = cast(list[int], results)

                if counts != list(samples_by_actor.values()):
                    return _ReplaySample(generation, replay_shards, None)

                break
            except SupervisionError:
                await self._replay_gate.wait_newer(after=generation)

        return _ReplaySample(generation, replay_shards, batch)

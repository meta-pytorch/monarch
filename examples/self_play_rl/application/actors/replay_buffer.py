# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Actor endpoints for the replay library."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from monarch.actor import Actor, current_rank, endpoint, Port

from ...replay import local_page_capacity, open_assigned_store, ReplayBuffer
from ...samples.transport import SampleBatchDestination, SampleInsertSource
from ..config import ReplayConfig
from ..monarch_private import UndeliverableMessageEnvelope
from ..replay_pacing import ReplayObservation
from .common import ActorStatus, StatusSourceMixin
from .mesh_rebind import is_dead_destination


@dataclass
class ReplayStatus(ActorStatus):
    """Replay sizes and indexed recovery counters for one actor or a whole mesh.

    An actor sends one entry in actors: rank maps to epoch ID, cumulative
    inserted positions, and resident positions. Reduction sums sizes and joins
    disjoint entries. Hidden metadata supports credit recovery, not sampling
    weights. Reads do not reset counters. An empty instance is the fold identity.
    """

    games: int = 0
    positions: int = 0
    run_id: str = field(default="", repr=False)
    physical_actor_count: int = field(default=0, repr=False)
    actors: dict[int, tuple[str, int, int]] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        """Reject invalid identities, actor indices, counts, or inconsistent totals."""

        if not self.actors:
            if self.games or self.positions or self.run_id or self.physical_actor_count:
                raise ValueError("empty replay status must be the fold identity")

            return

        if not self.run_id or any(not epoch for epoch, _, _ in self.actors.values()):
            raise ValueError("replay run and epoch identities must be non-empty")

        if any(not 0 <= rank < self.physical_actor_count for rank in self.actors):
            raise ValueError("replay actor status topology mismatch")

        if min(self.games, self.positions) < 0 or any(
            min(total, resident) < 0 for _, total, resident in self.actors.values()
        ):
            raise ValueError("replay counts must be non-negative")

        if self.positions != sum(resident for _, _, resident in self.actors.values()):
            raise ValueError("replay resident position total mismatch")

    def add(self, status: ActorStatus) -> ReplayStatus:
        """Add a reply to this fresh polling round, rejecting mixed runs or duplicate actors."""

        if not isinstance(status, ReplayStatus):
            raise TypeError("replay actor status must be ReplayStatus")

        if not self.actors:
            self.run_id = status.run_id
            self.physical_actor_count = status.physical_actor_count

        if not status.actors:
            return self

        if self.run_id != status.run_id:
            raise ValueError("replay actors must have one run ID")

        if (
            self.physical_actor_count != status.physical_actor_count
            or self.actors.keys() & status.actors.keys()
        ):
            raise ValueError("replay actor status topology mismatch")

        self.games += status.games
        self.positions += status.positions
        self.actors.update(status.actors)

        return self

    def observation(self) -> ReplayObservation:
        """Require a complete mesh and expose counters in actor order for credit recovery."""

        if not self.actors:
            raise ValueError("replay mesh must contain at least one actor")

        if len(self.actors) != self.physical_actor_count:
            raise ValueError("replay actor status topology mismatch")

        ordered = [self.actors[index] for index in range(self.physical_actor_count)]

        return ReplayObservation(
            run_id=self.run_id,
            epoch_ids=tuple(epoch for epoch, _, _ in ordered),
            total_examples_added=tuple(total for _, total, _ in ordered),
            resident_examples_by_actor=tuple(count for _, _, count in ordered),
            resident_examples=self.positions,
            resident_games=self.games,
        )


class ReplayActor(StatusSourceMixin, Actor):
    """Expose one ReplayBuffer through RPC and RDMA endpoints."""

    def __init__(
        self,
        config: ReplayConfig,
        run_id: str,
        physical_actor_count: int,
        persistence_root: str | None = None,
        restore_request: str | None = None,
    ) -> None:
        """Open this actor's replay buffer, restoring only its assigned full pages.

        ``capacity`` is the fleet-wide game budget, not a per-actor position limit.
        An optional persistence root enables full-page writes as games are added.
        """

        self.config = config
        self._rank = current_rank().rank
        self._actor_count = physical_actor_count
        pages = local_page_capacity(
            config.capacity, config.page_games, self._rank, physical_actor_count
        )
        store = (
            open_assigned_store(
                Path(persistence_root).expanduser().resolve(),
                run_id=run_id,
                capacity=config.capacity,
                page_games=config.page_games,
                index=self._rank,
                count=physical_actor_count,
                request_id=restore_request
                or f"initial-{physical_actor_count}-{config.capacity}",
            )
            if persistence_root is not None
            else None
        )

        self._replay = ReplayBuffer(
            capacity=pages * config.page_games,
            run_id=run_id,
            page_store=store,
            page_games=config.page_games,
        )

    @endpoint(explicit_response_port=True)
    async def add(self, port: Port[None], source: SampleInsertSource) -> None:
        """Read producer-owned RDMA games, insert them, then acknowledge acceptance.

        Duplicate game IDs are handled by the replay library. Acknowledgement
        proves the read and insertion completed, so the producer can reuse its
        region. Full pages trigger background writes; the next full page waits
        for the preceding write, but this acknowledgement does not prove durability.
        Read failures are returned to the producer, not raised in this shard.
        Replies to stopped producers are discarded; they cannot reuse storage.
        """

        port.return_undeliverable = False

        try:
            batch = await source.read()
        except Exception as error:
            port.exception(error)

            return

        await self._replay.add(batch)
        port.send(None)

    @endpoint(explicit_response_port=True)
    async def sample(
        self,
        port: Port[int],
        destination: SampleBatchDestination,
        seed: int,
    ) -> None:
        """Sample this buffer into learner storage and acknowledge completed writes.

        ``seed`` controls sampling with replacement. The destination defines
        the position count and tensor widths. Empty replay returns zero without a
        write; layout or transfer failures propagate without a success count.
        Destination buffers must remain registered until the request completes.
        Transfer failures go to the learner without terminating this shard.
        Replies to stopped learners are discarded.
        """

        port.return_undeliverable = False
        batch = self._replay.sample(destination.positions, seed)

        try:
            count = await destination.write(batch)
        except Exception as error:
            port.exception(error)

            return

        port.send(count)

    @endpoint(explicit_response_port=True)
    async def shutdown_loop(self, port: Port[None]) -> None:
        """Drain full-page writes and acknowledge completion.

        Incomplete games remain memory-only until actor teardown. Write failures
        propagate.
        """

        await self._replay.flush()
        port.send(None)

    def _handle_invalid_reference(self, message: UndeliverableMessageEnvelope) -> bool:
        """Drop RDMA traffic to a caller process that failed or stopped.

        Replay sends only replies and RDMA transfers to its callers, and the
        client replaces callers while transfers are in flight. The transfer then
        fails by its timeout and the request ends; supervision reports the
        caller's failure to the client. Other invalid references fail this shard.
        """

        return is_dead_destination(message)

    def _take_status(self) -> ReplayStatus:
        """Snapshot local shard counts and recovery counters without resetting them."""

        stats = self._replay.stats()

        return ReplayStatus(
            run_id=self._replay.run_id,
            physical_actor_count=self._actor_count,
            games=stats.games,
            positions=stats.positions,
            actors={
                self._rank: (
                    stats.epoch_id,
                    stats.total_positions_added,
                    stats.positions,
                )
            },
        )

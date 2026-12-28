# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""RDMA transfer of game samples to replay and of training batches from replay.

Both directions follow one rule: the RPC caller registers memory, the replay
actor does the one-sided RDMA read or write, and the RPC reply is the
acknowledgement. Until the reply arrives, the caller must not change or reuse
memory that it registered, and must not trust its contents. RPC payloads carry
only handles and dimensions, never sample data.

- Insertion: a self-play actor copies games into a region of a
  ``SampleInsertExporter`` and sends the ``SampleInsertSource`` in an add RPC.
  The replay actor calls ``SampleInsertSource.read``. The exporter reuses the
  region only after the add RPC replies.
- Sampling: a learner calls ``allocate_sample_batch`` and sends one
  ``SampleBatchDestination`` to each replay actor in a sample RPC. The replay
  actor calls ``SampleBatchDestination.write``. The learner uses the batch only
  after every sample RPC replies, and marks it delivered; an undelivered batch
  keeps its memory forever.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass

import torch
from monarch.actor import span
from monarch.rdma import RDMAAction, RDMABuffer

from .records import SampleGame, SampleGameId, SampleInsertBatch
from .types import PackedTrainingBatch, TrainingBatch

# Replay does one transfer at a time, and a transfer to a caller process that
# was stopped during replacement fails only by this timeout (Monarch's default
# is 60 s). Sample transfers take milliseconds.
TRANSFER_TIMEOUT_S = 5


@dataclass(frozen=True)
class _GameLayout:
    """Game identity and dimensions; sample bytes stay in the caller's region."""

    game_id: SampleGameId
    positions: int
    board_len: int
    policy_len: int

    @property
    def payload_lengths(self) -> tuple[int, int, int, int]:
        """Byte lengths of boards, players, policies, and outcomes, in wire order."""

        return (
            self.positions * self.board_len,
            self.positions,
            self.positions * self.policy_len * 4,
            self.positions * 4,
        )


@dataclass(frozen=True)
class SampleInsertSource:
    """Handle to games in a caller-registered region, sent in an add RPC.

    Games are packed back to back; each game holds boards, players, policies,
    then outcomes. The region may be larger than the games; the reader ignores
    trailing bytes. The caller keeps the region unchanged until the RPC replies.
    """

    buffer: RDMABuffer
    games: tuple[_GameLayout, ...]

    async def read(self) -> SampleInsertBatch:
        """Read the games with one one-sided RDMA read and return owned copies.

        Raise ValueError before reading if the layout does not fit the region.
        An RDMA read always moves the whole registered region, so the local
        staging copy has the region's size; only the bytes that the games use
        are copied into the returned games, which do not alias the caller's
        reusable region.
        """

        used = sum(sum(game.payload_lengths) for game in self.games)

        if not self.games or used > self.buffer.size():
            raise ValueError("sample insertion layout exceeds its RDMA source")

        staging = bytearray(self.buffer.size())

        with span("read_sample_games"):
            await (
                RDMAAction()
                .read_remote(memoryview(staging), self.buffer)
                .submit(timeout=TRANSFER_TIMEOUT_S)
            )

        view = memoryview(staging)[:used]
        offset = 0
        games = []

        for game in self.games:
            payloads = []

            for length in game.payload_lengths:
                payloads.append(bytes(view[offset : offset + length]))
                offset += length

            games.append(
                SampleGame(
                    PackedTrainingBatch(
                        game.positions, game.board_len, game.policy_len, *payloads
                    ),
                    game.game_id,
                )
            )

        return SampleInsertBatch(tuple(games))


@dataclass
class _Region:
    """Caller-owned CPU bytes and their RDMA registration, used by one transfer at a time."""

    storage: bytearray
    buffer: RDMABuffer


class SampleInsertExporter:
    """Caller side of insertion: one reusable registered region per recipient.

    Regions are reused because registering memory costs about as much as
    transferring it. A region is reused only after every add RPC of the
    previous round replied.
    After cancellation or an uncertain result, a reader may still access a
    region, so its registration is dropped and its bytes are kept, never
    overwritten or freed, until this exporter is garbage collected. The next
    round allocates a new region. Regions grow to fit larger rounds.
    """

    def __init__(self) -> None:
        """Create an empty exporter; regions are allocated when games arrive."""

        self._slots: dict[int, _Region] = {}
        self._unacknowledged: list[bytearray] = []
        self._lock = asyncio.Lock()

    @asynccontextmanager
    async def export(
        self, batches: dict[int, SampleInsertBatch]
    ) -> AsyncGenerator[dict[int, SampleInsertSource], None]:
        """Copy one round of games into regions and yield one source per recipient.

        Exit normally only after every add RPC for the yielded sources replied.
        If a rebind interrupted the wait, call discard before a normal exit.
        Exceptions and cancellation discard automatically.
        """

        async with self._lock:
            try:
                sources = {
                    owner: await self._fill(owner, batch)
                    for owner, batch in batches.items()
                }
                yield sources
            except BaseException:
                await self.discard()
                raise

    async def _fill(self, owner: int, batch: SampleInsertBatch) -> SampleInsertSource:
        """Copy a batch into the owner's region, registering a larger one if needed."""

        layouts = tuple(
            _GameLayout(
                game.game_id,
                len(game.positions),
                game.positions.board_len,
                game.positions.policy_len,
            )
            for game in batch.games
        )
        required = sum(sum(game.payload_lengths) for game in layouts)

        if required <= 0:
            raise ValueError("cannot stage an empty sample insertion")

        slot = self._slots.get(owner)

        if slot is None or len(slot.storage) < required:
            capacity = max(required, 2 * len(slot.storage) if slot is not None else 0)

            if slot is not None:
                await slot.buffer.drop()

            storage = bytearray(capacity)
            slot = _Region(storage, RDMABuffer(memoryview(storage)))
            self._slots[owner] = slot

        offset = 0

        for game in batch.games:
            packed = game.positions

            for payload in (
                packed.boards,
                packed.to_plays,
                packed.policies,
                packed.outcomes,
            ):
                end = offset + len(payload)
                slot.storage[offset:end] = payload
                offset = end

        return SampleInsertSource(slot.buffer, layouts)

    async def discard(self) -> None:
        """Drop current registrations and keep their bytes without reuse.

        Call only from inside export or after delivery has stopped. Dropping a
        registration is not an acknowledgement and does not permit reuse.
        """

        slots, self._slots = self._slots, {}
        self._unacknowledged.extend(slot.storage for slot in slots.values())
        await asyncio.gather(*(slot.buffer.drop() for slot in slots.values()))

    async def close(self) -> None:
        """Drop all registrations after the current round; keep unacknowledged bytes."""

        async with self._lock:
            await self.discard()


@dataclass(frozen=True)
class SampleBatchDestination:
    """Handle to caller-registered batch rows, sent in a sample RPC.

    ``buffers`` hold boards, players, policies, and outcomes, in that order.
    The caller keeps the rows until the RPC replies. Each request, including a
    retry, uses fresh rows, so a late write cannot alter another batch.
    """

    positions: int
    board_len: int
    policy_len: int
    buffers: tuple[RDMABuffer, ...]

    async def write(self, batch: TrainingBatch) -> int:
        """Write the batch with one one-sided RDMA action and return its row count.

        An empty batch returns zero without writing. Any other batch must match
        ``positions`` and both widths, or ValueError is raised.
        """

        if len(batch) == 0:
            return 0

        if (
            len(batch) != self.positions
            or int(batch.boards.shape[1]) != self.board_len
            or int(batch.policies.shape[1]) != self.policy_len
        ):
            raise ValueError("sample does not match its destination layout")

        action = RDMAAction()

        for buffer, tensor in zip(
            self.buffers,
            (batch.boards, batch.to_plays, batch.policies, batch.outcomes),
            strict=True,
        ):
            action.write_remote(
                buffer, tensor.contiguous().reshape(-1).view(torch.uint8)
            )

        with span("write_training_samples"):
            await action.submit(timeout=TRANSFER_TIMEOUT_S)

        return len(batch)


@dataclass
class SampleBatchAllocation:
    """A training batch and the destinations that replay actors write its rows to.

    Set ``delivered`` once every sample RPC replied without an error. A batch
    that is not delivered on exit keeps its memory forever, because a replay
    actor may still write into it.
    """

    batch: TrainingBatch
    destinations: dict[int, SampleBatchDestination]
    delivered: bool = False


# Batches whose sample RPCs did not all reply. A late one-sided write may still
# target their memory, so they are never freed or reused, as in
# ``SampleInsertExporter``.
_undelivered_batches: list[TrainingBatch] = []


@asynccontextmanager
async def allocate_sample_batch(
    positions_by_recipient: dict[int, int],
    layout: tuple[int, int],
) -> AsyncGenerator[SampleBatchAllocation, None]:
    """Caller side of sampling: register fresh batch rows for each recipient.

    ``positions_by_recipient`` maps each replay actor to its row count, and
    ``layout`` is ``(board_len, policy_len)``. Yield the batch and one
    destination per recipient, with disjoint rows in mapping order. Send every
    sample RPC inside this context, and set ``delivered`` once every RPC
    replied. Discard the batch if a request fails or returns zero.
    Registrations are dropped on exit. A delivered batch stays usable; an
    undelivered one (a failed, cancelled or replaced request, or an exception)
    is kept and never freed, because a late write may still reach it.
    """

    positions = sum(positions_by_recipient.values())
    board_len, policy_len = layout
    batch = TrainingBatch(
        boards=torch.empty((positions, board_len), dtype=torch.int8),
        to_plays=torch.empty(positions, dtype=torch.int8),
        policies=torch.empty((positions, policy_len), dtype=torch.float32),
        outcomes=torch.empty(positions, dtype=torch.float32),
    )
    destinations: dict[int, SampleBatchDestination] = {}
    allocation = SampleBatchAllocation(batch, destinations)
    registered: list[RDMABuffer] = []
    offset = 0

    try:
        for recipient, count in positions_by_recipient.items():
            end = offset + count
            buffers = []

            for tensor in (
                batch.boards,
                batch.to_plays,
                batch.policies,
                batch.outcomes,
            ):
                buffer = RDMABuffer(tensor[offset:end].reshape(-1).view(torch.uint8))
                registered.append(buffer)
                buffers.append(buffer)

            destinations[recipient] = SampleBatchDestination(
                count, board_len, policy_len, tuple(buffers)
            )
            offset = end

        yield allocation
    finally:
        if not allocation.delivered:
            _undelivered_batches.append(batch)

        await asyncio.gather(*(buffer.drop() for buffer in registered))

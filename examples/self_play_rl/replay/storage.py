# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""CPU tensor ring of replay games and uniform position sampling."""

from __future__ import annotations

import mmap
from collections import deque

import torch

from ..samples import PackedTrainingBatch, TrainingBatch


class TensorStorage:
    """An oldest-first ring of games whose positions live in growable CPU tensors.

    The ring has no capacity policy and no game identities: the owner decides
    when to evict and which games to accept. Position storage grows when an
    append does not fit and never shrinks. Board and policy widths are fixed by
    the first appended game. This object has no internal synchronization;
    callers must serialize all calls.
    """

    def __init__(self) -> None:
        """Create an empty ring; memory is allocated by the first append."""

        self._board_len: int | None = None
        self._policy_len: int | None = None

        self._boards = torch.empty((0, 0), dtype=torch.int8)
        self._to_plays = torch.empty(0, dtype=torch.int8)
        self._policies = torch.empty((0, 0), dtype=torch.float32)
        self._outcomes = torch.empty(0, dtype=torch.float32)
        self._mapping: mmap.mmap | None = None
        self._capacity = 0
        self._start = 0
        self._positions = 0

        self._game_lengths: deque[int] = deque()

    @property
    def games(self) -> int:
        """Number of resident games, including games with zero positions."""

        return len(self._game_lengths)

    @property
    def positions(self) -> int:
        """Number of resident positions across all games."""

        return self._positions

    def append(self, game: PackedTrainingBatch) -> None:
        """Copy one game behind the newest game, growing storage if needed.

        Raise ValueError, without changing the ring, if the board or policy
        width differs from the first appended game.
        """

        batch = TrainingBatch.from_packed(game)
        count = len(batch)

        if self._board_len is None:
            self._board_len = game.board_len
            self._policy_len = game.policy_len
        elif (self._board_len, self._policy_len) != (game.board_len, game.policy_len):
            raise ValueError(
                "replay game shape does not match existing board and policy shapes"
            )

        self._reserve(self._positions + count)
        end = self._start + self._positions

        for rows, new_rows in (
            (self._boards, batch.boards),
            (self._to_plays, batch.to_plays),
            (self._policies, batch.policies),
            (self._outcomes, batch.outcomes),
        ):
            _copy_rows(rows, end, new_rows, 0, count)

        self._positions += count
        self._game_lengths.append(count)

    def evict_oldest(self, count: int) -> None:
        """Remove the count oldest games and their positions.

        Raise ValueError, without changing the ring, if count is negative or
        larger than the number of resident games.
        """

        if not 0 <= count <= len(self._game_lengths):
            raise ValueError("eviction count exceeds resident games")

        removed = sum(self._game_lengths.popleft() for _ in range(count))

        if removed:
            self._start = (self._start + removed) % self._capacity
            self._positions -= removed

    def sample(self, batch_size: int, seed: int) -> TrainingBatch:
        """Copy uniformly selected resident positions, with replacement, to CPU.

        A fixed seed gives the same rows for unchanged contents. Selection is
        uniform over positions, so longer games contribute more rows. An empty
        ring or zero batch size returns an empty batch that keeps the known
        widths; a negative batch size raises ValueError.
        """

        if batch_size < 0:
            raise ValueError("batch_size must be non-negative")

        if batch_size == 0 or self._positions == 0:
            return TrainingBatch.empty(
                board_len=self._board_len or 0,
                policy_len=self._policy_len or 0,
            )

        generator = torch.Generator()
        generator.manual_seed(seed)
        offsets = torch.randint(self._positions, (batch_size,), generator=generator)
        rows = torch.remainder(self._start + offsets, self._capacity)

        return TrainingBatch(
            boards=self._boards.index_select(0, rows),
            to_plays=self._to_plays.index_select(0, rows),
            policies=self._policies.index_select(0, rows),
            outcomes=self._outcomes.index_select(0, rows),
        )

    def _reserve(self, required: int) -> None:
        """Grow position storage to hold required rows, keeping their order.

        Growth is at least one eighth of the current capacity. Resident rows
        move to the start of the new storage, and the old mapping is closed, so
        no caller may hold views into the internal tensors.
        """

        if required <= self._capacity:
            return

        assert self._board_len is not None and self._policy_len is not None
        capacity = max(required, self._capacity + max(1, self._capacity // 8))
        boards, to_plays, policies, outcomes, mapping = _allocate(
            capacity, self._board_len, self._policy_len
        )

        for new_rows, old_rows in (
            (boards, self._boards),
            (to_plays, self._to_plays),
            (policies, self._policies),
            (outcomes, self._outcomes),
        ):
            _copy_rows(new_rows, 0, old_rows, self._start, self._positions)

        if self._mapping is not None:
            self._mapping.close()

        self._boards = boards
        self._to_plays = to_plays
        self._policies = policies
        self._outcomes = outcomes
        self._mapping = mapping
        self._capacity = capacity
        self._start = 0


def _allocate(
    capacity: int, board_len: int, policy_len: int
) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor, torch.Tensor, mmap.mmap]:
    """Allocate four CPU tensor views over one anonymous memory mapping.

    Return boards, players, policies, outcomes, and their shared mapping.
    Float32 fields come before int8 fields to keep them aligned. The caller
    owns the mapping and must keep it open while the views are in use.
    """

    outcome_offset = capacity * policy_len * 4
    to_play_offset = outcome_offset + capacity * 4
    board_offset = to_play_offset + capacity
    mapping = mmap.mmap(-1, board_offset + capacity * board_len)
    policies = torch.frombuffer(
        mapping, dtype=torch.float32, count=capacity * policy_len
    ).view(capacity, policy_len)
    outcomes = torch.frombuffer(
        mapping, dtype=torch.float32, count=capacity, offset=outcome_offset
    )
    to_plays = torch.frombuffer(
        mapping, dtype=torch.int8, count=capacity, offset=to_play_offset
    )
    boards = torch.frombuffer(
        mapping, dtype=torch.int8, count=capacity * board_len, offset=board_offset
    ).view(capacity, board_len)

    return boards, to_plays, policies, outcomes, mapping


def _copy_rows(
    destination: torch.Tensor,
    destination_start: int,
    source: torch.Tensor,
    source_start: int,
    count: int,
) -> None:
    """Copy count rows between rings, splitting the copy at either wrap point.

    Row ``source_start + i`` (modulo the source length) lands at row
    ``destination_start + i`` (modulo the destination length). A plain tensor
    is a ring that never wraps when its start is zero and it holds every row.
    """

    copied = 0

    while copied < count:
        write = (destination_start + copied) % int(destination.shape[0])
        read = (source_start + copied) % int(source.shape[0])
        step = min(
            count - copied,
            int(destination.shape[0]) - write,
            int(source.shape[0]) - read,
        )
        destination.narrow(0, write, step).copy_(source.narrow(0, read, step))
        copied += step

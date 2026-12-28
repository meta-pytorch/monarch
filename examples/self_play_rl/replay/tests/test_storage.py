# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""TensorStorage ring behavior and ReplayBuffer page eviction in memory."""

from __future__ import annotations

import struct
import unittest

import torch
from self_play_rl.replay.storage import TensorStorage
from self_play_rl.samples import PackedTrainingBatch


def packed(first: int, positions: int, board_len: int = 2) -> PackedTrainingBatch:
    """Build a game whose position ``i`` has outcome ``first + i`` in every field."""

    values = range(first, first + positions)

    return PackedTrainingBatch(
        positions,
        board_len,
        1,
        bytes(value % 128 for value in values for _ in range(board_len)),
        bytes(value % 128 for value in values),
        struct.pack(f"={positions}f", *values),
        struct.pack(f"={positions}f", *values),
    )


def resident_outcomes(storage: TensorStorage) -> list[float]:
    """Return resident outcomes oldest first, read through the ring's internals."""

    rows = [
        (storage._start + offset) % storage._capacity
        for offset in range(storage.positions)
    ]

    return storage._outcomes[rows].tolist()


class TensorStorageTest(unittest.TestCase):
    """Exercise growth, wrap-around, eviction, and sampling directly."""

    def test_wrap_around_and_growth_while_wrapped(self) -> None:
        """Appends past the end wrap to row zero; growth unwraps the ring."""

        storage = TensorStorage()
        storage.append(packed(0, 2))
        storage.append(packed(2, 6))
        storage.evict_oldest(1)
        storage.append(packed(8, 2))
        self.assertEqual((storage._capacity, storage._start), (8, 2))
        self.assertEqual(storage._outcomes[:2].tolist(), [8.0, 9.0])
        self.assertEqual(resident_outcomes(storage), [float(i) for i in range(2, 10)])

        storage.append(packed(10, 3))
        self.assertEqual((storage._capacity, storage._start), (11, 0))
        self.assertEqual(resident_outcomes(storage), [float(i) for i in range(2, 13)])
        self.assertEqual(
            storage._boards[: storage.positions, 0].tolist(), list(range(2, 13))
        )

    def test_evict_oldest_removes_whole_games(self) -> None:
        """Eviction removes the oldest games' positions and rejects bad counts."""

        storage = TensorStorage()

        for first, positions in ((0, 2), (2, 3), (5, 4)):
            storage.append(packed(first, positions))

        storage.evict_oldest(2)
        self.assertEqual((storage.games, storage.positions), (1, 4))
        self.assertEqual(resident_outcomes(storage), [5.0, 6.0, 7.0, 8.0])

        for count in (-1, 2):
            with self.assertRaises(ValueError):
                storage.evict_oldest(count)

        self.assertEqual((storage.games, storage.positions), (1, 4))
        storage.evict_oldest(1)
        self.assertEqual((storage.games, storage.positions), (0, 0))
        self.assertEqual(len(storage.sample(4, 0)), 0)

    def test_sample_is_seeded_and_uses_only_resident_rows(self) -> None:
        """Samples are reproducible, keep widths, and never return evicted rows."""

        storage = TensorStorage()
        empty = storage.sample(4, 0)
        self.assertEqual((len(empty), empty.boards.shape[1]), (0, 0))

        storage.append(packed(0, 4, board_len=3))
        storage.append(packed(4, 4, board_len=3))
        storage.evict_oldest(1)
        batch = storage.sample(64, 7)

        self.assertEqual(tuple(batch.boards.shape), (64, 3))
        self.assertTrue(set(batch.outcomes.tolist()) <= {4.0, 5.0, 6.0, 7.0})
        torch.testing.assert_close(batch.policies[:, 0], batch.outcomes)
        torch.testing.assert_close(storage.sample(64, 7).outcomes, batch.outcomes)
        self.assertEqual(tuple(storage.sample(0, 7).boards.shape), (0, 3))

        with self.assertRaises(ValueError):
            storage.sample(-1, 0)

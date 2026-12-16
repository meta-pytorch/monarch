# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Transport packing, region reuse, and batch rows, with in-process fake RDMA."""

from __future__ import annotations

import struct
import unittest
from collections.abc import Callable
from typing import cast
from unittest.mock import patch

import torch
from self_play_rl.samples import (
    PackedTrainingBatch,
    SampleGame,
    SampleGameId,
    SampleInsertBatch,
    TrainingBatch,
    transport,
)
from self_play_rl.samples.transport import allocate_sample_batch, SampleInsertExporter


class FakeBuffer:
    """Registration of local memory that a FakeAction reads or writes directly."""

    def __init__(self, data: torch.Tensor | memoryview) -> None:
        """Keep a byte view of data; tensors share their storage with the view."""

        self.view = data.numpy().data if isinstance(data, torch.Tensor) else data
        self.dropped = False

    def size(self) -> int:
        """Return the registered size in bytes."""

        return self.view.nbytes

    async def drop(self) -> None:
        """Mark the registration as released."""

        self.dropped = True


class FakeAction:
    """Queue whole-region copies and run them on submit, like one RDMA action."""

    def __init__(self) -> None:
        """Start with no queued copies."""

        self._copies: list[Callable[[], None]] = []

    def read_remote(self, dst: memoryview, src: FakeBuffer) -> FakeAction:
        """Queue a copy of the whole remote region into dst."""

        def copy() -> None:
            dst[: src.size()] = src.view

        self._copies.append(copy)
        return self

    def write_remote(self, dst: FakeBuffer, src: torch.Tensor) -> FakeAction:
        """Queue a copy of src into the whole remote region."""

        def copy() -> None:
            dst.view[:] = src.numpy().data

        self._copies.append(copy)
        return self

    async def submit(self, *, timeout: int) -> None:
        """Run all queued copies; the transfer timeout is ignored."""

        for copy in self._copies:
            copy()


def game(index: int, positions: int) -> SampleGame:
    """Create a game whose bytes depend on index and position."""

    return SampleGame(
        PackedTrainingBatch(
            positions,
            3,
            2,
            bytes((index + row) % 128 for row in range(3 * positions)),
            b"\x01" * positions,
            struct.pack(f"={2 * positions}f", *([float(index)] * 2 * positions)),
            struct.pack(f"={positions}f", *([1.0] * positions)),
        ),
        SampleGameId("run#test", 0, 0, index),
    )


def rows(batch: TrainingBatch, start: int, end: int) -> TrainingBatch:
    """Return rows start to end of batch as views."""

    return TrainingBatch(
        batch.boards[start:end],
        batch.to_plays[start:end],
        batch.policies[start:end],
        batch.outcomes[start:end],
    )


class TransportTest(unittest.IsolatedAsyncioTestCase):
    """Run the caller and replay sides in one process with fake RDMA."""

    def setUp(self) -> None:
        """Replace the RDMA classes that the transport module uses."""

        for name, fake in (("RDMABuffer", FakeBuffer), ("RDMAAction", FakeAction)):
            patcher = patch.object(transport, name, fake)
            patcher.start()
            self.addCleanup(patcher.stop)

    async def test_interrupted_round_keeps_bytes_and_drops_registration(self) -> None:
        """After an exception, the old bytes stay unchanged and a new region is used."""

        exporter = SampleInsertExporter()

        with self.assertRaises(RuntimeError):
            async with exporter.export(
                {0: SampleInsertBatch((game(1, 2),))}
            ) as sources:
                abandoned = cast(FakeBuffer, sources[0].buffer)
                old_bytes = bytes(abandoned.view)
                raise RuntimeError("rebind")

        self.assertTrue(abandoned.dropped)

        async with exporter.export({0: SampleInsertBatch((game(2, 2),))}) as sources:
            self.assertIsNot(sources[0].buffer, abandoned)

        self.assertEqual(bytes(abandoned.view), old_bytes)
        await exporter.close()

    async def test_sample_batch_rows_are_disjoint_per_recipient(self) -> None:
        """Each destination writes its own rows; registrations drop on exit."""

        replay = TrainingBatch(
            boards=torch.arange(15, dtype=torch.int8).view(5, 3),
            to_plays=torch.tensor([1, -1, 1, -1, 1], dtype=torch.int8),
            policies=torch.arange(10, dtype=torch.float32).view(5, 2),
            outcomes=torch.tensor([1.0, -1.0, 0.0, 1.0, -1.0]),
        )

        async with allocate_sample_batch({7: 2, 9: 3}, (3, 2)) as allocation:
            batch, targets = allocation.batch, allocation.destinations
            self.assertEqual(
                await targets[7].write(rows(replay, 0, 2)),
                2,
            )
            self.assertEqual(
                await targets[9].write(rows(replay, 2, 5)),
                3,
            )
            self.assertEqual(await targets[9].write(TrainingBatch.empty()), 0)

            with self.assertRaisesRegex(ValueError, "layout"):
                await targets[7].write(replay)

            allocation.delivered = True

        for name in ("boards", "to_plays", "policies", "outcomes"):
            torch.testing.assert_close(getattr(batch, name), getattr(replay, name))

        self.assertTrue(
            all(
                cast(FakeBuffer, buffer).dropped
                for target in targets.values()
                for buffer in target.buffers
            )
        )

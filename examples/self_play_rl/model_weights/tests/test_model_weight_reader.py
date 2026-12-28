# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

import torch.nn as nn
from later.unittest import TestCase
from self_play_rl.model_weights import ModelWeightCatalog, ModelWeightReader
from self_play_rl.model_weights.transport import ModelWeightSource


@dataclass(frozen=True)
class _FakeSource(ModelWeightSource):
    """A slot whose copy never touches RDMA memory and waits until released."""

    started: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    copied: list[nn.Module] = field(default_factory=list)

    async def read_into(self, model: nn.Module) -> None:
        self.started.set()
        await self.release.wait()
        self.copied.append(model)


def _build_model(hidden_size: int, residual_blocks: int) -> nn.Module:
    """Return a model whose shape shows which architecture settings it was given."""

    return nn.Linear(hidden_size, residual_blocks)


class ModelWeightReaderTest(TestCase):
    async def asyncSetUp(self) -> None:
        self.slots = (_FakeSource(buffers={}), _FakeSource(buffers={}))
        self.reader = ModelWeightReader()
        await self.reader.install(
            ModelWeightCatalog(
                source_id="learner-a",
                hidden_size=3,
                residual_blocks=2,
                slots=self.slots,
            )
        )

    async def test_reads_the_latest_version_into_a_new_model(self) -> None:
        self.slots[1].release.set()
        await self.reader.publish_checkpoint("learner-a", 5)

        snapshot = await self.reader.read(_build_model)

        assert snapshot is not None
        self.assertEqual(snapshot.version, 5)
        self.assertEqual((snapshot.hidden_size, snapshot.residual_blocks), (3, 2))
        self.assertEqual(snapshot.model.in_features, 3)
        self.assertEqual(snapshot.model.out_features, 2)
        self.assertEqual(self.slots[1].copied, [snapshot.model])
        self.assertEqual(self.slots[0].copied, [])

    async def test_versions_never_regress_and_after_version_skips_old_reads(
        self,
    ) -> None:
        self.slots[1].release.set()
        await self.reader.publish_checkpoint("learner-a", 5)
        await self.reader.publish_checkpoint("learner-a", 3)

        self.assertEqual(self.reader.version, 5)
        self.assertTrue(self.reader.available.is_set())
        self.assertIsNone(await self.reader.read(_build_model, after_version=5))
        self.assertIsNotNone(await self.reader.read(_build_model, after_version=4))

    async def test_acknowledgement_waits_for_an_active_copy(self) -> None:
        await self.reader.publish_checkpoint("learner-a", 0)
        read = asyncio.create_task(self.reader.read(_build_model))
        await self.slots[0].started.wait()

        acknowledgement = asyncio.create_task(
            self.reader.publish_checkpoint("learner-a", 1)
        )
        await asyncio.sleep(0)
        self.assertFalse(acknowledgement.done())

        self.slots[0].release.set()
        snapshot = await read
        assert snapshot is not None
        self.assertEqual(snapshot.version, 0)
        await acknowledgement
        self.assertEqual(self.reader.version, 1)

    async def test_cancelled_read_holds_the_lock_until_the_copy_finishes(self) -> None:
        await self.reader.publish_checkpoint("learner-a", 0)
        read = asyncio.create_task(self.reader.read(_build_model))
        await self.slots[0].started.wait()
        read.cancel()

        acknowledgement = asyncio.create_task(
            self.reader.publish_checkpoint("learner-a", 1)
        )
        await asyncio.sleep(0)
        self.assertFalse(read.done())
        self.assertFalse(acknowledgement.done())

        self.slots[0].release.set()

        with self.assertRaises(asyncio.CancelledError):
            await read

        await acknowledgement
        self.assertEqual(len(self.slots[0].copied), 1)

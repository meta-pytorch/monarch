# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import asyncio

from later.unittest import TestCase
from self_play_rl.model_weights import (
    ModelWeightCatalog,
    ModelWeightReader,
    ModelWeightSource,
)


def _catalog(source_id: str) -> ModelWeightCatalog:
    """Build a catalog of two empty slots; the tests never touch RDMA memory."""

    return ModelWeightCatalog(
        source_id=source_id,
        slots=(
            ModelWeightSource(buffers={}, hidden_size=1, residual_blocks=1),
            ModelWeightSource(buffers={}, hidden_size=1, residual_blocks=1),
        ),
    )


class _BlockingLoad:
    """A load callback that records its arguments and waits until released."""

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.finished = False
        self.calls: list[tuple[int, ModelWeightSource]] = []

    async def __call__(self, version: int, source: ModelWeightSource) -> int:
        self.calls.append((version, source))
        self.started.set()
        await self.release.wait()
        self.finished = True

        return version


async def _load_version(version: int, source: ModelWeightSource) -> int:
    return version


class ModelWeightReaderTest(TestCase):
    async def asyncSetUp(self) -> None:
        self.reader = ModelWeightReader()
        self.catalog = _catalog("learner-a")

    async def test_versions_never_regress_and_after_version_skips_old_reads(
        self,
    ) -> None:
        await self.reader.install(self.catalog)
        await self.reader.publish_checkpoint("learner-a", 5)
        await self.reader.publish_checkpoint("learner-a", 3)

        self.assertEqual(self.reader.version, 5)
        self.assertTrue(self.reader.available.is_set())
        self.assertIsNone(await self.reader.read(_load_version, after_version=5))
        self.assertEqual(await self.reader.read(_load_version, after_version=4), 5)

    async def test_acknowledgement_waits_for_an_active_read(self) -> None:
        await self.reader.install(self.catalog)
        await self.reader.publish_checkpoint("learner-a", 0)
        load = _BlockingLoad()
        read = asyncio.create_task(self.reader.read(load))
        await load.started.wait()

        acknowledgement = asyncio.create_task(
            self.reader.publish_checkpoint("learner-a", 1)
        )
        await asyncio.sleep(0)
        self.assertFalse(acknowledgement.done())

        load.release.set()
        self.assertEqual(await read, 0)
        await acknowledgement
        self.assertEqual(self.reader.version, 1)

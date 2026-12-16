# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Full-page retention, continuous writes, crash safety, and resize recovery."""

from __future__ import annotations

import asyncio
import struct
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import msgspec
from self_play_rl.replay import (
    local_page_capacity,
    Manifest,
    open_assigned_store,
    PageStore,
    ReplayBuffer,
)
from self_play_rl.samples import (
    PackedTrainingBatch,
    SampleGame,
    SampleGameId,
    SampleInsertBatch,
)

PAGE_GAMES = 32


def game(index: int, producer: int = 0, positions: int = 1) -> SampleGame:
    """Create a unique packed game with a requested position count and no partition dependency."""

    floats = struct.pack(f"={positions}f", *([1.0] * positions))

    return SampleGame(
        PackedTrainingBatch(
            positions, 1, 1, b"\x01" * positions, b"\x01" * positions, floats, floats
        ),
        SampleGameId("run#self_play", producer, 0, index),
    )


class ReplayPageTest(unittest.IsolatedAsyncioTestCase):
    """Exercise real files and library APIs without a cluster or GPU."""

    def setUp(self) -> None:
        """Allocate a temporary shared replay root for each test."""

        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)

    def shard(
        self,
        rank: int = 0,
        partitions: int = 1,
        capacity: int = 512,
        page_games: int = PAGE_GAMES,
    ) -> ReplayBuffer:
        """Open a library buffer at the shared root with the requested partition layout."""

        return ReplayBuffer(
            capacity=local_page_capacity(capacity, page_games, rank, partitions)
            * page_games,
            run_id="run",
            page_store=open_assigned_store(
                self.root,
                run_id="run",
                capacity=capacity,
                page_games=page_games,
                index=rank,
                count=partitions,
                request_id=f"test-{partitions}-{capacity}-{page_games}",
            ),
            page_games=page_games,
        )

    async def populate(self, partitions: int, count: int) -> list[ReplayBuffer]:
        """Insert distinct games into every partition and drain their full-page writes."""

        shards = [self.shard(rank, partitions) for rank in range(partitions)]

        for rank, shard in enumerate(shards):
            await shard.add(
                SampleInsertBatch(tuple(game(index, rank) for index in range(count)))
            )

        await asyncio.gather(*(shard.flush() for shard in shards))

        return shards

    async def test_full_pages_reused_and_incomplete_games_discarded(self) -> None:
        """Write each full page once and never persist incomplete games."""

        shard = (await self.populate(1, 40))[0]
        first = shard._committed
        self.assertEqual(len(first.pages), 1)
        self.assertEqual(self.shard().stats().games, 32)
        page_bytes = (
            self.root / "replay/pages" / first.pages[0].file_name
        ).read_bytes()
        await shard.add(
            SampleInsertBatch(tuple(game(index) for index in range(40, 50)))
        )
        await shard.flush()
        second = shard._committed
        self.assertEqual(first.pages, second.pages)
        self.assertEqual(first, second)
        await shard.add(
            SampleInsertBatch(tuple(game(index) for index in range(50, 70)))
        )
        await shard.flush()
        self.assertEqual(len(shard._committed.pages), 2)
        self.assertEqual(
            page_bytes,
            (self.root / "replay/pages" / first.pages[0].file_name).read_bytes(),
        )
        self.assertEqual(self.shard().stats().games, 64)

    async def test_four_to_three_reuses_full_pages(self) -> None:
        """Restore four full pages on three partitions without rewriting or losing pages."""

        original = await self.populate(4, 40)
        old_full = {
            page.file_name for shard in original for page in shard._committed.pages
        }
        restored = [self.shard(rank, 3) for rank in range(3)]
        self.assertEqual(sum(shard.stats().games for shard in restored), 128)
        self.assertEqual(sum(len(shard._committed.pages) for shard in restored), 4)
        new_full = {
            page.file_name for shard in restored for page in shard._committed.pages
        }
        self.assertEqual(old_full, new_full)
        self.assertEqual(len({shard.stats().epoch_id for shard in restored}), 3)

        for shard in restored:
            assert shard._store is not None
            duplicate = shard._store.read_page(shard._committed.pages[0])[0]
            await shard.add(SampleInsertBatch((duplicate,)))

        self.assertEqual(sum(shard.stats().games for shard in restored), 128)

    async def test_four_to_five_preserves_full_pages_only(self) -> None:
        """Restore five partitions with all eight full pages and no incomplete games."""

        await self.populate(4, 70)
        restored = [self.shard(rank, 5) for rank in range(5)]
        self.assertEqual(sum(shard.stats().games for shard in restored), 256)
        self.assertEqual(sum(len(shard._committed.pages) for shard in restored), 8)

    async def test_capacity_evicts_whole_pages(self) -> None:
        """Evict 32 old games at once, leaving counters and all newer games intact."""

        shard = self.shard(capacity=64)
        await shard.add(SampleInsertBatch(tuple(game(index) for index in range(70))))
        self.assertEqual(shard.stats().games, 70)
        await shard.add(
            SampleInsertBatch(tuple(game(index) for index in range(70, 96)))
        )
        self.assertEqual(shard.stats().games, 64)
        self.assertEqual(shard.stats().total_games_added, 96)
        await shard.flush()
        restored = self.shard(capacity=64)
        self.assertEqual(restored.stats().games, 64)
        self.assertEqual(restored.stats().total_games_added, 96)
        self.assertEqual(
            {
                restored_game.game_id.episode_id
                for page in restored._committed.pages
                for restored_game in PageStore(
                    self.root / "replay/pages", self.root / "unused.json"
                ).read_page(page)
            },
            set(range(32, 96)),
        )

    async def test_write_failure_keeps_committed_state(self) -> None:
        """Propagate failed writes without advancing durable ownership or counters."""

        shard = self.shard()

        with patch.object(
            PageStore, "save_manifest", side_effect=OSError("disk failure")
        ):
            await shard.add(
                SampleInsertBatch(tuple(game(index) for index in range(40)))
            )

            with self.assertRaisesRegex(OSError, "disk failure"):
                await shard.flush()

        self.assertEqual(shard._committed, Manifest(PAGE_GAMES))

        with self.assertRaisesRegex(OSError, "disk failure"):
            await shard.flush()

        self.assertEqual(self.shard().stats().games, 0)

    async def test_new_full_page_waits_for_preceding_write(self) -> None:
        """Keep sampling available while one background write applies backpressure."""

        shard = self.shard()
        started = threading.Event()
        finish = threading.Event()
        save = PageStore.save_manifest

        def delayed(
            store: PageStore,
            replacement: Manifest,
        ) -> None:
            """Pause manifest commit while the owner receives more games."""

            started.set()

            if not finish.wait(10):
                raise TimeoutError("test did not release snapshot")

            save(store, replacement)

        with patch.object(PageStore, "save_manifest", delayed):
            await shard.add(
                SampleInsertBatch(tuple(game(index) for index in range(40)))
            )
            task = asyncio.create_task(
                shard.add(
                    SampleInsertBatch(tuple(game(index) for index in range(40, 70)))
                )
            )

            try:
                self.assertTrue(await asyncio.to_thread(started.wait, 10))
                self.assertFalse(task.done())
                self.assertGreater(len(shard.sample(1, 0)), 0)
                finish.set()
                await task
            finally:
                finish.set()
                await asyncio.gather(task, return_exceptions=True)

        await shard.flush()
        self.assertEqual(self.shard().stats().games, 64)

    async def test_stale_writer_is_fenced_after_resize(self) -> None:
        """An old writer changes only its old manifest, not the new assignment."""

        old = (await self.populate(1, 40))[0]
        restored = [self.shard(rank, 2) for rank in range(2)]
        await old.add(SampleInsertBatch(tuple(game(index) for index in range(40, 64))))

        await old.flush()
        self.assertEqual(sum(buffer.stats().games for buffer in restored), 32)
        self.assertEqual(
            sum(self.shard(rank, 2).stats().games for rank in range(2)), 32
        )

    async def test_foreign_runs_and_invalid_layouts_fail(self) -> None:
        """Reject invalid topology and foreign dataset writes before changing replay."""

        with self.assertRaises(ValueError):
            self.shard(partitions=0)

        shard = self.shard()
        wrong = SampleGame(game(0).positions, SampleGameId("other#self_play", 0, 0, 0))

        with self.assertRaises(ValueError):
            await shard.add(SampleInsertBatch((wrong,)))

        self.assertEqual(shard.stats().games, 0)

    async def test_corrupt_manifest_fails_without_accepting_partial_data(
        self,
    ) -> None:
        """Fail loudly when the local committed manifest is corrupt."""

        shard = (await self.populate(1, 40))[0]
        await shard.add(
            SampleInsertBatch(tuple(game(index) for index in range(40, 64)))
        )
        await shard.flush()
        assert shard._store is not None
        shard._store.manifest_path.write_bytes(b"broken")

        with self.assertRaises(msgspec.DecodeError):
            self.shard()

# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Public replay API coordinating tensor storage and full-page persistence."""

from __future__ import annotations

import asyncio
import uuid
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass

from ..samples import SampleGame, SampleGameId, SampleInsertBatch, TrainingBatch
from .persistence import Manifest, PageReference, PageStore
from .storage import TensorStorage

PAGE_GAMES = 128


def _check_run_ids(games: Iterable[SampleGame], run_id: str) -> None:
    """Raise ValueError unless every game ID's run_id is ``"<run_id>#<producer>"``.

    The producer part must be non-empty. ``run_id`` is the buffer's non-empty
    run ID, validated at construction.
    """

    prefix = f"{run_id}#"

    if any(
        not game.game_id.run_id.startswith(prefix)
        or len(game.game_id.run_id) == len(prefix)
        for game in games
    ):
        raise ValueError("replay games must belong to the replay run")


@dataclass(frozen=True)
class ReplayBufferStats:
    """Resident sizes and cumulative insertion counters for one buffer epoch.

    The cumulative counters start from the restored manifest and include games
    that are not yet durable.
    """

    epoch_id: str
    games: int
    positions: int
    total_games_added: int
    total_positions_added: int


@dataclass
class _Page:
    """One resident full page: its game IDs and, once durable, its file reference.

    ``reference`` is None while the page's write is in flight and for buffers
    without a page store.
    """

    game_ids: tuple[SampleGameId, ...]
    reference: PageReference | None = None


class ReplayBuffer:
    """Store games, sample positions, and optionally persist complete pages.

    Games are grouped into full pages of ``page_games`` games. One deque of
    resident pages is the single eviction policy: when it exceeds the page
    budget, the oldest page leaves memory, the deduplication set, and the next
    manifest together. Games of the incomplete newest page stay in memory only.
    ``TensorStorage`` holds the positions; an optional ``PageStore`` holds page
    files and the local manifest. Add and flush calls share one asyncio loop.
    """

    def __init__(
        self,
        *,
        capacity: int,
        run_id: str,
        page_store: PageStore | None = None,
        page_games: int = PAGE_GAMES,
    ) -> None:
        """Create a buffer with a local game budget and optional assigned storage.

        Capacity is non-negative and rounded up to full pages; one additional
        incomplete page may accumulate in memory. page_games is positive and
        defaults to ``PAGE_GAMES`` (128). A PageStore restores the pages of its
        manifest, which must use the same page_games; omit it for memory-only
        operation. run_id identifies the accepted dataset: every game ID's
        run_id must be ``"<run_id>#<producer>"``.
        """

        if not run_id or capacity < 0 or page_games <= 0:
            raise ValueError(
                "replay run ID must be non-empty, capacity non-negative, "
                "and page size positive"
            )

        self.run_id = run_id
        self.page_games = page_games

        self._page_capacity = (capacity + page_games - 1) // page_games
        self._store = page_store
        self._storage = TensorStorage()
        self._pages: deque[_Page] = deque()
        self._pending: list[SampleGame] = []
        self._game_ids: set[SampleGameId] = set()
        self._committed = Manifest(page_games)
        self._total_games_added = 0
        self._total_positions_added = 0
        self._epoch_id = uuid.uuid4().hex
        self._write_task: asyncio.Task[None] | None = None

        if self._store is not None:
            self._restore(self._store)

    async def add(self, batch: SampleInsertBatch) -> None:
        """Append games and start a background write whenever a full page accumulates.

        Reject foreign run IDs before mutation. Skip games without positions
        and games whose ID is resident, so producers may retry. Wait for the
        preceding write before starting another, bounding pending data to one
        write and one incomplete page. Insertion acknowledges memory
        acceptance, not disk durability. Writer failures propagate on the next
        add or flush.
        """

        _check_run_ids(batch.games, self.run_id)

        for game in batch.games:
            if self._write_task is not None and self._write_task.done():
                await self.flush()

            if len(game.positions) == 0 or game.game_id in self._game_ids:
                continue

            self._storage.append(game.positions)
            self._game_ids.add(game.game_id)
            self._pending.append(game)
            self._total_games_added += 1
            self._total_positions_added += len(game.positions)

            while len(self._pending) >= self.page_games:
                await self._seal_page()

    def sample(self, batch_size: int, seed: int) -> TrainingBatch:
        """Return uniformly sampled CPU positions; sampling does not reserve pacing credit."""

        return self._storage.sample(batch_size, seed)

    def stats(self) -> ReplayBufferStats:
        """Return this buffer's epoch and resident/lifetime counters without resetting them."""

        return ReplayBufferStats(
            self._epoch_id,
            self._storage.games,
            self._storage.positions,
            self._total_games_added,
            self._total_positions_added,
        )

    async def flush(self) -> None:
        """Wait for the current full-page write; never persist incomplete games.

        Cancellation does not stop a filesystem write running in a thread.
        Keep the task registered until it finishes. A failed write raises once
        and is then cleared, so later adds and writes continue: its page stays
        in memory but is not persisted, and later pages commit without it.
        """

        task = self._write_task

        if task is None:
            return

        try:
            await asyncio.shield(task)
        finally:
            if task.done() and self._write_task is task:
                self._write_task = None

    def _restore(self, store: PageStore) -> None:
        """Load the manifest's pages oldest first and install its counters.

        Every game of every page enters memory, so resident pages and the
        manifest stay aligned. Raise ValueError for games from another run or
        a manifest with another page size.
        """

        manifest = store.load_manifest()

        if manifest is None:
            return

        if manifest.page_games != self.page_games:
            raise ValueError(
                f"saved replay uses page_games={manifest.page_games}, "
                f"not {self.page_games}"
            )

        self._committed = manifest

        for reference in self._committed.pages:
            games = store.read_page(reference)
            _check_run_ids(games, self.run_id)

            for game in games:
                self._storage.append(game.positions)

            page = _Page(tuple(game.game_id for game in games), reference)
            self._pages.append(page)
            self._game_ids.update(page.game_ids)

        self._evict_excess_pages()
        self._total_games_added = self._committed.total_games_added
        self._total_positions_added = self._committed.total_positions_added

    async def _seal_page(self) -> None:
        """Turn the oldest ``page_games`` pending games into a resident page and start its write.

        Pending games are taken only after the preceding write finishes, so a
        cancelled seal leaves them pending for the next ``add`` to seal.
        """

        await self.flush()

        games = tuple(self._pending[: self.page_games])
        del self._pending[: self.page_games]
        page = _Page(tuple(game.game_id for game in games))
        self._pages.append(page)
        self._evict_excess_pages()

        if self._store is not None and self._page_capacity:
            retained = tuple(
                older.reference for older in self._pages if older.reference is not None
            )
            self._write_task = asyncio.create_task(
                self._persist_page(self._store, page, games, retained)
            )

    def _evict_excess_pages(self) -> None:
        """Drop the oldest pages from memory and deduplication beyond the page budget."""

        while len(self._pages) > self._page_capacity:
            page = self._pages.popleft()
            self._storage.evict_oldest(len(page.game_ids))
            self._game_ids.difference_update(page.game_ids)

    async def _persist_page(
        self,
        store: PageStore,
        page: _Page,
        games: tuple[SampleGame, ...],
        retained: tuple[PageReference, ...],
    ) -> None:
        """Write one page off-loop, then commit it after the retained older pages."""

        expected = self._committed

        def write() -> Manifest:
            reference = store.write_page(games)
            replacement = Manifest(
                expected.page_games,
                (*retained, reference),
                expected.total_games_added + len(games),
                expected.total_positions_added + reference.positions,
            )
            store.save_manifest(replacement)

            return replacement

        self._committed = await asyncio.to_thread(write)
        page.reference = self._committed.pages[-1]

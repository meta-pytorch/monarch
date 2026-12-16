# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Lazy reads from two persistent weight slots with publication acknowledgements."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import TypeVar

from .transport import ModelWeightCatalog, ModelWeightSource

ResultT = TypeVar("ResultT")


class ModelWeightReader:
    """Retain installed RDMA handles and serialize reads with announcements.

    One lock orders ``install``, ``publish_checkpoint``, and ``read``. When
    ``publish_checkpoint`` returns (the acknowledgement), no older read remains
    active and no new older read can start. Readers may skip unread versions.
    The producer must await every consumer's acknowledgement before it
    overwrites the other slot.

    ``version`` is the latest announced version, or -1 before the first
    announcement for the installed catalog. ``available`` is set once a version
    is announced and cleared when a new learner's catalog is installed.
    """

    def __init__(self) -> None:
        """Create an uninstalled reader without registering or reading memory."""

        self._catalog: ModelWeightCatalog | None = None
        self._lock = asyncio.Lock()
        self.version = -1
        self.available = asyncio.Event()

    async def install(self, catalog: ModelWeightCatalog) -> None:
        """Install a learner's handles after active reads finish; repeated installs are harmless."""

        async with self._lock:
            if (
                self._catalog is not None
                and self._catalog.source_id == catalog.source_id
            ):
                return

            self._catalog = catalog
            self.version = -1
            self.available.clear()

    async def publish_checkpoint(self, source_id: str, version: int) -> None:
        """Accept the latest version after any read finishes, rejecting stale learner sources."""

        async with self._lock:
            if self._catalog is None:
                raise RuntimeError("learner model weight source is unavailable")

            if source_id != self._catalog.source_id:
                raise RuntimeError("model weight publication uses a stale source")

            self.version = max(self.version, version)
            self.available.set()

    async def read(
        self,
        load: Callable[[int, ModelWeightSource], Awaitable[ResultT]],
        *,
        after_version: int = -1,
    ) -> ResultT | None:
        """Load the latest snapshot under the read lock, or return None if it is not newer.

        ``load`` must finish using remote storage before returning. Delay caller
        cancellation until it finishes, so an acknowledgement cannot allow buffer
        reuse while a native copy continues. Load errors propagate unchanged.
        """

        async with self._lock:
            if self._catalog is None or self.version <= after_version:
                return None

            loading = asyncio.ensure_future(
                load(self.version, self._catalog.source_for_version(self.version))
            )
            cancelled = False
            while not loading.done():
                try:
                    await asyncio.shield(loading)
                except asyncio.CancelledError:
                    cancelled = True

            result = loading.result()
            if cancelled:
                raise asyncio.CancelledError

            return result

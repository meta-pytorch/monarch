# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Lazy reads from two persistent weight slots with publication acknowledgements."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass

import torch.nn as nn

from .transport import ModelWeightCatalog


@dataclass(frozen=True)
class ModelWeightSnapshot:
    """A local model that holds one published version's weights, and its architecture."""

    version: int
    model: nn.Module
    hidden_size: int
    residual_blocks: int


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
        build_model: Callable[[int, int], nn.Module],
        *,
        after_version: int = -1,
    ) -> ModelWeightSnapshot | None:
        """Copy the latest weights into a new model, or return None if they are not newer.

        ``build_model`` takes the hidden size and residual block count and
        returns a model on the device that receives the weights. The lock is
        held until the copy finishes, even if the caller is cancelled, so an
        acknowledgement cannot allow buffer reuse while a native copy
        continues. Build and copy errors propagate unchanged.
        """

        async with self._lock:
            catalog = self._catalog
            version = self.version

            if catalog is None or version <= after_version:
                return None

            model = build_model(catalog.hidden_size, catalog.residual_blocks)
            copying = asyncio.ensure_future(
                catalog.source_for_version(version).read_into(model)
            )
            cancelled = False
            while not copying.done():
                try:
                    await asyncio.shield(copying)
                except asyncio.CancelledError:
                    cancelled = True

            copying.result()
            if cancelled:
                raise asyncio.CancelledError

            return ModelWeightSnapshot(
                version, model, catalog.hidden_size, catalog.residual_blocks
            )

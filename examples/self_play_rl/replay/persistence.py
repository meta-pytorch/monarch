# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Immutable full pages and one buffer's durable manifest."""

from __future__ import annotations

import os
import time
import uuid
from collections.abc import Sequence
from pathlib import Path

import msgspec

from ..samples import SampleGame


class Page(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    """A complete group of packed games, serialized as one immutable file."""

    games: tuple[SampleGame, ...]


class PageReference(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    """A page filename and its position count. File names sort in creation order."""

    file_name: str
    positions: int

    def __post_init__(self) -> None:
        """Reject paths outside the page directory."""

        if not self.file_name or Path(self.file_name).name != self.file_name:
            raise ValueError("invalid replay page filename")


class Manifest(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    """One buffer's page size, oldest-first page references, and durable counters.

    Every referenced page holds exactly ``page_games`` games, each with at
    least one position. The counters include pages that were evicted since.
    """

    page_games: int
    pages: tuple[PageReference, ...] = ()
    total_games_added: int = 0
    total_positions_added: int = 0

    def __post_init__(self) -> None:
        """Reject a non-positive page size or counters below the retained data."""

        if self.page_games <= 0:
            raise ValueError("replay page size must be positive")

        if any(page.positions < self.page_games for page in self.pages):
            raise ValueError("a replay page requires at least one position per game")

        if self.total_games_added < len(self.pages) * self.page_games:
            raise ValueError("manifest game counter is below retained games")

        if self.total_positions_added < sum(page.positions for page in self.pages):
            raise ValueError("manifest position counter is below retained positions")


class PageStore:
    """Read and write immutable pages and atomically replace one buffer's manifest.

    A single writer owns manifest_path. Callers serialize writes and publish page
    references only after write_page returns. The store knows no page size,
    capacity, partition assignment, or communication runtime. Unreferenced files
    are left for separate cleanup. Filesystem operations are synchronous.
    """

    def __init__(self, pages_dir: Path, manifest_path: Path) -> None:
        """Open local paths, creating missing directories durably."""

        self.pages_dir = pages_dir
        self.manifest_path = manifest_path

        self.ensure_directory(pages_dir)
        self.ensure_directory(manifest_path.parent)

    def write_page(self, games: Sequence[SampleGame]) -> PageReference:
        """Write and fsync one page of games before returning its reference."""

        page = Page(tuple(games))
        name = f"page_{time.time_ns():020d}_{uuid.uuid4().hex}.msgpack"
        self.write_atomic(self.pages_dir / name, msgspec.msgpack.encode(page))

        return PageReference(name, sum(len(game.positions) for game in games))

    def read_page(self, reference: PageReference) -> tuple[SampleGame, ...]:
        """Decode a page and verify its position count against reference."""

        page = msgspec.msgpack.decode(
            (self.pages_dir / reference.file_name).read_bytes(), type=Page
        )

        if sum(len(game.positions) for game in page.games) != reference.positions:
            raise ValueError("replay page position count mismatch")

        return page.games

    def load_manifest(self) -> Manifest | None:
        """Load committed references and counters; return None if no manifest exists.

        Invalid or unreadable files raise an error. Unreferenced page files are
        not discovered or imported.
        """

        try:
            contents = self.manifest_path.read_bytes()
        except FileNotFoundError:
            return None

        return msgspec.json.decode(contents, type=Manifest)

    def save_manifest(self, manifest: Manifest) -> None:
        """Atomically commit references after their page files are durable."""

        self.write_atomic(self.manifest_path, msgspec.json.encode(manifest))

    @staticmethod
    def write_atomic(path: Path, contents: bytes) -> None:
        """Fsync a temporary file, replace the destination, and fsync its directory.

        Readers see either the old or the new contents, also after a crash.
        """

        temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")

        try:
            with temporary.open("xb") as stream:
                if stream.write(contents) != len(contents):
                    raise OSError(f"short replay write: {temporary}")

                stream.flush()
                os.fsync(stream.fileno())

            os.replace(temporary, path)
            descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)

            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        finally:
            temporary.unlink(missing_ok=True)

    @staticmethod
    def ensure_directory(path: Path) -> None:
        """Create missing directories and fsync their parents for crash durability."""

        if path.is_dir():
            return

        PageStore.ensure_directory(path.parent)
        path.mkdir(exist_ok=True)
        descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)

        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

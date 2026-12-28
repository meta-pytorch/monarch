# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Assign saved replay pages to a new set of buffers before they start writing.

Files live under ``<root>/replay``: ``pages/`` holds immutable page files,
``snapshots/<epoch>/<index>.json`` holds one manifest per buffer of one
startup request, and ``current.json`` names the committed request and its
manifests. Pages change owner without a rewrite.
"""

from __future__ import annotations

import fcntl
import uuid
from pathlib import Path

import msgspec

from .persistence import Manifest, PageReference, PageStore


class _RestorePlan(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    """One committed startup request and the manifest path of each buffer."""

    run_id: str
    request_id: str
    capacity: int
    manifests: tuple[str, ...]


def local_page_capacity(capacity: int, page_games: int, index: int, count: int) -> int:
    """Return buffer ``index``'s share, in whole pages, of a global game budget.

    The budget is ``capacity`` games rounded up to full pages of
    ``page_games`` games, split as evenly as possible over ``count``
    buffers; lower indices take the remainder.
    """

    _check_topology(capacity, page_games, index, count)
    base, remainder = divmod((capacity + page_games - 1) // page_games, count)

    return base + int(index < remainder)


def open_assigned_store(
    root: Path,
    *,
    run_id: str,
    capacity: int,
    page_games: int,
    index: int,
    count: int,
    request_id: str,
) -> PageStore:
    """Return the store of buffer ``index`` out of ``count`` for one startup request.

    All buffers of one startup pass the same arguments except ``index``. The
    first caller assigns the newest saved pages that fit ``capacity`` games to
    new manifests; the others reuse that assignment. Use a fresh
    ``request_id`` on each mesh restart: its new snapshot directory fences off
    delayed writers of the old mesh, which must be stopped first. Raise
    ValueError if the saved data belongs to another run, uses another
    ``page_games``, or the same request arrives with other settings.
    """

    _check_topology(capacity, page_games, index, count)
    directory = root / "replay"
    PageStore.ensure_directory(directory)

    with (directory / "restore.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        marker = directory / "current.json"
        previous = (
            msgspec.json.decode(marker.read_bytes(), type=_RestorePlan)
            if marker.exists()
            else None
        )

        if previous is not None and previous.run_id != run_id:
            raise ValueError("replay dataset belongs to another run")

        if previous is not None and previous.request_id == request_id:
            if previous.capacity != capacity or len(previous.manifests) != count:
                raise ValueError("replay startup request has conflicting settings")

            plan = previous
        else:
            plan = _assign(
                directory, previous, run_id, request_id, capacity, count, page_games
            )
            PageStore.write_atomic(marker, msgspec.json.encode(plan))

        return PageStore(directory / "pages", directory / plan.manifests[index])


def _check_topology(capacity: int, page_games: int, index: int, count: int) -> None:
    """Raise ValueError unless sizes are positive and ``index`` is in ``[0, count)``."""

    if capacity <= 0 or page_games <= 0 or not 0 <= index < count:
        raise ValueError("invalid replay capacity or topology")


def _assign(
    directory: Path,
    previous: _RestorePlan | None,
    run_id: str,
    request_id: str,
    capacity: int,
    count: int,
    page_games: int,
) -> _RestorePlan:
    """Write every new manifest before the caller publishes the returned plan.

    An unchanged capacity and buffer count keep each buffer's pages and
    counters; any other change redistributes the pages.
    """

    saved = []

    for name in previous.manifests if previous is not None else ():
        manifest = PageStore(directory / "pages", directory / name).load_manifest()

        if manifest is None:
            raise ValueError(f"replay manifest {name} is missing")

        if manifest.page_games != page_games:
            raise ValueError(
                f"saved replay uses page_games={manifest.page_games}; "
                "resume with that setting"
            )

        saved.append(manifest)

    manifests = (
        saved
        if previous is not None
        and previous.capacity == capacity
        and len(saved) == count
        else _redistribute(saved, count, capacity, page_games)
    )
    epoch = uuid.uuid4().hex
    names = tuple(f"snapshots/{epoch}/{index}.json" for index in range(count))

    for name, manifest in zip(names, manifests):
        PageStore(directory / "pages", directory / name).save_manifest(manifest)

    return _RestorePlan(run_id, request_id, capacity, names)


def _redistribute(
    manifests: list[Manifest], count: int, capacity: int, page_games: int
) -> list[Manifest]:
    """Balance the newest pages that fit by position count; counters restart from them."""

    budget = (capacity + page_games - 1) // page_games
    pages = sorted(
        (page for manifest in manifests for page in manifest.pages),
        key=lambda page: page.file_name,
    )[-budget:]
    assigned: list[list[PageReference]] = [[] for _ in range(count)]
    loads = [0] * count

    for page in sorted(pages, key=lambda page: (-page.positions, page.file_name)):
        owner = min(
            (
                index
                for index in range(count)
                if len(assigned[index])
                < local_page_capacity(capacity, page_games, index, count)
            ),
            key=lambda index: (loads[index], index),
        )
        assigned[owner].append(page)
        loads[owner] += page.positions

    return [
        Manifest(
            page_games,
            tuple(sorted(owned, key=lambda page: page.file_name)),
            len(owned) * page_games,
            sum(page.positions for page in owned),
        )
        for owned in assigned
    ]

# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""A persistent move-by-move search tree over a game's native ``SearchTree``.

Each game extension exposes a native class backed by the shared Rust
``SearchTree``; games wrap it in ``SearchTree`` so engines use one Python
interface.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from .engine import SearchResult


class NativeSearchOutcome(Protocol):
    """One native root search and its measured work."""

    action: int
    policy_target: Sequence[float]
    visit_counts: Sequence[int]
    root_value: float
    visits_completed: int
    elapsed_s: float
    inference_batches: int
    inference_items: int
    max_inference_batch_size: int


class NativeSearchTree(Protocol):
    """Methods every game's native search tree class provides."""

    def search(
        self,
        move_time_ms: int,
        leaf_parallelism: int,
        action_temperature: float,
    ) -> NativeSearchOutcome: ...

    def search_visits(
        self,
        mcts_visits_per_move: int,
        leaf_parallelism: int,
        action_temperature: float,
    ) -> NativeSearchOutcome: ...

    def play(self, action: int, reuse_subtree: bool) -> bool: ...

    @property
    def root_visit_count(self) -> int: ...


@dataclass(frozen=True)
class SearchOutcome:
    """One root-search result with measured visits, elapsed seconds, and inference counts."""

    result: SearchResult
    visits_completed: int
    elapsed_s: float
    inference_batches: int
    inference_items: int
    max_inference_batch_size: int

    @classmethod
    def from_native(cls, native: NativeSearchOutcome) -> SearchOutcome:
        """Copy a native search result and its measured work into Python values."""

        return cls(
            result=SearchResult(
                action=native.action,
                policy_target=tuple(native.policy_target),
                visit_counts=tuple(native.visit_counts),
                root_value=native.root_value,
            ),
            visits_completed=native.visits_completed,
            elapsed_s=native.elapsed_s,
            inference_batches=native.inference_batches,
            inference_items=native.inference_items,
            max_inference_batch_size=native.max_inference_batch_size,
        )


class SearchTree:
    """A persistent native search tree for one game.

    Search the root, then play the move actually chosen to keep its subtree.
    The native tree retains its predictor; callers must keep its checkpoint
    unchanged while reusing tree values and serialize operations on the tree.
    Searching or playing in a terminal game raises ValueError.
    """

    def __init__(self, native: NativeSearchTree) -> None:
        """Wrap a game's native tree; games construct it in ``create_search_tree``."""

        self._native = native

    def search(
        self,
        *,
        move_time_ms: int,
        action_temperature: float,
        leaf_parallelism: int = 1,
    ) -> SearchOutcome:
        """Search under a millisecond budget with up to ``leaf_parallelism`` leaves per batch.

        One leaf per batch is plain sequential search; more leaves fill larger
        predictor batches, kept apart in the tree by virtual visits.

        Return actual elapsed time and visits; the budget is not an exact latency
        guarantee because an in-flight inference batch must finish.
        """

        return SearchOutcome.from_native(
            self._native.search(move_time_ms, leaf_parallelism, action_temperature)
        )

    def search_visits(
        self,
        *,
        mcts_visits_per_move: int,
        action_temperature: float,
        leaf_parallelism: int = 1,
    ) -> SearchOutcome:
        """Search a fixed visit budget with up to ``leaf_parallelism`` leaves per batch; see ``search``.

        Returns measured elapsed time and inference work. A calibrated fixed
        budget approximates time-equivalent evaluation without enforcing a clock.
        """

        return SearchOutcome.from_native(
            self._native.search_visits(
                mcts_visits_per_move, leaf_parallelism, action_temperature
            )
        )

    def play(self, action: int, *, reuse_subtree: bool = True) -> bool:
        """Play ``action`` and return whether the searched subtree was kept.

        With ``reuse_subtree=False``, discard prior search statistics. Otherwise
        reuse the chosen child when it was expanded. An illegal action raises
        ValueError and leaves the tree unchanged.
        """

        return self._native.play(action, reuse_subtree)

    @property
    def root_visit_count(self) -> int:
        """Return the root's completed visits."""

        return int(self._native.root_visit_count)

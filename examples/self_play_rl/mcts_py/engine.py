# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import operator
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, fields
from typing import Protocol

from ..samples import PackedTrainingBatch
from ..validation import (
    NonNegativeFloat,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    UnitFloat,
    ValidatedDataclass,
)

# A game's model predictor, which its native search calls with packed input
# buffers and a batch size (see ``inference.PackedModelPredictor``). Generic
# code never calls it; it only hands it back to the game that created it.
Predictor = Callable[..., tuple[object, object]]

# ``(visits_completed, inference_batches, inference_items,
# first_request_wait_time_us, batch_fill_time_us, predictor_time_us)``, in
# ``MCTSBatchStats`` field order.
NativeStats = tuple[int, int, int, int, int, int]

# ``(sample_count, board_len, policy_len, boards, to_plays, policies, outcomes,
# worker_index, episode_id)`` for one game, in the ``PackedTrainingBatch`` layout.
NativeGame = tuple[int, int, int, bytes, bytes, bytes, bytes, int, int]

# ``(games, move_searches, stats)`` for one completed batch.
NativeBatch = tuple[Sequence[NativeGame], int, NativeStats]


@dataclass(frozen=True, kw_only=True)
class MCTSConfig(ValidatedDataclass):
    """Search policy and execution settings for a streaming MCTS engine.

    ``fp8_inference`` selects FP8 Triton kernels instead of BF16 for self-play
    residual-network inference on SM90+ GPUs; FP8 is less exact than BF16.
    None (the default) lets the game choose: FP8 where it is faster and the
    model and GPU support it, so Go 19x19 uses it and chess and small Go boards
    do not. True requires FP8 and False disables it. The native engine
    host (``MctsConfig`` in ``mcts_py/src/engine.rs``) reads the search fields
    and ``resolved_inference_queue_capacity`` by name.
    """

    _validation_prefix = "mcts_"

    visits_per_move: PositiveInt = 64
    c_puct: PositiveFloat = 1.5
    leaf_parallelism: PositiveInt = 1
    temperature_moves: NonNegativeInt = 4
    dirichlet_alpha: NonNegativeFloat = 0.3
    dirichlet_epsilon: UnitFloat = 0.25
    worker_threads: PositiveInt = 1
    inference_batch_size: PositiveInt = 64
    inference_batch_timeout_us: NonNegativeInt = 500
    inference_queue_capacity: NonNegativeInt = 0
    max_active_games_per_worker: PositiveInt
    checkpoint_game_cohort_size: NonNegativeInt = 0
    fp8_inference: bool | None = None

    def __post_init__(self) -> None:
        """Validate search settings and keep a cohort smaller than the game slots.

        Every worker multiplexes at most ``max_active_games_per_worker`` games, so
        the cohort must be smaller than that times ``worker_threads``.
        """

        super().__post_init__()

        slots = self.max_active_games_per_worker * self.worker_threads

        if self.checkpoint_game_cohort_size >= slots:
            raise ValueError(
                "mcts_checkpoint_game_cohort_size must be less than "
                "mcts_max_active_games_per_worker * mcts_worker_threads"
            )

    @property
    def resolved_inference_queue_capacity(self) -> int:
        """Return the explicit queue limit, or four inference batches when set to zero."""

        return self.inference_queue_capacity or self.inference_batch_size * 4


@dataclass(frozen=True)
class SearchResult:
    """Result of one MCTS root search."""

    action: int
    policy_target: tuple[float, ...]
    visit_counts: tuple[int, ...]
    root_value: float


@dataclass(frozen=True)
class MCTSBatchStats:
    """Progress and inference counters for one self-play MCTS batch."""

    visits_completed: int = 0
    inference_batches: int = 0
    inference_items: int = 0
    first_request_wait_time_us: int = 0
    batch_fill_time_us: int = 0
    predictor_time_us: int = 0

    def __add__(self, other: "MCTSBatchStats") -> "MCTSBatchStats":
        """Return field-wise sums of counters and microsecond timing totals."""

        return self._combine(other, operator.add)

    def delta_since(self, previous: "MCTSBatchStats") -> "MCTSBatchStats":
        """Subtract an earlier counter snapshot; negative differences are not clamped."""

        return self._combine(previous, operator.sub)

    def _combine(
        self,
        other: "MCTSBatchStats",
        operation: Callable[[int, int], int],
    ) -> "MCTSBatchStats":
        """Apply an integer operation to every corresponding statistics field."""

        return MCTSBatchStats(
            **{
                field.name: operation(
                    getattr(self, field.name),
                    getattr(other, field.name),
                )
                for field in fields(self)
            }
        )

    @property
    def average_inference_batch_size(self) -> float:
        """Return items per inference batch, or zero when no batches were recorded."""

        if self.inference_batches <= 0:
            return 0.0

        return self.inference_items / self.inference_batches


@dataclass(frozen=True)
class CompletedSelfPlayGame(ValidatedDataclass):
    """One completed game's positions and its identity within the engine, which deduplicates it.

    ``episode_id`` is unique within ``worker_index`` of one self-play actor and
    survives snapshot recovery.
    """

    examples: PackedTrainingBatch
    worker_index: NonNegativeInt
    episode_id: NonNegativeInt


@dataclass(frozen=True)
class CompletedSelfPlayBatch:
    """Completed games yielded together by one native self-play worker."""

    games: Sequence[CompletedSelfPlayGame]
    move_searches: int
    stats: MCTSBatchStats


@dataclass(frozen=True)
class SelfPlaySnapshot:
    """Encoded live games and every checkpoint version a restore needs a model for.

    ``data`` is opaque here; ``Game.restore_self_play_engine`` decodes it.
    """

    data: bytes
    checkpoint_versions: frozenset[int]


class NativeSelfPlayEngine(Protocol):
    """The native ``SelfPlayEngine`` class that every game's extension module returns."""

    def set_checkpoint(
        self,
        predictor: Predictor,
        checkpoint_version: int,
        temperature_moves: int,
    ) -> None: ...

    @property
    def checkpoint_version(self) -> int: ...

    def snapshot(self) -> tuple[bytes, Sequence[int]]: ...

    def take_progress(self) -> tuple[int, NativeStats]: ...

    def close(self) -> None: ...

    def next_batch(self) -> Awaitable[NativeBatch | None]: ...


def _completed_game(native: NativeGame) -> CompletedSelfPlayGame:
    """Build a completed game from its native tuple."""

    (
        sample_count,
        board_len,
        policy_len,
        boards,
        to_plays,
        policies,
        outcomes,
        worker_index,
        episode_id,
    ) = native

    return CompletedSelfPlayGame(
        examples=PackedTrainingBatch(
            sample_count=sample_count,
            board_len=board_len,
            policy_len=policy_len,
            boards=boards,
            to_plays=to_plays,
            policies=policies,
            outcomes=outcomes,
        ),
        worker_index=worker_index,
        episode_id=episode_id,
    )


class SelfPlayEngine:
    """Persistent native self-play that yields completed games as an async iterator.

    Worker threads play games continuously; each game keeps the predictor and
    search settings of the checkpoint it started under. ``set_checkpoint``
    gives the checkpoint for the next cohort of games. ``snapshot`` captures the
    live games, which ``Game.restore_self_play_engine`` resumes; callers store
    them and the models they pin. Games create engines; callers own closing them.
    """

    def __init__(self, native: NativeSelfPlayEngine) -> None:
        """Wrap a game's native engine; ``create_self_play_engine`` constructs it."""

        self._native = native

    def set_checkpoint(
        self,
        predictor: Predictor,
        checkpoint_version: int,
        temperature_moves: int,
    ) -> None:
        """Keep a predictor and temperature moves for the next cohort of games.

        A finished game's slot stays empty until ``checkpoint_game_cohort_size``
        slots are empty. They then start together on the newest checkpoint set
        so far; a checkpoint that no cohort uses is dropped. Existing games keep
        their pinned predictor, settings, and search tree.
        """

        self._native.set_checkpoint(predictor, checkpoint_version, temperature_moves)

    @property
    def checkpoint_version(self) -> int:
        """Return the version of the newest cohort's checkpoint, which new games start on."""

        return self._native.checkpoint_version

    def snapshot(self) -> SelfPlaySnapshot:
        """Capture the live games and the current checkpoint, without stopping.

        Search trees are not captured; a restored game searches its next move
        from a new tree. Blocks until every worker answers; call it in a thread.
        A failed capture, for example after the engine stopped, raises
        RuntimeError.
        """

        data, checkpoint_versions = self._native.snapshot()

        return SelfPlaySnapshot(data, frozenset(checkpoint_versions))

    def close(self) -> None:
        """Stop engine workers and wait for them.

        A panic on the producer thread raises ``PanicException``.
        """

        self._native.close()

    def take_progress(self) -> tuple[int, MCTSBatchStats]:
        """Return and reset the move searches and stats since the last batch or call."""

        move_searches, stats = self._native.take_progress()

        return move_searches, MCTSBatchStats(*stats)

    def __aiter__(self) -> SelfPlayEngine:
        """Return this engine's async iterator of completed game batches."""

        return self

    async def __anext__(self) -> CompletedSelfPlayBatch:
        """Wait for completed games; raise StopAsyncIteration once the engine closes.

        An engine failure, such as a predictor exception, raises RuntimeError
        whose ``__cause__`` is the original Python exception. An engine bug (a
        panic on an engine thread) raises ``PanicException``, which derives from
        ``BaseException``.
        """

        native = await self._native.next_batch()

        if native is None:
            raise StopAsyncIteration

        games, move_searches, stats = native

        return CompletedSelfPlayBatch(
            games=tuple(_completed_game(game) for game in games),
            move_searches=move_searches,
            stats=MCTSBatchStats(*stats),
        )

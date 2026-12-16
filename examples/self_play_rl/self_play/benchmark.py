# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Wall-clock goodput benchmark for native self-play without learners or replay.

A game package's goodput binary supplies the ``Game``; ``parse_goodput_configs``
turns the command line into one or more ``GoodputBenchmarkConfig`` cases, and
``measure_goodput`` runs one case in this process. The Monarch adapter in
``application/benchmarks/self_play.py`` fans cases out across a process mesh.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field, fields, replace
from pathlib import Path
from typing import Any

import torch
import torch.nn as nn

from ..checkpoints import load_model, resolve_checkpoint_path
from ..games.base import Game
from ..mcts_py import CompletedSelfPlayBatch, MCTSBatchStats, MCTSConfig, Predictor
from ..networks import default_device
from ..validation import (
    NonNegativeFloat,
    PositiveFloat,
    PositiveInt,
    ValidatedDataclass,
)


@dataclass(frozen=True)
class GoodputBenchmarkConfig(ValidatedDataclass):
    """One self-play throughput trial: game, model, search, and timing settings.

    ``mcts`` is the same search and inference configuration that training
    uses. ``checkpoint`` (a file) or ``checkpoint_dir`` plus ``step``
    (``"latest"`` or an optimizer step) selects trusted weights; with neither,
    the model is random with ``hidden_size`` and ``residual_blocks``. Every
    ``report_interval_s`` the run records one window; it stops after
    ``duration_s``. A positive ``synthetic_checkpoint_interval_s`` republishes
    the same weights as new checkpoint versions to measure admission overhead.
    ``cpu_threads_per_proc`` sets torch threads on CPU devices only. ``jsonl``
    appends one JSON record per snapshot when set.
    """

    game: Game[Any]
    mcts: MCTSConfig
    checkpoint: str | None = None
    checkpoint_dir: str | None = None
    step: str = "latest"
    hidden_size: PositiveInt = 128
    residual_blocks: PositiveInt = 8
    device: str = field(default_factory=default_device)
    duration_s: PositiveFloat = 30.0
    report_interval_s: PositiveFloat = 5.0
    synthetic_checkpoint_interval_s: NonNegativeFloat = 0.0
    seed: int = 0
    add_root_noise: bool = True
    cpu_threads_per_proc: PositiveInt = 1
    jsonl: Path | None = None


@dataclass
class GoodputTotals:
    """Cumulative completed-game counts, search statistics, and publications."""

    examples: int = 0
    games: int = 0
    move_searches: int = 0
    synthetic_checkpoints: int = 0
    first_game_elapsed_s: float | None = None
    stats: MCTSBatchStats = field(default_factory=MCTSBatchStats)

    def add(self, completed_batch: CompletedSelfPlayBatch, *, elapsed_s: float) -> None:
        """Count a completed batch's games, examples, and search work.

        ``elapsed_s`` is time since run start; the first call records it as the
        first-game latency. The engine reports this search work only here, not
        again through ``take_progress``.
        """

        if self.first_game_elapsed_s is None:
            self.first_game_elapsed_s = elapsed_s

        self.examples += sum(len(game.examples) for game in completed_batch.games)
        self.games += len(completed_batch.games)
        self.add_progress(completed_batch.move_searches, completed_batch.stats)

    def add_progress(self, move_searches: int, stats: MCTSBatchStats) -> None:
        """Add search work from a completed batch or from ``take_progress``."""

        self.move_searches += move_searches
        self.stats = self.stats + stats


@dataclass(frozen=True)
class GoodputSnapshot:
    """Self-play work and rates over one window, or over the whole run.

    ``elapsed_s`` is time since run start; ``*_per_s`` rates divide by the
    window length. ``first_game_elapsed_s`` is set only in the window that saw
    the first completed game. ``inference_utilization`` is predictor time over
    predictor plus batch-collection time on the host, not GPU utilization.
    """

    elapsed_s: float
    first_game_elapsed_s: float | None
    synthetic_checkpoints: int
    examples: int
    games: int
    move_searches: int
    visits_completed: int
    inference_items: int
    inference_batches: int
    examples_per_s: float
    games_per_s: float
    move_searches_per_s: float
    visits_completed_per_s: float
    inference_items_per_s: float
    inference_batch_size_avg: float
    predictor_latency_ms_avg: float
    inference_utilization: float

    @classmethod
    def from_delta(
        cls,
        *,
        elapsed_s: float,
        window_s: float,
        current: GoodputTotals,
        previous: GoodputTotals,
    ) -> GoodputSnapshot:
        """Subtract two cumulative totals of the same run and derive rates.

        A non-positive window or an empty denominator yields a zero rate.
        """

        stats = current.stats.delta_since(previous.stats)
        examples = current.examples - previous.examples
        games = current.games - previous.games
        move_searches = current.move_searches - previous.move_searches
        collect_time_us = stats.first_request_wait_time_us + stats.batch_fill_time_us

        return cls(
            elapsed_s=elapsed_s,
            first_game_elapsed_s=(
                current.first_game_elapsed_s
                if previous.first_game_elapsed_s is None
                else None
            ),
            synthetic_checkpoints=(
                current.synthetic_checkpoints - previous.synthetic_checkpoints
            ),
            examples=examples,
            games=games,
            move_searches=move_searches,
            visits_completed=stats.visits_completed,
            inference_items=stats.inference_items,
            inference_batches=stats.inference_batches,
            examples_per_s=_ratio(examples, window_s),
            games_per_s=_ratio(games, window_s),
            move_searches_per_s=_ratio(move_searches, window_s),
            visits_completed_per_s=_ratio(stats.visits_completed, window_s),
            inference_items_per_s=_ratio(stats.inference_items, window_s),
            inference_batch_size_avg=stats.average_inference_batch_size,
            predictor_latency_ms_avg=_ratio(
                stats.predictor_time_us / 1000.0, stats.inference_batches
            ),
            inference_utilization=_ratio(
                stats.predictor_time_us, collect_time_us + stats.predictor_time_us
            ),
        )

    def format(self, prefix: str) -> str:
        """Return a multi-line text report headed by ``prefix`` and elapsed time."""

        lines = (
            f"[{prefix} {self.elapsed_s:7.1f}s]",
            f"  synthetic_checkpoints={self.synthetic_checkpoints}",
            f"  examples={self.examples} ({self.examples_per_s:.1f}/s)",
            f"  games={self.games} ({self.games_per_s:.2f}/s)",
            f"  first_game_elapsed_s={self.first_game_elapsed_s}",
            f"  moves={self.move_searches} ({self.move_searches_per_s:.1f}/s)",
            f"  visits={self.visits_completed} ({self.visits_completed_per_s:.0f}/s)",
            f"  inference_items={self.inference_items} "
            f"({self.inference_items_per_s:.0f}/s)",
            f"  inference_batches={self.inference_batches} "
            f"batch_avg={self.inference_batch_size_avg:.1f} "
            f"predictor_latency_ms_avg={self.predictor_latency_ms_avg:.2f} "
            f"inference_utilization={self.inference_utilization:.3f}",
        )

        return "\n".join(lines) + "\n\n"


def _ratio(numerator: float, denominator: float) -> float:
    """Divide, returning zero for a non-positive denominator."""

    if denominator <= 0.0:
        return 0.0

    return numerator / denominator


@dataclass(frozen=True)
class GoodputBenchmarkResult:
    """Benchmark settings, resolved checkpoint, window snapshots, and run total."""

    config: GoodputBenchmarkConfig
    resolved_checkpoint: str | None
    windows: tuple[GoodputSnapshot, ...]
    total: GoodputSnapshot

    def report(self) -> None:
        """Print metadata and snapshots, and append them to ``config.jsonl`` if set.

        Repeated calls append duplicate records. The caller must create the
        output's parent directory; file errors propagate.
        """

        metadata: dict[str, object] = {
            "config": asdict(self.config),
            "resolved_checkpoint": self.resolved_checkpoint,
        }
        print(
            f"[sweep config] {json.dumps(metadata, default=str, sort_keys=True)}",
            flush=True,
        )
        records = [("window", snapshot) for snapshot in self.windows]
        records.append(("total", self.total))

        for kind, snapshot in records:
            print(snapshot.format(kind), end="", flush=True)

            if self.config.jsonl is not None:
                with self.config.jsonl.open("a") as handle:
                    record = {"kind": kind, **metadata, **asdict(snapshot)}
                    handle.write(json.dumps(record, default=str, sort_keys=True))
                    handle.write("\n")


class _GoodputRun:
    """Own one model, native engine, and counters for a bounded trial."""

    def __init__(self, config: GoodputBenchmarkConfig) -> None:
        """Load the model and start the native engine before the timed interval.

        Sets the process-wide CUDA device, or the torch CPU thread count.
        """

        self.config = config
        self.device = torch.device(config.device)

        if self.device.type == "cuda":
            torch.cuda.set_device(self.device)
        else:
            torch.set_num_threads(config.cpu_threads_per_proc)

        self.resolved_checkpoint: str | None = None
        self.model = self._load_model()
        self.engine = config.game.create_self_play_engine(
            predictor=self._make_predictor(),
            config=config.mcts,
            rng=random.Random(config.seed),
            add_root_noise=config.add_root_noise,
            checkpoint_version=0,
        )
        self.totals = GoodputTotals()

    async def run(self) -> GoodputBenchmarkResult:
        """Run until ``duration_s``, recording one snapshot per report interval.

        Closes the engine and cancels background tasks on exit; engine errors
        propagate.
        """

        config = self.config
        start = time.monotonic()
        end = start + config.duration_s
        print(f"running {config}", flush=True)
        consumer = asyncio.create_task(self._consume_stream(start, end))
        publisher = asyncio.create_task(self._publish_synthetic_checkpoints(start, end))
        windows: list[GoodputSnapshot] = []
        previous = GoodputTotals()
        previous_time = start
        next_report = start + config.report_interval_s

        try:
            while (now := time.monotonic()) < end:
                await asyncio.sleep(max(0.0, min(next_report, end) - now))
                now = time.monotonic()

                if consumer.done():
                    consumer.result()

                if now < next_report and now < end:
                    continue

                current = self._drain_progress()
                windows.append(
                    GoodputSnapshot.from_delta(
                        elapsed_s=now - start,
                        window_s=now - previous_time,
                        current=current,
                        previous=previous,
                    )
                )
                previous, previous_time = current, now

                while next_report <= now:
                    next_report += config.report_interval_s
        finally:
            self.engine.close()

            for task in (consumer, publisher):
                task.cancel()

            results = await asyncio.gather(consumer, publisher, return_exceptions=True)
            errors = [
                result
                for result in results
                if isinstance(result, BaseException)
                and not isinstance(result, asyncio.CancelledError)
            ]

            if errors:
                raise errors[0]

        now = time.monotonic()

        return GoodputBenchmarkResult(
            config=config,
            resolved_checkpoint=self.resolved_checkpoint,
            windows=tuple(windows),
            total=GoodputSnapshot.from_delta(
                elapsed_s=now - start,
                window_s=now - start,
                current=self._drain_progress(),
                previous=GoodputTotals(),
            ),
        )

    def _drain_progress(self) -> GoodputTotals:
        """Add the engine's pending search work and return a copy of the totals."""

        self.totals.add_progress(*self.engine.take_progress())

        return replace(self.totals)

    def _load_model(self) -> nn.Module:
        """Load the configured checkpoint, or build a random model, in eval mode."""

        config = self.config

        if config.checkpoint is None and config.checkpoint_dir is None:
            print(
                "using randomly initialized model "
                f"hidden_size={config.hidden_size} "
                f"residual_blocks={config.residual_blocks}"
            )

            return (
                config.game.build_model(
                    hidden_size=config.hidden_size,
                    residual_blocks=config.residual_blocks,
                )
                .to(self.device)
                .eval()
            )

        path = resolve_checkpoint_path(
            checkpoint=config.checkpoint,
            checkpoint_dir=config.checkpoint_dir,
            step=config.step,
        )
        model = load_model(path, config.game, self.device)
        self.resolved_checkpoint = str(path)
        print(f"loaded checkpoint={path}")

        return model

    def _make_predictor(self) -> Predictor:
        """Wrap the model as the game's predictor, exactly as self-play does."""

        return self.config.game.create_predictor(
            self.model,
            max_batch_size=self.config.mcts.inference_batch_size,
            fp8_inference=self.config.mcts.fp8_inference,
        )

    async def _consume_stream(self, start: float, end: float) -> None:
        """Count completed game batches until ``end``; ``run`` cancels the last wait."""

        while time.monotonic() < end:
            completed_batch = await anext(self.engine)
            self.totals.add(completed_batch, elapsed_s=time.monotonic() - start)

    async def _publish_synthetic_checkpoints(self, start: float, end: float) -> None:
        """Republish the same weights as a new version every configured interval.

        A zero interval disables publishing.
        """

        interval = self.config.synthetic_checkpoint_interval_s

        if interval <= 0.0:
            return

        mcts = self.config.mcts
        next_publish = start + interval

        while (now := time.monotonic()) < end:
            await asyncio.sleep(max(0.0, min(next_publish, end) - now))
            now = time.monotonic()

            if now >= end:
                return

            version = self.totals.synthetic_checkpoints + 1

            self.engine.set_checkpoint(
                self._make_predictor(), version, mcts.temperature_moves
            )
            self.totals.synthetic_checkpoints = version
            print(
                f"[synthetic checkpoint {version:03d} {now - start:7.1f}s]",
                flush=True,
            )

            while next_publish <= now:
                next_publish += interval


def _build_parser() -> argparse.ArgumentParser:
    """Build the benchmark options; unset options keep the dataclass defaults."""

    parser = argparse.ArgumentParser(
        description=(
            "Measure native self-play goodput without learners or replay. "
            "Unset options use the GoodputBenchmarkConfig and MCTSConfig defaults."
        ),
        argument_default=argparse.SUPPRESS,
    )
    parser.add_argument("--checkpoint", type=str)
    parser.add_argument("--checkpoint-dir", type=str)
    parser.add_argument("--step", type=str, help="'latest' or an optimizer step.")
    parser.add_argument("--hidden-size", type=int)
    parser.add_argument("--residual-blocks", type=int)
    parser.add_argument("--device", type=str)
    parser.add_argument("--duration-s", type=float)
    parser.add_argument("--report-interval-s", type=float)
    parser.add_argument(
        "--synthetic-checkpoint-interval-s",
        type=float,
        help="When positive, republish the same weights to measure admission.",
    )
    parser.add_argument("--seed", type=int)
    parser.add_argument(
        "--no-root-noise",
        dest="add_root_noise",
        action="store_false",
        help="Disable root Dirichlet noise.",
    )
    parser.add_argument("--cpu-threads-per-proc", type=int)
    parser.add_argument("--jsonl", type=Path)
    parser.add_argument("--mcts-visits-per-move", dest="mcts.visits_per_move", type=int)
    parser.add_argument("--c-puct", dest="mcts.c_puct", type=float)
    parser.add_argument(
        "--mcts-leaf-parallelism", dest="mcts.leaf_parallelism", type=int
    )
    parser.add_argument("--temperature-moves", dest="mcts.temperature_moves", type=int)
    parser.add_argument("--dirichlet-alpha", dest="mcts.dirichlet_alpha", type=float)
    parser.add_argument(
        "--dirichlet-epsilon", dest="mcts.dirichlet_epsilon", type=float
    )
    parser.add_argument("--worker-threads", dest="mcts.worker_threads", type=int)
    parser.add_argument(
        "--inference-batch-size", dest="mcts.inference_batch_size", type=int
    )
    parser.add_argument(
        "--inference-batch-timeout-us", dest="mcts.inference_batch_timeout_us", type=int
    )
    parser.add_argument(
        "--inference-queue-capacity", dest="mcts.inference_queue_capacity", type=int
    )
    parser.add_argument(
        "--max-active-games-per-worker",
        dest="mcts.max_active_games_per_worker",
        type=int,
        required=True,
    )
    parser.add_argument(
        "--fp8-inference",
        dest="mcts.fp8_inference",
        action=argparse.BooleanOptionalAction,
        help=(
            "Force FP8 Triton kernels (SM90+ GPUs) or, with --no-fp8-inference, "
            "BF16 for residual-network inference; unset lets the game choose."
        ),
    )
    parser.add_argument(
        "--sweep-point",
        action="append",
        type=json.loads,
        help=(
            "JSON object of GoodputBenchmarkConfig field overrides; an 'mcts' "
            'object overrides MCTSConfig fields, e.g. {"mcts": '
            '{"inference_batch_size": 256}}. Repeat for each sweep point.'
        ),
    )

    return parser


def _apply_sweep_point(
    base: GoodputBenchmarkConfig, index: int, overrides: object
) -> GoodputBenchmarkConfig:
    """Return ``base`` with one ``--sweep-point`` JSON object applied.

    Raises ValueError for a non-object or an unknown field; ``game`` is fixed.
    """

    if not isinstance(overrides, dict):
        raise ValueError(f"sweep point {index} must be a JSON object")

    allowed = {config_field.name for config_field in fields(base)} - {"game"}
    unknown = set(overrides) - allowed

    if unknown:
        raise ValueError(
            f"sweep point {index} has unknown fields: {', '.join(sorted(unknown))}"
        )

    if "mcts" in overrides:
        overrides["mcts"] = replace(base.mcts, **overrides["mcts"])

    if isinstance(overrides.get("jsonl"), str):
        overrides["jsonl"] = Path(overrides["jsonl"])

    return replace(base, **overrides)


def parse_goodput_configs(
    game: Game[Any],
    argv: Sequence[str] | None = None,
) -> tuple[GoodputBenchmarkConfig, ...]:
    """Parse the command line into validated benchmark cases for ``game``.

    Without ``--sweep-point`` return one case. Otherwise return one case per
    sweep point, in order, each applied to the base case from the other
    options. Invalid settings raise ValueError.
    """

    args = vars(_build_parser().parse_args(argv))
    sweep_points = args.pop("sweep_point", [])
    mcts = {
        name.removeprefix("mcts."): args.pop(name)
        for name in tuple(args)
        if name.startswith("mcts.")
    }
    base = GoodputBenchmarkConfig(game=game, mcts=MCTSConfig(**mcts), **args)

    if not sweep_points:
        return (base,)

    return tuple(
        _apply_sweep_point(base, index, overrides)
        for index, overrides in enumerate(sweep_points)
    )


async def measure_goodput(config: GoodputBenchmarkConfig) -> GoodputBenchmarkResult:
    """Measure one bounded self-play trial in this process.

    Prepares the model before timing and stops the engine when the trial
    ends. Initialization, engine, and checkpoint errors propagate.
    """

    return await _GoodputRun(config).run()

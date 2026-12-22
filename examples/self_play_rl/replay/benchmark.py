# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Compare memory insertion with full-page persistence on a chosen filesystem."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import multiprocessing
import random
import struct
import tempfile
import time
from collections.abc import Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass, field
from multiprocessing.synchronize import Barrier
from pathlib import Path

import torch

from ..samples import PackedTrainingBatch, SampleGame, SampleGameId, SampleInsertBatch
from .buffer import ReplayBuffer
from .persistence import Manifest, PageReference, PageStore

_start_barrier: Barrier | None = None


@dataclass(frozen=True)
class Workload:
    """Identical per-buffer workload for memory and persistence comparisons.

    Payloads match Go's eight int8 history boards and float32 policy format,
    but contain synthetic data, not legal games. A zero offered rate inserts
    as fast as possible. Duration excludes initialization and final drain.
    """

    duration_s: float
    board_size: int
    positions_per_game: int
    batch_games: int
    capacity_games: int
    offered_games_per_s: float

    def make_payloads(self) -> tuple[PackedTrainingBatch, ...]:
        """Build eight reproducible, nonzero payloads outside the timed insertion loop."""

        rng = random.Random(0)
        rows = self.positions_per_game
        board_len = self.board_size**2 * 8
        policy_len = self.board_size**2 + 1
        payloads = []

        for _ in range(8):
            weights = [rng.random() for _ in range(policy_len)]
            total = sum(weights)
            policy = struct.pack(
                f"={policy_len}f", *(weight / total for weight in weights)
            )
            payloads.append(
                PackedTrainingBatch(
                    rows,
                    board_len,
                    policy_len,
                    bytes(rng.choice((0, 1, 255)) for _ in range(rows * board_len)),
                    bytes(1 if row % 2 == 0 else 255 for row in range(rows)),
                    policy * rows,
                    struct.pack(
                        f"={rows}f",
                        *(1.0 if row % 2 == 0 else -1.0 for row in range(rows)),
                    ),
                )
            )

        return tuple(payloads)


@dataclass
class Measurement:
    """One process's insertion, durability, write latency, and backpressure measurements.

    ``insertion_s`` is the time spent inside ``ReplayBuffer.add``. Its excess
    over the memory-only run with the same workload is the time that insertion
    waited for page writes.
    """

    inserted_games: int = 0
    production_s: float = 0.0
    drain_s: float = 0.0
    insertion_s: float = 0.0
    durable_games_at_stop: int = 0
    durable_games: int = 0
    page_bytes: int = 0
    manifest_bytes: int = 0
    page_write_s: list[float] = field(default_factory=list)
    manifest_write_s: list[float] = field(default_factory=list)


class MeasuredPageStore(PageStore):
    """Time the public page and manifest writes, including serialization and fsync."""

    def __init__(self, root: Path, rank: int, measurement: Measurement) -> None:
        """Share page storage across processes but give each process its own manifest."""

        super().__init__(root / "pages", root / f"{rank}.json")
        self.measurement = measurement

    def write_page(self, games: Sequence[SampleGame]) -> PageReference:
        """Record page latency and bytes after the page becomes durable."""

        started = time.perf_counter()
        reference = super().write_page(games)
        self.measurement.page_write_s.append(time.perf_counter() - started)
        self.measurement.page_bytes += (
            (self.pages_dir / reference.file_name).stat().st_size
        )

        return reference

    def save_manifest(self, manifest: Manifest) -> None:
        """Count durable games only after the manifest commit succeeds."""

        started = time.perf_counter()
        super().save_manifest(manifest)
        self.measurement.manifest_write_s.append(time.perf_counter() - started)
        self.measurement.manifest_bytes += self.manifest_path.stat().st_size
        self.measurement.durable_games = manifest.total_games_added


def _initialize_worker(threads: int, barrier: Barrier) -> None:
    """Limit Torch CPU threads and install the shared timed-start barrier."""

    global _start_barrier
    torch.set_num_threads(threads)
    torch.set_num_interop_threads(1)
    _start_barrier = barrier


async def _insert_games(
    buffer: ReplayBuffer,
    workload: Workload,
    rank: int,
    measurement: Measurement,
) -> None:
    """Insert unique games for the requested duration, then drain only complete pages."""

    payloads = workload.make_payloads()
    assert _start_barrier is not None
    _start_barrier.wait(timeout=120)
    started = time.perf_counter()

    while time.perf_counter() - started < workload.duration_s:
        first = measurement.inserted_games
        batch = SampleInsertBatch(
            tuple(
                SampleGame(
                    payloads[index % len(payloads)],
                    SampleGameId("benchmark#producer", rank, 0, index),
                )
                for index in range(first, first + workload.batch_games)
            )
        )
        add_started = time.perf_counter()
        await buffer.add(batch)
        measurement.insertion_s += time.perf_counter() - add_started
        measurement.inserted_games += len(batch)

        if workload.offered_games_per_s:
            deadline = (
                started + measurement.inserted_games / workload.offered_games_per_s
            )
            await asyncio.sleep(
                max(
                    0.0,
                    min(deadline, started + workload.duration_s) - time.perf_counter(),
                )
            )

    measurement.production_s = time.perf_counter() - started
    measurement.durable_games_at_stop = measurement.durable_games
    drain_started = time.perf_counter()
    await buffer.flush()
    measurement.drain_s = time.perf_counter() - drain_started


def _run_worker(
    workload: Workload, root: Path, rank: int, page_games: int, persist: bool
) -> Measurement:
    """Run one independent producer and buffer; failures propagate to the parent."""

    measurement = Measurement()
    store = MeasuredPageStore(root, rank, measurement) if persist else None
    buffer = ReplayBuffer(
        capacity=workload.capacity_games,
        run_id="benchmark",
        page_store=store,
        page_games=page_games,
    )
    asyncio.run(_insert_games(buffer, workload, rank, measurement))

    return measurement


def _percentile_ms(values: Sequence[float], percentile: float) -> float | None:
    """Return a nearest-rank latency percentile, or None when no page was written."""

    if not values:
        return None

    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * percentile) - 1)] * 1000


def _summarize(
    measurements: Sequence[Measurement],
    workload: Workload,
    page_games: int,
    persist: bool,
) -> dict[str, object]:
    """Aggregate synchronized processes and distinguish inserted from durable positions."""

    production_s = max(item.production_s for item in measurements)
    elapsed_s = max(item.production_s + item.drain_s for item in measurements)
    inserted = sum(item.inserted_games for item in measurements)
    durable = sum(item.durable_games for item in measurements)
    rate = inserted / production_s
    writes = [latency for item in measurements for latency in item.page_write_s]
    manifests = [latency for item in measurements for latency in item.manifest_write_s]

    return {
        "buffers": len(measurements),
        "page_games": page_games,
        "persistence": persist,
        "inserted_games": inserted,
        "inserted_games_per_s": rate,
        "inserted_positions_per_s": rate * workload.positions_per_game,
        "durable_games_at_stop": sum(
            item.durable_games_at_stop for item in measurements
        ),
        "durable_games_after_drain": durable,
        "durable_positions_per_s": (
            durable * workload.positions_per_game / elapsed_s if persist else None
        ),
        "unpersisted_tail_games": inserted - durable if persist else None,
        "pages_written": len(manifests),
        "page_write_p50_ms": _percentile_ms(writes, 0.50),
        "page_write_p95_ms": _percentile_ms(writes, 0.95),
        "manifest_write_p95_ms": _percentile_ms(manifests, 0.95),
        "insertion_time_percent": 100
        * sum(item.insertion_s for item in measurements)
        / sum(item.production_s for item in measurements),
        "final_drain_s": max(item.drain_s for item in measurements),
        "written_bytes_per_s": (
            sum(item.page_bytes + item.manifest_bytes for item in measurements)
            / elapsed_s
            if persist
            else None
        ),
        "offered_rate_met": (
            rate >= 0.95 * workload.offered_games_per_s * len(measurements)
            if workload.offered_games_per_s
            else None
        ),
    }


def _parse_args() -> argparse.Namespace:
    """Read workload, filesystem, sweep, and output settings from the command line."""

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(tempfile.gettempdir()))
    parser.add_argument("--page-games", type=int, nargs="+", default=[32, 128, 512])
    parser.add_argument("--buffers", type=int, nargs="+", default=[1, 4])
    parser.add_argument("--duration", type=float, default=10.0)
    parser.add_argument("--board-size", type=int, default=5)
    parser.add_argument("--positions-per-game", type=int, default=25)
    parser.add_argument("--batch-games", type=int, default=8)
    parser.add_argument("--capacity-games", type=int, default=1024)
    parser.add_argument("--torch-threads", type=int, default=1)
    parser.add_argument(
        "--offered-games-per-second",
        type=float,
        default=0.0,
        help="Per buffer; zero measures maximum insertion throughput.",
    )
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    sizes = (
        *args.page_games,
        *args.buffers,
        args.board_size,
        args.positions_per_game,
        args.batch_games,
        args.capacity_games,
        args.torch_threads,
    )

    if (
        min(sizes) <= 0
        or not math.isfinite(args.duration)
        or args.duration <= 0
        or not math.isfinite(args.offered_games_per_second)
        or args.offered_games_per_second < 0
    ):
        parser.error(
            "sizes and duration must be positive and finite; offered rate must be finite and non-negative"
        )

    return args


def _run_trial(
    args: argparse.Namespace,
    workload: Workload,
    count: int,
    page_games: int,
    persist: bool,
) -> dict[str, object]:
    """Start synchronized buffer processes and remove only this trial's files after drain."""

    context = multiprocessing.get_context("spawn")

    with tempfile.TemporaryDirectory(
        prefix="replay-benchmark-", dir=args.root
    ) as trial:
        with ProcessPoolExecutor(
            max_workers=count,
            mp_context=context,
            initializer=_initialize_worker,
            initargs=(args.torch_threads, context.Barrier(count)),
        ) as pool:
            futures = [
                pool.submit(
                    _run_worker, workload, Path(trial), rank, page_games, persist
                )
                for rank in range(count)
            ]
            return _summarize(
                [future.result() for future in futures], workload, page_games, persist
            )


def main() -> None:
    """Sweep memory and persistence modes and optionally save the printed JSON report.

    root selects the filesystem under test. No existing replay files are read
    or changed. Local results do not predict shared storage speed. Duration
    excludes process startup; all buffers start together after initialization.
    """

    args = _parse_args()

    workload = Workload(
        args.duration,
        args.board_size,
        args.positions_per_game,
        args.batch_games,
        args.capacity_games,
        args.offered_games_per_second,
    )
    results = []

    for count in args.buffers:
        for page_games in args.page_games:
            for persist in (False, True):
                result = _run_trial(args, workload, count, page_games, persist)
                results.append(result)
                print(json.dumps(result), flush=True)

    if args.output is not None:
        args.output.write_text(
            json.dumps(
                {
                    "workload": asdict(workload),
                    "root": str(args.root.resolve()),
                    "torch_threads": args.torch_threads,
                    "results": results,
                },
                indent=2,
            )
            + "\n"
        )


if __name__ == "__main__":
    main()

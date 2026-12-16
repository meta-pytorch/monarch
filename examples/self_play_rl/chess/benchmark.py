# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Synthetic chess predictor measurement on pre-packed inputs, including output transfer."""

from __future__ import annotations

import argparse
import concurrent.futures
import threading
import time
from array import array
from collections.abc import Callable, Sequence

import torch
import torch.nn as nn

from ..networks.benchmark import network_flops_per_item, NetworkShape, parse_batch_sizes
from .game import (
    CHESS_ACTION_COUNT,
    CHESS_BOARD_SIZE,
    CHESS_ENCODED_LEN,
    CHESS_INPUT_PLANES,
    ChessGame,
)


def _predictor_inputs(
    batch_size: int,
    legal_moves_per_position: int,
) -> tuple[bytearray, bytearray]:
    """Build zero chess planes and native-endian int32 legal-logit indices.

    Return mutable byte buffers shared read-only across predictor callers.
    These synthetic positions and action subsets need not represent legal games.
    """

    positions = bytearray(batch_size * CHESS_ENCODED_LEN)
    legal_indices = array(
        "i",
        (
            position * CHESS_ACTION_COUNT + action
            for position in range(batch_size)
            for action in range(legal_moves_per_position)
        ),
    )

    return positions, bytearray(legal_indices.tobytes())


def _run_predictor_benchmark(
    predictor: Callable[[bytearray, bytearray, int], object],
    inputs: tuple[bytearray, bytearray],
    batch_size: int,
    concurrency: int,
    duration_s: float,
) -> tuple[int, float]:
    """Warm a callable predictor, then count concurrent completed batch calls.

    Share fixed read-only inputs across concurrency threads. Return total calls
    and wall seconds, including thread startup and outstanding call completion.
    Worker exceptions propagate.
    """

    positions, legal_indices = inputs
    predictor(positions, legal_indices, batch_size)
    start = time.perf_counter()
    deadline = start + duration_s
    start_event = threading.Event()

    def run() -> int:
        """Wait for the common start gate and count calls completed around the deadline."""

        calls = 0
        start_event.wait()

        while time.perf_counter() < deadline:
            predictor(positions, legal_indices, batch_size)
            calls += 1

        return calls

    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(run) for _ in range(concurrency)]
        start_event.set()
        calls = sum(future.result() for future in futures)

    return calls, time.perf_counter() - start


def measure_chess_predictor(
    model: nn.Module,
    *,
    batch_size: int,
    duration_s: float,
    concurrency: int = 3,
    legal_moves_per_position: int = 32,
    cuda_profiler_range: bool = False,
) -> tuple[int, float]:
    """Measure concurrent chess predictor calls with shared synthetic input buffers.

    Return completed batch calls and wall seconds, including thread startup and
    outstanding call completion. Require a CUDA model; synthetic boards need not
    be legal. Predictor construction precedes the optional profiler
    range, while its first warmup call is inside the range but outside timing.
    Worker errors propagate, and profiler capture stops even on failure.
    """

    if batch_size <= 0 or concurrency <= 0 or duration_s <= 0:
        raise ValueError("batch size, concurrency, and duration must be positive")

    if not 0 < legal_moves_per_position <= CHESS_ACTION_COUNT:
        raise ValueError("legal moves per position is out of range")

    device = next(model.parameters()).device
    predictor = ChessGame().create_predictor(model, max_batch_size=batch_size)
    inputs = _predictor_inputs(batch_size, legal_moves_per_position)

    if cuda_profiler_range:
        torch.cuda.cudart().cudaProfilerStart()

    try:
        return _run_predictor_benchmark(
            predictor, inputs, batch_size, concurrency, duration_s
        )
    finally:
        if cuda_profiler_range:
            torch.cuda.synchronize(device)
            torch.cuda.cudart().cudaProfilerStop()


def main(argv: Sequence[str] | None = None) -> None:
    """Sweep the full chess predictor on one GPU with synthetic native inputs.

    Include network inference and output transfer on pre-packed zero inputs,
    not game encoding. Concurrency
    controls simultaneous callers, not MCTS leaf parallelism. Report completed
    batch calls and item throughput; this does not measure playing strength.
    """

    parser = argparse.ArgumentParser(
        description="Benchmark the chess predictor on one GPU."
    )
    parser.add_argument("--hidden-size", type=int, default=256)
    parser.add_argument("--residual-blocks", type=int, default=19)
    parser.add_argument(
        "--batch-sizes", type=parse_batch_sizes, default=(64, 128, 256, 512, 1024)
    )
    parser.add_argument("--concurrency", type=int, default=3)
    parser.add_argument("--legal-moves-per-position", type=int, default=32)
    parser.add_argument("--duration-s", type=float, default=5.0)
    parser.add_argument("--device", default="cuda:0")
    parser.add_argument(
        "--cuda-profiler-range", action=argparse.BooleanOptionalAction, default=False
    )
    args = parser.parse_args(argv)

    device = torch.device(args.device)
    torch.cuda.set_device(device)
    model = (
        ChessGame()
        .build_model(
            hidden_size=args.hidden_size,
            residual_blocks=args.residual_blocks,
        )
        .to(device)
        .eval()
    )
    flops_per_item = network_flops_per_item(
        NetworkShape(CHESS_INPUT_PLANES, CHESS_BOARD_SIZE, CHESS_ACTION_COUNT),
        args.hidden_size,
        args.residual_blocks,
    )
    print(
        f"game=chess device={device} hidden_size={args.hidden_size} "
        f"residual_blocks={args.residual_blocks} concurrency={args.concurrency}",
        flush=True,
    )

    for batch_size in args.batch_sizes:
        iterations, elapsed = measure_chess_predictor(
            model,
            batch_size=batch_size,
            duration_s=args.duration_s,
            concurrency=args.concurrency,
            legal_moves_per_position=args.legal_moves_per_position,
            cuda_profiler_range=args.cuda_profiler_range,
        )
        items_per_s = iterations * batch_size / elapsed
        print(
            f"batch={batch_size} iterations={iterations} elapsed_s={elapsed:.3f} "
            f"latency_ms={elapsed * 1000.0 / iterations:.3f} items_per_s={items_per_s:.0f} "
            f"estimated_tflops={items_per_s * flops_per_item / 1e12:.1f}",
            flush=True,
        )


if __name__ == "__main__":
    main()

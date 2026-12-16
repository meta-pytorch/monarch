# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Synthetic network inference measurement without game or actor dependencies."""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass

import torch

from .inference import build_inference, InferenceModel
from .residual import ResidualPolicyValueNet


@dataclass(frozen=True)
class NetworkShape:
    """Spatial input dimensions and policy action count for synthetic network trials."""

    input_channels: int
    board_size: int
    action_count: int


@dataclass
class _GraphSlot:
    """One captured forward graph and its CUDA stream, retaining capture resources."""

    stream: torch.cuda.Stream
    graph: torch.cuda.CUDAGraph


def network_flops_per_item(
    shape: NetworkShape,
    hidden_size: int,
    residual_blocks: int,
) -> int:
    """Estimate convolution and dense arithmetic per item, counting multiply-add as two.

    Exclude encoding, normalization, activation, softmax, and data transfers.
    This is an operation estimate, not measured hardware TFLOPS.
    """

    cells = shape.board_size * shape.board_size

    def convolution(input_channels: int, output_channels: int, kernel: int) -> int:
        """Count dense convolution multiply-adds over the complete spatial board."""

        return 2 * cells * input_channels * output_channels * kernel * kernel

    def linear(input_features: int, output_features: int) -> int:
        """Count dense matrix-vector multiply-adds for one example."""

        return 2 * input_features * output_features

    return (
        convolution(shape.input_channels, hidden_size, 3)
        + residual_blocks * 2 * convolution(hidden_size, hidden_size, 3)
        + convolution(hidden_size, 2, 1)
        + convolution(hidden_size, 1, 1)
        + linear(2 * cells, shape.action_count)
        + linear(cells, hidden_size)
        + linear(hidden_size, 1)
    )


def _time_until(
    duration_s: float,
    step: Callable[[int], object],
    synchronize: Callable[[], None],
) -> tuple[int, float]:
    """Run ``step(iteration)`` in blocks of 100 until ``duration_s`` passes.

    Call ``synchronize`` after each block before reading the clock, so the
    returned (iterations, elapsed seconds) can exceed the requested duration.
    """

    iterations = 0
    start = time.perf_counter()

    while True:
        for _ in range(100):
            step(iterations)
            iterations += 1

        synchronize()
        elapsed = time.perf_counter() - start

        if elapsed >= duration_s:
            return iterations, elapsed


def _capture_graph_slots(
    model: InferenceModel,
    inputs: torch.Tensor,
    streams: int,
) -> tuple[_GraphSlot, ...]:
    """Warm up and capture forward-only graphs on streams sharing static inputs.

    Require CUDA inputs and positive streams. Synchronize capture completion;
    callers must keep model and input storage alive while replaying graphs.
    """

    slots = []

    for _ in range(streams):
        stream = torch.cuda.Stream(device=inputs.device)
        stream.wait_stream(torch.cuda.current_stream(inputs.device))

        with torch.cuda.stream(stream), torch.inference_mode():
            for _ in range(5):
                model(inputs)

        stream.synchronize()
        graph = torch.cuda.CUDAGraph()

        with torch.cuda.graph(graph, stream=stream), torch.inference_mode():
            model(inputs)

        slots.append(_GraphSlot(stream, graph))

    torch.cuda.synchronize(inputs.device)

    return tuple(slots)


def _run_graph_benchmark(
    slots: Sequence[_GraphSlot],
    duration_s: float,
) -> tuple[int, float]:
    """Replay graph slots round-robin until duration_s passes, returning count and seconds.

    Synchronize every 100 replays, so the interval can exceed the requested
    duration. slots must be non-empty; outputs are not copied or inspected.
    """

    def replay(iteration: int) -> None:
        """Replay the slot selected round-robin by iteration on its own stream."""

        slot = slots[iteration % len(slots)]

        with torch.cuda.stream(slot.stream):
            slot.graph.replay()

    return _time_until(duration_s, replay, torch.cuda.synchronize)


def _run_eager_benchmark(
    model: InferenceModel,
    inputs: torch.Tensor,
    duration_s: float,
) -> tuple[int, float]:
    """Time eager inference until duration_s passes, synchronizing every 100 forwards.

    Return forward count and elapsed seconds. Require CUDA inputs; exclude
    input generation and output transfer from the measured loop.
    """

    with torch.inference_mode():
        return _time_until(
            duration_s,
            lambda _: model(inputs),
            lambda: torch.cuda.synchronize(inputs.device),
        )


def measure_network(
    model: InferenceModel,
    shape: NetworkShape,
    device: torch.device,
    *,
    batch_size: int,
    duration_s: float,
    streams: int = 1,
    cuda_graphs: bool = True,
    cuda_profiler_range: bool = False,
) -> tuple[int, float]:
    """Measure CUDA inference with synthetic channels-last inputs of ``model.input_dtype``.

    Return completed batch calls and wall seconds. ``model`` comes from
    ``build_inference`` on ``device``, the current CUDA device. Input allocation and graph
    capture occur before timing and before the optional CUDA profiler range.
    Synchronize every 100 calls, so elapsed time can exceed duration_s.
    CUDA and model errors propagate; profiler capture stops even on failure.
    """

    if batch_size <= 0 or streams <= 0 or duration_s <= 0:
        raise ValueError("batch size, streams, and duration must be positive")

    inputs = torch.zeros(
        (batch_size, shape.input_channels, shape.board_size, shape.board_size),
        dtype=model.input_dtype,
        device=device,
    ).contiguous(memory_format=torch.channels_last)

    slots: tuple[_GraphSlot, ...] = ()

    if cuda_graphs:
        slots = _capture_graph_slots(model, inputs, streams)

    if cuda_profiler_range:
        torch.cuda.cudart().cudaProfilerStart()

    try:
        if cuda_graphs:
            return _run_graph_benchmark(slots, duration_s)

        return _run_eager_benchmark(model, inputs, duration_s)
    finally:
        if cuda_profiler_range:
            torch.cuda.synchronize(device)
            torch.cuda.cudart().cudaProfilerStop()


def parse_batch_sizes(value: str) -> tuple[int, ...]:
    """Parse positive comma-separated batches; preserve order and duplicates."""

    batch_sizes = tuple(int(item) for item in value.split(","))

    if not batch_sizes or any(batch_size <= 0 for batch_size in batch_sizes):
        raise argparse.ArgumentTypeError("batch sizes must be positive integers")

    return batch_sizes


def main(argv: Sequence[str] | None = None) -> None:
    """Sweep bare-network CUDA inference with explicit input and action dimensions.

    Build a random residual network, prepare inference, and report throughput,
    amortized call time, and estimated arithmetic rate. This measures neither
    game encoding nor MCTS. CUDA and model errors propagate.
    """

    parser = argparse.ArgumentParser(
        description="Benchmark residual network inference on one GPU."
    )
    parser.add_argument("--input-channels", type=int, required=True)
    parser.add_argument("--board-size", type=int, required=True)
    parser.add_argument("--action-count", type=int, required=True)
    parser.add_argument("--hidden-size", type=int, default=256)
    parser.add_argument("--residual-blocks", type=int, default=19)
    parser.add_argument(
        "--batch-sizes", type=parse_batch_sizes, default=(64, 128, 256, 512, 1024)
    )
    parser.add_argument("--streams", type=int, default=1)
    parser.add_argument("--duration-s", type=float, default=5.0)
    parser.add_argument("--device", default="cuda:0")
    parser.add_argument(
        "--cuda-graphs", action=argparse.BooleanOptionalAction, default=True
    )
    parser.add_argument(
        "--cudnn-benchmark", action=argparse.BooleanOptionalAction, default=False
    )
    parser.add_argument(
        "--cuda-profiler-range", action=argparse.BooleanOptionalAction, default=False
    )
    args = parser.parse_args(argv)

    if min(args.input_channels, args.board_size, args.action_count, args.streams) <= 0:
        raise ValueError("input dimensions, action count, and streams must be positive")

    if args.duration_s <= 0:
        raise ValueError("duration must be positive")

    torch.backends.cudnn.benchmark = args.cudnn_benchmark
    device = torch.device(args.device)
    torch.cuda.set_device(device)
    model = build_inference(
        ResidualPolicyValueNet(
            input_channels=args.input_channels,
            board_size=args.board_size,
            num_actions=args.action_count,
            hidden_size=args.hidden_size,
            residual_blocks=args.residual_blocks,
        )
        .to(device)
        .eval()
    )
    shape = NetworkShape(args.input_channels, args.board_size, args.action_count)
    flops_per_item = network_flops_per_item(
        shape, args.hidden_size, args.residual_blocks
    )
    print(
        f"device={device} input_channels={shape.input_channels} "
        f"board_size={shape.board_size} action_count={shape.action_count} "
        f"hidden_size={args.hidden_size} residual_blocks={args.residual_blocks} "
        f"cuda_graphs={args.cuda_graphs} streams={args.streams} "
        f"cudnn_benchmark={args.cudnn_benchmark} input_dtype={model.input_dtype}",
        flush=True,
    )

    for batch_size in args.batch_sizes:
        iterations, elapsed = measure_network(
            model,
            shape,
            device,
            batch_size=batch_size,
            duration_s=args.duration_s,
            streams=args.streams,
            cuda_graphs=args.cuda_graphs,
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

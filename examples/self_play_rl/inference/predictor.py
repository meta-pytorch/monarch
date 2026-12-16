# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""The model predictor that native MCTS calls with packed position batches."""

from __future__ import annotations

import functools
import math
from abc import ABC, abstractmethod
from collections.abc import Callable, Sequence
from dataclasses import dataclass

import torch
import torch.nn as nn
from torch.profiler import record_function

from ..networks import build_inference, InferenceModel
from .executor import executor_for, PendingCudaResult

Prediction = tuple[object, object]


def capture_cuda_graph(
    device: torch.device,
    stream: torch.cuda.Stream,
    run: Callable[[], tuple[torch.Tensor, torch.Tensor]],
) -> tuple[torch.cuda.CUDAGraph, torch.Tensor, torch.Tensor]:
    """Warm up ``run`` three times on ``stream``, then capture it as one CUDA graph.

    ``stream`` first waits for the current stream of ``device`` and is synchronized
    after warmup and after capture. Returns the graph and the two output tensors
    captured inside it, whose storage each replay overwrites. Capture uses
    thread-local error mode because other threads of the process (for example a
    self-play actor loading the next checkpoint onto the GPU) may use CUDA
    while the executor captures.

    PyTorch's cached cuBLAS workspaces are cleared before and after capture, so
    each graph allocates and owns a workspace in its private pool. Otherwise a
    graph bakes in the cached workspace of its (pooled) capture stream; a later
    capture can drop that workspace and ``torch.cuda.graph``'s ``empty_cache``
    can unmap it, so the older graph's split-K GEMMs (such as the policy and value
    head linears) write to freed memory (Xid 31) or to memory that another tensor
    now owns. Each graph therefore holds its own workspace (about 32 MiB).
    """

    stream.wait_stream(torch.cuda.current_stream(device))

    with torch.cuda.stream(stream):
        for _ in range(3):
            run()

    stream.synchronize()
    graph = torch.cuda.CUDAGraph()
    torch._C._cuda_clearCublasWorkspaces()

    try:
        with torch.cuda.graph(graph, stream=stream, capture_error_mode="thread_local"):
            first, second = run()
    finally:
        torch._C._cuda_clearCublasWorkspaces()

    stream.synchronize()

    return graph, first, second


def graph_batch_sizes(max_batch_size: int) -> tuple[int, ...]:
    """Return the captured batch sizes: powers of two below ``max_batch_size``, then it."""

    sizes = [1 << power for power in range(max(max_batch_size - 1, 0).bit_length())]

    return (*sizes, max_batch_size)


@dataclass(frozen=True)
class PackedInput:
    """One per-position integer input that native search packs into a bytearray.

    A batch of ``n`` positions is ``n * prod(shape)`` native-endian values of
    ``dtype``, viewed as ``[n, *shape]``.
    """

    dtype: torch.dtype
    shape: tuple[int, ...]


@dataclass(frozen=True)
class _CudaGraph:
    """One captured pipeline: its static input tensors and the outputs a replay overwrites."""

    graph: torch.cuda.CUDAGraph
    inputs: tuple[torch.Tensor, ...]
    policies: torch.Tensor
    values: torch.Tensor


class PackedModelPredictor(ABC):
    """A trained model as the callable that a game's native search calls.

    Each game subclasses this with three hooks: the packed inputs (``inputs``
    passed to ``__init__``), the GPU ``pipeline`` from those inputs to policy and
    value tensors, and an optional ``select`` that post-processes them with
    extra per-call buffers. The subclass's ``__call__`` matches the signature
    that its native search uses and forwards to ``predict``.

    Construction builds ``self.model`` with ``networks.build_inference``,
    which leaves the trained model unchanged. On CUDA, every GPU operation
    runs as a task on the process-wide ``CudaExecutor``; construction also
    captures one CUDA graph of the pipeline per batch size in
    ``graph_batch_sizes(max_batch_size)``, so no capture happens while
    predicting. A batch replays the smallest graph that holds it; batches
    above ``max_batch_size`` run the pipeline eagerly. Predictions are
    pipelined: a task stages inputs in pinned memory, enqueues the copies,
    the replay, and the output copies on this predictor's stream, and returns
    before the GPU finishes. On CPU every call runs eagerly on the calling
    thread, one call at a time.
    """

    def __init__(
        self,
        model: nn.Module,
        inputs: Sequence[PackedInput],
        *,
        max_batch_size: int,
        fp8_calibration: torch.Tensor | None = None,
    ) -> None:
        """Build the inference form of a trained ``model`` and, on CUDA, capture graphs.

        ``model`` is put in eval mode but not otherwise changed; its device is
        the predictor's. ``fp8_calibration`` selects FP8 inference (see
        ``networks.build_inference``, which raises ValueError when the model
        or GPU cannot run it). Returns once the predictor is ready.
        """

        if max_batch_size <= 0:
            raise ValueError("max_batch_size must be positive")

        model.eval()
        self.device = next(model.parameters()).device
        self.inputs = tuple(inputs)
        self.max_batch_size = max_batch_size
        is_cuda = self.device.type == "cuda"
        self.memory_format = torch.channels_last if is_cuda else torch.contiguous_format
        self._executor = executor_for(self.device)
        self._stream = torch.cuda.Stream(device=self.device) if is_cuda else None
        self._graphs: dict[int, _CudaGraph] = {}
        self.model: InferenceModel = self._executor.call(
            lambda: self._build_model(model, fp8_calibration)
        )

        if is_cuda:
            self._executor.call(self._capture_graphs)

    @abstractmethod
    def pipeline(
        self, inputs: Sequence[torch.Tensor]
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Map device input tensors, one per ``PackedInput``, to float32 policies and values.

        Runs ``self.model`` on encoded boards of ``self.model.input_dtype`` in
        ``self.memory_format``. On CUDA it is captured in graphs, so it must
        not synchronize with the host or depend on input values for shapes.
        """

        ...

    def select(
        self, policies: torch.Tensor, values: torch.Tensor, *extra: bytearray
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Post-process ``pipeline`` outputs with the call's extra buffers; default: unchanged.

        Runs after the graph on this predictor's stream; use ``to_device`` for
        host data. The returned tensors are copied to the host as float32.
        """

        return policies, values

    def predict(
        self, buffers: Sequence[bytearray], batch_size: int, *extra: bytearray
    ) -> Prediction:
        """Predict ``batch_size`` packed positions and return NumPy (policies, values).

        ``buffers`` hold one bytearray per ``PackedInput``; ``extra`` buffers go
        to ``select``. Both are borrowed only for this call. ``batch_size``
        must be positive. Blocks until the host arrays are ready; they stay
        valid after later calls.
        """

        with record_function(f"packed_predictor[n={batch_size}]"):
            return self._executor.call(lambda: self._run(buffers, batch_size, extra))

    def to_device(self, host: torch.Tensor) -> torch.Tensor:
        """Return ``host`` on the predictor device, copied through pinned memory on CUDA.

        The copy is ordered on the current stream and does not block the host.
        """

        if self._stream is None:
            return host

        return self._pinned(host).to(self.device, non_blocking=True)

    @staticmethod
    def _pinned(host: torch.Tensor) -> torch.Tensor:
        """Return a pinned copy of ``host``; PyTorch keeps it alive until queued copies finish."""

        pinned = torch.empty(host.shape, dtype=host.dtype, pin_memory=True)
        pinned.copy_(host)

        return pinned

    def _build_model(
        self, model: nn.Module, fp8_calibration: torch.Tensor | None
    ) -> InferenceModel:
        """Executor task: build the inference form on the model device."""

        if self._stream is not None:
            torch.cuda.set_device(self.device)
            # Let cuDNN time and pick the fastest convolution kernel per shape
            # (a process-wide setting) during the graph warmup runs.
            torch.backends.cudnn.benchmark = True

        return build_inference(model, fp8_calibration)

    def _capture_graphs(self) -> None:
        """Executor task: capture the pipeline once per graph batch size."""

        stream = self._stream
        assert stream is not None
        torch.cuda.set_device(self.device)

        with torch.inference_mode():
            for batch_size in graph_batch_sizes(self.max_batch_size):
                inputs = tuple(
                    torch.zeros(
                        (batch_size, *spec.shape), dtype=spec.dtype, device=self.device
                    )
                    for spec in self.inputs
                )
                graph, policies, values = capture_cuda_graph(
                    self.device, stream, functools.partial(self.pipeline, inputs)
                )
                self._graphs[batch_size] = _CudaGraph(graph, inputs, policies, values)

    def _run(
        self,
        buffers: Sequence[bytearray],
        batch_size: int,
        extra: Sequence[bytearray],
    ) -> Prediction | PendingCudaResult[Prediction]:
        """Executor task: run one batch and return host arrays, or a pending result on CUDA."""

        host_inputs = [
            torch.frombuffer(
                buffer, dtype=spec.dtype, count=batch_size * math.prod(spec.shape)
            ).view(batch_size, *spec.shape)
            for buffer, spec in zip(buffers, self.inputs, strict=True)
        ]

        if self._stream is None:
            with torch.inference_mode():
                policies, values = self.select(*self.pipeline(host_inputs), *extra)

            return policies.contiguous().numpy(), values.contiguous().numpy()

        torch.cuda.set_device(self.device)

        with torch.inference_mode(), torch.cuda.stream(self._stream):
            policies, values = self.select(
                *self._run_cuda_pipeline(host_inputs, batch_size), *extra
            )
            host_policies = torch.empty(
                policies.shape, dtype=torch.float32, pin_memory=True
            )
            host_policies.copy_(policies, non_blocking=True)
            host_values = torch.empty(
                values.shape, dtype=torch.float32, pin_memory=True
            )
            host_values.copy_(values, non_blocking=True)
            event = torch.cuda.Event()
            event.record(self._stream)

        return PendingCudaResult(
            event=event,
            finish=lambda: (host_policies.numpy(), host_values.numpy()),
        )

    def _run_cuda_pipeline(
        self, host_inputs: Sequence[torch.Tensor], batch_size: int
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Enqueue the pipeline for one batch: replay a graph, or run eagerly when too large."""

        if batch_size > self.max_batch_size:
            return self.pipeline([self.to_device(host) for host in host_inputs])

        graph = self._graphs[
            min(1 << (batch_size - 1).bit_length(), self.max_batch_size)
        ]

        for static_input, host in zip(graph.inputs, host_inputs):
            static_input[:batch_size].copy_(self._pinned(host), non_blocking=True)

        graph.graph.replay()

        return graph.policies[:batch_size], graph.values[:batch_size]

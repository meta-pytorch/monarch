# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Executors that run all predictor work: one process-wide CUDA thread, or inline on CPU.

CUDA graph capture has process-wide effects: it records any work that another
thread enqueues on the capture stream (PyTorch hands out streams from a small
shared pool), and ``capture_cuda_graph`` empties the caching allocator and the
cached cuBLAS workspaces of every stream. Predictors therefore run every GPU
operation, captures and model preparation included, as tasks on one
``CudaExecutor``, so no capture can overlap other predictor GPU work. CPU
predictors use an ``InlineExecutor`` with the same ``call`` interface.
"""

from __future__ import annotations

import queue
import threading
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

import torch

T = TypeVar("T")


@dataclass(frozen=True)
class PendingCudaResult(Generic[T]):
    """GPU work already enqueued by a task; ``finish`` builds its result after ``event``."""

    event: torch.cuda.Event
    finish: Callable[[], T]


class CudaExecutor:
    """Submit thread that runs tasks in order, and completion thread that replies.

    A task that returns ``PendingCudaResult`` has only enqueued GPU work. The
    completion thread waits for its event, calls ``finish``, and replies, so
    the submit thread can enqueue the next task while the GPU runs this one.
    Other return values reply at once. Tasks must not block on other tasks.
    There is no shutdown; the threads are daemons that live for the process.
    """

    def __init__(self) -> None:
        """Create the request and completion queues and start both daemon threads."""

        self._requests: queue.Queue[tuple[Callable[[], object], Future[Any]]] = (
            queue.Queue()
        )
        self._completions: queue.Queue[
            tuple[PendingCudaResult[object], Future[Any]]
        ] = queue.Queue()
        threading.Thread(
            target=self._submit_loop,
            name="self_play_rl-cuda-submit",
            daemon=True,
        ).start()
        threading.Thread(
            target=self._completion_loop,
            name="self_play_rl-cuda-completion",
            daemon=True,
        ).start()

    def call(self, task: Callable[[], T | PendingCudaResult[T]]) -> T:
        """Run ``task`` on the submit thread and block for its result.

        A task's exception is raised here. Calling from the submit thread itself
        would deadlock, so tasks must not call ``call``.
        """

        reply: Future[T] = Future()
        self._requests.put((task, reply))

        return reply.result()

    def _submit_loop(self) -> None:
        """Run queued tasks serially; hand pending results to the completion thread."""

        while True:
            task, reply = self._requests.get()

            try:
                result = task()
            except BaseException as error:  # noqa: B036 re-raised by Future.result in the caller
                reply.set_exception(error)
            else:
                if isinstance(result, PendingCudaResult):
                    self._completions.put((result, reply))
                else:
                    reply.set_result(result)

            del task, reply

    def _completion_loop(self) -> None:
        """Wait for each pending result in submit order and reply with its value."""

        while True:
            pending, reply = self._completions.get()

            try:
                pending.event.synchronize()
                reply.set_result(pending.finish())
            except BaseException as error:  # noqa: B036 re-raised by Future.result in the caller
                reply.set_exception(error)

            del pending, reply


class InlineExecutor:
    """Run tasks on the calling thread, one at a time, for CPU predictors."""

    def __init__(self) -> None:
        """Create the lock that serializes calls from concurrent native threads."""

        self._lock = threading.Lock()

    def call(self, task: Callable[[], T | PendingCudaResult[T]]) -> T:
        """Run ``task`` now and return its result, finishing a pending one first."""

        with self._lock:
            result = task()

            if isinstance(result, PendingCudaResult):
                result.event.synchronize()
                return result.finish()

            return result


_cuda_executor: CudaExecutor | None = None
_cuda_executor_lock = threading.Lock()


def executor_for(device: torch.device) -> CudaExecutor | InlineExecutor:
    """Return the process-wide ``CudaExecutor`` for a CUDA device, else a new ``InlineExecutor``.

    The CUDA executor is created on first use and serves every GPU of the process.
    """

    global _cuda_executor

    if device.type != "cuda":
        return InlineExecutor()

    with _cuda_executor_lock:
        if _cuda_executor is None:
            _cuda_executor = CudaExecutor()

        return _cuda_executor

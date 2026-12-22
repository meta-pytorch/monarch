# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Model inference for native self-play search, shared by every game.

``PackedModelPredictor`` turns a trained model into the callable that native
MCTS calls; a game supplies its packed inputs and GPU pipeline as hooks.
``executor`` runs all predictor GPU work on one process-wide thread.
"""

from .executor import CudaExecutor, executor_for, InlineExecutor, PendingCudaResult
from .predictor import (
    capture_cuda_graph,
    graph_batch_sizes,
    PackedInput,
    PackedModelPredictor,
    Prediction,
)

__all__ = [
    "CudaExecutor",
    "InlineExecutor",
    "PackedInput",
    "PackedModelPredictor",
    "PendingCudaResult",
    "Prediction",
    "capture_cuda_graph",
    "executor_for",
    "graph_batch_sizes",
]

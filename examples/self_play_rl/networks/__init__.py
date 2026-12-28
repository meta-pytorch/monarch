# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Policy-value networks used by Self-Play RL games.

``ResidualPolicyValueNet`` is the trainable model; ``build_inference`` turns
a trained model into a separate inference form (fused BF16, or FP8 from the
optional ``fp8`` subpackage on SM90+ GPUs); ``runtime`` has device selection
and CUDA warmup helpers.
"""

from .fp8 import fp8_inference_supported
from .inference import build_inference, fp8_inference_available, InferenceModel
from .residual import ResidualPolicyValueNet
from .runtime import (
    default_device,
    device_for_rank,
    warmup_cuda_cublas,
    warmup_cuda_model,
)

__all__ = [
    "InferenceModel",
    "ResidualPolicyValueNet",
    "build_inference",
    "default_device",
    "device_for_rank",
    "fp8_inference_available",
    "fp8_inference_supported",
    "warmup_cuda_cublas",
    "warmup_cuda_model",
]

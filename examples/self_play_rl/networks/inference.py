# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Inference forms built from a trained policy-value model.

``build_inference`` is the entry point. It never changes the trained model:
fused BF16 and FP8 forms own their own folded copies of the weights, and the
eager form calls the model as is. Every form maps encoded boards
``[N, C, H, W]`` to ``(logits [N, actions], values [N])`` and states the input
dtype it wants, so callers do not branch on the model type.
"""

from __future__ import annotations

import copy
from typing import Protocol

import torch
import torch.nn as nn
from torch.nn.utils.fusion import fuse_conv_bn_eval

from .fp8 import fp8_inference_problem
from .fused_ops import (
    convolution_add_relu,
    convolution_relu,
    fused_convolutions_available,
)
from .residual import ResidualPolicyValueNet


class InferenceModel(Protocol):
    """A callable ``encoded boards -> (logits, values)`` for inference only.

    Callers pass inputs of ``input_dtype`` on the model device (channels-last
    on CUDA gives the fastest kernels) and disable autograd themselves.
    Outputs may be BF16; values lie in [-1, 1] and logits are unnormalized.
    """

    @property
    def input_dtype(self) -> torch.dtype:
        """Return the dtype the encoded boards should have."""

        ...

    def __call__(
        self, encoded_board: torch.Tensor
    ) -> tuple[torch.Tensor, torch.Tensor]: ...


class EagerInference:
    """Any policy-value module called as is, with float32 inputs."""

    input_dtype: torch.dtype = torch.float32

    def __init__(self, model: nn.Module) -> None:
        """Retain ``model``; the caller must keep it in eval mode."""

        self.model = model

    def __call__(
        self, encoded_board: torch.Tensor
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Return ``model(encoded_board)``."""

        return self.model(encoded_board)


def _folded(
    convolution: nn.Module, batch_norm: nn.Module
) -> tuple[nn.Conv2d, nn.Identity]:
    """Return a copy of ``convolution`` with eval-mode ``batch_norm`` folded in, and its stand-in."""

    if not isinstance(convolution, nn.Conv2d) or not isinstance(
        batch_norm, nn.BatchNorm2d
    ):
        raise TypeError("expected a Conv2d followed by a BatchNorm2d")

    return fuse_conv_bn_eval(convolution, batch_norm), nn.Identity()


def fold_batch_norms(model: ResidualPolicyValueNet) -> ResidualPolicyValueNet:
    """Return an eval-mode copy of ``model`` with every batch norm folded into its convolution.

    Each batch norm of the copy becomes ``nn.Identity`` and its convolution
    gains a bias, so ``forward`` gives the same outputs up to float rounding.
    ``model`` is unchanged; the copy is for inference, not for training.
    """

    folded = copy.deepcopy(model).eval()
    folded.trunk[0], folded.trunk[1] = _folded(folded.trunk[0], folded.trunk[1])

    for block in folded.trunk_blocks:
        layers = block.block
        layers[0], layers[1] = _folded(layers[0], layers[1])
        layers[3], layers[4] = _folded(layers[3], layers[4])

    folded.policy_conv, folded.policy_batch_norm = _folded(
        folded.policy_conv, folded.policy_batch_norm
    )
    folded.value_conv, folded.value_batch_norm = _folded(
        folded.value_conv, folded.value_batch_norm
    )

    return folded


class FusedBf16Inference:
    """BF16 residual-network inference with cuDNN conv+ReLU and conv+add+ReLU kernels.

    Owns ``net``: a batch-norm-folded, channels-last BF16 copy of the trained
    model (see ``fold_batch_norms``). Needs a CUDA model, a GPU with BF16, and
    the cuDNN fused operators (``fused_convolutions_available``).
    """

    input_dtype: torch.dtype = torch.bfloat16

    def __init__(self, net: ResidualPolicyValueNet) -> None:
        """Retain an already folded BF16 network; use ``from_model`` to build one."""

        self.net = net

    @classmethod
    def from_model(cls, model: ResidualPolicyValueNet) -> FusedBf16Inference:
        """Fold and convert a copy of ``model``, which stays unchanged."""

        folded = fold_batch_norms(model)
        # Module.to accepts memory_format at runtime; its typed overloads omit it.
        # pyrefly: ignore[no-matching-overload]
        folded.to(dtype=torch.bfloat16, memory_format=torch.channels_last)

        return cls(folded)

    def __call__(
        self, encoded_board: torch.Tensor
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Return BF16 logits [N, actions] and values [N] for BF16 encoded boards."""

        net = self.net
        hidden = convolution_relu(encoded_board, net.stem_convolution)

        for block in net.trunk_blocks:
            residual = hidden
            hidden = convolution_relu(hidden, block.first_convolution)
            hidden = convolution_add_relu(hidden, block.second_convolution, residual)

        policy_hidden = convolution_relu(hidden, net.policy_conv)
        value_hidden = convolution_relu(hidden, net.value_conv)
        logits = net.policy_head(policy_hidden.flatten(start_dim=1))
        value = net.value_head(value_hidden.flatten(start_dim=1)).squeeze(-1)

        return logits, value


def _fused_bf16_supported(device: torch.device) -> bool:
    """Return whether ``device`` is a BF16-capable GPU and cuDNN has the fused operators."""

    if device.type != "cuda" or not fused_convolutions_available():
        return False

    with torch.cuda.device(device):
        return torch.cuda.is_bf16_supported()


def build_inference(
    model: nn.Module,
    fp8_calibration: torch.Tensor | None = None,
) -> InferenceModel:
    """Return the fastest inference form of a trained eval-mode ``model`` on its device.

    With ``fp8_calibration`` (encoded boards ``[N, C, H, W]`` that exercise the
    trunk, on any device) the result is ``fp8.inference.Fp8Inference``; it
    needs a ``ResidualPolicyValueNet`` on an SM90+ GPU and raises ValueError
    otherwise. Without it, a residual model on a GPU that supports fused BF16
    gives ``FusedBf16Inference``, and every other model, including any CPU
    model, gives ``EagerInference``. ``model`` itself is never changed.
    """

    device = next(model.parameters()).device

    if fp8_calibration is not None:
        if not isinstance(model, ResidualPolicyValueNet):
            raise ValueError("FP8 inference requires a ResidualPolicyValueNet")

        # Triton is optional (CPU-only installs lack it), so import FP8 on use.
        from .fp8.inference import Fp8Inference

        return Fp8Inference.from_model(model, fp8_calibration)

    if isinstance(model, ResidualPolicyValueNet) and _fused_bf16_supported(device):
        return FusedBf16Inference.from_model(model)

    return EagerInference(model)


def fp8_inference_available(model: nn.Module) -> bool:
    """Return whether ``build_inference`` can run ``model`` with ``fp8_calibration``.

    True for a ``ResidualPolicyValueNet`` whose device and shapes pass
    ``fp8.fp8_inference_problem``; reads only shapes and the device.
    """

    return (
        isinstance(model, ResidualPolicyValueNet)
        and fp8_inference_problem(model.stem_convolution, model.board_cells) is None
    )

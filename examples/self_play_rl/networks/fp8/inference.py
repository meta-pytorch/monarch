# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Host side of FP8 inference: weight quantization, calibration, and kernel launches."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Sequence

import torch
import torch.nn as nn

from ..fused_ops import convolution_add_relu, convolution_relu
from ..inference import FusedBf16Inference
from ..residual import ResidualPolicyValueNet
from . import check_fp8_inference, triton_kernels

_FP8_MAX = 448.0
# The stem kernel tiles all input planes at once: a power-of-two count of at least 32.
_STEM_MIN_CHANNELS = 32
# The widest channel tile; the Gluon kernel's 128-byte swizzle needs exactly this.
_MAX_BLOCK = 128


def _gluon_conv() -> Callable[..., None] | None:
    """Return the SM90 Gluon convolution, or None when this Triton lacks its Gluon API.

    The kernel needs the ``warp_specialize(functions_and_args, ...)`` form; Triton
    3.5 has an older signature, so it gets the plain Triton kernel instead.
    """

    # Gluon is experimental and SM90-only, so import it only when it can be used.
    try:
        from triton.experimental.gluon import language as gl

        from .gluon import conv3x3
    except ImportError:
        return None

    if "functions_and_args" not in inspect.signature(gl.warp_specialize).parameters:
        return None

    return conv3x3


def _bias(convolution: nn.Conv2d) -> torch.Tensor:
    """Return the convolution's bias as contiguous fp32, or zeros when it has none."""

    weight = convolution.weight

    if convolution.bias is None:
        return torch.zeros(weight.shape[0], device=weight.device)

    return convolution.bias.detach().float().contiguous()


def _quantized_conv_weight(
    convolution: nn.Conv2d,
) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
    """Return FP8 [K, 9*C] tap-major weights, per-output-channel scales, and fp32 bias."""

    weight = convolution.weight.detach().float()
    scale = weight.abs().amax(dim=(1, 2, 3)).clamp_min(1e-12) / _FP8_MAX
    quantized = (
        (weight / scale[:, None, None, None])
        .permute(0, 2, 3, 1)
        .reshape(weight.shape[0], -1)
        .contiguous()
        .to(torch.float8_e4m3fn)
    )
    return quantized, scale, _bias(convolution)


@torch.inference_mode()
def _calibrate(
    stem: nn.Conv2d,
    blocks: Sequence[tuple[nn.Conv2d, nn.Conv2d]],
    inputs: torch.Tensor,
) -> tuple[list[float], list[float]]:
    """Return per-block absolute maxima of block inputs and first-convolution outputs.

    Runs the fused BF16 trunk with cuDNN in chunks of 256 positions.
    """

    block_inputs = [0.0] * len(blocks)
    hidden = [0.0] * len(blocks)

    for chunk in inputs.split(256):
        activation = convolution_relu(
            chunk.to(torch.bfloat16).contiguous(memory_format=torch.channels_last),
            stem,
        )

        for index, (first_convolution, second_convolution) in enumerate(blocks):
            block_inputs[index] = max(
                block_inputs[index], activation.abs().amax().item()
            )
            first = convolution_relu(activation, first_convolution)
            hidden[index] = max(hidden[index], first.abs().amax().item())
            activation = convolution_add_relu(first, second_convolution, activation)

    return [max(value, 1e-6) for value in block_inputs], [
        max(value, 1e-6) for value in hidden
    ]


class Fp8Inference:
    """FP8 inference for the trunk and 1x1 heads of a fused BF16 residual network.

    ``from_model`` is the usual constructor. The object holds FP8 copies of
    the trunk convolution weights, quantized once with one scale per output
    channel; the dense policy and value heads of ``fused.net`` are shared, not
    copied, and run in BF16. Outputs track the BF16 path at FP8 accuracy (on
    Go19 20b256: policy KL ~4e-3, value MAE ~0.02 against FP32).

    Calibration runs the BF16 trunk on ``calibration_inputs`` ([N, C_in, H, W],
    which also fix the board size) and records each quantized tensor's absolute
    maximum; the FP8 scale maps ``margin`` times that maximum to the e4m3 maximum.
    E4M3 relative precision does not depend on scale, so a generous margin costs
    almost nothing and protects inputs larger than the calibration set.
    """

    input_dtype: torch.dtype = torch.bfloat16

    @classmethod
    def from_model(
        cls,
        model: ResidualPolicyValueNet,
        calibration_inputs: torch.Tensor,
        *,
        margin: float = 8.0,
    ) -> Fp8Inference:
        """Build FP8 inference for a trained CUDA ``model``, which stays unchanged.

        Raises ValueError, before any work, unless ``check_fp8_inference``
        accepts the model's device, shapes, and ``margin``.
        """

        check_fp8_inference(model.stem_convolution, model.board_cells, margin)

        return cls(
            FusedBf16Inference.from_model(model), calibration_inputs, margin=margin
        )

    def __init__(
        self,
        fused: FusedBf16Inference,
        calibration_inputs: torch.Tensor,
        *,
        margin: float,
    ) -> None:
        """Quantize weights, calibrate activation scales, and size kernel tiles."""

        net = fused.net
        stem = net.stem_convolution
        blocks = [
            (block.first_convolution, block.second_convolution)
            for block in net.trunk_blocks
        ]
        policy_conv = net.policy_conv
        value_conv = net.value_conv
        device = stem.weight.device
        self.board_size = calibration_inputs.shape[-1]
        self.channels, self.input_channels = stem.weight.shape[:2]
        # check_fp8_inference guarantees a power-of-two width of at least 32.
        self.block_size = min(self.channels, _MAX_BLOCK)
        self.gluon_conv = (
            _gluon_conv()
            if torch.cuda.get_device_capability(device)[0] == 9
            and self.block_size == _MAX_BLOCK
            else None
        )
        self.weights = [
            (_quantized_conv_weight(first), _quantized_conv_weight(second))
            for first, second in blocks
        ]

        self.padded_input_channels = max(
            _STEM_MIN_CHANNELS, 1 << (self.input_channels - 1).bit_length()
        )
        stem_weight = torch.zeros(
            self.channels,
            3,
            3,
            self.padded_input_channels,
            device=device,
        )
        stem_weight[..., : self.input_channels] = (
            stem.weight.detach().float().permute(0, 2, 3, 1)
        )
        self.stem_weight = stem_weight.reshape(self.channels, -1).to(torch.bfloat16)
        self.stem_bias = _bias(stem)
        self.stem_scale = torch.ones_like(self.stem_bias)
        self.head_weight = torch.cat(
            (
                policy_conv.weight.detach().float().flatten(1),
                value_conv.weight.detach().float().flatten(1),
            )
        ).contiguous()
        self.head_bias = torch.cat((_bias(policy_conv), _bias(value_conv))).contiguous()
        self.policy_planes = policy_conv.weight.shape[0]
        self.policy_head = net.policy_head
        self.value_head = net.value_head

        input_amax, hidden_amax = _calibrate(
            stem, blocks, calibration_inputs.to(device)
        )
        self.input_scales = [amax * margin / _FP8_MAX for amax in input_amax]
        self.hidden_scales = [amax * margin / _FP8_MAX for amax in hidden_amax]
        self.output_scales = [
            (
                (self.input_scales[index] * first[1]).contiguous(),
                (self.hidden_scales[index] * second[1]).contiguous(),
            )
            for index, (first, second) in enumerate(self.weights)
        ]

    def _conv(
        self,
        inputs: torch.Tensor,
        weight: torch.Tensor,
        scale: torch.Tensor,
        bias: torch.Tensor,
        out_inv_scale: float,
        *,
        block_k: int,
        residual: torch.Tensor | None = None,
        out_bf16: torch.Tensor | None = None,
        out_fp8: torch.Tensor | None = None,
    ) -> None:
        """Launch one plane-layout 3x3 convolution (Gluon for FP8 inputs if loaded)."""

        conv = (
            self.gluon_conv
            if self.gluon_conv is not None and inputs.dtype == torch.float8_e4m3fn
            else triton_kernels.conv3x3
        )
        conv(
            inputs,
            weight,
            scale,
            bias,
            self.board_size,
            out_inv_scale,
            block_k=block_k,
            block_n=self.block_size,
            residual=residual,
            out_bf16=out_bf16,
            out_fp8=out_fp8,
        )

    def __call__(
        self, encoded_board: torch.Tensor
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Return BF16 logits [N, actions] and values [N] for BF16 [N, C_in, H, W] inputs.

        Raises ValueError when the input shape does not match the calibrated one.
        """

        size = self.board_size

        if encoded_board.dim() != 4 or tuple(encoded_board.shape[1:]) != (
            self.input_channels,
            size,
            size,
        ):
            raise ValueError(
                f"FP8 inference expects [N, {self.input_channels}, {size}, {size}] "
                f"inputs, got {list(encoded_board.shape)}"
            )

        batch = encoded_board.shape[0]
        rows = batch * size * (size + 1)
        device = encoded_board.device
        packed = torch.empty(
            (rows, self.padded_input_channels), device=device, dtype=torch.bfloat16
        )
        triton_kernels.pack_input(
            encoded_board.contiguous(memory_format=torch.channels_last),
            packed,
            size,
        )
        residual = torch.empty(
            (rows, self.channels), device=device, dtype=torch.bfloat16
        )
        quantized = torch.empty(
            (rows, self.channels), device=device, dtype=torch.float8_e4m3fn
        )
        self._conv(
            packed,
            self.stem_weight,
            self.stem_scale,
            self.stem_bias,
            1.0 / self.input_scales[0],
            block_k=self.padded_input_channels,
            out_bf16=residual,
            out_fp8=quantized,
        )
        hidden = torch.empty_like(quantized)
        last = len(self.weights) - 1

        for index, ((first, second), (first_scale, second_scale)) in enumerate(
            zip(self.weights, self.output_scales)
        ):
            self._conv(
                quantized,
                first[0],
                first_scale,
                first[2],
                1.0 / self.hidden_scales[index],
                block_k=self.block_size,
                out_fp8=hidden,
            )
            self._conv(
                hidden,
                second[0],
                second_scale,
                second[2],
                1.0 / self.input_scales[index + 1] if index < last else 1.0,
                block_k=self.block_size,
                residual=residual,
                out_bf16=residual,
                out_fp8=quantized if index < last else None,
            )

        heads = torch.empty(
            (batch, self.head_weight.shape[0], size * size),
            device=device,
            dtype=torch.float32,
        )
        triton_kernels.heads_1x1(
            residual, self.head_weight, self.head_bias, heads, size
        )
        dtype = self.policy_head.weight.dtype
        logits = self.policy_head(
            heads[:, : self.policy_planes].reshape(batch, -1).to(dtype)
        )
        value = self.value_head(
            heads[:, self.policy_planes :].reshape(batch, -1).to(dtype)
        ).squeeze(-1)

        return logits, value

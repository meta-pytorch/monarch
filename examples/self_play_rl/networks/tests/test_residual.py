# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import unittest
from typing import cast, TYPE_CHECKING

import torch
from self_play_rl.networks import (
    build_inference,
    fp8_inference_available,
    fp8_inference_supported,
    ResidualPolicyValueNet,
)
from self_play_rl.networks.inference import fold_batch_norms, FusedBf16Inference

if TYPE_CHECKING:
    from self_play_rl.networks.fp8.inference import Fp8Inference

_INPUT_PLANES = 17


def _cuda_usable() -> bool:
    """Return whether a CUDA GPU is present and can launch kernels.

    Sanitizer builds report a GPU but fail every kernel launch with
    CUDA error: invalid argument; the GPU tests skip there.
    """

    if not torch.cuda.is_available():
        return False

    try:
        torch.ones(1, device="cuda").add_(1).item()
    except RuntimeError:
        return False

    return True


def _cuda_fp8_usable() -> bool:
    """Return whether an SM90+ GPU is present and can launch kernels."""

    return _cuda_usable() and fp8_inference_supported(torch.device("cuda"))


_CUDA = _cuda_usable()
_CUDA_FP8 = _cuda_fp8_usable()


def _randomize_batch_norms(model: torch.nn.Module) -> None:
    for module in model.modules():
        if isinstance(module, torch.nn.BatchNorm2d):
            assert module.running_mean is not None
            assert module.running_var is not None
            module.running_mean.uniform_(-0.2, 0.2)
            module.running_var.uniform_(0.5, 1.5)
            module.weight.data.uniform_(0.5, 1.5)
            module.bias.data.uniform_(-0.2, 0.2)


def _model(
    device: str,
    width: int = 128,
    board_size: int = 9,
    input_planes: int = _INPUT_PLANES,
    residual_blocks: int = 3,
) -> ResidualPolicyValueNet:
    torch.manual_seed(0)
    model = ResidualPolicyValueNet(
        input_channels=input_planes,
        board_size=board_size,
        num_actions=board_size * board_size + 1,
        hidden_size=width,
        residual_blocks=residual_blocks,
    )
    _randomize_batch_norms(model)

    return model.to(device).eval()


def _inputs(
    count: int,
    device: str,
    seed: int = 0,
    board_size: int = 9,
    input_planes: int = _INPUT_PLANES,
) -> torch.Tensor:
    """Return channels-last random 0/1 planes, shaped like encoded Go boards."""

    generator = torch.Generator().manual_seed(seed)
    planes = torch.rand(
        (count, input_planes, board_size, board_size), generator=generator
    )

    return (
        (planes < 0.3).float().to(device).contiguous(memory_format=torch.channels_last)
    )


def _total_variation(logits: torch.Tensor, reference: torch.Tensor) -> float:
    policy = torch.softmax(logits.float(), dim=-1)
    expected = torch.softmax(reference.float(), dim=-1)

    return 0.5 * (policy - expected).abs().sum(dim=-1).mean().item()


def _has_batch_norm(model: torch.nn.Module) -> bool:
    return any(isinstance(module, torch.nn.BatchNorm2d) for module in model.modules())


def _fp8(model: ResidualPolicyValueNet, calibration: torch.Tensor) -> Fp8Inference:
    return cast("Fp8Inference", build_inference(model, calibration))


class ResidualInferenceTest(unittest.TestCase):
    def test_fp8_inference_available_rejects_cpu_models(self) -> None:
        self.assertFalse(fp8_inference_available(_model("cpu", width=32)))

    @unittest.skipUnless(_CUDA_FP8, "needs an SM90+ CUDA GPU")
    def test_fp8_inference_available_checks_trunk_width(self) -> None:
        self.assertTrue(fp8_inference_available(_model("cuda", width=32)))
        self.assertFalse(fp8_inference_available(_model("cuda", width=48)))

    def test_folding_batch_norms_keeps_outputs(self) -> None:
        model = _model("cpu", width=32)
        inputs = _inputs(16, "cpu")

        with torch.no_grad():
            expected_logits, expected_values = model(inputs)
            folded = fold_batch_norms(model)
            logits, values = folded(inputs)

        self.assertFalse(_has_batch_norm(folded))
        self.assertTrue(_has_batch_norm(model))
        torch.testing.assert_close(logits, expected_logits, atol=1e-4, rtol=1e-4)
        torch.testing.assert_close(values, expected_values, atol=1e-4, rtol=1e-4)

    @unittest.skipUnless(_CUDA, "needs a CUDA GPU")
    def test_fused_bf16_matches_eager_forward(self) -> None:
        inputs = _inputs(256, "cuda", seed=1)
        model = _model("cuda")
        fused = build_inference(model)

        with torch.inference_mode():
            expected_logits, expected_values = model(inputs)
            logits, values = fused(inputs.to(fused.input_dtype))

        self.assertIsInstance(fused, FusedBf16Inference)
        self.assertTrue(_has_batch_norm(model))
        self.assertEqual(logits.dtype, torch.bfloat16)
        self.assertLess(_total_variation(logits, expected_logits), 0.005)
        self.assertLess((values.float() - expected_values).abs().max().item(), 0.005)


class Fp8InferenceTest(unittest.TestCase):
    @unittest.skipUnless(_CUDA_FP8, "needs an SM90+ CUDA GPU")
    def test_forward_tracks_bf16(self) -> None:
        inputs = _inputs(512, "cuda", seed=1).bfloat16()
        model = _model("cuda")
        bf16 = build_inference(model)
        fp8 = _fp8(model, _inputs(256, "cuda"))

        with torch.inference_mode():
            logits16, values16 = bf16(inputs)
            logits8, values8 = fp8(inputs)
            repeat8, _ = fp8(inputs)

        self.assertEqual(logits8.shape, (512, 82))
        self.assertEqual(values8.shape, (512,))
        self.assertTrue(torch.equal(logits8, repeat8))
        self.assertLess(_total_variation(logits8, logits16), 0.05)
        self.assertLess((values8 - values16).float().abs().mean().item(), 0.05)

    @unittest.skipUnless(_CUDA_FP8, "needs an SM90+ CUDA GPU")
    def test_forward_tracks_bf16_for_each_trunk_width(self) -> None:
        calibration = _inputs(256, "cuda")
        inputs = _inputs(64, "cuda", seed=1).bfloat16()

        for width in (32, 64, 256):
            with self.subTest(width=width):
                model = _model("cuda", width)
                bf16 = build_inference(model)
                fp8 = _fp8(model, calibration)

                with torch.inference_mode():
                    logits16, _ = bf16(inputs)
                    logits8, _ = fp8(inputs)

                self.assertLess(_total_variation(logits8, logits16), 0.05)

    @unittest.skipUnless(_CUDA_FP8, "needs an SM90+ CUDA GPU")
    def test_stem_pads_input_planes_to_a_power_of_two(self) -> None:
        model = _model("cuda", width=64, input_planes=70, residual_blocks=1)
        inputs = torch.rand(32, 70, 9, 9, device="cuda").contiguous(
            memory_format=torch.channels_last
        )
        bf16 = build_inference(model)
        fp8 = _fp8(model, inputs)

        with torch.inference_mode():
            logits16, _ = bf16(inputs.bfloat16())
            logits8, _ = fp8(inputs.bfloat16())

        self.assertEqual(fp8.padded_input_channels, 128)
        self.assertLess(_total_variation(logits8, logits16), 0.05)

    @unittest.skipUnless(_CUDA_FP8, "needs an SM90+ CUDA GPU")
    def test_cuda_graph_replay_matches_eager(self) -> None:
        fp8 = _fp8(_model("cuda"), _inputs(256, "cuda"))
        static_inputs = _inputs(16, "cuda", seed=2).bfloat16()
        stream = torch.cuda.Stream()
        graph = torch.cuda.CUDAGraph()

        with torch.inference_mode():
            stream.wait_stream(torch.cuda.current_stream())

            with torch.cuda.stream(stream):
                fp8(static_inputs)
                stream.synchronize()

                with torch.cuda.graph(graph, stream=stream):
                    graph_logits, graph_values = fp8(static_inputs)

            torch.cuda.current_stream().wait_stream(stream)
            static_inputs.copy_(_inputs(16, "cuda", seed=3))
            graph.replay()
            logits, values = fp8(static_inputs)

        self.assertTrue(torch.equal(graph_logits, logits))
        self.assertTrue(torch.equal(graph_values, values))

    @unittest.skipUnless(
        _CUDA_FP8 and torch.cuda.get_device_capability()[0] == 9, "needs an SM90 GPU"
    )
    def test_gluon_kernel_matches_triton_kernel(self) -> None:
        fp8 = _fp8(_model("cuda", board_size=19), _inputs(256, "cuda", board_size=19))

        if fp8.gluon_conv is None:
            self.skipTest("this Triton lacks the Gluon API the kernel uses")

        inputs = _inputs(37, "cuda", seed=3, board_size=19).bfloat16()

        with torch.inference_mode():
            gluon_logits, gluon_values = fp8(inputs)
            fp8.gluon_conv = None
            triton_logits, triton_values = fp8(inputs)

        self.assertTrue(torch.equal(gluon_logits, triton_logits))
        self.assertTrue(torch.equal(gluon_values, triton_values))

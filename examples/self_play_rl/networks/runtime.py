# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

import torch
import torch.nn as nn


class TrainingBoardEncoder(Protocol):
    """The part of a game that turns packed training boards into model input."""

    @property
    def replay_layout(self) -> tuple[int, int]:
        """Return ``(board_len, policy_len)``, the widths of one packed replay row."""

        ...

    def encode_training_boards(
        self, boards: torch.Tensor, to_plays: torch.Tensor
    ) -> torch.Tensor:
        """Encode packed int8 boards and players into a batch accepted by the model."""

        ...


def default_device() -> str:
    """Return ``"cuda"`` when PyTorch sees a GPU, else ``"cpu"``; the default for CLI ``--device``."""

    return "cuda" if torch.cuda.is_available() else "cpu"


def device_for_rank(
    rank: int,
    cuda_devices: Sequence[int] | None = None,
    device_type: str | None = None,
) -> torch.device:
    """Select a rank's CPU/CUDA device, cycling through visible or supplied GPUs.

    With no explicit device type, fall back to CPU when CUDA is unavailable.
    Explicit CUDA requirements instead raise RuntimeError. Empty/invalid GPU
    lists, unsupported types, or CUDA devices specified for CPU raise ValueError.
    This selects a device but does not set PyTorch's current CUDA device.
    """

    if device_type not in (None, "cpu", "cuda"):
        raise ValueError(f"unsupported training device: {device_type!r}")

    if device_type == "cpu":
        if cuda_devices is not None:
            raise ValueError("CPU execution cannot specify CUDA devices")

        return torch.device("cpu")

    device_count = torch.cuda.device_count() if torch.cuda.is_available() else 0

    if device_count <= 0:
        if cuda_devices is not None or device_type == "cuda":
            raise RuntimeError(
                "CUDA devices were configured but CUDA is unavailable or no GPUs "
                "are visible"
            )

        return torch.device("cpu")

    if cuda_devices is None:
        return torch.device("cuda", rank % device_count)

    if not cuda_devices:
        raise ValueError("configured CUDA device list must not be empty")

    invalid_devices = tuple(
        device for device in cuda_devices if device < 0 or device >= device_count
    )

    if invalid_devices:
        raise ValueError(
            f"configured CUDA devices are not visible: {invalid_devices}; "
            f"visible={tuple(range(device_count))}"
        )

    return torch.device("cuda", cuda_devices[rank % len(cuda_devices)])


def warmup_cuda_model(
    game: TrainingBoardEncoder,
    model: nn.Module,
    device: torch.device,
) -> None:
    """Run one synchronized CUDA ``model(...)`` on a blank training board; skip CPU devices.

    This warms the eager forward that training runs; game predictors warm
    their own inference forms. Temporarily enter eval mode with gradients
    disabled and restore the original mode even on failure. Does not move model
    parameters to the target device.
    """

    if device.type != "cuda":
        return

    was_training = model.training
    model.eval()

    try:
        board_len, _ = game.replay_layout
        encoded_board = game.encode_training_boards(
            torch.zeros((1, board_len), dtype=torch.int8, device=device),
            torch.ones(1, dtype=torch.int8, device=device),
        )

        with torch.no_grad():
            model(encoded_board)

        torch.cuda.synchronize(device)
    finally:
        model.train(was_training)


def warmup_cuda_cublas(device: torch.device) -> None:
    """Set the current CUDA device and initialize linear kernels with a tiny forward.

    Synchronize before returning; CPU devices are unchanged. This initializes
    the calling thread's CUDA context before later threaded training work.
    """

    if device.type != "cuda":
        return

    torch.cuda.set_device(device)
    inputs = torch.ones((2, 4), device=device)
    weights = torch.ones((4, 4), device=device)
    bias = torch.ones((4,), device=device)

    with torch.no_grad():
        torch.nn.functional.linear(inputs, weights, bias)

    torch.cuda.synchronize(device)

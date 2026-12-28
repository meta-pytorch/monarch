# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

from typing import cast

import torch
import torch.nn as nn


class _ResidualBlock(nn.Module):
    """Residual block shared by square-board policy-value networks."""

    def __init__(self, channels: int) -> None:
        """Build two shape-preserving 3x3 convolutions with batch normalization."""

        super().__init__()
        self.block = nn.Sequential(
            nn.Conv2d(
                channels,
                channels,
                kernel_size=3,
                padding=1,
                bias=False,
            ),
            nn.BatchNorm2d(channels),
            nn.ReLU(),
            nn.Conv2d(
                channels,
                channels,
                kernel_size=3,
                padding=1,
                bias=False,
            ),
            nn.BatchNorm2d(channels),
        )
        self.activation = nn.ReLU()

    @property
    def first_convolution(self) -> nn.Conv2d:
        """Return the block's first 3x3 convolution."""

        return cast(nn.Conv2d, self.block[0])

    @property
    def second_convolution(self) -> nn.Conv2d:
        """Return the block's second 3x3 convolution, before the residual add."""

        return cast(nn.Conv2d, self.block[3])

    def forward(self, hidden: torch.Tensor) -> torch.Tensor:
        """Return ReLU(input plus residual branch) with unchanged [N, C, H, W] shape."""

        return self.activation(hidden + self.block(hidden))


class ResidualPolicyValueNet(nn.Module):
    """Configurable residual policy-value network for square boards."""

    def __init__(
        self,
        input_channels: int,
        board_size: int,
        num_actions: int,
        hidden_size: int,
        residual_blocks: int,
    ) -> None:
        """Create a square-board network with separate policy and scalar value heads.

        Input shape is [N, input_channels, board_size, board_size]. The trunk
        uses at least 16 channels; hidden_size also sizes the value-head hidden
        layer. A non-positive residual block count raises ValueError.
        """

        super().__init__()

        if residual_blocks <= 0:
            raise ValueError("residual_blocks must be positive")

        trunk_channels = max(16, hidden_size)
        board_cells = board_size * board_size
        self.trunk = nn.Sequential(
            nn.Conv2d(
                input_channels,
                trunk_channels,
                kernel_size=3,
                padding=1,
                bias=False,
            ),
            nn.BatchNorm2d(trunk_channels),
            nn.ReLU(),
            *[_ResidualBlock(trunk_channels) for _ in range(residual_blocks)],
        )
        self.policy_conv = nn.Conv2d(
            trunk_channels,
            2,
            kernel_size=1,
            bias=False,
        )
        # ``inference.fold_batch_norms`` replaces batch norms with nn.Identity in its copy.
        self.policy_batch_norm: nn.Module = nn.BatchNorm2d(2)
        self.policy_activation = nn.ReLU()
        self.value_conv = nn.Conv2d(
            trunk_channels,
            1,
            kernel_size=1,
            bias=False,
        )
        self.value_batch_norm: nn.Module = nn.BatchNorm2d(1)
        self.value_activation = nn.ReLU()
        self.policy_head = nn.Linear(board_cells * 2, num_actions)
        self.value_head = nn.Sequential(
            nn.Linear(board_cells, hidden_size),
            nn.ReLU(),
            nn.Linear(hidden_size, 1),
            nn.Tanh(),
        )

    @property
    def stem_convolution(self) -> nn.Conv2d:
        """Return the trunk's first 3x3 convolution."""

        return cast(nn.Conv2d, self.trunk[0])

    @property
    def trunk_blocks(self) -> list[_ResidualBlock]:
        """Return the trunk's residual blocks in order."""

        return [cast(_ResidualBlock, block) for block in self.trunk[3:]]

    @property
    def board_cells(self) -> int:
        """Return the number of board points (the value head's input width)."""

        return cast(nn.Linear, self.value_head[0]).in_features

    def forward(self, encoded_board: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
        """Return unnormalized policy logits and tanh values for a board batch.

        Uses normal modules and the current train/eval mode, including batch
        normalization. Input must match the configured board shape and channels.
        """

        hidden = self.trunk(encoded_board)
        policy_hidden = self.policy_activation(
            self.policy_batch_norm(self.policy_conv(hidden))
        )
        value_hidden = self.value_activation(
            self.value_batch_norm(self.value_conv(hidden))
        )
        logits = self.policy_head(policy_hidden.flatten(start_dim=1))
        value = self.value_head(value_hidden.flatten(start_dim=1)).squeeze(-1)

        return logits, value

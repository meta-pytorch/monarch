# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Shared self-play training sample representations."""

from __future__ import annotations

import math
from dataclasses import dataclass

import torch

from ..validation import NonNegativeInt, ValidatedDataclass


@dataclass(frozen=True)
class PackedTrainingBatch(ValidatedDataclass):
    """Immutable row-major CPU byte payload for self-play positions.

    Boards and players use int8; policies and outcomes use native-endian
    float32. Widths describe each board and policy row. Construction validates
    dimensions and byte lengths, not target values or game semantics.
    """

    sample_count: NonNegativeInt
    board_len: NonNegativeInt
    policy_len: NonNegativeInt
    boards: bytes
    to_plays: bytes
    policies: bytes
    outcomes: bytes

    def __post_init__(self) -> None:
        """Reject negative dimensions and incorrect payload sizes."""

        super().__post_init__()

        for name, value, expected_bytes in (
            ("boards", self.boards, self.sample_count * self.board_len),
            ("to_plays", self.to_plays, self.sample_count),
            ("policies", self.policies, self.sample_count * self.policy_len * 4),
            ("outcomes", self.outcomes, self.sample_count * 4),
        ):
            if len(value) != expected_bytes:
                raise ValueError(
                    f"packed training {name} length {len(value)} does not match "
                    f"expected {expected_bytes}"
                )

    def __len__(self) -> int:
        """Return the number of positions, including zero for an empty payload."""

        return self.sample_count


@dataclass(frozen=True)
class TrainingBatch:
    """Aligned tensors consumed by augmentation and learning.

    Boards have shape [N, board_len] and players [N], both int8. Policies have
    shape [N, policy_len] and outcomes [N], both float32. Construction checks
    these shapes and dtypes, but not device, contiguity, or numeric values.
    Frozen fields do not make tensor storage immutable.
    """

    boards: torch.Tensor
    to_plays: torch.Tensor
    policies: torch.Tensor
    outcomes: torch.Tensor

    def __post_init__(self) -> None:
        """Reject incompatible dtypes, ranks, or sample counts across fields."""

        batch_fields = (
            ("boards", self.boards, torch.int8, 2),
            ("to_plays", self.to_plays, torch.int8, 1),
            ("policies", self.policies, torch.float32, 2),
            ("outcomes", self.outcomes, torch.float32, 1),
        )
        sample_count = int(self.boards.shape[0]) if self.boards.ndim > 0 else -1

        for name, tensor, dtype, dimensions in batch_fields:
            if tensor.dtype != dtype:
                raise TypeError(f"training batch {name} must have dtype {dtype}")

            if tensor.ndim != dimensions:
                raise ValueError(
                    f"training batch {name} must have {dimensions} dimensions"
                )

            if int(tensor.shape[0]) != sample_count:
                raise ValueError("training batch fields must have equal sample counts")

    def __len__(self) -> int:
        """Return the shared number of positions in the batch."""

        return int(self.outcomes.shape[0])

    @classmethod
    def empty(
        cls,
        *,
        board_len: int = 0,
        policy_len: int = 0,
    ) -> TrainingBatch:
        """Allocate zero-row CPU tensors, retaining the specified feature widths."""

        return cls(
            boards=torch.empty((0, board_len), dtype=torch.int8),
            to_plays=torch.empty(0, dtype=torch.int8),
            policies=torch.empty((0, policy_len), dtype=torch.float32),
            outcomes=torch.empty(0, dtype=torch.float32),
        )

    @classmethod
    def from_packed(cls, packed: PackedTrainingBatch) -> TrainingBatch:
        """Decode packed payloads into independent, writable CPU tensor storage.

        An empty payload produces zero-row tensors.
        """

        return cls(
            boards=cls._tensor_from_packed_bytes(
                packed.boards,
                dtype=torch.int8,
                shape=(packed.sample_count, packed.board_len),
            ),
            to_plays=cls._tensor_from_packed_bytes(
                packed.to_plays,
                dtype=torch.int8,
                shape=(packed.sample_count,),
            ),
            policies=cls._tensor_from_packed_bytes(
                packed.policies,
                dtype=torch.float32,
                shape=(packed.sample_count, packed.policy_len),
            ),
            outcomes=cls._tensor_from_packed_bytes(
                packed.outcomes,
                dtype=torch.float32,
                shape=(packed.sample_count,),
            ),
        )

    @staticmethod
    def _tensor_from_packed_bytes(
        data: bytes,
        *,
        dtype: torch.dtype,
        shape: tuple[int, ...],
    ) -> torch.Tensor:
        """Copy packed bytes into a CPU tensor of the exact shape.

        ``PackedTrainingBatch`` construction has already checked that the byte
        length matches ``shape`` and ``dtype``. The returned tensor owns writable
        storage and does not alias the caller's immutable bytes.
        """

        element_count = math.prod(shape)

        if element_count == 0:
            return torch.empty(shape, dtype=dtype)

        return torch.frombuffer(
            bytearray(data),
            dtype=dtype,
            count=element_count,
        ).view(shape)

# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Versioned RDMA exports for learner model weights."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

import torch
import torch.nn as nn
from monarch.actor import span
from monarch.rdma import RDMAAction, RDMABuffer


def _slot_index(version: int) -> int:
    """Return the slot that holds ``version``: versions alternate between two slots."""

    return version % 2


def _byte_view(tensor: torch.Tensor) -> torch.Tensor:
    """Alias a contiguous tensor as flat uint8 storage; reject non-contiguous tensors."""

    if not tensor.is_contiguous():
        raise ValueError("model weight tensors must be contiguous")

    return tensor.reshape(-1).view(torch.uint8)


@dataclass(frozen=True)
class ModelWeightSource:
    """Remote handles and architecture metadata for one immutable weight slot."""

    buffers: dict[str, RDMABuffer]
    hidden_size: int
    residual_blocks: int

    async def read_into(self, model: nn.Module) -> None:
        """Copy this slot's weights into the provided model in one RDMA action."""

        state = model.state_dict()

        if state.keys() != self.buffers.keys():
            missing = tuple(self.buffers.keys() - state.keys())
            unexpected = tuple(state.keys() - self.buffers.keys())
            raise ValueError(
                "model weight layout mismatch "
                f"missing={missing} unexpected={unexpected}"
            )

        mismatched = tuple(
            name
            for name, buffer in self.buffers.items()
            if buffer.size() != state[name].nbytes
        )

        if mismatched:
            raise ValueError(f"model weight size mismatch for {mismatched}")

        action = RDMAAction()

        for name, buffer in self.buffers.items():
            action.read_remote(_byte_view(state[name]), buffer)

        with span("read_model_weights"):
            await action.submit()


@dataclass(frozen=True)
class ModelWeightCatalog:
    """The stable RDMA handles installed once per learner incarnation.

    ``source_id`` identifies the exporter; publications that name another
    source are stale. ``slots`` holds the exporter's two weight slots; use
    ``source_for_version`` to find the slot that holds a version.
    """

    source_id: str
    slots: tuple[ModelWeightSource, ModelWeightSource]

    def source_for_version(self, version: int) -> ModelWeightSource:
        """Return the handles of the slot that holds ``version`` (``version % 2``)."""

        return self.slots[_slot_index(version)]


@dataclass
class _ExportSlot:
    """Exporter-owned tensor storage and stable handles for one of two snapshots."""

    storage: dict[str, torch.Tensor]
    source: ModelWeightSource


class ModelWeightExporter:
    """Own two persistent model snapshots, alternating by checkpoint version.

    Protocol: ``stage(model, v)`` fills the slot of version ``v``; the caller
    announces ``v`` to every reader, awaits each reader's acknowledgement, and
    then calls ``acknowledge(v)``. Only then may it stage ``v + 1``, which
    overwrites the slot of ``v - 1``: a reader acknowledgement promises no
    future reads below ``v`` and waits for active older reads to finish.
    ``stage`` raises RuntimeError if the previous version is unacknowledged.
    The latest snapshot stays available for replacement self-play actors.
    """

    def __init__(
        self,
        model: nn.Module,
        hidden_size: int,
        residual_blocks: int,
    ) -> None:
        """Allocate and register exactly two model-shaped RDMA snapshot slots.

        Includes parameters and persistent buffers from state_dict. Requires
        a Monarch RDMA-capable actor context. This exporter owns storage; keep
        it alive until consumers no longer use its handles.
        """

        self._slots = (
            self._make_slot(model, hidden_size, residual_blocks),
            self._make_slot(model, hidden_size, residual_blocks),
        )
        self.catalog = ModelWeightCatalog(
            source_id=uuid.uuid4().hex,
            slots=(self._slots[0].source, self._slots[1].source),
        )
        self._latest_version: int | None = None
        self._acknowledged_version: int | None = None

    @staticmethod
    def _make_slot(
        model: nn.Module,
        hidden_size: int,
        residual_blocks: int,
    ) -> _ExportSlot:
        """Allocate contiguous tensors on the model's device and register their byte views.

        The slot is initially unpopulated; stage must copy weights before
        consumers read it. Architecture settings are immutable.
        """

        storage = {
            name: torch.empty_like(
                tensor,
                memory_format=torch.contiguous_format,
            )
            for name, tensor in model.state_dict().items()
        }

        return _ExportSlot(
            storage=storage,
            source=ModelWeightSource(
                buffers={
                    name: RDMABuffer(_byte_view(tensor))
                    for name, tensor in storage.items()
                },
                hidden_size=hidden_size,
                residual_blocks=residual_blocks,
            ),
        )

    def stage(self, model: nn.Module, version: int) -> None:
        """Copy weights into the slot that holds ``version`` (``version % 2``).

        The first version may be a restored checkpoint. Subsequent versions
        must be consecutive, or ValueError is raised, and the previous version
        must be acknowledged, or RuntimeError is raised. This method does not
        contact remote readers. On CUDA, returns after the copy completes.
        """

        latest = self._latest_version

        if latest is not None and version != latest + 1:
            raise ValueError(f"model weight version must follow {latest}: {version}")

        if latest is not None and self._acknowledged_version != latest:
            raise RuntimeError(
                f"model weight version {latest} must be acknowledged before staging "
                f"{version}"
            )

        slot = self._slots[_slot_index(version)]
        state = model.state_dict()

        if state.keys() != slot.storage.keys():
            raise ValueError("learner model weight layout changed during training")

        with torch.no_grad():
            for name, destination in slot.storage.items():
                destination.copy_(state[name])

        device = next(model.parameters()).device

        if device.type == "cuda":
            torch.cuda.synchronize(device)

        self._latest_version = version

    def acknowledge(self, version: int) -> None:
        """Record that every reader acknowledged the latest staged ``version``.

        Call after the announcement of ``version`` returns from all readers;
        this allows the next ``stage``. Repeating the call for the same version,
        as a republication to replacement readers does, is harmless. Any other
        version raises ValueError.
        """

        if version != self._latest_version:
            raise ValueError(
                f"only the latest staged model weight version {self._latest_version} "
                f"can be acknowledged: {version}"
            )

        self._acknowledged_version = version

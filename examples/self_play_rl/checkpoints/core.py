# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Checkpoint serialization and filesystem layout helpers."""

from __future__ import annotations

import asyncio
import io
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple, TypeVar

import msgspec
import torch
import torch.nn as nn
import torch.optim as optim

from ..games.base import Game
from .metadata import CheckpointMetadata, CheckpointRecord, ModelConfig

StateT = TypeVar("StateT")


@dataclass(frozen=True)
class CheckpointPayload:
    """Model/SGD momentum snapshot with architecture, optimizer step, and metadata.

    This is the in-memory form of ``CheckpointRecord``; loading validates it
    strictly. Snapshots made by ``from_training_snapshot`` own detached CPU
    tensors. Direct construction neither copies tensor storage nor validates.
    The publish iteration lives in ``metadata``, separately from the optimizer
    ``step``.
    """

    model_state: dict[str, torch.Tensor]
    sgd_momentum: tuple[torch.Tensor | None, ...] | None
    step: int
    hidden_size: int
    residual_blocks: int
    metadata: CheckpointMetadata

    @classmethod
    def from_raw(cls, raw: object) -> CheckpointPayload:
        """Validate a ``torch.load`` result against ``CheckpointRecord``.

        Missing, unknown, or mistyped fields and inconsistent learner counters
        raise ValueError. Tensor storage is not cloned.
        """

        record = _validated_record(raw)

        return cls(
            model_state=record.model_state,
            sgd_momentum=record.sgd_momentum,
            step=record.step,
            hidden_size=record.hidden_size,
            residual_blocks=record.model_config.residual_blocks,
            metadata=record.metadata,
        )

    @classmethod
    def from_bytes(cls, checkpoint_bytes: bytes) -> CheckpointPayload:
        """Load torch-serialized checkpoint bytes into CPU tensors and validate them.

        Loads with weights_only=True, so the bytes cannot run code.
        Serialization or validation errors propagate.
        """

        return cls.from_raw(
            torch.load(
                io.BytesIO(checkpoint_bytes),
                map_location="cpu",
                weights_only=True,
            )
        )

    @classmethod
    def load(cls, path: Path) -> CheckpointPayload:
        """Synchronously read a checkpoint file into CPU tensors and validate it.

        Loads with weights_only=True. Missing/corrupt files and schema
        validation errors propagate to the caller.
        """

        return cls.from_raw(torch.load(path, map_location="cpu", weights_only=True))

    @classmethod
    def from_training_snapshot(
        cls,
        model: nn.Module,
        optimizer: optim.SGD | None,
        step: int,
        hidden_size: int,
        residual_blocks: int,
        metadata: CheckpointMetadata,
    ) -> CheckpointPayload:
        """Copy model weights and optional SGD momentum into independent CPU storage.

        ``sgd_momentum`` is None without an optimizer. Only momentum buffers
        are saved: restoring builds a fresh SGD from the current config. The
        caller must prevent concurrent optimizer/model mutation while this
        blocking snapshot runs. Device-to-CPU copies can synchronize CUDA work.
        """

        return cls(
            model_state={
                name: _cpu_copy(tensor) for name, tensor in model.state_dict().items()
            },
            sgd_momentum=(
                None
                if optimizer is None
                else tuple(
                    _cpu_copy(buffer) if isinstance(buffer, torch.Tensor) else None
                    for buffer in (
                        optimizer.state[parameter].get("momentum_buffer")
                        for parameter in sgd_parameters(optimizer)
                    )
                )
            ),
            step=step,
            hidden_size=hidden_size,
            residual_blocks=residual_blocks,
            metadata=metadata,
        )

    @property
    def iteration(self) -> int:
        """Return the publish iteration, independent of optimizer progress."""

        return self.metadata.iteration

    def to_bytes(self) -> bytes:
        """Serialize as the ``CheckpointRecord`` dictionary with ``torch.save``.

        Metadata is stored as plain builtins, so files do not depend on Python
        class paths. Equal payloads produce equal bytes, which self-play
        recovery compares. A payload that ``from_raw`` would reject raises
        ValueError before serializing, so ``CheckpointStore`` never replaces a
        loadable ``latest.pt`` with an unloadable one.
        """

        record = {
            "model_state": self.model_state,
            "sgd_momentum": self.sgd_momentum,
            "step": self.step,
            "hidden_size": self.hidden_size,
            "model_config": msgspec.to_builtins(
                ModelConfig(residual_blocks=self.residual_blocks)
            ),
            "metadata": msgspec.to_builtins(self.metadata),
        }
        _validated_record(record)
        buffer = io.BytesIO()
        torch.save(record, buffer)

        return buffer.getvalue()

    def build_model(self, game: Game[StateT]) -> nn.Module:
        """Build the saved game architecture, load weights strictly, and enter eval mode.

        The game factory determines the initial device. Device transfer and any
        inference-only preparation remain the caller's responsibility.
        """

        model = game.build_model(
            hidden_size=self.hidden_size,
            residual_blocks=self.residual_blocks,
        )
        model.load_state_dict(self.model_state)
        model.eval()

        return model


def sgd_parameters(optimizer: optim.SGD) -> list[torch.Tensor]:
    """Return the optimizer's parameters in parameter-group order, the order of ``sgd_momentum``."""

    return [
        parameter for group in optimizer.param_groups for parameter in group["params"]
    ]


def _cpu_copy(tensor: torch.Tensor) -> torch.Tensor:
    """Return a detached contiguous CPU copy that shares no storage with ``tensor``."""

    return tensor.detach().to("cpu", copy=True, memory_format=torch.contiguous_format)


def _validated_record(raw: object) -> CheckpointRecord:
    """Return ``raw`` as a strict ``CheckpointRecord``, or raise ValueError."""

    try:
        return msgspec.convert(raw, type=CheckpointRecord, strict=True)
    except msgspec.ValidationError as error:
        raise ValueError(f"invalid checkpoint: {error}") from error


@dataclass(frozen=True)
class CheckpointLayout:
    """Directory layout for the latest checkpoint and optimizer-step archives."""

    root: Path

    def latest_path(self) -> Path:
        """Return root/latest.pt without creating directories or checking existence."""

        return self.root / "latest.pt"

    def step_path(self, step: int) -> Path:
        """Return the zero-padded optimizer-step archive path without filesystem access."""

        return self.root / f"step_{step:06d}.pt"


@dataclass(frozen=True)
class StoredCheckpoint:
    """Result of ``CheckpointStore.persist``: publish version, step, and archive status."""

    version: int
    step: int
    archived_step: bool


class CheckpointStore:
    """Serializes and durably stores learner checkpoints."""

    def __init__(self, layout: CheckpointLayout, save_interval: int) -> None:
        """Configure storage and a positive archive interval measured in publish iterations."""

        if save_interval <= 0:
            raise ValueError("checkpoint save interval must be positive")

        self._layout = layout
        self._save_interval = save_interval

    async def persist(self, payload: CheckpointPayload) -> StoredCheckpoint:
        """Persist in a worker thread and return committed version/step metadata.

        Always updates latest.pt, optionally also a step archive. Disk errors
        propagate. Callers must serialize writes if latest ordering matters.
        """

        return await asyncio.to_thread(self._persist, payload)

    def _persist(self, payload: CheckpointPayload) -> StoredCheckpoint:
        """Serialize once, write a due step archive, then atomically replace latest.pt."""

        version = payload.iteration
        checkpoint_bytes = payload.to_bytes()
        archived_step = version > 0 and version % self._save_interval == 0

        if archived_step:
            write_atomically(self._layout.step_path(payload.step), checkpoint_bytes)

        write_atomically(self._layout.latest_path(), checkpoint_bytes)

        return StoredCheckpoint(
            version=version,
            step=payload.step,
            archived_step=archived_step,
        )


def write_atomically(path: Path, data: bytes) -> None:
    """Durably replace a file using a same-directory temporary file and fsync.

    Create missing parents, flush file contents, atomically replace the target,
    and fsync its directory. Clean up temporary files on failure. A directory
    sync error can propagate after the new file has already replaced the old one.
    """

    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            temporary_path = Path(handle.name)
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())

        os.replace(temporary_path, path)
        temporary_path = None
        directory_fd = os.open(path.parent, os.O_RDONLY)

        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


class CheckpointProgress(NamedTuple):
    """A checkpoint's publish iteration and optimizer step."""

    iteration: int
    step: int


def read_checkpoint_progress(path: Path) -> CheckpointProgress:
    """Return a checkpoint's progress counters without reading tensors.

    The file is memory-mapped, so only the non-tensor fields are read from
    disk; the whole record is still validated like ``CheckpointPayload.load``.
    Loads with weights_only=True. Missing/corrupt files and validation errors
    propagate.
    """

    payload = CheckpointPayload.from_raw(
        torch.load(path, map_location="cpu", weights_only=True, mmap=True)
    )

    return CheckpointProgress(payload.iteration, payload.step)


def resolve_checkpoint_path(
    checkpoint: str | None,
    checkpoint_dir: str | None,
    step: str | None,
) -> Path:
    """Resolve an explicit path or a ``CheckpointLayout`` path in ``checkpoint_dir``.

    An explicit checkpoint takes precedence. Otherwise ``step`` None or
    ``"latest"`` selects ``latest.pt``, and an integer string selects that
    optimizer-step archive. A missing directory when no path is supplied, or a
    non-integer step, raises ValueError. Does not expand paths or check existence.
    """

    if checkpoint is not None:
        return Path(checkpoint)

    if checkpoint_dir is None:
        raise ValueError("either --checkpoint or --checkpoint-dir must be provided")

    layout = CheckpointLayout(Path(checkpoint_dir))

    if step is None or step == "latest":
        return layout.latest_path()

    return layout.step_path(int(step))


def load_model(path: Path, game: Game[StateT], device: torch.device) -> nn.Module:
    """Load a checkpoint file as an eval-mode model of ``game`` on ``device``.

    Loads with weights_only=True. Missing/corrupt files, schema errors, and
    architecture mismatches propagate.
    """

    return CheckpointPayload.load(path).build_model(game).to(device)

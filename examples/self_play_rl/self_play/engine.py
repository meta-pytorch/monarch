# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Load self-play models, create or restore native engines, and store their snapshots and models."""

from __future__ import annotations

import asyncio
import logging
import random
import zlib
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TypeVar

import torch
import torch.nn as nn

from ..checkpoints import CheckpointMetadata, CheckpointPayload, write_atomically
from ..games.base import Game
from ..mcts_py import MCTSConfig, Predictor, SelfPlayEngine, SelfPlaySnapshot
from ..model_weights import ModelWeightSource
from ..validation import AbsolutePathStr, PositiveFloat, ValidatedDataclass

StateT = TypeVar("StateT")

logger: logging.Logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SelfPlayPersistenceConfig(ValidatedDataclass):
    """Location and interval for self-play snapshots and the models they pin.

    Each actor owns ``root/self_play/actor_{rank:06}/``: its latest ``snapshot``,
    and ``models/version_{version:020}.pt`` for each model it adopted and still
    needs. The absolute root must be visible to replacement workers. The interval
    must be positive and finite. Construction does not write files.
    """

    root: AbsolutePathStr
    interval_s: PositiveFloat

    def snapshot_path(self, actor_rank: int) -> Path:
        """Return the snapshot file of ``actor_rank``, without filesystem access."""

        return self._actor_directory(actor_rank) / "snapshot"

    def model_path(self, actor_rank: int, version: int) -> Path:
        """Return the model file of ``version`` for ``actor_rank``, without filesystem access."""

        return (
            self._actor_directory(actor_rank) / "models" / f"version_{version:020d}.pt"
        )

    def saved_model_versions(self, actor_rank: int) -> list[int]:
        """Return the versions with a model file for ``actor_rank``, in ascending order."""

        directory = self.model_path(actor_rank, 0).parent

        if not directory.is_dir():
            return []

        return sorted(
            int(path.stem.removeprefix("version_"))
            for path in directory.glob("version_*.pt")
        )

    def _actor_directory(self, actor_rank: int) -> Path:
        return Path(self.root) / "self_play" / f"actor_{actor_rank:06d}"


@dataclass(frozen=True)
class SelfPlayCheckpoint:
    """A local model, its serialized form, and scheduled search settings for one version.

    ``checkpoint_bytes`` is None when self-play persistence is disabled, because
    only the saved model files use it.
    """

    version: int
    model: nn.Module
    checkpoint_bytes: bytes | None
    mcts: MCTSConfig


def create_predictor(game: Game[StateT], checkpoint: SelfPlayCheckpoint) -> Predictor:
    """Wrap a checkpoint's model as the game's predictor with its MCTS inference settings."""

    return game.create_predictor(
        checkpoint.model,
        max_batch_size=checkpoint.mcts.inference_batch_size,
        fp8_inference=checkpoint.mcts.fp8_inference,
    )


async def read_checkpoint(
    game: Game[StateT],
    device: torch.device,
    version: int,
    source: ModelWeightSource,
    mcts: MCTSConfig,
    *,
    with_recovery_bytes: bool,
) -> SelfPlayCheckpoint:
    """Read a local model and optional serialized bytes; caller must protect the source lifetime.

    Serialize the model only when ``with_recovery_bytes`` is set, which self-play
    persistence requires. The bytes record the publication version, not learner
    optimizer progress.
    """

    model = game.build_model(
        hidden_size=source.hidden_size, residual_blocks=source.residual_blocks
    ).to(device)
    await source.read_into(model)
    model.eval()
    checkpoint_bytes = None

    if with_recovery_bytes:
        payload = await asyncio.to_thread(
            CheckpointPayload.from_training_snapshot,
            model,
            None,
            0,
            source.hidden_size,
            source.residual_blocks,
            CheckpointMetadata(version),
        )
        checkpoint_bytes = await asyncio.to_thread(payload.to_bytes)

    return SelfPlayCheckpoint(version, model, checkpoint_bytes, mcts)


def load_archived_checkpoint(
    game: Game[StateT],
    device: torch.device,
    version: int,
    checkpoint_bytes: bytes,
    mcts: MCTSConfig,
) -> SelfPlayCheckpoint:
    """Rebuild a pinned local model from a saved model file's bytes."""

    model = CheckpointPayload.from_bytes(checkpoint_bytes).build_model(game).to(device)

    return SelfPlayCheckpoint(version, model, checkpoint_bytes, mcts)


def save_model(
    persistence: SelfPlayPersistenceConfig,
    actor_rank: int,
    checkpoint: SelfPlayCheckpoint,
) -> None:
    """Durably write the model of ``checkpoint`` before the engine can pin it.

    The actor calls this when it adopts a model, so every version a snapshot
    pins already has a file. A version that already has a file is not rewritten.
    """

    if checkpoint.checkpoint_bytes is None:
        raise ValueError("self-play persistence requires checkpoint bytes")

    path = persistence.model_path(actor_rank, checkpoint.version)

    if not path.exists():
        write_atomically(path, checkpoint.checkpoint_bytes)


def write_snapshot(
    persistence: SelfPlayPersistenceConfig,
    actor_rank: int,
    snapshot: SelfPlaySnapshot,
) -> None:
    """Durably replace the actor's snapshot, then delete the model files it no longer needs.

    A version newer than every pinned version is kept: the engine may have
    adopted it after the capture.
    """

    write_atomically(persistence.snapshot_path(actor_rank), snapshot.data)
    newest_pinned = max(snapshot.checkpoint_versions)

    for version in persistence.saved_model_versions(actor_rank):
        if version < newest_pinned and version not in snapshot.checkpoint_versions:
            persistence.model_path(actor_rank, version).unlink(missing_ok=True)


def first_snapshot_delay(interval_s: float, actor_rank: int) -> float:
    """Return 30 to 120 seconds (at most a quarter interval), spread by rank so actors write apart."""

    window_s = min(120.0, interval_s / 4)
    minimum_s = min(30.0, window_s / 2)
    rank_fraction = (zlib.crc32(actor_rank.to_bytes(8, "little")) & 0xFFFF) / 65_536

    return minimum_s + (window_s - minimum_s) * rank_fraction


async def persist_snapshots(
    engine: SelfPlayEngine,
    persistence: SelfPlayPersistenceConfig,
    actor_rank: int,
) -> None:
    """Write a snapshot every ``persistence.interval_s`` seconds until cancelled.

    A failed capture or write is logged and retried at the next interval.
    """

    await asyncio.sleep(first_snapshot_delay(persistence.interval_s, actor_rank))

    while True:
        try:
            snapshot = await asyncio.to_thread(engine.snapshot)
            await asyncio.to_thread(write_snapshot, persistence, actor_rank, snapshot)
            logger.info("saved self-play snapshot actor_rank=%s", actor_rank)
        except (RuntimeError, OSError) as error:
            logger.warning("failed to save self-play snapshot: %r", error)

        await asyncio.sleep(persistence.interval_s)


def _restore_engine(
    game: Game[StateT],
    device: torch.device,
    publication: SelfPlayCheckpoint,
    actor_rank: int,
    persistence: SelfPlayPersistenceConfig,
    config_for_iteration: Callable[[int], MCTSConfig],
) -> tuple[SelfPlayEngine, SelfPlayCheckpoint] | None:
    """Restore the actor's snapshot with its saved models, or return None to start fresh.

    Models newer than ``publication`` are not loaded, so games pinned to them are
    dropped; a missing model file drops its games too.
    """

    snapshot_path = persistence.snapshot_path(actor_rank)

    if not snapshot_path.exists():
        return None

    models = {
        version: (
            publication
            if version == publication.version
            else load_archived_checkpoint(
                game,
                device,
                version,
                persistence.model_path(actor_rank, version).read_bytes(),
                config_for_iteration(version),
            )
        )
        for version in persistence.saved_model_versions(actor_rank)
        if version <= publication.version
    }
    predictors = {
        version: create_predictor(game, checkpoint)
        for version, checkpoint in models.items()
    }
    engine = game.restore_self_play_engine(
        snapshot_path.read_bytes(), predictors, publication.mcts
    )

    if engine is None:
        return None

    active = models[engine.checkpoint_version]
    logger.info("restored self-play snapshot checkpoint_version=%s", active.version)

    return engine, active


async def open_engine(
    game: Game[StateT],
    device: torch.device,
    publication: SelfPlayCheckpoint,
    rng: random.Random,
    actor_rank: int,
    persistence: SelfPlayPersistenceConfig | None,
    config_for_iteration: Callable[[int], MCTSConfig],
) -> tuple[SelfPlayEngine, SelfPlayCheckpoint]:
    """Restore this actor's snapshot, or create fresh noisy self-play.

    Return the engine and its active model. Recovery can select an older active
    version; the caller must retain the publication for later admission. The
    caller owns engine closure and has already saved the publication's model.
    """

    if persistence is not None:
        restored = _restore_engine(
            game, device, publication, actor_rank, persistence, config_for_iteration
        )

        if restored is not None:
            return restored

    engine = game.create_self_play_engine(
        predictor=create_predictor(game, publication),
        config=publication.mcts,
        rng=rng,
        add_root_noise=True,
        checkpoint_version=publication.version,
    )

    return engine, publication

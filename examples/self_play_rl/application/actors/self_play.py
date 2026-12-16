# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Self-play actor."""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Callable
from dataclasses import dataclass
from typing import Generic, Optional, Sequence, TypeVar

import torch
from monarch.actor import (
    Actor,
    concurrent_endpoint,
    context,
    current_rank,
    endpoint,
    Port,
)

from ...games.base import Game
from ...mcts_py import (
    CompletedSelfPlayBatch,
    MCTSBatchStats,
    MCTSConfig,
    SelfPlayEngine,
)
from ...model_weights import ModelWeightCatalog, ModelWeightReader, ModelWeightSource
from ...networks.runtime import device_for_rank, warmup_cuda_cublas
from ...samples import SampleGame, SampleGameId, SampleInsertBatch
from ...samples.transport import SampleInsertExporter
from ...self_play import (
    create_predictor,
    open_engine,
    persist_snapshots,
    read_checkpoint,
    save_model,
    SelfPlayCheckpoint,
    SelfPlayPersistenceConfig,
    write_snapshot,
)
from ..monarch_private import forward_application_logs, SupervisionError
from ..replay_routing import replay_actor_index
from .common import ActorStatus, raise_fanout_error, StatusSourceMixin
from .mesh_rebind import MeshRebindMixin, MeshRole, TrainingMeshes
from .replay_buffer import ReplayActor

logger: logging.Logger = logging.getLogger(__name__)

SelfPlayStateT = TypeVar("SelfPlayStateT")


@dataclass
class SelfPlayStatus(ActorStatus):
    """Checkpoint range and period counters for one actor or a reduced mesh.

    Game and position counts include only batches acknowledged by replay. Search
    counters describe engine work, including work not yet sent.
    Reading actor status resets counters. Its checkpoint range has identical
    endpoints; reduction combines ranges and sums counters. Use a fresh empty
    instance as the identity for each polling round.
    """

    checkpoint_version_min: int | None = None
    checkpoint_version_max: int | None = None
    period_games: int = 0
    period_draw_games: int = 0
    period_positions: int = 0
    period_move_searches: int = 0
    period_inference_batches: int = 0
    period_inference_items: int = 0

    def add(self, status: ActorStatus) -> SelfPlayStatus:
        """Fold one self-play reply into this round, rejecting other status types."""

        if not isinstance(status, SelfPlayStatus):
            raise TypeError("self-play actor status must be SelfPlayStatus")

        low, high = status.checkpoint_version_min, status.checkpoint_version_max

        if low is not None:
            self.checkpoint_version_min = (
                low
                if self.checkpoint_version_min is None
                else min(self.checkpoint_version_min, low)
            )

        if high is not None:
            self.checkpoint_version_max = (
                high
                if self.checkpoint_version_max is None
                else max(self.checkpoint_version_max, high)
            )

        self.period_games += status.period_games
        self.period_draw_games += status.period_draw_games
        self.period_positions += status.period_positions
        self.period_move_searches += status.period_move_searches
        self.period_inference_batches += status.period_inference_batches
        self.period_inference_items += status.period_inference_items

        return self

    def format(self) -> str:
        """Render global fractions from summed counts, not per-worker averages."""

        return (
            "[self-play] | "
            f"checkpoint_version_min={self.checkpoint_version_min} | "
            f"checkpoint_version_max={self.checkpoint_version_max} | "
            f"period_games={self.period_games} | "
            f"period_draw_fraction={self.period_draw_games / max(self.period_games, 1):.3f} | "
            f"period_positions={self.period_positions} | "
            f"period_move_searches={self.period_move_searches} | "
            f"period_inference_batches={self.period_inference_batches} | "
            f"period_mean_inference_batch="
            f"{self.period_inference_items / max(self.period_inference_batches, 1):.2f}"
        )


class SelfPlayWorkerActor(
    MeshRebindMixin[SelfPlayStateT],
    StatusSourceMixin,
    Actor,
    Generic[SelfPlayStateT],
):
    """Send native engine games to replay and load announced model weights.

    Own the engine lifetime and route samples to host-local replay. Retry after
    replay replacement and acknowledge publications after older weight reads
    finish. Search trees and pinned games remain inside the native engine.
    """

    def __init__(
        self,
        game: Game[SelfPlayStateT],
        replay_shards: ReplayActor,
        seed: int,
        game_id_namespace: str,
        cuda_devices: Optional[Sequence[int]] = None,
        persistence: Optional[SelfPlayPersistenceConfig] = None,
        device_type: str | None = None,
        *,
        config_for_iteration: Callable[[int], MCTSConfig],
    ) -> None:
        """Set up this rank's device without starting generation.

        ``game_id_namespace`` must identify this dataset run; together with rank,
        worker, and episode it makes replay retries idempotent. ``seed`` is offset
        by actor rank. Optional persistence restores and saves native game state.
        Install a weight source and announce a checkpoint before games can start.
        ``replay_shards`` must retain the hosts dimension in the same
        order as this actor mesh. Only this host's slice is stored.
        ``config_for_iteration`` installs the run's MCTS settings and schedules
        once; subsequent weight announcements carry no configuration.
        """

        if not game_id_namespace:
            raise ValueError("self-play game_id_namespace must not be empty")

        forward_application_logs()
        self._initialize_mesh_rebind(frozenset({MeshRole.REPLAY}))
        device = device_for_rank(current_rank().rank, cuda_devices, device_type)

        self._replay_host_index = current_rank()["hosts"]
        self.replay_shards = replay_shards.slice(hosts=self._replay_host_index)
        self._game_id_namespace = game_id_namespace
        self._weights = ModelWeightReader()
        self.game = game
        self.device = device

        if device.type == "cuda":
            torch.cuda.set_device(device)
            warmup_cuda_cublas(device)

        self._actor_rank = current_rank().rank
        self._rng = random.Random(seed + self._actor_rank)
        self._persistence = persistence
        self._config_for_iteration = config_for_iteration
        self._latest_checkpoint: SelfPlayCheckpoint | None = None
        self._engine: SelfPlayEngine | None = None
        self._shutdown_event = asyncio.Event()
        self._finished = asyncio.Event()
        self._finished.set()
        self._status = SelfPlayStatus()
        self._sample_insert_exporter = SampleInsertExporter()

    @endpoint
    async def install_weight_source(
        self,
        catalog: ModelWeightCatalog,
    ) -> None:
        """Install the learner's two persistent weight sources once per incarnation.

        Catalog handles identify immutable RDMA slots owned by this learner
        incarnation. Installation alone neither reads weights nor starts games.
        """

        await self._weights.install(catalog)

    @concurrent_endpoint
    async def publish_checkpoint(
        self,
        source_id: str,
        version: int,
    ) -> None:
        """Announce a checkpoint and acknowledge after all older reads finish.

        Return a promise not to start another read below the announced version.
        This does not require reading the new weights or finishing pinned games.
        Concurrent execution lets the stream finish reads and receive rebinds.
        Reject a publication from another learner source. Weight reads and engine
        failures propagate through stream_games so supervision can replace it.
        """

        await self._weights.publish_checkpoint(source_id, version)

    @concurrent_endpoint
    async def stream_games(self) -> None:
        """Read weights, consume native games, and deliver them until shutdown.

        Only one invocation owns the engine. The stop task closes it to wake a
        blocked iterator. Join that task before acknowledging shutdown, including
        cancellation. Unhandled initialization or delivery errors abort the actor.
        """

        if not self._finished.is_set():
            return

        self._finished.clear()
        close: asyncio.Task[None] | None = None

        try:
            initial = await self._load_initial_checkpoint()

            if initial is None:
                return

            engine, active = await open_engine(
                self.game,
                self.device,
                initial,
                self._rng,
                self._actor_rank,
                self._persistence,
                self._config_for_iteration,
            )
            self._engine = engine
            self._latest_checkpoint = active
            close = asyncio.create_task(self._close_on_shutdown(engine))
            await self._set_newer_checkpoint(engine)

            if self._shutdown_event.is_set():
                return

            async for batch in engine:
                self._record_engine_progress(batch.move_searches, batch.stats)
                await self._deliver_to_replay(batch)
                await self._set_newer_checkpoint(engine)

                if self._shutdown_event.is_set():
                    break
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            # BaseException also covers PanicException, which an engine bug raises.
            context().actor_instance.abort(f"self-play stream_games failed: {error!r}")
            raise
        finally:
            await self._finish_stream(close)

    async def _finish_stream(self, close: asyncio.Task[None] | None) -> None:
        """Join native closure despite cancellation and release shutdown callers.

        Report close failures to supervision. Release sample registrations only
        after delivery stops, then mark the stream finished even if cleanup fails.
        """

        self._shutdown_event.set()

        try:
            if close is not None:
                cancelled = False
                while not close.done():
                    try:
                        await asyncio.shield(close)
                    except asyncio.CancelledError:
                        cancelled = True

                close.result()
                if cancelled:
                    raise asyncio.CancelledError
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            context().actor_instance.abort(f"self-play engine close failed: {error!r}")
            raise
        finally:
            try:
                await self._sample_insert_exporter.close()
            finally:
                self._finished.set()

    @endpoint(explicit_response_port=True)
    async def shutdown_loop(self, port: Port[None]) -> None:
        """Stop generation and acknowledge after closure and delivery finish.

        Persist live games when configured. Interrupted replay calls can discard
        output; this acknowledgement does not promise all samples reached disk.
        """

        logger.info("self-play shutdown requested")
        self._shutdown_event.set()
        await self._finished.wait()
        port.send(None)

    async def _close_on_shutdown(
        self,
        engine: SelfPlayEngine,
    ) -> None:
        """Snapshot periodically when configured, then close the engine once after stop.

        With persistence, capture a final snapshot before closing and write it
        after. The engine closes even when the capture fails; the error raises
        afterwards.
        """

        persistence = self._persistence
        snapshots = (
            asyncio.create_task(
                persist_snapshots(engine, persistence, self._actor_rank)
            )
            if persistence is not None
            else None
        )
        await self._shutdown_event.wait()
        self._engine = None

        try:
            if snapshots is not None:
                snapshots.cancel()
                await asyncio.gather(snapshots, return_exceptions=True)

            try:
                snapshot = (
                    await asyncio.to_thread(engine.snapshot)
                    if persistence is not None
                    else None
                )
            finally:
                await asyncio.to_thread(engine.close)

            if persistence is not None and snapshot is not None:
                await asyncio.to_thread(
                    write_snapshot, persistence, self._actor_rank, snapshot
                )
        finally:
            self._record_engine_progress(*engine.take_progress())

    async def _save_model(self, checkpoint: SelfPlayCheckpoint) -> None:
        """Write an adopted model to this actor's model files before the engine can pin it."""

        if self._persistence is not None:
            await asyncio.to_thread(
                save_model, self._persistence, self._actor_rank, checkpoint
            )

    async def _read_checkpoint(
        self,
        version: int,
        source: ModelWeightSource,
    ) -> SelfPlayCheckpoint:
        """Load weights under the reader lock and apply this iteration's settings."""

        return await read_checkpoint(
            self.game,
            self.device,
            version,
            source,
            self._config_for_iteration(version),
            with_recovery_bytes=self._persistence is not None,
        )

    async def _load_initial_checkpoint(self) -> SelfPlayCheckpoint | None:
        """Wait for an announcement or shutdown, then read the newest available model."""

        shutdown = asyncio.create_task(self._shutdown_event.wait())
        publication = asyncio.create_task(self._weights.available.wait())

        try:
            while not self._shutdown_event.is_set():
                await asyncio.wait(
                    (publication, shutdown), return_when=asyncio.FIRST_COMPLETED
                )

                if self._shutdown_event.is_set():
                    return None

                checkpoint = await self._weights.read(self._read_checkpoint)

                if checkpoint is not None:
                    await self._save_model(checkpoint)

                    return checkpoint

                publication = asyncio.create_task(self._weights.available.wait())

            return None
        finally:
            publication.cancel()
            shutdown.cancel()
            await asyncio.gather(publication, shutdown, return_exceptions=True)

    async def _set_newer_checkpoint(self, engine: SelfPlayEngine) -> None:
        """Read the newest model if it is newer than the latest one set, and set it.

        The engine starts its next cohort of games on the latest model it has.
        """

        if self._shutdown_event.is_set():
            return

        latest = self._latest_checkpoint
        checkpoint = await self._weights.read(
            self._read_checkpoint,
            after_version=latest.version if latest is not None else -1,
        )

        if checkpoint is None or self._shutdown_event.is_set():
            return

        await self._save_model(checkpoint)
        engine.set_checkpoint(
            create_predictor(self.game, checkpoint),
            checkpoint.version,
            checkpoint.mcts.temperature_moves,
        )
        self._latest_checkpoint = checkpoint
        logger.info("set checkpoint version=%s", checkpoint.version)

    async def _apply_mesh_rebind(
        self,
        meshes: TrainingMeshes[SelfPlayStateT],
        changed_roles: frozenset[MeshRole],
    ) -> None:
        """Store this host's slice of the replacement replay mesh.

        Retry loops use the generation managed by MeshRebindMixin to reject
        results from the old mesh. This method must not await, so the shard
        reference and its generation change together. Other role replacements
        do not change this actor's replay dependency.
        """

        if MeshRole.REPLAY in changed_roles:
            self.replay_shards = meshes.replay_shards.mesh.slice(
                hosts=self._replay_host_index
            )

    def _take_status(self) -> SelfPlayStatus:
        """Collect outstanding engine progress and reset this reporting window."""

        status = self._status

        if self._engine is not None:
            self._record_engine_progress(*self._engine.take_progress())

        status.checkpoint_version_min = (
            self._latest_checkpoint.version
            if self._latest_checkpoint is not None
            else None
        )
        status.checkpoint_version_max = status.checkpoint_version_min
        self._status = SelfPlayStatus()

        return status

    def _record_engine_progress(
        self,
        move_searches: int,
        stats: MCTSBatchStats,
    ) -> None:
        """Add engine progress to the current status window without sending RPCs."""

        self._status.period_move_searches += move_searches
        self._status.period_inference_batches += stats.inference_batches
        self._status.period_inference_items += stats.inference_items

    async def _deliver_to_replay(
        self,
        completed_batch: CompletedSelfPlayBatch,
    ) -> None:
        """Pack completed games, route to host-local replay actors, and await acceptance.

        Retry the same game IDs after replay replacement so receiver deduplication
        prevents duplicate insertion. Count games only after all owners accept
        them in the current mesh generation. Empty output and shutdown return
        without delivery; replay acknowledgement does not imply disk persistence.
        """

        games = []

        for completed_game in completed_batch.games:
            samples = completed_game.examples

            if len(samples) > 0:
                games.append(
                    SampleGame(
                        positions=samples,
                        game_id=SampleGameId(
                            run_id=self._game_id_namespace,
                            actor_rank=current_rank().rank,
                            worker_index=completed_game.worker_index,
                            episode_id=completed_game.episode_id,
                        ),
                    )
                )

        batch = SampleInsertBatch(tuple(games))

        if not batch.games:
            return

        while not self._shutdown_event.is_set():
            replay_generation = self.mesh_generation(MeshRole.REPLAY)
            replay_shards = self.replay_shards
            replay_actor_count = replay_shards.size("replay_shard")

            if replay_actor_count <= 0:
                raise RuntimeError("self-play requires at least one replay actor")

            games_by_owner: list[list[SampleGame]] = [
                [] for _ in range(replay_actor_count)
            ]

            for game in batch.games:
                games_by_owner[
                    replay_actor_index(game.game_id, replay_actor_count)
                ].append(game)

            try:
                async with self._sample_insert_exporter.export(
                    {
                        owner: SampleInsertBatch(tuple(games))
                        for owner, games in enumerate(games_by_owner)
                        if games
                    }
                ) as sources:
                    completed, results = await self.wait_for_call_or_mesh_rebind(
                        MeshRole.REPLAY,
                        asyncio.gather(
                            *(
                                replay_shards.slice(replay_shard=owner).add.call_one(
                                    source
                                )
                                for owner, source in sources.items()
                            ),
                            return_exceptions=True,
                        ),
                        after=replay_generation,
                        stop_event=self._shutdown_event,
                    )

                    if not completed:
                        await self._sample_insert_exporter.discard()

                        if self._shutdown_event.is_set():
                            return

                        continue

                    assert results is not None
                    raise_fanout_error(results)
            except SupervisionError:
                if not await self.wait_for_mesh_rebind_or_stop(
                    MeshRole.REPLAY,
                    after=replay_generation,
                    stop_event=self._shutdown_event,
                ):
                    return
            else:
                if replay_generation != self.mesh_generation(MeshRole.REPLAY):
                    continue

                self._status.period_positions += batch.position_count
                self._status.period_games += len(batch)
                self._status.period_draw_games += batch.draw_game_count

                return

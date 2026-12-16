# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Learner actor."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Generic, Optional, Sequence, TypeVar

from monarch.actor import Actor, concurrent_endpoint, current_rank, Port

from ...checkpoints import CheckpointLayout, CheckpointPayload, CheckpointStore
from ...games.base import Game
from ...model_weights import ModelWeightExporter
from ...trainer import Trainer, TrainingStep
from ..config import TrainingConfig
from ..monarch_private import forward_application_logs, SupervisionError
from ..replay_data_loader import ReplayDataLoader, ReplaySamplingState
from ..replay_pacing import ReplayPacingTracker
from .common import ActorStatus, raise_fanout_error, StatusSourceMixin
from .mesh_rebind import MeshRebindMixin, MeshRole, TrainingMeshes
from .replay_buffer import ReplayActor
from .self_play import SelfPlayWorkerActor

StateT = TypeVar("StateT")

logger: logging.Logger = logging.getLogger(__name__)


@dataclass
class LearnerStatus(ActorStatus):
    """Rank-zero training state and measurements since the previous status request.

    Step, iteration, and publication counters come from durable state. Losses
    are the most recent step in this reporting window, or None if no step ran.
    Utilization divides training time by elapsed wall time; credit is omitted
    when replay-ratio pacing is disabled. max_gradient_norm is the largest
    pre-clip gradient norm in the window; clipped_steps counts window steps
    whose norm exceeded the configured clip limit.
    """

    step: int = 0
    iteration: int = 0
    latest_published_iteration: int = 0
    train_sample_credit: Optional[float] = field(
        default=None,
        metadata={"status_precision": 3},
    )
    training_utilization: float = 0.0
    loss: Optional[float] = field(
        default=None,
        metadata={"status_precision": 6},
    )
    policy_loss: Optional[float] = field(
        default=None,
        metadata={"status_precision": 6},
    )
    value_loss: Optional[float] = field(
        default=None,
        metadata={"status_precision": 6},
    )
    max_gradient_norm: Optional[float] = field(
        default=None,
        metadata={"status_precision": 4},
    )
    clipped_steps: int = 0


class LearnerActor(
    MeshRebindMixin[StateT],
    StatusSourceMixin,
    Actor,
    Generic[StateT],
):
    """Connect one Trainer rank to replay, peers, and checkpoint publication.

    Rank zero coordinates global credit, follower steps, persistence, and
    self-play announcements. Other ranks independently sample non-empty shards
    using leader-provided shard indices and join the same optimizer step. Trainer owns
    model math and distributed state; this actor owns RPC dependencies.
    """

    def __init__(
        self,
        game: Game[StateT],
        replay_shards: ReplayActor,
        self_play: SelfPlayWorkerActor[StateT],
        training_config: TrainingConfig,
        world_size: int,
        cuda_devices: Optional[Sequence[int]],
        distributed_init_file: Optional[str],
        device_type: str | None = None,
    ) -> None:
        """Construct this rank's trainer, replay loader, and leader or follower role.

        Every rank loads ``training_config.resume_checkpoint`` (if set) once for
        its trainer; rank zero also restores replay pacing from it.
        ``world_size`` determines each rank's fraction of the global batch.
        All ranks must join the same distributed_init_file rendezvous. Only
        rank zero persists frozen snapshots in a background thread. Training
        starts after the client installs meshes and invokes the leader endpoint.
        """

        forward_application_logs()
        rank = current_rank().rank
        recoverable_dependencies = {MeshRole.REPLAY}

        if rank == 0:
            recoverable_dependencies.update((MeshRole.SELF_PLAY, MeshRole.LEARNER))

        self._initialize_mesh_rebind(frozenset(recoverable_dependencies))
        checkpoint = _load_resume_checkpoint(training_config.resume_checkpoint)
        self.trainer = Trainer(
            game=game,
            config=training_config.learner,
            seed=training_config.seed,
            checkpoint=checkpoint,
            rank=rank,
            world_size=world_size,
            cuda_devices=cuda_devices,
            distributed_init_file=distributed_init_file,
            device_type=device_type,
        )
        self._replay_batches = ReplayDataLoader(
            replay_shards=replay_shards,
            replay_generation=self.mesh_generation(MeshRole.REPLAY),
            replay_config=training_config.replay,
            batch_size=self.trainer.rank_batch_size,
            pacing_batch_size=self.trainer.config.batch_size,
            pacing=(
                ReplayPacingTracker.restore(
                    _saved_replay_pacing(checkpoint),
                    training_config.learner.target_replay_ratio,
                )
                if rank == 0
                else None
            ),
            seed=training_config.seed + 17 + rank * 9973,
            sample_layout=game.replay_layout,
        )
        self._role: _LearnerLeader[StateT] | _LearnerFollower[StateT] = (
            _LearnerLeader(
                self,
                training_config,
                self_play,
            )
            if rank == 0
            else _LearnerFollower(self)
        )

    async def _apply_mesh_rebind(
        self,
        meshes: TrainingMeshes[StateT],
        changed_roles: frozenset[MeshRole],
    ) -> None:
        """Apply replacement replay and role-specific peer/publication references.

        Replay replacement cancels stale loader lookahead on every rank. Only
        the leader uses learner peers and self-play bindings.
        A self-play rebind can republish the latest checkpoint asynchronously.
        """

        if MeshRole.REPLAY in changed_roles:
            await self._replay_batches.rebind(
                meshes.replay_shards.mesh,
                meshes.replay_shards.generation,
            )

        role = self._role

        if MeshRole.LEARNER in changed_roles and isinstance(role, _LearnerLeader):
            role.rebind_learner(
                (
                    meshes.learner.mesh.slice(learner=slice(1, None))
                    if self.trainer.world_size > 1
                    else None
                ),
            )

        if MeshRole.SELF_PLAY in changed_roles and isinstance(role, _LearnerLeader):
            role.rebind_self_play(meshes.self_play.mesh)

    def _take_status(self) -> LearnerStatus:
        """Return and reset rank-zero reporting counters; reject requests on followers."""

        role = self._role

        if not isinstance(role, _LearnerLeader):
            raise RuntimeError("learner status is only available on rank zero")

        return role.take_status()

    @concurrent_endpoint(explicit_response_port=True)
    async def train_batch(
        self,
        port: Port[None],
        phase: int,
        sampling_state: ReplaySamplingState,
    ) -> None:
        """Run one follower step and acknowledge after its distributed update completes.

        ``phase`` must equal the follower's next optimizer step. Sampling uses
        leader weights but this rank's RNG. Rank zero cannot call this endpoint;
        dependency recovery is handled by the loader before training begins.
        """

        role = self._role

        if not isinstance(role, _LearnerFollower):
            raise RuntimeError("rank zero cannot use the follower training endpoint")

        await role.train_batch(phase, sampling_state)
        port.send(None)

    @concurrent_endpoint(explicit_response_port=True)
    async def teardown_distributed_training(self, port: Port[None]) -> None:
        """Close a follower's distributed trainer and acknowledge; reject rank zero."""

        role = self._role

        if not isinstance(role, _LearnerFollower):
            raise RuntimeError("rank zero cannot use the follower teardown endpoint")

        role.teardown_distributed_training()
        port.send(None)

    @concurrent_endpoint(explicit_response_port=True)
    async def train_and_publish(self, port: Port[None]) -> None:
        """Run the rank-zero training loop and acknowledge its orderly completion.

        Publish initial weights, coordinate peer steps, and drain checkpoint
        writes before tearing down distributed training. Followers cannot
        invoke this endpoint. Dependency supervision failures go to the owning
        client through the response port, without causing a second actor
        failure. Other training and publication failures still fail this actor.
        """

        role = self._role

        if not isinstance(role, _LearnerLeader):
            raise RuntimeError("only learner rank zero can run training")

        try:
            await role.train_and_publish()
        except SupervisionError as error:
            port.exception(error)

            return

        port.send(None)


class _LearnerFollower(Generic[StateT]):
    """Implements the nonzero-rank behavior behind ``LearnerActor``."""

    def __init__(self, actor: LearnerActor[StateT]) -> None:
        """Retain the enclosing actor; model and loader remain owned by that actor."""

        self._actor = actor

    async def train_batch(
        self,
        phase: int,
        sampling_state: ReplaySamplingState,
    ) -> None:
        """Check step order, load a rank batch, and join one distributed training step.

        Do not query global replay status or debit credit. A phase mismatch fails
        before sampling, preventing mismatched distributed collectives.
        """

        actor = self._actor

        if phase != actor.trainer.durable_state.step + 1:
            raise RuntimeError(
                f"learner batch phase mismatch phase={phase} "
                f"next_step={actor.trainer.durable_state.step + 1}"
            )

        batch = await actor._replay_batches.load_batch(sampling_state)
        await actor.trainer.train_step(batch)

    def teardown_distributed_training(self) -> None:
        """Close this follower's trainer and log its rank; no peer RPC is performed."""

        self._actor.trainer.close()
        logger.info(f"training loop exited rank={self._actor.trainer.rank}")


class _LearnerLeader(Generic[StateT]):
    """Implements rank-zero control behind ``LearnerActor``."""

    def __init__(
        self,
        actor: LearnerActor[StateT],
        training_config: TrainingConfig,
        self_play: SelfPlayWorkerActor[StateT],
    ) -> None:
        """Create leader publication state around the actor's restored trainer.

        Export two persistent RDMA weight slots and retain checkpoint state until
        persistence completion. Followers are installed later by mesh rebind.
        Construction alone does not publish or start training.
        """

        self._actor = actor
        self._followers: LearnerActor[StateT] | None = None
        self._checkpoint_store = CheckpointStore(
            CheckpointLayout(training_config.checkpoint_path().resolve()),
            training_config.save_interval,
        )
        self._self_play = self_play
        state = actor.trainer.durable_state
        self._weight_exporter = ModelWeightExporter(
            state.model,
            state.hidden_size,
            state.residual_blocks,
        )
        self._installed_self_play_generation: int | None = None
        self._latest_checkpoint_version: int | None = None
        self._publication_task: asyncio.Task[None] | None = None
        self._latest_published_iteration = actor.trainer.durable_state.iteration
        self._status = LearnerStatus()
        self._period_training_time_s = 0.0
        self._utilization_interval_started_at: float | None = None

    def rebind_learner(
        self,
        followers: LearnerActor[StateT] | None,
    ) -> None:
        """Install the current nonzero-rank learner mesh.

        followers is None exactly when world_size is 1. This changes RPC targets,
        not model state, distributed rank, or an in-flight snapshot's storage.
        """

        self._followers = followers

    def rebind_self_play(self, self_play: SelfPlayWorkerActor[StateT]) -> None:
        """Replace self-play and arrange to republish the latest checkpoint.

        A running publication task retries the replacement itself. A failed or
        cancelled task is left in place so the next join raises its error; this
        method never raises, so the rebind is applied atomically. Otherwise start
        one new task. Catalog installation is invalidated so the new mesh receives
        current RDMA handles.
        """

        self._self_play = self_play
        self._installed_self_play_generation = None
        version = self._latest_checkpoint_version
        task = self._publication_task

        if version is None:
            return

        if task is not None and (
            not task.done() or task.cancelled() or task.exception() is not None
        ):
            return

        self._publication_task = asyncio.create_task(
            self._publish_to_self_play(version)
        )

    def take_status(self) -> LearnerStatus:
        """Snapshot durable counters and reset loss/utilization reporting for the leader."""

        status = self._status
        state = self._actor.trainer.durable_state
        now = time.monotonic()

        if self._utilization_interval_started_at is not None:
            elapsed_time_s = now - self._utilization_interval_started_at
            status.training_utilization = (
                self._period_training_time_s / elapsed_time_s
                if elapsed_time_s > 0.0
                else 0.0
            )
            self._utilization_interval_started_at = now

        status.step = state.step
        status.iteration = state.iteration
        status.latest_published_iteration = self._latest_published_iteration
        pacing = self._actor._replay_batches.pacing
        status.train_sample_credit = (
            pacing.train_sample_credit
            if pacing.target_replay_ratio is not None
            else None
        )
        self._status = LearnerStatus()
        self._period_training_time_s = 0.0

        return status

    def _start_peer_step(self, phase: int) -> Awaitable[object] | None:
        """Start follower steps with the leader's latest sampling state.

        Return their completion awaitable for Trainer.run to join alongside the
        local step, or None for a single-rank learner. Do not await followers here,
        because distributed collectives require the leader to start its own step.
        """

        if self._utilization_interval_started_at is None:
            self._utilization_interval_started_at = time.monotonic()

        return (
            self._followers.train_batch.call(
                phase,
                self._actor._replay_batches.sampling_state,
            )
            if self._followers is not None
            else None
        )

    async def train_and_publish(self) -> None:
        """Train from replay to the configured limit and finish pending publications.

        Publish before sampling so fresh self-play can generate admission credit.
        Drain durable writes, request follower teardown, then close and join peers.
        Always close the local trainer on failure; callers handle supervision.
        When training fails, a publication error is logged and the training
        error propagates.
        """

        actor = self._actor

        try:
            await self.publish_checkpoint()
            logger.info(
                "training loop active rank=0 "
                f"world_size={actor.trainer.world_size} "
                f"device={actor.trainer.device}"
            )

            await actor.trainer.run(
                actor._replay_batches,
                before_step=self._start_peer_step,
                on_step=self._record_step,
            )

            await self._wait_for_publication()

            follower_finish = (
                self._followers.teardown_distributed_training.call()
                if self._followers is not None
                else None
            )
            actor.trainer.close()

            if follower_finish is not None:
                await follower_finish

            logger.info("training loop exited rank=0")
        except BaseException:
            try:
                await self._cancel_publication()
            except Exception:
                logger.exception("checkpoint publication also failed")

            raise
        else:
            await self._cancel_publication()
        finally:
            actor.trainer.close()

    async def _cancel_publication(self) -> None:
        """Cancel and join the outstanding publication task, if any.

        Its cancellation is expected and suppressed; any other error it already
        raised propagates.
        """

        task = self._publication_task

        if task is None:
            return

        task.cancel()

        try:
            await task
        except asyncio.CancelledError:
            pass

    async def _record_step(self, result: TrainingStep) -> None:
        """Update leader metrics and publish when this step completes an iteration."""

        self._period_training_time_s += result.training_time_s
        self._status.loss, self._status.policy_loss, self._status.value_loss = (
            result.losses
        )
        self._status.max_gradient_norm = max(
            self._status.max_gradient_norm or 0.0, result.gradient_norm
        )
        clip_limit = self._actor.trainer.config.max_gradient_norm

        if clip_limit is not None and result.gradient_norm > clip_limit:
            self._status.clipped_steps += 1

        if result.iteration_completed:
            total_loss, policy_loss, value_loss = (
                "none" if value is None else f"{value:.6f}"
                for value in (
                    self._status.loss,
                    self._status.policy_loss,
                    self._status.value_loss,
                )
            )
            logger.info(
                "finished "
                f"iteration={result.iteration} "
                f"step={result.step} total_loss={total_loss} "
                f"policy_loss={policy_loss} value_loss={value_loss}"
            )
            await self.publish_checkpoint()

    async def publish_checkpoint(self) -> None:
        """Stage an immutable snapshot and start its persistence/publication task.

        Wait for the previous publication acknowledgements, then use the other
        RDMA slot. Freeze model, optimizer, and replay pacing state before
        training continues, and join again before installing the new task so
        that no republication started by a rebind during the snapshot is
        replaced unjoined. Return after scheduling, not after disk persistence
        or self-play acknowledgement; the next publish and orderly shutdown
        join the task and surface its errors.
        """

        await self._wait_for_publication()

        state = self._actor.trainer.durable_state
        logger.info(
            f"queued checkpoint publication version={state.iteration} step={state.step}"
        )
        self._weight_exporter.stage(state.model, state.iteration)
        payload = await asyncio.to_thread(
            self._actor.trainer.snapshot_checkpoint,
            self._actor._replay_batches.pacing.to_checkpoint(),
        )
        await self._wait_for_publication()
        self._latest_checkpoint_version = state.iteration
        self._publication_task = asyncio.create_task(self._persist_and_publish(payload))

    async def _persist_and_publish(
        self,
        payload: CheckpointPayload,
    ) -> None:
        """Persist the frozen CPU snapshot, announce its weight slot, then acknowledge it.

        Join the disk operation even if cancelled: its worker thread cannot be
        cancelled, and must finish before learner recovery can replace latest.pt.
        The exporter acknowledgement lets the next publication stage weights.
        Persistence failures propagate without announcing the checkpoint.
        """

        persisting = asyncio.create_task(self._checkpoint_store.persist(payload))
        cancelled = False
        while not persisting.done():
            try:
                await asyncio.shield(persisting)
            except asyncio.CancelledError:
                cancelled = True

        stored = persisting.result()
        if cancelled:
            raise asyncio.CancelledError

        logger.info(
            f"checkpoint persistence complete iteration={stored.version} "
            f"step={stored.step} archived_step={stored.archived_step}"
        )

        self._latest_published_iteration = payload.iteration
        await self._publish_to_self_play(payload.iteration)
        self._weight_exporter.acknowledge(payload.iteration)

    async def _wait_for_publication(self) -> None:
        """Join publications, including a rebind retry installed while waiting.

        Propagate errors and clear only the task that was awaited. Do not stage
        the next buffer while a replacement mesh is acknowledging this version.
        """

        while self._publication_task is not None:
            task = self._publication_task

            try:
                await task
            finally:
                if self._publication_task is task:
                    self._publication_task = None

    async def _publish_to_self_play(
        self,
        version: int,
    ) -> None:
        """Announce a checkpoint to the current self-play mesh, retrying replacement.

        Accept completion only if the mesh identity and generation stayed current.
        Recovery is driven by client rebinds; this loop does not replace actors.
        """

        actor = self._actor

        while True:
            generation = actor.mesh_generation(MeshRole.SELF_PLAY)
            self_play = self._self_play

            completed, _ = await actor.wait_for_call_or_mesh_rebind(
                MeshRole.SELF_PLAY,
                self._send_to_self_play(self_play, generation, version),
                after=generation,
            )

            if completed and self_play is self._self_play:
                self._installed_self_play_generation = generation

                return

    async def _send_to_self_play(
        self,
        self_play: SelfPlayWorkerActor[StateT],
        generation: int,
        version: int,
    ) -> None:
        """Install handles once per self-play generation and await publication.

        Each acknowledgement waits for active older reads and promises no new
        reads below the announced version. New weights can still be read lazily.
        The caller verifies that the acknowledged mesh generation remains current.
        """

        if self._installed_self_play_generation != generation:
            await self_play.install_weight_source.call(
                self._weight_exporter.catalog,
            )

        results = await self_play.publish_checkpoint.call(
            self._weight_exporter.catalog.source_id, version
        )
        raise_fanout_error(tuple(results.values()))


def _load_resume_checkpoint(resume_checkpoint: str | None) -> CheckpointPayload | None:
    """Load the trusted resume checkpoint into CPU tensors, or return None to start fresh."""

    if resume_checkpoint is None:
        return None

    path = Path(resume_checkpoint).expanduser().resolve()
    logger.info(f"loading checkpoint path={path}")

    return CheckpointPayload.load(path)


def _saved_replay_pacing(
    checkpoint: CheckpointPayload | None,
) -> dict[str, Any] | None:
    """Return the checkpoint's ``metadata.learner_state.replay_pacing``, if present.

    A fresh run or a weight-only checkpoint (no learner state) returns None.
    """

    learner_state = checkpoint.metadata.learner_state if checkpoint else None

    return learner_state.replay_pacing if learner_state else None

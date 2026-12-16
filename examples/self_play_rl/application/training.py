# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Client-owned training topology: spawn, supervise, and replace role meshes.

Fault handling has three parts:

- Ownership. The client spawns every role's processes and actors, so Monarch
  reports each role mesh failure to the client. ``_training_faults`` installs
  a fault hook that queues failures of this run's meshes, and the run loop
  (``_run_runtime``, ``_recover``) replaces the failed role from durable
  progress. Failures of other meshes keep Monarch's default policy.
- Delivery. A message to a failed actor returns to its sender as a delivery
  failure, and the root client cannot handle one. While one role is being
  replaced, another can fail, so the client sends all role messages through
  a ``ClientMessengerActor`` in its own process. The messenger drops delivery
  failures to role meshes; supervision already reported those meshes.
- Peers. Role actors call each other directly. When a peer fails, a caller
  waits for the client to install a new topology (see ``mesh_rebind``).
"""

from __future__ import annotations

import asyncio
import logging
import math
import uuid
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, assert_never, Generic, Literal, TypeVar

import monarch.actor
from monarch.actor import Actor, context, MeshFailure, ProcMesh

from ..games.base import Game
from ..validation import PositiveFloat
from .actors.client_messenger import ClientMessengerActor
from .actors.learner import LearnerActor
from .actors.mesh_rebind import (
    generation_mesh_name,
    MeshBinding,
    MeshRole,
    TrainingMeshes,
)
from .actors.replay_buffer import ReplayActor
from .actors.self_play import SelfPlayWorkerActor
from .actors.status_poller import TrainingStatusPollerActor
from .config import TrainingConfig
from .monarch_private import actor_mesh_names
from .recovery import RetryBudget, TrainingRecoveryPlan, TrainingRecoveryPoint
from .topology import (
    TrainingHostMeshes,
    TrainingRoleProcs,
    TrainingRoleRuntime,
    TrainingRoleState,
)

StateT = TypeVar("StateT")
ActorT = TypeVar("ActorT", bound=Actor)

logger: logging.Logger = logging.getLogger(__name__)

_ROLE_ORDER = (MeshRole.REPLAY, MeshRole.SELF_PLAY, MeshRole.LEARNER)
_STATUS_POLLER: Literal["training_status"] = "training_status"


@dataclass(frozen=True)
class _MeshOwner:
    """The training role, or the status poller, and the generation that own a mesh name."""

    role: MeshRole | Literal["training_status"]
    generation: int


class _RoleFailure(RuntimeError):
    """Runtime failure attributed to one replaceable training role."""

    def __init__(
        self,
        role: MeshRole,
        message: str,
    ) -> None:
        """Attach a mesh role to the original failure description."""

        super().__init__(message)
        self.role = role


@dataclass
class _TrainingRuntime(Generic[StateT]):
    """One client run's configuration, role meshes, queued faults, and cleanup state.

    ``messenger`` sends all of the run's messages to role actors.
    ``owned_meshes`` maps every process and actor mesh name that this run ever
    spawned to its owner. Names are added before the mesh is spawned (and the
    native name once Monarch creates it) and are never removed, so a late
    failure of a replaced mesh is still recognized as this run's.
    """

    game: Game[StateT]
    config: TrainingConfig
    hosts: TrainingHostMeshes
    recovery_plan: TrainingRecoveryPlan
    stop_timeout_s: PositiveFloat
    messenger: ClientMessengerActor[StateT]
    meshes: TrainingMeshes[StateT] = field(init=False, repr=False)
    roles: dict[MeshRole, TrainingRoleRuntime] = field(default_factory=dict)
    owned_meshes: dict[str, _MeshOwner] = field(default_factory=dict)
    retry_budgets: dict[MeshRole, RetryBudget] = field(default_factory=dict)
    faults: asyncio.Queue[MeshFailure] = field(default_factory=asyncio.Queue)
    status_poller: MeshBinding[TrainingStatusPollerActor[StateT]] | None = None
    next_status_poller_generation: int = 0


@contextmanager
def _training_faults(runtime: _TrainingRuntime[StateT]) -> Generator[None, None, None]:
    """Route faults of owned meshes to the run loop; restore the previous hook on exit.

    The hook executes in Monarch's root client, not necessarily on this asyncio
    loop. Unknown meshes retain the previous hook's failure policy.
    """

    loop = asyncio.get_running_loop()
    previous = monarch.actor.unhandled_fault_hook

    def on_fault(failure: MeshFailure) -> None:
        """Queue owned faults without performing recovery on the root-client callback."""

        if failure.mesh_name in runtime.owned_meshes:
            loop.call_soon_threadsafe(runtime.faults.put_nowait, failure)
        else:
            previous(failure)

    monarch.actor.unhandled_fault_hook = on_fault

    try:
        yield
    finally:
        monarch.actor.unhandled_fault_hook = previous


async def run_training(
    game: Game[StateT],
    config: TrainingConfig,
    hosts: TrainingHostMeshes,
    *,
    stop_timeout_s: PositiveFloat = 30.0,
) -> None:
    """Own training meshes in the client until the durable target is reached.

    Only one training run may own the process-wide fault hook at a time. Failed
    roles are replaced from durable progress; a role's second failure at the
    same progress aborts (see ``RetryBudget``). The client must see the
    configured checkpoint directory. All owned role processes are stopped and
    the previous hook is restored on every exit.
    """

    if not math.isfinite(stop_timeout_s) or stop_timeout_s <= 0:
        raise ValueError("training stop timeout must be positive and finite")

    runtime = _TrainingRuntime(
        game,
        config,
        hosts,
        TrainingRecoveryPlan.from_config(config),
        stop_timeout_s,
        context().actor_instance.proc.spawn("client_messenger", ClientMessengerActor),
    )
    primary_error: BaseException | None = None

    with _training_faults(runtime):
        try:
            await _spawn_initial(runtime)
            await _spawn_status_poller(runtime)

            while True:
                try:
                    await _run_runtime(runtime)
                    break
                except _RoleFailure as error:
                    if await _recover(runtime, error):
                        break
        except BaseException as error:
            primary_error = error
            raise
        finally:
            try:
                await _stop_status_poller(runtime)
            finally:
                stop_errors = await _stop_runtime(runtime)
                stop_errors += await _stop_messenger(runtime)

            if stop_errors:
                if primary_error is None:
                    raise RuntimeError(
                        "failed to stop training proc meshes"
                    ) from stop_errors[0]

                logger.warning("training cleanup failed: %r", stop_errors)


async def _recover(runtime: _TrainingRuntime[StateT], error: _RoleFailure) -> bool:
    """Replace the failed role, or finish; return True when training is complete.

    A learner failure after the durable target finalizes the run. A failure
    after finalization stopped a role, or a refused retry, raises.
    """

    recovery = runtime.recovery_plan.select()

    if any(role.state is TrainingRoleState.STOPPED for role in runtime.roles.values()):
        raise RuntimeError(
            "training finalization failed after role shutdown"
        ) from error

    if error.role is MeshRole.LEARNER and recovery.remaining_iterations == 0:
        await _finalize_runtime(runtime)

        return True

    budget = runtime.retry_budgets.setdefault(error.role, RetryBudget(error.role.value))
    budget.record_failure(recovery.progress)
    budget.check(recovery.progress, error)
    logger.warning(
        "training role failed role=%s generation=%s error=%r",
        error.role.value,
        runtime.meshes.generation(error.role),
        error,
    )
    await _replace_role(runtime, error.role, recovery)

    return False


async def _spawn_initial(runtime: _TrainingRuntime[StateT]) -> None:
    """Spawn generation zero of each role in dependency order, then start them all.

    A scratch run (no resume checkpoint) refuses a checkpoint directory that
    already holds replay recovery state.
    """

    checkpoint_root = runtime.recovery_plan.checkpoint_layout.root
    checkpoint_root.mkdir(parents=True, exist_ok=True)
    stale_replay_path = checkpoint_root / "replay"

    if runtime.config.resume_checkpoint is None and stale_replay_path.exists():
        raise FileExistsError(
            f"scratch run found existing replay recovery state: {stale_replay_path}"
        )

    bindings: dict[MeshRole, MeshBinding[Any]] = {}

    for role in _ROLE_ORDER:
        runtime.roles[role] = await _spawn_role_procs(runtime, role, 0)
        mesh = _spawn_role(
            runtime,
            role,
            runtime.roles[role].procs,
            0,
            {peer: binding.mesh for peer, binding in bindings.items()},
            runtime.config,
        )
        bindings[role] = MeshBinding(mesh, 0)

    topology = TrainingMeshes(
        replay_shards=bindings[MeshRole.REPLAY],
        learner=bindings[MeshRole.LEARNER],
        self_play=bindings[MeshRole.SELF_PLAY],
    )
    await _start_roles(runtime, topology, dict(runtime.roles))


async def _replace_role(
    runtime: _TrainingRuntime[StateT],
    role: MeshRole,
    recovery: TrainingRecoveryPoint,
) -> None:
    """Stop a failed role, spawn its next generation, rebind, and restart its service.

    Learners resume from the selected durable progress; other roles keep the
    base config. Runtime ownership changes only after the replacement starts.
    A failed replacement stops its new processes before propagating.
    """

    status_poller_stopped = await _stop_status_poller(runtime)
    failed_generation = runtime.meshes.generation(role)
    generation = failed_generation + 1
    config = (
        runtime.recovery_plan.resume_config(runtime.config, recovery)
        if role is MeshRole.LEARNER
        else runtime.config
    )
    failed_runtime = runtime.roles[role]
    stop_errors = await failed_runtime.stop(runtime.stop_timeout_s)

    if stop_errors:
        raise RuntimeError(
            f"failed to stop {role.value} role generation {failed_generation}"
        ) from stop_errors[0]

    await failed_runtime.cancel_completion()
    replacement: TrainingRoleRuntime | None = None

    try:
        replacement = await _spawn_role_procs(runtime, role, generation)
        peers = {peer: runtime.meshes.binding(peer).mesh for peer in MeshRole}
        mesh = _spawn_role(runtime, role, replacement.procs, generation, peers, config)
        await _start_roles(
            runtime,
            runtime.meshes.with_binding(role, MeshBinding(mesh, generation)),
            {role: replacement},
        )

        if status_poller_stopped:
            await _spawn_status_poller(runtime)

        logger.info(
            f"training role replacement complete role={role.value} "
            f"generation={generation}"
        )
    except BaseException:
        if replacement is not None:
            await replacement.cancel_completion()

            for cleanup_error in await replacement.stop(runtime.stop_timeout_s):
                logger.warning(
                    f"failed to stop replacement {role.value} component "
                    f"error={cleanup_error!r}"
                )

        raise


async def _spawn_role_procs(
    runtime: _TrainingRuntime[StateT],
    role: MeshRole,
    generation: int,
) -> TrainingRoleRuntime:
    """Register the role's process mesh name, then create its processes."""

    owner = _MeshOwner(role, generation)
    runtime.owned_meshes[generation_mesh_name(role.value, generation)] = owner
    procs = await runtime.hosts.spawn_role_procs(
        role, generation, runtime.stop_timeout_s
    )

    return TrainingRoleRuntime(role=role, procs=procs)


def _spawn_role(
    runtime: _TrainingRuntime[StateT],
    role: MeshRole,
    procs: TrainingRoleProcs,
    generation: int,
    peers: Mapping[MeshRole, Any],
    config: TrainingConfig,
) -> Any:
    """Spawn one generation of a role's actor mesh without waiting for it.

    ``peers`` holds the current meshes of the roles this role calls: replay
    for self-play, and replay plus self-play for the learner. ``config`` is
    the learner's config (with resume settings after recovery). Replay and
    self-play use a stable namespace (replay_run_id, else the checkpoint root)
    so their game IDs and replay pages survive replacement.
    """

    owner = _MeshOwner(role, generation)
    checkpoint_root = runtime.recovery_plan.checkpoint_layout.root
    namespace = runtime.hosts.replay_run_id or str(checkpoint_root)

    match role:
        case MeshRole.REPLAY:
            replay_config = runtime.config.replay
            replay_state_dir = runtime.hosts.replay_state_dir or str(checkpoint_root)

            return _spawn_actor_mesh(
                runtime,
                owner,
                procs.actors,
                generation_mesh_name("replay_shard", generation),
                ReplayActor,
                replay_config,
                namespace,
                procs.actors.size(),
                replay_state_dir if replay_config.persist_pages else None,
                uuid.uuid4().hex,
            )
        case MeshRole.SELF_PLAY:
            group, first_device = runtime.hosts.self_play_host_group()

            return _spawn_actor_mesh(
                runtime,
                owner,
                procs.actors,
                generation_mesh_name(role.value, generation),
                SelfPlayWorkerActor,
                runtime.game,
                peers[MeshRole.REPLAY],
                runtime.config.seed,
                f"{namespace}#self_play",
                (
                    tuple(range(first_device, group.gpus_per_host))
                    if group.use_cuda
                    else None
                ),
                group.self_play_persistence,
                device_type="cuda" if group.use_cuda else "cpu",
                config_for_iteration=runtime.config.mcts_for_iteration,
            )
        case MeshRole.LEARNER:
            learner_count = procs.actors.size()
            use_cuda = runtime.hosts.core.use_cuda

            return _spawn_actor_mesh(
                runtime,
                owner,
                procs.actors,
                generation_mesh_name(role.value, generation),
                LearnerActor,
                runtime.game,
                peers[MeshRole.REPLAY],
                peers[MeshRole.SELF_PLAY],
                config,
                learner_count,
                (
                    tuple(range(runtime.hosts.learner_procs_per_host))
                    if use_cuda
                    else None
                ),
                _learner_init_file(runtime, generation, learner_count),
                device_type="cuda" if use_cuda else "cpu",
            )
        case _:
            assert_never(role)


def _learner_init_file(
    runtime: _TrainingRuntime[StateT], generation: int, learner_count: int
) -> str | None:
    """Return a fresh rendezvous file for a multi-rank learner, or None for one rank.

    The file is generation-specific and any stale copy is removed first.
    """

    if learner_count == 1:
        return None

    root = runtime.recovery_plan.checkpoint_layout.root
    root.mkdir(parents=True, exist_ok=True)
    path = root / f".learner_pg.g{generation:03d}"
    path.unlink(missing_ok=True)

    return str(path)


def _spawn_actor_mesh(
    runtime: _TrainingRuntime[StateT],
    owner: _MeshOwner,
    proc_mesh: ProcMesh,
    name: str,
    actor_class: type[ActorT],
    *args: object,
    **kwargs: object,
) -> ActorT:
    """Register name for owner, then spawn the actor mesh on proc_mesh.

    Registering first routes a failure during spawn to this run rather than to
    the previous fault hook. ``_register_native_name`` adds the native name.
    """

    runtime.owned_meshes[name] = owner

    return proc_mesh.spawn(name, actor_class, *args, **kwargs)


async def _register_native_name(
    runtime: _TrainingRuntime[StateT], mesh: object, owner: _MeshOwner
) -> None:
    """Wait for Monarch to create mesh, then register its native name for owner."""

    for name in await actor_mesh_names(mesh):
        runtime.owned_meshes[name] = owner


async def _start_roles(
    runtime: _TrainingRuntime[StateT],
    topology: TrainingMeshes[StateT],
    roles: Mapping[MeshRole, TrainingRoleRuntime],
) -> None:
    """Install topology and start the new meshes of roles.

    Register native names and wait for actor initialization first. Then the
    messenger sends the topology to the learner and self-play actors and
    starts self-play, and the topology becomes current. A new learner starts
    training; that reply is the run's completion future. Replay serves
    requests and needs no start message.
    """

    await asyncio.gather(
        *(
            _register_native_name(
                runtime,
                topology.binding(role).mesh,
                _MeshOwner(role, topology.generation(role)),
            )
            for role in roles
        )
    )
    await asyncio.gather(*(topology.binding(role).mesh.initialized for role in roles))
    messenger = runtime.messenger
    await messenger.install.call_one(topology, frozenset(roles))
    runtime.meshes = topology

    for role, role_runtime in roles.items():
        role_runtime.start(
            messenger.train.call_one(topology.learner.mesh).as_asyncio()
            if role is MeshRole.LEARNER
            else None
        )
        runtime.roles[role] = role_runtime


async def _stop_messenger(
    runtime: _TrainingRuntime[StateT],
) -> tuple[BaseException, ...]:
    """Stop the messenger with a timeout; return the stop error instead of raising it."""

    try:
        await asyncio.wait_for(
            runtime.messenger.stop("training finished"),
            timeout=runtime.stop_timeout_s,
        )
    except Exception as error:
        return (error,)

    return ()


async def _spawn_status_poller(runtime: _TrainingRuntime[StateT]) -> None:
    """Spawn a poller for the current topology in the client process and start it.

    The poller is a separately supervised actor: if it fails,
    ``_next_child_failure`` spawns the next generation.
    """

    generation = runtime.next_status_poller_generation
    runtime.next_status_poller_generation += 1
    owner = _MeshOwner(_STATUS_POLLER, generation)
    interval_s = runtime.config.self_play_progress_report_interval_s
    poller = _spawn_actor_mesh(
        runtime,
        owner,
        context().actor_instance.proc,
        generation_mesh_name(_STATUS_POLLER, generation),
        TrainingStatusPollerActor,
        runtime.meshes,
        interval_s,
        min(30.0, max(5.0, interval_s)),
    )
    runtime.status_poller = MeshBinding(poller, generation)
    await _register_native_name(runtime, poller, owner)
    poller.report_statuses.broadcast()


async def _stop_status_poller(runtime: _TrainingRuntime[StateT]) -> bool:
    """Stop the current poller with a timeout; keep it current and return False on failure."""

    poller = runtime.status_poller

    if poller is None:
        return True

    try:
        await asyncio.wait_for(
            poller.mesh.stop("training status topology changed"),
            timeout=runtime.stop_timeout_s,
        )
    except Exception as error:
        logger.warning(f"training status poller stop failed error={error!r}")

        return False

    runtime.status_poller = None

    return True


async def _close_runtime_services(
    runtime: _TrainingRuntime[StateT],
) -> None:
    """Drain self-play and replay page writes, then stop processes for finalization.

    Role shutdown supervision errors become attributed failures; process-stop
    errors abort finalization. Signal normal self-play shutdown only after
    all required role cleanup succeeds.
    """

    messenger = runtime.messenger

    if not await messenger.shutdown.call_one(runtime.meshes.self_play.mesh):
        raise _RoleFailure(MeshRole.SELF_PLAY, "self_play shutdown failed")

    stop_errors = await _stop_roles(runtime, (MeshRole.SELF_PLAY,))

    if stop_errors:
        raise RuntimeError("failed to stop self-play proc mesh") from stop_errors[0]

    if not await asyncio.wait_for(
        messenger.shutdown.call_one(runtime.meshes.replay_shards.mesh),
        timeout=runtime.stop_timeout_s,
    ):
        raise _RoleFailure(MeshRole.REPLAY, "replay shutdown failed")

    stop_errors = await _stop_roles(
        runtime,
        (MeshRole.LEARNER, MeshRole.REPLAY),
    )

    if stop_errors:
        raise RuntimeError(
            "failed to stop learner/replay proc meshes"
        ) from stop_errors[0]


async def _stop_roles(
    runtime: _TrainingRuntime[StateT],
    roles: tuple[MeshRole, ...],
) -> tuple[BaseException, ...]:
    """Stop specified roles concurrently and flatten their collected process-stop errors."""

    grouped_errors = await asyncio.gather(
        *(runtime.roles[role].stop(runtime.stop_timeout_s) for role in roles)
    )
    return tuple(error for role_errors in grouped_errors for error in role_errors)


async def _stop_runtime(
    runtime: _TrainingRuntime[StateT],
) -> tuple[BaseException, ...]:
    """Stop non-stopped roles and cancel/collect their registered completion futures."""

    active_roles = tuple(
        role
        for role, role_runtime in runtime.roles.items()
        if role_runtime.state is not TrainingRoleState.STOPPED
    )

    if not active_roles:
        return ()

    stop_errors = await _stop_roles(
        runtime,
        active_roles,
    )
    await asyncio.gather(
        *(role_runtime.cancel_completion() for role_runtime in runtime.roles.values())
    )

    return stop_errors


async def _next_child_failure(
    runtime: _TrainingRuntime[StateT],
) -> tuple[MeshFailure, MeshRole]:
    """Wait for a failure of a current role mesh and return it with its role.

    Several ranks can fail before one replacement completes, and a replaced
    mesh can report more failures while it stops (for example a cleanup
    timeout). Reports for a replaced (older generation) mesh need no recovery;
    they are logged and skipped. A failure of the current status poller spawns
    a new poller.
    """

    while True:
        failure = await runtime.faults.get()
        owner = runtime.owned_meshes[failure.mesh_name]
        poller = runtime.status_poller

        if isinstance(owner.role, MeshRole):
            current = owner.generation == runtime.meshes.generation(owner.role)
        else:
            current = poller is not None and poller.generation == owner.generation

        if not current:
            logger.info(
                "ignoring retired child mesh failure mesh=%s report=%s",
                failure.mesh_name,
                failure.report(),
            )

            continue

        if isinstance(owner.role, MeshRole):
            return failure, owner.role

        logger.warning(
            "training status poller failed; respawning mesh=%s", failure.mesh_name
        )
        await _spawn_status_poller(runtime)


async def _run_runtime(
    runtime: _TrainingRuntime[StateT],
) -> None:
    """Wait for leader completion or the next role fault and classify the outcome.

    A role fault or learner error raises _RoleFailure. Successful leader
    completion finalizes services and validates the durable target. Always
    cancel the temporary fault waiter on exit.
    """

    learner_completion = runtime.roles[MeshRole.LEARNER].completion

    if learner_completion is None:
        raise RuntimeError("learner role has no completion future")

    failure_task = asyncio.create_task(_next_child_failure(runtime))

    try:
        done, _ = await asyncio.wait(
            (learner_completion, failure_task),
            return_when=asyncio.FIRST_COMPLETED,
        )

        if failure_task in done:
            failure, role = failure_task.result()

            raise _RoleFailure(
                role,
                f"child mesh {failure.mesh_name} failed: {failure.report()}",
            )

        if learner_completion.cancelled():
            raise _RoleFailure(
                MeshRole.LEARNER,
                "learner completion was cancelled",
            )

        error = learner_completion.exception()

        if error is not None:
            raise _RoleFailure(
                MeshRole.LEARNER,
                "learner training failed",
            ) from error

        await _finalize_runtime(runtime)
    finally:
        if not failure_task.done():
            failure_task.cancel()

        await asyncio.gather(failure_task, return_exceptions=True)


async def _finalize_runtime(
    runtime: _TrainingRuntime[StateT],
) -> None:
    """Stop polling/services and require latest.pt to contain the target iteration."""

    await _stop_status_poller(runtime)
    await _close_runtime_services(runtime)
    await runtime.recovery_plan.validate_final_checkpoint()

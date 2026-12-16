# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Host placement and process-mesh lifecycle for Self-Play RL training."""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum
from functools import partial
from pathlib import Path
from typing import Callable, Optional

from monarch.actor import HostMesh, ProcMesh
from monarch.config import configure

from ..self_play import SelfPlayPersistenceConfig
from ..validation import PositiveInt, ValidatedDataclass
from .actors.mesh_rebind import generation_mesh_name, MeshRole

logger: logging.Logger = logging.getLogger(__name__)


def configure_cpu_runtime() -> None:
    """Limit communication pools before CPU processes start.

    Keep explicit environment overrides. PyTorch math threads are configured
    separately for each process by its bootstrap function.
    """

    os.environ.setdefault("TOKIO_WORKER_THREADS", "2")
    os.environ.setdefault("MONARCH_TOKIO_WORKER_THREADS", "2")
    os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
    os.environ.setdefault("NUMEXPR_NUM_THREADS", "1")
    configure(tokio_worker_threads=int(os.environ["MONARCH_TOKIO_WORKER_THREADS"]))


def _prepend_python_import_root(import_root: str) -> None:
    """Prefer deployed source in sys.path and already imported self_play_rl packages.

    Reorders package search paths but does not reload existing modules/classes.
    Run as process bootstrap before actors import their implementation modules.
    """

    if import_root in sys.path:
        sys.path.remove(import_root)

    sys.path.insert(0, import_root)

    root = Path(import_root)

    for module_name, module in tuple(sys.modules.items()):
        if module_name != "self_play_rl" and not module_name.startswith(
            "self_play_rl."
        ):
            continue

        package_path = getattr(module, "__path__", None)
        deployment_package = str(root.joinpath(*module_name.split(".")))

        if (
            package_path is not None
            and Path(deployment_package).is_dir()
            and deployment_package not in package_path
        ):
            package_path.insert(0, deployment_package)


@dataclass(frozen=True)
class TrainingHostGroup(ValidatedDataclass):
    """Host group with GPU/process slots, bootstrap settings, and optional self-play storage.

    gpus_per_host also counts logical process slots in CPU mode. Import roots
    are applied by new-process bootstrap rather than changing existing actors.
    Launchers supply a one-dimensional HostMesh labelled hosts.
    """

    hosts: HostMesh
    gpus_per_host: PositiveInt
    use_cuda: bool = True
    self_play_persistence: Optional[SelfPlayPersistenceConfig] = None
    python_import_root: Optional[str] = None
    cpu_threads_per_proc: PositiveInt = 1

    _validation_prefix = "training host group "

    def proc_bootstrap(self) -> Optional[Callable[[], None]]:
        """Return bootstrap code for deployed imports and rank-local CPU math threads.

        CPU bootstrap imports PyTorch only after installing the import root and
        sets interop threads to one. CUDA groups without an import override need
        no bootstrap and return None.
        """

        if not self.use_cuda:
            import_root = self.python_import_root
            threads = self.cpu_threads_per_proc

            # Serialize this closure by value: deployment paths are not active
            # when the remote process first unpickles its bootstrap function.
            def bootstrap_cpu() -> None:
                """Install the deployed import root, then configure PyTorch CPU thread pools."""

                if import_root is not None:
                    import sys

                    sys.path.insert(0, import_root)

                import torch

                torch.set_num_threads(threads)
                torch.set_num_interop_threads(1)

            return bootstrap_cpu

        if self.python_import_root is None:
            return None

        return partial(_prepend_python_import_root, self.python_import_root)


@dataclass(frozen=True)
class TrainingRoleProcs:
    """The owned process mesh, stopped during recovery, and its actor view."""

    owned: ProcMesh
    actors: ProcMesh


class TrainingRoleState(Enum):
    """Lifecycle states for one role's process mesh within a training attempt."""

    CREATED = "created"
    RUNNING = "running"
    STOPPED = "stopped"


@dataclass
class TrainingRoleRuntime:
    """Process ownership, completion future, and lifecycle state for one mesh role."""

    role: MeshRole
    procs: TrainingRoleProcs
    completion: Optional[asyncio.Future[None]] = None
    state: TrainingRoleState = TrainingRoleState.CREATED

    def start(self, completion: Optional[asyncio.Future[None]] = None) -> None:
        """Mark a newly created role running; reject a second start with RuntimeError."""

        if self.state is not TrainingRoleState.CREATED:
            raise RuntimeError(
                f"cannot start {self.role.value} role from {self.state.value} state"
            )

        self.completion = completion
        self.state = TrainingRoleState.RUNNING

    async def stop(self, timeout_s: float) -> tuple[BaseException, ...]:
        """Stop owned processes with a timeout and return errors rather than raising them.

        Successful stops mark the role stopped. Already stopped roles do nothing;
        failed stops preserve the prior state so cleanup can be retried.
        """

        if self.state is TrainingRoleState.STOPPED:
            return ()

        errors = await _stop_proc_meshes((self.procs.owned,), timeout_s)

        if not errors:
            self.state = TrainingRoleState.STOPPED

        return errors

    async def cancel_completion(self) -> None:
        """Cancel and collect the role completion future if one was registered."""

        completion = self.completion

        if completion is None:
            return

        completion.cancel()
        await asyncio.gather(completion, return_exceptions=True)


async def _stop_proc_meshes(
    proc_meshes: Iterable[ProcMesh],
    timeout_s: float,
) -> tuple[BaseException, ...]:
    """Stop process meshes concurrently with per-mesh timeouts and collect all errors."""

    stop_results = await asyncio.gather(
        *(
            asyncio.wait_for(proc_mesh.stop(), timeout=timeout_s)
            for proc_mesh in proc_meshes
        ),
        return_exceptions=True,
    )

    return tuple(result for result in stop_results if isinstance(result, BaseException))


async def _stop_partial_meshes(
    proc_meshes: Iterable[ProcMesh],
    timeout_s: float,
    description: str,
) -> None:
    """Stop meshes created before a failure, logging each stop error as a warning.

    Stop errors are not raised, so the caller can reraise the original failure.
    ``description`` names the meshes in the warning text.
    """

    for cleanup_error in await _stop_proc_meshes(proc_meshes, timeout_s):
        logger.warning(f"failed to stop {description} error={cleanup_error!r}")


@dataclass(frozen=True)
class TrainingHostMeshes(ValidatedDataclass):
    """Placement policy for core learners, replay shards, and self-play processes.

    With remote hosts, self-play/replay run there and learners run on core.
    Without remote hosts, core slots after learner slots run self-play. Replay
    persistence requires a stable run ID and an absolute state directory.
    """

    core: TrainingHostGroup
    replay_procs_per_host: PositiveInt
    learner_procs_per_host: PositiveInt = 1
    remote: Optional[TrainingHostGroup] = None
    replay_run_id: Optional[str] = None
    replay_state_dir: Optional[str] = None

    def __post_init__(self) -> None:
        """Validate slot availability, learner counts, and replay persistence identity/path."""

        super().__post_init__()

        if self.learner_procs_per_host > self.core.gpus_per_host:
            raise ValueError(
                "learner processes per host must not exceed core GPU or process slots"
            )

        self_play_group, first_device = self.self_play_host_group()

        if first_device >= self_play_group.gpus_per_host:
            raise ValueError(
                "training requires at least one self-play GPU or process slot"
            )

        if self.replay_state_dir is not None and self.replay_run_id is None:
            raise ValueError("replay state directory requires a replay run ID")

        if (
            self.replay_state_dir is not None
            and not Path(self.replay_state_dir).is_absolute()
        ):
            raise ValueError("replay state directory must be absolute")

    def self_play_host_group(self) -> tuple[TrainingHostGroup, int]:
        """Return the self-play group and its first available GPU/process slot."""

        if self.remote is not None:
            return self.remote, 0

        return self.core, self.learner_procs_per_host

    async def spawn_role_procs(
        self,
        role: MeshRole,
        generation: int,
        stop_timeout_s: float,
    ) -> TrainingRoleProcs:
        """Create one generation's role processes with the group's deployment bootstrap.

        Replay and self-play share the hosts dimension; learners expose
        a flattened actor view. On failure, attempt to stop any owned
        processes before reraising the original error.
        """

        proc_mesh_name = generation_mesh_name(role.value, generation)
        owned: ProcMesh | None = None

        try:
            if role is MeshRole.REPLAY:
                self_play_group, _ = self.self_play_host_group()
                owned = self_play_group.hosts.spawn_procs(
                    per_host={"replay_shard": self.replay_procs_per_host},
                    name=proc_mesh_name,
                    bootstrap=self_play_group.proc_bootstrap(),
                )
                return TrainingRoleProcs(owned, owned)

            if role is MeshRole.LEARNER:
                owned = self.core.hosts.spawn_procs(
                    per_host={"learner": self.learner_procs_per_host},
                    name=proc_mesh_name,
                    bootstrap=self.core.proc_bootstrap(),
                )
                return TrainingRoleProcs(owned, owned.flatten("learner"))

            group, first_device = self.self_play_host_group()
            owned = group.hosts.spawn_procs(
                per_host={"gpus": group.gpus_per_host - first_device},
                name=proc_mesh_name,
                bootstrap=group.proc_bootstrap(),
            )
            return TrainingRoleProcs(owned, owned)
        except BaseException:
            await _stop_partial_meshes(
                () if owned is None else (owned,),
                stop_timeout_s,
                f"partially created {role.value} proc meshes",
            )
            raise

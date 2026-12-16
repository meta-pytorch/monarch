# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Training status poller actor."""

from __future__ import annotations

import asyncio
import logging
from typing import Generic, TypeVar

from monarch.actor import Accumulator, Actor, concurrent_endpoint

from ...validation import PositiveFloat
from ..monarch_private import UndeliverableMessageEnvelope
from .common import ActorStatus
from .mesh_rebind import is_dead_destination, TrainingMeshes
from .replay_buffer import ReplayStatus
from .self_play import SelfPlayStatus

StateT = TypeVar("StateT")

logger: logging.Logger = logging.getLogger(__name__)


class TrainingStatusPollerActor(Actor, Generic[StateT]):
    """Log aggregate role status in its own actor, outside the client failure domain.

    A poll failure fails at most this actor; the client then spawns a new
    poller. Each poller serves one fixed topology, and the client replaces it
    with the topology.
    """

    def __init__(
        self,
        meshes: TrainingMeshes[StateT],
        poll_interval_s: PositiveFloat,
        poll_timeout_s: PositiveFloat,
    ) -> None:
        """Bind a fixed topology and the polling interval and timeout."""

        self.meshes = meshes
        self.poll_interval_s = poll_interval_s
        self.poll_timeout_s = poll_timeout_s

    @concurrent_endpoint
    async def report_statuses(self) -> None:
        """Poll and log aggregate status until cancelled, sleeping between polling rounds."""

        while True:
            await self._poll_status_safely()
            await asyncio.sleep(self.poll_interval_s)

    def _handle_invalid_reference(
        self,
        message: UndeliverableMessageEnvelope,
    ) -> bool:
        """Ignore status requests to failed or stopped role actors.

        The poller sends only to role meshes, so this is a race with a role
        failure, which supervision reports to the client. Other invalid
        references remain errors; each poll keeps its timeout.
        """

        return is_dead_destination(message)

    async def _poll_status(self) -> None:
        """Collect one status per role concurrently, retaining per-source timeouts."""

        sources = (
            ("learner", self.meshes.learner.mesh.slice(learner=0).status.call_one()),
            (
                "replay",
                Accumulator(
                    self.meshes.replay_shards.mesh.status,
                    ReplayStatus(),
                    ReplayStatus.add,
                ).accumulate(),
            ),
            (
                "self_play",
                Accumulator(
                    self.meshes.self_play.mesh.status,
                    SelfPlayStatus(),
                    SelfPlayStatus.add,
                ).accumulate(),
            ),
        )
        results = await asyncio.gather(
            *(
                asyncio.wait_for(result, timeout=self.poll_timeout_s)
                for _, result in sources
            ),
            return_exceptions=True,
        )

        for (source_name, _), result in zip(sources, results, strict=True):
            if isinstance(result, BaseException):
                logger.warning(
                    f"training status poll failed source={source_name} error={result!r}"
                )
            elif isinstance(result, ActorStatus):
                logger.info(result.format())
            else:
                raise TypeError("status endpoint must return ActorStatus")

    async def _poll_status_safely(self) -> None:
        """Report ordinary polling failures without terminating the status loop."""

        try:
            await self._poll_status()
        except Exception as error:
            logger.warning(f"training status poll iteration failed error={error!r}")

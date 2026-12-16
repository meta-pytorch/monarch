# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Singleton process-mesh adapter for the learner batch benchmark."""

from __future__ import annotations

from monarch.actor import Actor, endpoint, ProcMesh

from ...trainer.benchmark import (
    LearnerPreflightConfig,
    LearnerPreflightReport,
    measure_learner_batches,
)


class LearnerPreflightActor(Actor):
    """Expose the actor-independent learner benchmark on one process."""

    @endpoint
    def measure_batches(self, config: LearnerPreflightConfig) -> LearnerPreflightReport:
        """Run the CUDA batch sweep; return completed trials or propagate failures."""

        return measure_learner_batches(config)


def run_learner_preflight(
    procs: ProcMesh,
    config: LearnerPreflightConfig,
) -> LearnerPreflightReport:
    """Spawn a preflight actor on a singleton process mesh and print its report.

    Reject larger meshes. Block on the actor result; caller owns process cleanup.
    """

    if procs.extent.nelements != 1:
        raise ValueError("learner preflight requires a singleton ProcMesh")

    actor = procs.spawn("learner_preflight", LearnerPreflightActor)
    report = actor.measure_batches.call_one(config).get()
    report.report()

    return report

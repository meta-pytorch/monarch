# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Process-mesh adapter for the self-play throughput benchmark."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace

import torch
from monarch.actor import Actor, current_rank, endpoint, ProcMesh

from ...self_play.benchmark import (
    GoodputBenchmarkConfig,
    GoodputBenchmarkResult,
    measure_goodput,
)


class SelfPlayGoodputActor(Actor):
    """Run independent standalone throughput cases on each assigned process rank."""

    @endpoint
    async def sweep(
        self,
        configs: Sequence[GoodputBenchmarkConfig],
    ) -> list[GoodputBenchmarkResult]:
        """Run cases sequentially, adding rank to seed and resolving bare CUDA device.

        Explicit devices remain unchanged. Return results in input order;
        initialization or benchmark failures abort the sweep and propagate.
        """

        rank = current_rank().rank
        results = []

        for config in configs:
            config = replace(config, seed=config.seed + rank)

            if config.device == "cuda":
                config = replace(
                    config,
                    device=f"cuda:{rank % torch.cuda.device_count()}",
                )

            results.append(await measure_goodput(config))

        return results


def run_goodput_sweep(
    procs: ProcMesh,
    configs: Sequence[GoodputBenchmarkConfig],
) -> tuple[GoodputBenchmarkResult, ...]:
    """Run every case on every process rank and print per-actor and fleet rates.

    Return results flattened by actor then case, not averaged across ranks.
    Block for all actors; caller owns process cleanup and actor errors propagate.
    """

    actor = procs.spawn("self_play_goodput", SelfPlayGoodputActor)
    result_mesh = actor.sweep.call(tuple(configs)).get()
    actor_results = tuple(result_mesh.values())

    for actor_index, results in enumerate(actor_results):
        print(f"[actor {actor_index}]", flush=True)

        for result in results:
            result.report()

    if len(actor_results) > 1:
        for config_index, config in enumerate(configs):
            totals = [results[config_index].total for results in actor_results]
            print(
                f"[fleet config {config_index}] game={config.game} "
                f"workers={len(totals)} "
                f"visits_per_s={sum(total.visits_completed_per_s for total in totals):.0f} "
                f"inference_items_per_s={sum(total.inference_items_per_s for total in totals):.0f} "
                f"per_worker_visits_per_s={sum(total.visits_completed_per_s for total in totals) / len(totals):.0f}",
                flush=True,
            )

    return tuple(result for results in actor_results for result in results)

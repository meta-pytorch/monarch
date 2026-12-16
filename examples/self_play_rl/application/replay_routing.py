# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Stable completed-game routing to replay actors."""

from __future__ import annotations

import hashlib

from ..samples import SampleGameId


def replay_actor_index(game_id: SampleGameId, actor_count: int) -> int:
    """Select a replay actor from the stable game identity.

    Repeated delivery selects the same actor while actor_count stays fixed.
    Restored replay identities reject retries after the actor count changes.
    """

    if actor_count <= 0:
        raise ValueError("replay requires at least one actor")

    digest = hashlib.blake2b(digest_size=8)

    for component in (
        game_id.run_id.encode("utf-8"),
        str(game_id.actor_rank).encode("ascii"),
        str(game_id.worker_index).encode("ascii"),
        str(game_id.episode_id).encode("ascii"),
    ):
        digest.update(len(component).to_bytes(8, "little"))
        digest.update(component)

    return int.from_bytes(digest.digest(), "little") % actor_count

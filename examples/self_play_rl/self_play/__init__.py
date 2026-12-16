# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Actor-independent model loading and native self-play initialization."""

from .engine import (
    create_predictor,
    open_engine,
    persist_snapshots,
    read_checkpoint,
    save_model,
    SelfPlayCheckpoint,
    SelfPlayPersistenceConfig,
    write_snapshot,
)

__all__ = [
    "SelfPlayCheckpoint",
    "SelfPlayPersistenceConfig",
    "create_predictor",
    "open_engine",
    "persist_snapshots",
    "read_checkpoint",
    "save_model",
    "write_snapshot",
]

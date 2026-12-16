# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Monarch application orchestration for self-play training."""

import importlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .config import (
        default_checkpoint_dir,
        IntSchedule,
        IntSchedulePoint,
        ReplayConfig,
        RunConfig,
        TrainingConfig,
    )

__all__ = [
    "default_checkpoint_dir",
    "IntSchedule",
    "IntSchedulePoint",
    "ReplayConfig",
    "RunConfig",
    "TrainingConfig",
]

_EXPORT_MODULES: dict[str, str] = dict.fromkeys(__all__, ".config")


def __getattr__(name: str) -> object:
    """Import the preset configuration names lazily; reject unknown names.

    Importing the package stays cheap: ``config`` and its PyTorch-dependent
    imports load only when a preset name is accessed. Unknown attributes raise
    AttributeError.
    """

    module_name = _EXPORT_MODULES.get(name)

    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    return getattr(importlib.import_module(module_name, __name__), name)

# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Check that `ValidatedDataclass` enforces each field constraint."""

from __future__ import annotations

import unittest
from dataclasses import dataclass, replace
from typing import Annotated, Any

from self_play_rl.validation import (
    AbsolutePathStr,
    NonEmpty,
    NonEmptyBytes,
    NonEmptyStr,
    NonNegativeFloat,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    UnitFloat,
    ValidatedDataclass,
)


@dataclass(frozen=True)
class _Config(ValidatedDataclass):
    """Hold one valid field for each constraint."""

    positive_int: PositiveInt = 1
    non_negative_int: NonNegativeInt = 0
    positive_float: PositiveFloat = 0.5
    non_negative_float: NonNegativeFloat = 0.0
    unit_float: UnitFloat = 1.0
    non_empty_str: NonEmptyStr = "name"
    non_empty_bytes: NonEmptyBytes = b"data"
    non_empty_tuple: Annotated[tuple[int, ...], NonEmpty] = (0,)
    absolute_path: AbsolutePathStr = "/tmp"


class ValidationTest(unittest.TestCase):
    def test_each_constraint(self) -> None:
        """Accept the valid defaults and reject one invalid value per field."""

        config = _Config()
        invalid: dict[str, Any] = {
            "positive_int": 0,
            "non_negative_int": -1,
            "positive_float": 0.0,
            "non_negative_float": -0.5,
            "unit_float": 1.5,
            "non_empty_str": "",
            "non_empty_bytes": b"",
            "non_empty_tuple": (),
            "absolute_path": "relative",
        }

        for name, value in invalid.items():
            with self.subTest(name), self.assertRaisesRegex(ValueError, name):
                replace(config, **{name: value})

# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Construction-time field constraints for in-memory configuration dataclasses.

Use ``ValidatedDataclass`` with the ``Annotated`` aliases here (``PositiveInt``,
``NonNegativeFloat``, ``AbsolutePathStr``, ...) for in-memory configs: every
construction and ``dataclasses.replace`` checks the constraints. Use
``msgspec.Struct`` for persisted records (checkpoints, replay manifests):
msgspec checks its ``Meta`` constraints when it decodes bytes, not when code
constructs a struct.
"""

from .validation import (
    AbsolutePathStr,
    NonEmpty,
    NonEmptyBytes,
    NonEmptyStr,
    NonNegativeFloat,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    UnitFloat,
    validate_dataclass_fields,
    ValidatedDataclass,
)

__all__ = [
    "AbsolutePathStr",
    "NonEmptyStr",
    "NonEmpty",
    "NonEmptyBytes",
    "NonNegativeFloat",
    "NonNegativeInt",
    "PositiveFloat",
    "PositiveInt",
    "UnitFloat",
    "ValidatedDataclass",
    "validate_dataclass_fields",
]

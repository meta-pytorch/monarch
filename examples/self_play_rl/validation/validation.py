# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import fields
from functools import cache
from inspect import get_annotations
from pathlib import Path
from types import UnionType
from typing import Annotated, Any, cast, get_args, get_origin, Union


class _Constraint:
    """An Annotated-field constraint with a predicate and error requirement."""

    def __init__(self, invalid: Callable[[object], bool], requirement: str) -> None:
        """Store a predicate that returns True for invalid values and its message."""

        self.invalid = invalid
        self.requirement = requirement

    def validate(self, value: object, name: str) -> None:
        """Raise ValueError for a rejected value, including its qualified field name."""

        if self.invalid(value):
            raise ValueError(f"{name} must be {self.requirement}")


def _number(value: object) -> int | float:
    """Return an int or float unchanged; raise TypeError for other types."""

    if not isinstance(value, (int, float)):
        raise TypeError(f"constraint expected a number, got {type(value).__name__}")

    return value


_POSITIVE = _Constraint(
    lambda value: not math.isfinite(_number(value)) or _number(value) <= 0,
    "positive and finite",
)
_NON_NEGATIVE = _Constraint(
    lambda value: not math.isfinite(_number(value)) or _number(value) < 0,
    "non-negative and finite",
)
_UNIT_INTERVAL = _Constraint(
    lambda value: not 0.0 <= _number(value) <= 1.0,
    "within [0.0, 1.0]",
)
NonEmpty = _Constraint(lambda value: not value, "non-empty")
_ABSOLUTE_PATH = _Constraint(
    lambda value: not Path(cast(str, value)).is_absolute(),
    "an absolute path",
)

PositiveInt = Annotated[int, _POSITIVE]
NonNegativeInt = Annotated[int, _NON_NEGATIVE]
PositiveFloat = Annotated[float, _POSITIVE]
NonNegativeFloat = Annotated[float, _NON_NEGATIVE]
UnitFloat = Annotated[float, _UNIT_INTERVAL]
NonEmptyStr = Annotated[str, NonEmpty]
NonEmptyBytes = Annotated[bytes, NonEmpty]
AbsolutePathStr = Annotated[str, _ABSOLUTE_PATH]

_Validator = Callable[[object, str], None]


def _annotation_validator(annotation: object) -> _Validator | None:
    """Compile declared constraints, including container elements and optional fields.

    Plain annotations do not trigger runtime type checks. Union constraints are
    combined; use unions only for alternatives with the same constraints or None.
    Constraints inside generics other than tuple, list, Sequence, dict, Mapping,
    and unions (for example set[PositiveInt]) raise TypeError.
    """

    validators: list[_Validator] = []
    origin = get_origin(annotation)

    if origin is Annotated:
        base_type, *metadata = get_args(annotation)
        validators.extend(
            item.validate for item in metadata if isinstance(item, _Constraint)
        )
        child = _annotation_validator(base_type)
    elif origin in (tuple, list, Sequence, dict, Mapping):
        child = _container_validator(annotation)
    else:
        children = tuple(
            validator
            for argument in get_args(annotation)
            if (validator := _annotation_validator(argument)) is not None
        )

        if children and origin not in (Union, UnionType):
            raise TypeError(f"constraints are not supported inside {annotation!r}")

        child = _combine_validators(children) if children else None

    if child is not None:
        validators.append(child)

    if not validators:
        return None

    combined = _combine_validators(tuple(validators))
    allows_none = _annotation_allows_none(annotation)

    def validate(value: object, name: str) -> None:
        """Skip allowed None values and apply this field's compiled constraints."""

        if value is None:
            if allows_none:
                return

            raise ValueError(f"{name} must not be None")

        combined(value, name)

    return validate


def _combine_validators(validators: tuple[_Validator, ...]) -> _Validator:
    """Apply validators in declaration order without changing the value."""

    def validate(value: object, name: str) -> None:
        """Run every constraint with the same field path."""

        for validator in validators:
            validator(value, name)

    return validate


def _container_validator(annotation: object) -> _Validator | None:
    """Compile element constraints for sequences and key/value constraints for mappings.

    Fixed-length tuples apply each position's constraints to the element at that
    position without checking the length; other sequences, including
    tuple[X, ...], apply the element type's constraints to every element.
    """

    arguments = get_args(annotation)
    validators = tuple(
        _annotation_validator(argument)
        for argument in arguments
        if argument is not Ellipsis
    )

    if not any(validators):
        return None

    origin = get_origin(annotation)
    is_mapping = origin in (dict, Mapping)
    is_fixed_tuple = origin is tuple and Ellipsis not in arguments

    def validate(value: object, name: str) -> None:
        """Validate declared element constraints and include indices in errors."""

        if is_mapping:
            for key, item in cast(Mapping[object, object], value).items():
                if validators[0] is not None:
                    validators[0](key, f"{name} key")

                if validators[1] is not None:
                    validators[1](item, f"{name}[{key!r}]")
        elif is_fixed_tuple:
            for index, (validator, item) in enumerate(
                zip(validators, cast(tuple[object, ...], value))
            ):
                if validator is not None:
                    validator(item, f"{name}[{index}]")
        else:
            validator = validators[0]

            if validator is not None:
                for index, item in enumerate(cast(Sequence[object], value)):
                    validator(item, f"{name}[{index}]")

    return validate


def _annotation_allows_none(annotation: object) -> bool:
    """Check whether the annotation, after removing Annotated, includes None."""

    if get_origin(annotation) is Annotated:
        annotation = get_args(annotation)[0]

    return type(None) in get_args(annotation)


@cache
def _dataclass_validators(cls: type) -> tuple[tuple[str, _Validator], ...]:
    """Resolve field annotations once per class; skip derived init=False fields."""

    annotations = {
        name: annotation
        for base in reversed(cls.__mro__)
        for name, annotation in get_annotations(base, eval_str=True).items()
    }

    return tuple(
        (config_field.name, validator)
        for config_field in fields(cast(Any, cls))
        if config_field.init
        and (validator := _annotation_validator(annotations[config_field.name]))
        is not None
    )


def validate_dataclass_fields(value: object, prefix: str = "") -> None:
    """Validate a dataclass's Annotated field constraints without modifying it.

    Optional None fields are skipped. Other invalid values raise ValueError
    with prefix plus field name; incompatible numeric types raise TypeError.
    This validates constraint metadata, not general Python type annotations.
    """

    for name, validator in _dataclass_validators(type(value)):
        validator(getattr(value, name), f"{prefix}{name}")


class ValidatedDataclass:
    """Validate Annotated fields after dataclass construction without copying values.

    Constraints can appear on fields, sequence elements, or mapping keys/values.
    Optional None values are skipped. Subclasses with a custom __post_init__ must
    call super().__post_init__ before checking relationships or deriving fields.
    Ordinary type annotations do not cause runtime type checks.
    """

    _validation_prefix = ""

    def __post_init__(self) -> None:
        """Apply cached field constraints to newly constructed instances."""

        validate_dataclass_fields(self, prefix=self._validation_prefix)

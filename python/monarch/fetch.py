# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

# pyre-unsafe
"""
This is a utility file for fetching a shard of a tensor from remote.
"""

from typing import cast, TypeVar

from monarch.actor import Future
from monarch.common.device_mesh import no_mesh
from monarch.common.remote import call_on_shard_and_fetch, remote_identity

T = TypeVar("T")


def fetch_shard(
    obj: T, shard: dict[str, int] | None = None, **kwargs: int
) -> Future[T]:
    """Retrieve one shard of each tensor in ``obj`` from the current device mesh.

    All tensors in ``obj`` will be fetched to the CPU device.

    Args:
        obj: A pytree containing the tensors to fetch.
        shard: A dictionary from mesh dimension name to coordinate of the
            shard. If None, this will fetch from coordinate 0 for all
            dimensions (useful after all_reduce/all_gather).
        **kwargs: Additional keyword arguments are added as entries to the
            shard dictionary.
    """
    if kwargs:
        if shard is None:
            shard = {}
        shard.update(kwargs)

    # pyrefly: ignore [bad-argument-type]
    return cast("Future[T]", call_on_shard_and_fetch(remote_identity, obj, shard=shard))


def show(obj: T, shard: dict[str, int] | None = None, **kwargs: int) -> object:
    v = inspect(obj, shard=shard, **kwargs)
    # pyre-ignore
    from torchshow import show  # @manual

    with no_mesh.activate():
        return show(v)


def inspect(obj: T, shard: dict[str, int] | None = None, **kwargs: int) -> T:
    return fetch_shard(obj, shard=shard, **kwargs).result()

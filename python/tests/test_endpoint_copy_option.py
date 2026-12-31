# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from typing import Any

from monarch.actor import Actor, concurrent_endpoint, endpoint, this_proc


class CopyOptionActor(Actor):
    @endpoint
    def default(self, x: Any) -> Any:
        return x

    @endpoint(copy=False)
    def no_copy(self, x: Any) -> Any:
        return x

    @endpoint(copy=False)
    def echo_id(self, x: Any) -> int:
        return id(x)


class ConcurrentCopyOptionActor(Actor):
    @concurrent_endpoint(copy=False)
    async def no_copy(self, x: Any) -> Any:
        return x


def test_copy_option_is_stored_on_the_endpoint() -> None:
    assert CopyOptionActor.default._copy is True
    assert CopyOptionActor.no_copy._copy is False
    assert ConcurrentCopyOptionActor.no_copy._copy is False


async def test_copy_false_is_a_no_op_for_now() -> None:
    actor = this_proc().spawn("copy_option", CopyOptionActor)
    obj = [1]
    # Until copy=False is implemented, arguments are still copied.
    assert await actor.echo_id.call_one(obj) != id(obj)
    result = await actor.no_copy.call_one(obj)
    assert result == obj
    assert id(result) != id(obj)


async def test_concurrent_endpoint_copy_false_is_a_no_op_for_now() -> None:
    actor = this_proc().spawn("concurrent_copy_option", ConcurrentCopyOptionActor)
    obj = [1]
    result = await actor.no_copy.call_one(obj)
    assert result == obj
    assert id(result) != id(obj)

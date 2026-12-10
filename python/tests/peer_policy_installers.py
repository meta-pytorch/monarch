# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""
Peer policy installers for ``test_peer_policy.py``, named through
``MONARCH_TLS_PEER_POLICY``. They live in a module of their own so the test's
subprocesses import them under the same name.
"""

calls = 0


def admits(chain: list[bytes], ctx: dict[str, str]) -> bool:
    return True


def returns_admits() -> object:
    global calls
    calls += 1
    return admits


def returns_none() -> None:
    global calls
    calls += 1
    return None


def raises() -> object:
    global calls
    calls += 1
    raise RuntimeError("the ACLs didn't load")


def returns_a_non_callable() -> object:
    global calls
    calls += 1
    return 42

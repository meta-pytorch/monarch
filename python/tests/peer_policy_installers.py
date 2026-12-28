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

import os
import threading
import time
from pathlib import Path

calls = 0
# Set once ``blocks_until_released`` is running.
entered = threading.Event()
# Lets ``blocks_until_released`` return.
released = threading.Event()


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


def exits() -> object:
    global calls
    calls += 1
    raise SystemExit(3)


def refuses(chain: list[bytes], ctx: dict[str, str]) -> bool:
    return False


class Unprintable(Exception):
    """An exception whose text can't be formatted."""

    def __repr__(self) -> str:
        raise ValueError("can't format")

    __str__ = __repr__


class UnprintableExit(BaseException):
    """An interruption whose text can't be formatted."""

    def __repr__(self) -> str:
        raise ValueError("can't format")

    __str__ = __repr__


def raises_unprintably() -> object:
    global calls
    calls += 1
    raise Unprintable()


def exits_unprintably() -> object:
    global calls
    calls += 1
    raise UnprintableExit()


def blocks_until_released() -> object:
    global calls
    calls += 1
    entered.set()
    if not released.wait(30):
        raise TimeoutError("the test never released the installer")
    return admits


def sleeps() -> object:
    """Record that setup began, then outlast the test's spawn deadlines.

    ``PEER_POLICY_TEST_STARTED`` names the file that receives this
    process's PID.
    """
    global calls
    calls += 1
    Path(os.environ["PEER_POLICY_TEST_STARTED"]).write_text(str(os.getpid()))
    time.sleep(600)
    return admits


def waits_for_release() -> object:
    """Record that setup began, then return only once the test allows it.

    ``PEER_POLICY_TEST_STARTED`` names the file that receives this process's
    PID. The installer returns once the file ``PEER_POLICY_TEST_RELEASE``
    names exists, and first writes ``PEER_POLICY_TEST_RETURNED``'s file.
    """
    global calls
    calls += 1
    Path(os.environ["PEER_POLICY_TEST_STARTED"]).write_text(str(os.getpid()))
    release = Path(os.environ["PEER_POLICY_TEST_RELEASE"])
    deadline = time.monotonic() + 300
    while not release.exists():
        if time.monotonic() > deadline:
            raise TimeoutError("the test never released the installer")
        time.sleep(0.05)
    Path(os.environ["PEER_POLICY_TEST_RETURNED"]).write_text("returned")
    return admits

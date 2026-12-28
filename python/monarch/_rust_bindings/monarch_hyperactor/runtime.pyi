# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

# pyre-strict

"""
Type hints for the runtime module.
"""

def _is_in_tokio_runtime() -> bool:
    """Return whether the current thread has entered a Tokio runtime context."""
    ...

def sleep_indefinitely_for_unit_tests() -> None:
    """
    A test function that sleeps indefinitely in a loop.
    This is used for testing signal handling in signal_safe_block_on.
    The function will sleep forever until interrupted by a signal.

    Raises:
        KeyboardInterrupt: When interrupted by a signal like SIGINT
    """
    ...

def _wait_on_event_for_exit_test(entered: object, release: object) -> None:
    """Block inside a PyO3 call for the interpreter-exit regression test."""
    ...

def _get_gil_on_control_plane() -> int:
    """
    Number of unsanctioned GIL acquisitions seen on the control-plane runtime.
    For tests.
    """
    ...

def _reset_gil_on_control_plane() -> None:
    """
    Reset the unsanctioned control-plane GIL counter to zero. For tests.
    """
    ...

def _force_unsanctioned_gil_on_control_plane() -> None:
    """
    Force one unsanctioned control-plane GIL acquisition and count it. For the
    negative fitness test.
    """
    ...

def _data_plane_shutdown_started() -> bool:
    """Whether data-plane shutdown has begun in this process. For tests."""
    ...

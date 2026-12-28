# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

# pyre-strict

"""
This is the main function for the boostrapping a new Proc.
"""

import asyncio
import multiprocessing
import os
import platform
import sys


# Import torch to avoid import-time races if a spawned actor tries to import torch.
try:
    import monarch._rust_bindings  # @manual  # noqa: F401
except ImportError:
    try:
        import torch  # @manual  # noqa: F401
    except ImportError:
        pass
    import monarch._rust_bindings  # @manual  # noqa: F401

from monarch._src.actor.peer_policy import ensure_peer_policy_installed

# Proc bootstrap invariants:
#
# PI-6 (bootstrap-marker): `PEER_POLICY_BOOTSTRAP` is true for a module whose
#   `main()` installs the peer policy before native proc bootstrap (PI-5 in
#   `peer_policy.py`). Importing the module to read it runs neither `main()`
#   nor an installer.
# PI-7 (setup-then-exit): once `main()`'s policy setup returns, a proc whose
#   spawning host has exited ends. Native bootstrap's readiness callback fails
#   within the message delivery timeout, and the error escapes `main()`.
#   Nothing ends the proc while setup runs, and setup has no time bound.
PEER_POLICY_BOOTSTRAP: bool = True


async def main() -> None:
    # PI-5 in peer_policy.py.
    ensure_peer_policy_installed()
    from monarch._rust_bindings.monarch_hyperactor.bootstrap import bootstrap_main

    # Forks from this proc's actor code follow WF-1 to WF-5 in bootstrap.py.
    # This will return when the process is done, and we can exit this script.
    # That will run Py_FinalizeEx which has to be done in the main thread after
    # all other threads have exited.
    # pyre-ignore[12]: bootstrap_main is async but imported from Rust bindings
    exit_code = await bootstrap_main()
    sys.exit(exit_code)


def invoke_main() -> None:
    try:
        # if this is invoked with the stdout piped somewhere, then print
        # changes its buffering behavior. So we default to the standard
        # behavior of std out as if it were a terminal.
        # pyrefly: ignore [missing-attribute]
        sys.stdout.reconfigure(line_buffering=True)
        # pyrefly: ignore [unknown-name]
        global bootstrap_main

        # TODO: figure out what from worker_main.py we should reproduce here.

        from monarch._src.actor.telemetry import TracingForwarder  # noqa

        if os.environ.get("MONARCH_ERROR_DURING_BOOTSTRAP_FOR_TESTING") == "1":
            raise RuntimeError("Error during bootstrap for testing")

        # forward logs to rust tracing. Defaults to on.
        if os.environ.get("MONARCH_PYTHON_LOG_TRACING", "1") == "1":
            # we can stream python logs now; no need to forward them to rust processes
            pass
            # install opentelemetry tracing

        from monarch._src.actor.debugger.breakpoint import remote_breakpointhook

        sys.breakpointhook = remote_breakpointhook
    except Exception as e:
        bootstrap_err = RuntimeError(
            f"Failed to bootstrap proc due to: {e}\nMake sure your proc bootstrap command is correct. "
            f"Provided command:\n{' '.join([sys.executable, *sys.argv])}."
        )
        raise bootstrap_err from e

    # Start an event loop for PythonActors to use.
    asyncio.run(main())


if __name__ == "__main__":
    # Ensure that processes started via `multiprocessing` are spawned, not forked.
    # forking is a terrible default, see: https://github.com/python/cpython/issues/84559
    # forkserver is mostly as safe as spawn because it forks from a special process
    # without threads, but it's much faster than spawn.
    if platform.system() == "Linux":
        multiprocessing.set_start_method("forkserver", force=True)
    else:
        multiprocessing.set_start_method("spawn", force=True)
    invoke_main()  # pragma: no cover

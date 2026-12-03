# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from pathlib import Path
from typing import List, Literal, Optional, Union

PrivateKey = Union[bytes, Path, None]
CA = Union[bytes, Path, Literal["trust_all_connections"]]

from monarch._rust_bindings.monarch_hyperactor.context import Instance
from monarch._rust_bindings.monarch_hyperactor.handle import Handle
from monarch._rust_bindings.monarch_hyperactor.host_mesh import HostMesh

def bootstrap_main() -> int:
    """Bootstrap a proc. Returns an exit code that should be used to exit the process
    with sys.exit()."""
    ...

class AttachFailure:
    """One host that `attach_to_workers` failed to attach."""

    def __init__(
        self, host: str, address: str, phase: str, timed_out: bool, reason: str, /
    ) -> None: ...
    @property
    def host(self) -> str:
        """The host's channel address, as the error message prints it."""
        ...
    @property
    def address(self) -> str:
        """The host's service proc address, which keeps any `Via` route."""
        ...
    @property
    def phase(self) -> str:
        """The step that failed: `"pairing"` or `"configuration"`."""
        ...
    @property
    def timed_out(self) -> bool:
        """Whether the host failed by not answering in time."""
        ...
    @property
    def reason(self) -> str:
        """Why the host failed."""
        ...

class AttachError(RuntimeError):
    """Raised by `attach_to_workers` when pairing or the configuration push
    fails on any host. Its message has one line per failed host, starting with
    the host's channel address, and `failures` names each failed host. A host
    that refuses to pair, because it isn't offered or is shutting down, didn't
    time out. Failures before pairing, such as an address future that raises,
    an address that doesn't parse, or a failed discovery, raise what they
    raise today."""

    def __init__(self, message: str, failures: List[AttachFailure], /) -> None: ...
    @property
    def failures(self) -> List[AttachFailure]:
        """One entry per failed host."""
        ...

def start_worker_loop_forever(address: str) -> Handle[None]: ...
def start_worker_loop_until_shutdown(address: str) -> Handle[None]: ...
def attach_to_workers(
    instance: Instance,
    workers: List[str | Handle[str]],
    name: Optional[str] = None,
) -> Handle[HostMesh]:
    """Create a host mesh by connecting to existing Monarch worker servers.

    Worker addresses may be strings or Handles that supply strings later.
    The returned Handle supplies the native HostMesh once attachment finishes:
    it pairs with each worker's host agent through token join, then pushes the
    caller's configuration. This does not start the worker servers or spawn
    user procs.
    """
    ...

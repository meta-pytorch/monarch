# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Opt-in pass-by-reference for endpoint calls between actors in one process.

An endpoint declared with `@endpoint(pass_by_reference=True)` skips pickling
its arguments and its return value when the caller and the callee run in the
same process. Instead of the object itself, the pickled payload carries a small
token that names an entry in a process-local table. Unpickling the token looks
the object up and returns the original object, so both sides see the same
object (same `id()`). Because the token resolves through `__reduce__`, this
works with every unpickler Monarch uses, including the reply path in Rust, and
needs no change to the Rust bindings.

When the destination actors are not all in the current process, or locality
cannot be proven (for example while a proc mesh is still being created), the
call falls back to ordinary pickling.
"""

from __future__ import annotations

import contextvars
import itertools
import os
import re
import threading
import uuid
from typing import Any, Dict, Iterable, List, Optional, Tuple

# Marks a signature whose endpoint was declared with pass_by_reference=True.
# The signature object travels from the actor class to the endpoint, so the
# flag reaches message creation without changing the Rust endpoint type.
PASS_BY_REFERENCE_ATTR = "_monarch_pass_by_reference"

# Identifies this process incarnation. A token carries the pid and epoch of the
# process that created it, so a token that reaches another process (or a fork
# of this one) fails clearly instead of resolving to an unrelated object.
_EPOCH = uuid.uuid4().hex
_OWNER_PID = os.getpid()

_lock = threading.Lock()
_ids = itertools.count()
# token id -> [object, remaining resolutions]
_table: Dict[int, List[Any]] = {}

# "one" when the current send targets a single actor (call_one, choose),
# "all" when it targets every actor of the mesh.
_recipient_selection: contextvars.ContextVar[str] = contextvars.ContextVar(
    "monarch_pass_by_reference_selection", default="all"
)

_PROC_ID_RE = re.compile(r"proc_id: <'[^']*' (.*?)>, create_rank")


class _RefToken:
    """Placeholder that pickles as a call to `_resolve_ref`."""

    __slots__ = ("epoch", "pid", "token_id")

    def __init__(self, pid: int, epoch: str, token_id: int) -> None:
        self.pid = pid
        self.epoch = epoch
        self.token_id = token_id

    def __reduce__(self) -> Tuple[Any, Tuple[int, str, int]]:
        return (_resolve_ref, (self.pid, self.epoch, self.token_id))


def _resolve_ref(pid: int, epoch: str, token_id: int) -> Any:
    if pid != os.getpid() or epoch != _EPOCH:
        raise RuntimeError(
            "a pass-by-reference token created in another process cannot be "
            "resolved here; pass-by-reference only works within one process"
        )
    with _lock:
        entry = _table.get(token_id)
        if entry is None:
            raise RuntimeError(
                "pass-by-reference token "
                f"{token_id} is no longer available in this process"
            )
        entry[1] -= 1
        obj = entry[0]
        if entry[1] <= 0:
            del _table[token_id]
        return obj


def _store(obj: Any, refs: int) -> _RefToken:
    token_id = next(_ids)
    with _lock:
        _table[token_id] = [obj, max(1, refs)]
    return _RefToken(os.getpid(), _EPOCH, token_id)


def _release(tokens: Iterable[_RefToken]) -> None:
    with _lock:
        for token in tokens:
            _table.pop(token.token_id, None)


def registry_size() -> int:
    """Number of objects currently held for pass-by-reference delivery."""
    with _lock:
        return len(_table)


class _MarkedSignature:
    """A signature tagged as belonging to a pass-by-reference endpoint.

    `inspect.Signature` does not allow extra attributes, so the endpoint's
    signature is wrapped. Attribute access is forwarded, so argument checking
    (`signature.bind(...)`) behaves exactly as before.
    """

    __slots__ = ("_signature",)

    def __init__(self, signature: Any) -> None:
        object.__setattr__(self, "_signature", signature)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._signature, name)


def signature_passes_by_reference(signature: Any) -> bool:
    return isinstance(signature, _MarkedSignature)


def mark_signature(signature: Any) -> Any:
    """Return a signature that `signature_passes_by_reference` recognizes."""
    if isinstance(signature, _MarkedSignature):
        return signature
    return _MarkedSignature(signature)


def _current_proc_id() -> Optional[str]:
    from monarch._src.actor.actor_mesh import context

    return context().actor_instance.proc_id


def destination_procs_in_current_process(proc_mesh: Any) -> Optional[int]:
    """Return the number of procs in `proc_mesh` if every one of them is the
    current process, otherwise `None`.

    `proc_mesh` is the proc mesh the actor mesh was spawned on. A sliced actor
    mesh keeps its parent's proc mesh, so requiring every proc of that mesh to
    be the current process is conservative: a slice is only treated as local
    when the whole parent mesh is local. A proc mesh that is still being
    created, or anything unexpected, returns `None`.
    """
    if proc_mesh is None:
        return None
    try:
        handle = proc_mesh._proc_mesh
        resolved = handle.poll()
        if resolved is None:
            # Still being created. The current process's own proc mesh is the
            # one object we can prove local without inspecting it.
            from monarch._src.actor.actor_mesh import context

            if proc_mesh is context().actor_instance.proc:
                return 1
            return None
        proc_ids = _PROC_ID_RE.findall(repr(resolved))
        if not proc_ids:
            return None
        current = _current_proc_id()
        if current is None or any(pid != current for pid in proc_ids):
            return None
        return len(proc_ids)
    except Exception:
        return None


def caller_is_current_process(response_port: Any) -> bool:
    """Whether the actor that expects this reply runs in the current process."""
    if type(response_port).__name__ != "Port":
        # DroppingPort has no caller; LocalPort hands the object over directly.
        return False
    try:
        # port_id is a PortId object; its string form is the address.
        port_id = str(response_port._port_ref.port_id)
        current = _current_proc_id()
    except Exception:
        return False
    if not current:
        return False
    # A proc id looks like "local<abc>@ipc://@xyz". A port id puts the port
    # index before the location: "client.local<abc>:1@ipc://@xyz".
    proc_name, sep, location = current.partition("@")
    if not sep:
        return False
    return port_id.endswith("@" + location) and f".{proc_name}:" in port_id


def reference_arguments(
    signature: Any,
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    proc_mesh: Any,
) -> Optional[Tuple[Tuple[Any, ...], Dict[str, Any], List[_RefToken]]]:
    """Replace arguments with tokens when the endpoint opts in and every
    destination proc is the current process. Returns `None` when the call
    should be pickled normally."""
    if not signature_passes_by_reference(signature):
        return None
    local_procs = destination_procs_in_current_process(proc_mesh)
    if local_procs is None:
        return None
    # Each destination actor unpickles the payload once. A send to one chosen
    # actor resolves each token once, whatever the mesh size.
    refs = 1 if _recipient_selection.get() == "one" else local_procs
    tokens: List[_RefToken] = []

    def wrap(value: Any) -> _RefToken:
        token = _store(value, refs)
        tokens.append(token)
        return token

    new_args = tuple(wrap(a) for a in args)
    new_kwargs = {k: wrap(v) for k, v in kwargs.items()}
    return new_args, new_kwargs, tokens


def reference_reply(result: Any) -> Any:
    """Store a reply and return a token that resolves to it once."""
    return _store(result, 1)


def install_selection_tracking() -> None:
    """Record, for the duration of each endpoint send, whether it targets one
    actor or all of them, so token reference counts match the deliveries."""
    from monarch._rust_bindings.monarch_hyperactor.endpoint import ActorEndpoint

    if getattr(ActorEndpoint, "_monarch_selection_tracking", False):
        return

    def wrap(original: Any, selection: Optional[str]) -> Any:
        def method(self: Any, *args: Any, **kwargs: Any) -> Any:
            if selection is None:
                # ActorEndpoint._send(args, kwargs, port, selection)
                sel = args[3] if len(args) > 3 else kwargs.get("selection", "all")
                value = "one" if sel == "choose" else "all"
            else:
                value = selection
            token = _recipient_selection.set(value)
            try:
                return original(self, *args, **kwargs)
            finally:
                _recipient_selection.reset(token)

        return method

    try:
        for name, selection in (
            ("call_one", "one"),
            ("choose", "one"),
            ("call", "all"),
            ("broadcast", "all"),
            ("stream", "all"),
            ("_send", None),
        ):
            setattr(ActorEndpoint, name, wrap(getattr(ActorEndpoint, name), selection))
        ActorEndpoint._monarch_selection_tracking = True
    except (AttributeError, TypeError):
        # Without tracking, sends count as "all", which is correct for
        # call, broadcast and stream and for single-actor meshes.
        pass


class ReferencePort:
    """Response port wrapper for explicit-port endpoints that pass by reference.

    Values sent through `send` are stored in the process-local table and sent
    as tokens, so a caller in the same process receives the original object.
    Everything else, including `exception`, is forwarded to the wrapped port.
    """

    def __init__(self, port: Any) -> None:
        self._port = port

    def send(self, obj: Any) -> Any:
        return self._port.send(reference_reply(obj))

    def __getattr__(self, name: str) -> Any:
        return getattr(self._port, name)

# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

import collections.abc as abc
import io
import linecache
import pickle
import sys
import traceback
import types
from collections import ChainMap
from contextlib import ExitStack
from dataclasses import dataclass
from typing import Any, Callable, cast, Iterable, Iterator, List, Tuple

import cloudpickle
from monarch._rust_bindings.monarch_hyperactor.buffers import Buffer, FrozenBuffer
from monarch._rust_bindings.monarch_hyperactor.pickle import pop_mesh_reference


class RemoteException(Exception):
    """A remote exception that could not be serialized or reconstructed.

    ``type_name`` and ``message`` describe the original exception. Its cause
    and context links are retained even when its Python type is unavailable.
    Serializable instance attributes and ``errorTraits`` are retained too.
    """

    def __init__(self, type_name: str, message: str) -> None:
        super().__init__(type_name, message)
        self.type_name = type_name
        self.message = message

    def __str__(self) -> str:
        return f"{self.type_name}: {self.message}"


@dataclass(frozen=True)
class _TracebackFrame:
    filename: str
    name: str
    qualname: str
    lineno: int
    line: str


@dataclass(frozen=True)
class _ExceptionAttribute:
    data: bytes | None
    type_name: str
    representation: str

    def restore(self) -> Any:
        if self.data is not None:
            try:
                # @lint-ignore PYTHONPICKLEISBAD
                return cloudpickle.loads(self.data)
            except Exception:
                pass
        return self


def _capture_attributes(exception: BaseException) -> dict[str, _ExceptionAttribute]:
    attributes = dict(exception.__dict__)
    try:
        traits = getattr(exception, "errorTraits", None)
    except Exception:
        traits = None
    if isinstance(traits, dict):
        attributes["errorTraits"] = traits
    result = {}
    for name, value in attributes.items():
        try:
            # @lint-ignore PYTHONPICKLEISBAD
            data = cloudpickle.dumps(value)
        except Exception:
            data = None
        try:
            representation = repr(value)
        except Exception:
            representation = "<attribute repr() failed>"
        result[name] = _ExceptionAttribute(
            data, f"{type(value).__module__}.{type(value).__qualname__}", representation
        )
    return result


def _capture_traceback(tb: types.TracebackType | None) -> tuple[_TracebackFrame, ...]:
    if tb is None:
        return ()
    frames = []
    for (frame, lineno), summary in zip(
        traceback.walk_tb(tb), traceback.extract_tb(tb)
    ):
        frames.append(
            _TracebackFrame(
                frame.f_code.co_filename,
                frame.f_code.co_name,
                frame.f_code.co_qualname,
                lineno,
                summary.line or "",
            )
        )
    return tuple(frames)


_remote_source: dict[str, list[str]] = {}


def _cache_traceback_source(frame: _TracebackFrame) -> None:
    if not frame.line:
        return
    lines = linecache.getlines(frame.filename)
    if lines and lines is not _remote_source.get(frame.filename):
        return
    if not lines:
        lines = []
        _remote_source[frame.filename] = lines
    lines.extend(["\n"] * max(0, frame.lineno - len(lines)))
    lines[frame.lineno - 1] = frame.line + "\n"
    linecache.cache[frame.filename] = (
        sum(map(len, lines)),
        None,
        lines,
        frame.filename,
    )


def _frame_template() -> Iterator[None]:
    yield None


def _restore_traceback(
    frames: tuple[_TracebackFrame, ...],
) -> types.TracebackType | None:
    tb = None
    for snapshot in reversed(frames):
        _cache_traceback_source(snapshot)
        code = _frame_template.__code__.replace(
            co_filename=snapshot.filename,
            co_name=snapshot.name,
            co_qualname=snapshot.qualname,
        )
        # An unstarted generator has no caller frame and no local variables.
        generator = cast(
            types.GeneratorType, types.FunctionType(code, {"__builtins__": {}})()
        )
        frame = generator.gi_frame
        assert frame is not None
        frame.f_globals.clear()
        # The replacement code has no meaningful instruction/source columns.
        tb = types.TracebackType(tb, frame, -1, snapshot.lineno)
    return tb


def _restore_exception(
    data: bytes | None,
    type_name: str,
    message: str,
    frames: tuple[_TracebackFrame, ...],
    notes: list[str] | None,
    attributes: dict[str, _ExceptionAttribute],
    constructed: bool = False,
) -> BaseException:
    exception = None
    if data is not None:
        try:
            # These bytes are part of the trusted actor-message pickle.
            # @lint-ignore PYTHONPICKLEISBAD
            restored = cloudpickle.loads(data)
            if isinstance(restored, BaseException):
                exception = restored
        except Exception:
            # User exception constructors and __setstate__ can reject pickle's
            # arguments. Keep the remote failure, rather than that new error.
            pass
    restored_attributes = {name: value.restore() for name, value in attributes.items()}
    if exception is None:
        exception = RemoteException(type_name, message)
        exception.__dict__.update(restored_attributes)
        exception.type_name = type_name
        exception.message = message
    elif constructed:
        exception.__dict__.update(restored_attributes)
    exception.__traceback__ = _restore_traceback(frames)
    exception.__dict__["remote_traceback"] = bool(frames)
    if notes is not None:
        exception.__notes__ = list(notes)
    return exception


def _restore_exception_links(
    exception: BaseException,
    state: tuple[BaseException | None, BaseException | None, bool],
) -> None:
    exception.__cause__, exception.__context__, exception.__suppress_context__ = state


class _Constructed:
    """Pickles as a call of ``cls`` with ``args``."""

    def __init__(self, cls: type, args: tuple[Any, ...]) -> None:
        self.cls = cls
        self.args = args

    def __reduce__(self) -> Tuple[Any, Tuple[Any, ...]]:
        return (self.cls, self.args)


class _ExceptionPickler(cloudpickle.Pickler):
    def _dumps(self, obj: Any, exception: BaseException | None) -> bytes:
        """Pickle ``obj`` like this pickler, but ``exception`` ordinarily."""
        f = io.BytesIO()
        _NestedPickler(f, exception).dump(obj)
        return f.getvalue()

    def _dump_exception(self, exception: BaseException) -> tuple[bytes | None, bool]:
        """Pickle ``exception`` without its links, which the caller pickles.

        Exceptions that it holds, such as an exception group's members, keep
        their own links and tracebacks. If the whole exception does not
        pickle, pickle a call of its class with its ``args`` instead; ``True``
        marks that case, whose attributes the receiver restores separately.
        """
        try:
            return self._dumps(exception, exception), False
        except Exception:
            pass
        try:
            return self._dumps(
                _Constructed(type(exception), exception.args), None
            ), True
        except Exception:
            return None, False

    def reducer_override(self, obj: Any) -> Any:
        if not isinstance(obj, BaseException):
            return super().reducer_override(obj)
        frames = _capture_traceback(obj.__traceback__)
        notes = obj.__dict__.get("__notes__")
        data, constructed = self._dump_exception(obj)
        attributes = _capture_attributes(obj)
        try:
            message = str(obj)
        except Exception:
            message = "<exception str() failed>"
        return (
            _restore_exception,
            (
                data,
                f"{type(obj).__module__}.{type(obj).__qualname__}",
                message,
                frames,
                notes,
                attributes,
                constructed,
            ),
            (obj.__cause__, obj.__context__, obj.__suppress_context__),
            None,
            None,
            _restore_exception_links,
        )


class _NestedPickler(_ExceptionPickler):
    """Pickles ``exception`` ordinarily, and every other exception with its
    links. The outer pickler memoizes ``exception``'s links separately,
    including cyclic chains."""

    def __init__(
        self,
        f: io.BytesIO,
        exception: BaseException | None,
    ) -> None:
        super().__init__(f)
        self._exception = exception

    def reducer_override(self, obj: Any) -> Any:
        if obj is self._exception:
            return cloudpickle.Pickler.reducer_override(self, obj)
        return super().reducer_override(obj)


def dump(obj: Any, f: Buffer | io.BytesIO) -> None:
    """Serialize actor messages, preserving exception chains and traceback locations.

    Received exceptions with reconstructed tracebacks have
    ``remote_traceback = True``. Their frames preserve filenames, function
    names, and line numbers; locals, globals, and builtins are empty.
    """
    _ExceptionPickler(f).dump(obj)


class _MeshSlot:
    """Placeholder whose unpickling pops a reserved mesh-reference slot.

    A pending Proc/Host mesh reserves an out-of-band slot at pickle time and
    emits this sentinel in its reduce; unpickling pops the resolved mesh that
    the sender filled into that slot.
    """

    def __reduce__(self) -> Tuple[Any, Tuple[Any, ...]]:
        return (pop_mesh_reference, ())


def maybe_torch() -> types.ModuleType | None:
    """
    Returns the torch module if it has been loaded, otherwise None.
    """
    if "torch" in sys.modules:
        # we avoid eagerly loading torch because it
        # takes a long time to import and slows down startup
        # for programs that do not use it.

        # But once it has been loaded, we know we might need it.
        # We have to explicitly import now because torch
        # might now be completely loaded yet.
        import torch

        return torch
    return None


_orig_function_getstate: Any = cloudpickle.cloudpickle._function_getstate


# To ensure that the debugger and tracebacks work on remote hosts
# running code that was pickled by value, we need to monkeypatch
# cloudpickle to set the `__loader__` attribute inside `__globals__`
# for the unpickled function. That way, when the remote host tries
# to load the source code for the function, it will use the RemoteImportLoader
# to retrieve the source code from the root client, where it *ostensibly*
# exists.
def _function_getstate(func: Any) -> Any:
    from monarch._src.actor.source_loader import RemoteImportLoader

    state, slotstate = _orig_function_getstate(func)
    slotstate["__globals__"]["__loader__"] = RemoteImportLoader(
        func.__code__.co_filename
    )
    return state, slotstate


cloudpickle.cloudpickle._function_getstate = _function_getstate


def _load_from_bytes(b: bytes | Buffer) -> object:
    import torch  # if we haven't loaded it

    # we have to now
    # pyre-ignore[16]: dynamic torch load causing problems
    return torch.load(
        io.BytesIO(b) if isinstance(b, bytes) else b,
        map_location="cpu",
        weights_only=False,
    )


def _torch_storage(obj: Any) -> Any:
    import torch  # we only get here if torch is already imported

    b = io.BytesIO()
    # pyre-ignore[16]: dynamic torch load causing problems
    torch.save(obj, b, _use_new_zipfile_serialization=False)
    return (_load_from_bytes, (b.getvalue(),))


# Torch-aware pickle classes - initialized lazily on first use.
# These are used by pickle.rs when torch is loaded to handle
# torch storage types and dispatch mode disabling.
_TorchPickler: Any = None


def _ensure_torch_pickle() -> None:
    """Lazily initialize torch-aware pickle classes on first use."""
    global _TorchPickler
    # Publish `_TorchPickler` only once it is complete, so a concurrent caller
    # never sees it unset. Racing initializers build equivalent classes.
    if _TorchPickler is not None:
        return

    import torch

    dispatch: dict[Any, Any] = {}
    # pyre-ignore[16]: dynamic torch attribute
    keys: list[Any] = [torch.storage.UntypedStorage, torch.storage.TypedStorage]
    scan = 0
    while scan < len(keys):
        keys.extend(keys[scan].__subclasses__())
        scan += 1
    for key in keys:
        dispatch[key] = _torch_storage

    class TorchPickler(_ExceptionPickler):
        # pyrefly: ignore [bad-override]
        dispatch_table: ChainMap[Any, Any] = ChainMap(
            dispatch,
            # pyrefly: ignore [bad-argument-type]
            cloudpickle.Pickler.dispatch_table,
        )

    _TorchPickler = TorchPickler


def torch_dump(obj: Any, f: Buffer | io.BytesIO) -> None:
    """Pickle obj into f using a torch-aware pickler with storage dispatch."""
    _ensure_torch_pickle()
    pickler = _TorchPickler(f)
    pickler.dump(obj)


def torch_loads(data: FrozenBuffer | bytes) -> Any:
    """Unpickle data with torch dispatch modes disabled."""
    import torch

    # pyre-ignore[16]: dynamic torch attribute
    with torch.utils._python_dispatch._disable_current_modes():
        # pyrefly: ignore [bad-argument-type]
        # @lint-ignore PYTHONPICKLEISBAD
        return cloudpickle.loads(data)


class _Pickler(_ExceptionPickler):
    _torch_initialized = False
    _dispatch_table: dict[Any, Any] = {}

    # pyrefly: ignore [bad-override]
    dispatch_table: ChainMap[Any, Any] = ChainMap(
        _dispatch_table,
        # pyrefly: ignore [bad-argument-type]
        cloudpickle.Pickler.dispatch_table,
    )

    def __init__(self, filter: Callable[[Any], bool], f: Buffer | io.BytesIO) -> None:
        self.f = f
        super().__init__(self.f)
        self._filter: Callable[[Any], bool] = filter
        self._saved: List[Any] = []
        _Pickler._init_torch_dispatch()

    @classmethod
    def _init_torch_dispatch(cls) -> None:
        # already initialized
        if cls._torch_initialized:
            return
        torch = maybe_torch()
        if torch is not None:
            keys = [torch.storage.UntypedStorage, torch.storage.TypedStorage]
            scan = 0
            while scan < len(keys):
                keys.extend(keys[scan].__subclasses__())
                scan += 1
            for key in keys:
                cls._dispatch_table[key] = _torch_storage
            cls._torch_initialized = True

    def persistent_id(self, obj: Any) -> int | None:
        if not self._filter(obj):
            return None
        self._saved.append(obj)
        return len(self._saved) - 1


class _Unpickler(pickle.Unpickler):
    def __init__(self, data: bytes | FrozenBuffer, sequence: Iterable[Any]) -> None:
        if isinstance(data, FrozenBuffer):
            super().__init__(data)
        else:
            super().__init__(io.BytesIO(data))
        self._iter: abc.Iterator[Any] = iter(sequence)
        self._values: List[Any] = []

    def persistent_load(self, pid: Any) -> Any:
        while pid >= len(self._values):
            self._values.append(next(self._iter))
        return self._values[pid]


def flatten(obj: Any, filter: Callable[[Any], bool]) -> Tuple[List[Any], Buffer]:
    buffer = Buffer()
    pickler = _Pickler(filter, buffer)
    pickler.dump(obj)

    return pickler._saved, buffer


def unflatten(data: FrozenBuffer | bytes, values: Iterable[Any]) -> Any:
    with ExitStack() as stack:
        torch = maybe_torch()
        if torch is not None:
            stack.enter_context(torch.utils._python_dispatch._disable_current_modes())
        up = _Unpickler(data, values)
        return up.load()

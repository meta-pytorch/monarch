# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

import functools
from typing import (
    Any,
    Awaitable,
    Callable,
    cast,
    Concatenate,
    Dict,
    Generic,
    Iterator,
    Literal,
    Optional,
    overload,
    ParamSpec,
    Protocol,
    Tuple,
    TYPE_CHECKING,
    TypeVar,
    Union,
)

from monarch._rust_bindings.monarch_hyperactor.shape import (
    Extent,  # noqa: F401 re-exports
)
from monarch._src.actor.future import Future
from monarch._src.actor.tensor_engine_shim import _cached_propagation, fake_call

T = TypeVar("T")


if TYPE_CHECKING:
    from monarch._rust_bindings.monarch_hyperactor.mailbox import OncePortRef, PortRef
    from monarch._src.actor.actor_mesh import ActorMesh, Port, ValueMesh

P = ParamSpec("P")
R = TypeVar("R")

Selection = Literal["all", "choose"]


Propagator = Union[None, Literal["cached", "inspect", "mocked"], Callable[..., Any]]


class Endpoint(Protocol[P, R]):
    """A callable endpoint on a spawned actor or actor mesh.

    Accessing an ``@endpoint`` method on a spawned actor yields an ``Endpoint``
    rather than calling the method directly. Its methods are the messaging
    adverbs that send a message to the actor(s) and control how responses are
    returned: ``call``, ``call_one``, ``choose``, ``stream``, ``broadcast``,
    and ``rref``.
    """

    def _send(
        self,
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
        port: "Optional[PortRef | OncePortRef]" = None,
        selection: Selection = "all",
    ) -> None:
        """
        Implements sending a message to the endpoint. The return value of the endpoint will
        be sent to port if provided. If port is not provided, the return will be dropped,
        and any exception will cause the actor to fail.

        The return value is the (multi-dimension) size of the actors that were sent a message.
        For ActorEndpoints this will be the actor_meshes size. For free-function endpoints,
        this will be the size of the currently active proc_mesh.
        """
        ...

    def _call_name(self) -> Any:
        """
        Something to use in InputChecker to represent calling this thingy.
        """
        ...

    def choose(self, *args: P.args, **kwargs: P.kwargs) -> Future[R]:
        """
        Send to a randomly selected actor and return a Future for its result.
        The reply is received eagerly, but success is unpickled only on first
        observation. Later observers share its Python value. Dropping the
        Future stops neither the call nor collection.

        Each call independently selects an actor uniformly at random. Selection
        does not account for actor load, so calls are balanced only across many
        calls. Use ``call_one`` on a slice of the mesh when placement must be
        deterministic.
        """
        ...

    def call_one(self, *args: P.args, **kwargs: P.kwargs) -> Future[R]:
        """Send to exactly one actor and return a Future for its result.

        Receive the reply eagerly; unpickle success on first observation and
        share that value with later observers. Ignored successes are not unpickled.
        """
        ...

    def call(self, *args: P.args, **kwargs: P.kwargs) -> "Future[ValueMesh[R]]":
        """Send to all actors and return a Future for their ValueMesh.

        Receive the replies eagerly; build the ValueMesh on first observation
        and share it with later observers. If no reply carries mesh references,
        elements stay pickled until accessed. Ignored successes are not built.
        """
        ...

    def stream(self, *args: P.args, **kwargs: P.kwargs) -> Iterator[Future[R]]:
        """
        Send to all actors now and return an iterator of Futures.

        Replies arrive and queue eagerly. Each item takes and unpickles one
        queued reply only when first observed. Each next() uses one iteration
        slot; dropping an item unobserved leaves one reply unread after the
        slots are exhausted. Observe every item taken to read every reply.
        """
        ...

    def broadcast(self, *args: P.args, **kwargs: P.kwargs) -> None:
        """
        Fire-and-forget broadcast to all actors without waiting for actors to
        acknowledge receipt.

        In other words, the return of this method does not guarrantee the
        delivery of the message.
        """
        ...

    def rref(self, *args: P.args, **kwargs: P.kwargs) -> R: ...


def _do_propagate(
    propagator_arg: Propagator,
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    fake_args: Tuple[Any, ...],
    fake_kwargs: Dict[str, Any],
    cache: Dict[Any, Any],
    resolvable: Optional[Any] = None,
) -> Any:
    if propagator_arg is None or propagator_arg == "cached":
        if resolvable is None:
            raise NotImplementedError(
                "Cached propagation is not implemented for actor endpoints."
            )
        return _cached_propagation(cache, resolvable, args, kwargs)
    elif propagator_arg == "inspect":
        return None
    elif propagator_arg == "mocked":
        raise NotImplementedError("mocked propagation")
    else:
        return fake_call(propagator_arg, *fake_args, **fake_kwargs)


class EndpointProperty(Generic[P, R]):
    @overload
    def __init__(
        self,
        method: Callable[Concatenate[Any, P], Awaitable[R]],
        propagator: Propagator,
        explicit_response_port: bool,
        instrument: bool = True,
        copy: bool = True,
    ) -> None: ...

    @overload
    def __init__(
        self,
        method: Callable[Concatenate[Any, P], R],
        propagator: Propagator,
        explicit_response_port: bool,
        instrument: bool = True,
        copy: bool = True,
    ) -> None: ...

    def __init__(
        self,
        method: Any,
        propagator: Propagator,
        explicit_response_port: bool,
        instrument: bool = True,
        copy: bool = True,
    ) -> None:
        self._method = method
        self._propagator = propagator
        self._explicit_response_port = explicit_response_port
        self._instrument = instrument
        self._copy = copy

    def __get__(self, instance: Any, owner: Any) -> Endpoint[P, R]:
        # this is a total lie, but we have to actually
        # recognize this was defined as an endpoint,
        # and also lookup the method
        return cast(Endpoint[P, R], self)


class NotAnEndpoint:
    """
    Used as the dynamic value of functions on an ActorMesh that were not marked as endpoints.
    This is used both to give a better error message (since we cannot prevent the type system from thinking they are methods),
    and to provide the oppurtunity for someone to do endpoint(x.foo) on something that wasn't marked as an endpoint.
    """

    def __init__(self, ref: "ActorMesh[Any]", name: str) -> None:
        self._ref = ref
        self._name = name

    def __call__(self, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError(
            f"Actor {self._ref._class}.{self._name} is not annotated as an endpoint. To call it as one, add a @endpoint decorator to it, or directly wrap it in one as_endpoint(obj.method).call(...)"
        )


# This can't just be Callable because otherwise we are not
# allowed to use type arguments in the return value.
class EndpointIfy:
    @overload
    def __call__(
        self, function: Callable[Concatenate[Any, P], Awaitable[R]]
    ) -> Endpoint[P, R]: ...

    @overload
    def __call__(
        self, function: Callable[Concatenate[Any, P], R]
    ) -> Endpoint[P, R]: ...

    def __call__(self, function: Any) -> Any:
        pass


class PortedEndpointIfy:
    @overload
    def __call__(
        self,
        function: Callable[Concatenate[Any, "Port[R]", P], Awaitable[None]],
    ) -> Endpoint[P, R]: ...

    @overload
    def __call__(
        self, function: Callable[Concatenate[Any, "Port[R]", P], None]
    ) -> Endpoint[P, R]: ...

    def __call__(self, function: Any) -> Any:
        pass


@overload
def endpoint(
    method: Callable[Concatenate[Any, P], Awaitable[R]],
    *,
    propagate: Propagator = None,
    explicit_response_port: Literal[False] = False,
    instrument: bool = True,
    copy: bool = True,
) -> EndpointProperty[P, R]: ...


@overload
def endpoint(
    method: Callable[Concatenate[Any, P], R],
    *,
    propagate: Propagator = None,
    explicit_response_port: Literal[False] = False,
    instrument: bool = True,
    copy: bool = True,
) -> EndpointProperty[P, R]: ...


@overload
def endpoint(
    *,
    propagate: Propagator = None,
    explicit_response_port: Literal[False] = False,
    instrument: bool = True,
    copy: bool = True,
) -> EndpointIfy: ...


@overload
def endpoint(
    method: Callable[Concatenate[Any, "Port[R]", P], Awaitable[None]],
    *,
    propagate: Propagator = None,
    explicit_response_port: Literal[True],
    instrument: bool = True,
    copy: bool = True,
) -> EndpointProperty[P, R]: ...


@overload
def endpoint(
    method: Callable[Concatenate[Any, "Port[R]", P], None],
    *,
    propagate: Propagator = None,
    explicit_response_port: Literal[True],
    instrument: bool = True,
    copy: bool = True,
) -> EndpointProperty[P, R]: ...


@overload
def endpoint(
    *,
    propagate: Propagator = None,
    explicit_response_port: Literal[True],
    instrument: bool = True,
    copy: bool = True,
) -> PortedEndpointIfy: ...


def endpoint(
    method: Any = None,
    *,
    propagate: Any = None,
    explicit_response_port: bool = False,
    instrument: bool = True,
    copy: bool = True,
) -> Any:
    """Mark an ``Actor`` method as an endpoint callable from other actors.

    An endpoint defines part of an actor's public API. Once the actor is
    spawned onto a mesh, you invoke its endpoints through messaging adverbs
    (``call``, ``call_one``, ``choose``, ``stream``, ``broadcast``, and
    ``rref``) rather than calling the method directly. Each adverb controls how
    the message is delivered and how the response is returned. Endpoint methods
    may be synchronous or ``async``.

    Apply it bare or with options::

        class Counter(Actor):
            @endpoint
            def increment(self) -> int:
                ...

            @endpoint(explicit_response_port=True)
            async def stream_results(self, port: Port[int]) -> None:
                ...

    Args:
        method: The actor method to wrap. Supplied automatically when the
            decorator is applied without parentheses; leave it unset when
            passing options.
        propagate: Controls how the tensor engine infers output tensor shapes
            for ``rref`` without running the endpoint. Pass a callable that
            takes the endpoint's arguments (excluding ``self``) and returns
            tensors of the shapes the endpoint would produce, or one of the
            strings ``"cached"``, ``"inspect"``, or ``"mocked"``. Defaults to
            ``None``, which matters only for endpoints used with distributed
            tensors.
        explicit_response_port: When ``True``, the endpoint receives a ``Port``
            as its first argument (after ``self``) and is responsible for
            sending its result through that port instead of returning a value.
            This supports custom response protocols, such as sending several
            responses or deferring one. The method's return annotation should
            be ``None``.
        instrument: When ``True`` (the default), wrap each invocation in a
            tracing span named for the method.
        copy: Whether Monarch may defensively copy the endpoint's arguments
            and return value. ``True`` (the default) keeps the current
            behavior: messages are serialized, so the receiver gets a copy.
            ``copy=False`` states that the caller and the actor treat the
            arguments and the return value as immutable while they are in
            transit, and accept the risk if that is not the case. It is an
            optimization hint: it must not change the results of a call based
            on where the actor is placed, so the same code keeps working
            whether the actor runs in the caller's process, in another
            process, or on another host. ``copy=False`` is not implemented
            yet and currently behaves the same as ``copy=True``.

    Returns:
        An ``EndpointProperty`` descriptor. Accessing it on a spawned actor
        yields an ``Endpoint`` exposing the messaging adverbs.
    """
    if method is None:
        return functools.partial(
            endpoint,
            propagate=propagate,
            explicit_response_port=explicit_response_port,
            instrument=instrument,
            copy=copy,
        )
    return EndpointProperty(
        method,
        propagator=propagate,
        explicit_response_port=explicit_response_port,
        instrument=instrument,
        copy=copy,
    )

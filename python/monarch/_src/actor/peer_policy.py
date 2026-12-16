# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Install the TLS peer policy when a Monarch process starts.

Set ``MONARCH_TLS_PEER_POLICY`` to ``module:installer``. For example,
``my_job.peer_policy:install`` tells Monarch to import
``my_job.peer_policy`` and call its ``install()`` function. An empty or unset
``MONARCH_TLS_PEER_POLICY`` skips registration.

Three kinds of startup call ``ensure_peer_policy_installed()`` before their
native startup:

- the worker-loop entry points ``start_worker_loop_forever()``,
  ``run_worker_loop_forever()``, and ``run_worker_loop_until_shutdown()``;
- root-client setup, from ``_init_client_context()`` before
  ``bootstrap_host()``;
- a Python proc that a host spawns through ``bootstrap_main``, from its
  ``main()`` before native proc bootstrap.

The installer runs once per process. It can read the job's configuration at
startup and return a callback that uses it to decide which peers to admit.
A named installer must produce a policy. If importing or running it raises
an ``Exception``, or it returns ``None`` or something that isn't callable,
or the callback can't be registered, ``ensure_peer_policy_installed()``
raises ``PeerPolicyNotInstalled``. Any other exception that escapes setup,
such as ``KeyboardInterrupt``, propagates as itself on that call. Either
way, every later call raises ``PeerPolicyNotInstalled``. When startup
requires a policy through ``HYPERACTOR_TLS_PEER_POLICY_REQUIRED``, it also
raises ``PeerPolicyNotInstalled`` if it finds neither a directly registered
policy nor a named installer. The worker loop or root client then doesn't
start, and a spawned proc exits before it reports ready, so its spawn
fails. If setup outlasts the host's readiness timeout, the host kills the
proc and the spawn reports a timeout. The callback takes the certificates
the peer presented, leaf first, and a dict of connection addresses. It
returns a ``bool``. TLS authenticates the peer using the first certificate.
The peer supplies the remaining certificates, which may include entries
outside the verified path.

A registered policy applies to incoming ``tls://`` and ``metatls://``
connections in that process. QUIC listeners don't consult it. The native
``process_allocator`` process starts none of the three, so it runs no
installer. A Python proc it starts through ``bootstrap_main`` does.

A spawned proc installs the policy its own environment names. The default
bootstrap command inherits the host's environment, but a command can
replace or remove variables, or set ``inherit_env = False``. Remote peers
reach a spawned proc's actors through the worker's host gateway, which
applies the worker's policy. The hop from the gateway to the proc uses a
local channel, which the policy doesn't check. TLS listeners the proc opens
itself apply the proc's own policy.

Monarch holds startup locks while it imports the installer module and runs
the installer. During either step, calling ``context()``, ``attach()``,
``peer_policy_state()``, or ``register_peer_policy_from()`` can deadlock.
Creating a host or proc mesh or starting a worker loop can deadlock for the
same reason.

A spawned proc runs the installer on its main thread with an asyncio event
loop already running. Calling ``asyncio.run()`` there raises ``RuntimeError``.

A process that attaches to a job from outside it, such as a client, doesn't
get the installer setting the job's launcher gives the job's own processes,
and its policy may only be known at run time. Code that builds such a policy
registers it with ``register_peer_policy_from()`` before the process starts
listening. Startup then uses the registered policy and skips loading an
installer from the environment. The registration satisfies
``HYPERACTOR_TLS_PEER_POLICY_REQUIRED``.

Code deciding whether to register needs to know whether peer policy setup
still has to run or a policy is already in place. ``peer_policy_state()``
reports the installer that ran or the caller that registered a policy
directly. It also shows when setup finished without a policy or failed. On failure,
the query reports the saved message. Later setup calls raise a fresh
exception with that message and keep the original cause attached.
"""

import importlib
import os
import threading
from collections.abc import Callable
from dataclasses import dataclass

from monarch._rust_bindings.monarch_hyperactor.config import get_global_config
from monarch._rust_bindings.monarch_hyperactor.peer_policy import register_peer_policy

# Names the Python installer to run at startup, in module:installer form.
PEER_POLICY_ENV = "MONARCH_TLS_PEER_POLICY"


class PeerPolicyNotInstalled(RuntimeError):
    """The process can't have the peer policy it was configured to run.

    Raised when ``MONARCH_TLS_PEER_POLICY`` names an installer whose policy
    can't be installed, or when ``HYPERACTOR_TLS_PEER_POLICY_REQUIRED`` is on
    and no installer is named. Worker-loop, root-client, and spawned-proc
    startup raise this, so the process doesn't come up without its policy.
    """


# How to run without a policy, for the failure messages.
_OPT_OUT = (
    f"to run without a policy, leave {PEER_POLICY_ENV} empty and clear"
    " HYPERACTOR_TLS_PEER_POLICY_REQUIRED"
)


# The recorded failure when something other than an installer error escapes.
_INTERRUPTED = (
    f"peer policy setup was interrupted, so the requested policy isn't"
    f" installed; {_OPT_OUT}"
)


@dataclass(frozen=True)
class _Failure:
    """Save the setup failure so each later call can raise a fresh exception."""

    # The message used to build each new PeerPolicyNotInstalled exception.
    message: str
    # The underlying exception, if any, chained to each new error.
    cause: BaseException | None

    def error(self) -> PeerPolicyNotInstalled:
        error = PeerPolicyNotInstalled(self.message)
        error.__cause__ = self.cause
        return error


@dataclass(frozen=True)
class NotStarted:
    """The initial state, before installer setup or direct registration."""


@dataclass(frozen=True)
class NoPolicy:
    """Setup completed with an empty or unset ``MONARCH_TLS_PEER_POLICY``."""


@dataclass(frozen=True)
class Installed:
    """Setup registered the policy returned by the installer in ``spec``."""

    # The ``module:installer`` setting that setup read at startup.
    spec: str


@dataclass(frozen=True)
class Registered:
    """The policy was registered directly through ``register_peer_policy_from()``."""

    # The caller's label, supplied when it registered the policy.
    owner: str


@dataclass(frozen=True)
class Failed:
    """Setup failed. Later setup calls raise ``PeerPolicyNotInstalled``."""

    # The message those calls raise with.
    message: str


# The possible results from `peer_policy_state()`.
PeerPolicyState = NotStarted | NoPolicy | Installed | Registered | Failed


# Peer policy installer invariants:
#
# PI-1 (installer-runs-once): setup reads `MONARCH_TLS_PEER_POLICY` and runs
#   the named installer at most once per process. Other callers wait for the
#   result. If `register_peer_policy_from()` registers a policy first, setup
#   uses that policy and skips the installer.
# PI-2 (setup-failure-is-sticky): import, callback construction and
#   registration failures surface as `PeerPolicyNotInstalled` and are
#   recorded. Any other exception that escapes setup, including an error
#   reading the required flag, propagates as itself on that call and is
#   recorded as an interruption. Every later call raises a fresh
#   `PeerPolicyNotInstalled` from the record.
# PI-3 (required-needs-a-policy): when `tls_peer_policy_required` is on,
#   `ensure_peer_policy_installed()` raises `PeerPolicyNotInstalled` unless
#   an installer or `register_peer_policy_from()` has registered a policy.
# PI-4 (off-path-is-inert): a process whose first call finds no installer
#   named and the required flag off registers nothing and builds no policy
#   runtime.
# PI-5 (install-before-startup): worker-loop startup (`bootstrap.py`),
#   root-client setup (`actor_mesh.py`), and Python proc bootstrap
#   (`bootstrap_main.py`) call `ensure_peer_policy_installed()` before their
#   native startup. This is a process-startup guarantee: a listener opened
#   later, such as `chain_broadcast.serve()`, doesn't call the installer.
# PI-8 (state-is-setups-result): `peer_policy_state()` reports the setup
#   result saved by this process. It takes the same lock as setup, so it
#   waits if setup is still running. A successful call to
#   `register_peer_policy_from()` records the caller as part of that result.

# Concurrent callers wait here until the first call finishes policy setup.
_lock = threading.Lock()
# The setup result, including any policy registered directly.
_result: NoPolicy | Installed | Registered | None = None
# Set when setup fails; every later call raises it again.
_failure: _Failure | None = None


def ensure_peer_policy_installed() -> None:
    """Set up the process's TLS peer policy before startup.

    Use the policy already registered through ``register_peer_policy_from()``
    if there is one. Otherwise, the first call reads
    ``MONARCH_TLS_PEER_POLICY``. If it names an installer, that call loads it,
    runs it, and registers the callback it returns. Concurrent callers wait
    for setup to finish.

    If the setting names an installer and the requested policy can't be
    installed, this raises ``PeerPolicyNotInstalled`` with the reason. That
    happens when importing or running the installer raises an ``Exception``,
    when the installer returns ``None`` or something that isn't callable, or
    when registration fails, including when another policy is already
    registered.
    Anything else that escapes setup, such as a ``SystemExit`` or
    ``KeyboardInterrupt`` from the installer, propagates from this call.
    Either way, every later call raises ``PeerPolicyNotInstalled`` without
    rerunning the installer.

    If setup finds an empty or unset installer setting, each call checks
    ``HYPERACTOR_TLS_PEER_POLICY_REQUIRED``. If it's on, the call raises
    ``PeerPolicyNotInstalled`` before startup can continue. Setup records
    that failure or any error reading the setting for later calls.
    """
    global _result, _failure
    with _lock:
        if _failure is not None:
            # PI-2
            raise _failure.error()
        try:
            # PI-1
            if _result is None:
                spec = os.environ.get(PEER_POLICY_ENV)
                # PI-4: an empty or unset setting registers nothing.
                if spec:
                    _install(spec)
                    _result = Installed(spec)
                else:
                    _result = NoPolicy()
            # PI-3
            if isinstance(_result, NoPolicy) and get_global_config().get(
                "tls_peer_policy_required"
            ):
                raise PeerPolicyNotInstalled(
                    "HYPERACTOR_TLS_PEER_POLICY_REQUIRED is set but"
                    f" {PEER_POLICY_ENV} names no installer, so every incoming"
                    " TLS connection would be refused; name a policy, or clear"
                    " the requirement to run without one"
                )
        except PeerPolicyNotInstalled as e:
            # PI-2
            _failure = _Failure(str(e), e.__cause__)
            raise
        except BaseException as e:
            # PI-2
            # Setup didn't finish, so no later call may treat it as done. The
            # message is fixed: neither the exception nor its class is consulted.
            _failure = _Failure(_INTERRUPTED, e)
            raise


def register_peer_policy_from(
    owner: str, admit: Callable[[list[bytes], dict[str, str]], bool]
) -> None:
    """Register a TLS peer policy built at run time, before startup.

    A process that attaches to a job from outside it has its own environment,
    so it doesn't get the installer setting the job's launcher gives the
    job's processes. This gives such a process its own policy for incoming
    TLS connections.

    Registration must happen before ``ensure_peer_policy_installed()``
    runs. A successful registration satisfies
    ``HYPERACTOR_TLS_PEER_POLICY_REQUIRED``.

    ``admit`` receives the peer's certificate chain and connection addresses.
    It returns ``True`` to allow the connection. ``owner`` labels the
    code that supplied the policy. The label appears in
    ``peer_policy_state()`` and in registration errors.

    Raises ``PeerPolicyNotInstalled`` if setup has started, a policy is
    already registered, or Hyperactor rejects the callback.
    """
    global _result
    with _lock:
        # PI-8
        if _failure is not None or _result is not None:
            raise PeerPolicyNotInstalled(
                f"{owner} can't register a peer policy: peer policy setup has"
                " already run in this process, and its listeners may have"
                " accepted connections; register before starting Monarch, or"
                " use a new process"
            )
        try:
            registered = register_peer_policy(admit)
        except ValueError as e:
            raise PeerPolicyNotInstalled(
                f"{owner} can't register its peer policy: the callback couldn't"
                " be registered"
            ) from e
        if not registered:
            raise PeerPolicyNotInstalled(
                f"{owner} can't register its peer policy: another peer policy is"
                " already registered"
            )
        # PI-1, PI-8
        _result = Registered(owner)


def peer_policy_state() -> PeerPolicyState:
    """Return the recorded peer policy setup result for this process.

    If setup is running on another thread, wait for it to finish.
    """
    # PI-8
    with _lock:
        if _failure is not None:
            return Failed(_failure.message)
        if _result is None:
            return NotStarted()
        return _result


def _not_installed(spec: str, reason: str) -> PeerPolicyNotInstalled:
    return PeerPolicyNotInstalled(
        f"the peer policy installer {spec!r} {reason}, so the requested policy"
        f" isn't installed; {_OPT_OUT}"
    )


def _install(spec: str) -> None:
    """Load and run the installer named by ``spec`` (``module:installer``).

    The installer returns the callback to register with Hyperactor. Raise
    ``PeerPolicyNotInstalled`` if it doesn't produce one that registers. The
    messages name types rather than format the installer's objects, which
    might raise.
    """
    module_name, _, attribute = spec.partition(":")
    try:
        installer = getattr(importlib.import_module(module_name), attribute)
        admit = installer()
    except Exception as e:
        raise _not_installed(spec, f"failed with {type(e).__name__}") from e
    if admit is None:
        raise _not_installed(spec, "returned None")
    if not callable(admit):
        raise _not_installed(
            spec, f"returned a {type(admit).__name__}, which isn't callable"
        )
    try:
        registered = register_peer_policy(admit)
    except ValueError as e:
        raise _not_installed(
            spec, "returned a policy that couldn't be registered"
        ) from e
    if not registered:
        raise _not_installed(
            spec, "returned a policy, but another peer policy is already registered"
        )

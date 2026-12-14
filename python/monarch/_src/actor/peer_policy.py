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
way, every later call raises ``PeerPolicyNotInstalled``. So does a process
with ``HYPERACTOR_TLS_PEER_POLICY_REQUIRED`` on and no installer named. The
worker loop or root client then doesn't start, and a spawned proc exits
before it reports ready, so its spawn fails. If setup outlasts the host's
readiness timeout instead, the host kills the proc and the spawn reports a
timeout. The callback takes the certificates the peer presented, leaf first,
and a dict of connection addresses, and returns a ``bool``. TLS
authenticates the peer using the first certificate. The peer supplies the
remaining certificates, which may include entries outside the verified path.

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

Keep the installer and its imports independent of Monarch startup. Monarch
holds startup locks while it imports the module and calls the installer.
Calling ``context()`` or ``attach()``, creating a host or proc mesh, or
starting a worker loop from there can try to take those locks again and
deadlock. A spawned proc runs the installer on its main thread inside a
running asyncio event loop, so the installer must not run an event loop of
its own: ``asyncio.run()`` raises there.
"""

import importlib
import os
import threading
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
    """The first setup failure, raised afresh by every later call."""

    message: str
    cause: BaseException | None

    def error(self) -> PeerPolicyNotInstalled:
        error = PeerPolicyNotInstalled(self.message)
        error.__cause__ = self.cause
        return error


# Peer policy installer invariants:
#
# PI-1 (installer-runs-once): the process reads `MONARCH_TLS_PEER_POLICY` and
#   invokes the named installer at most once. Concurrent callers wait for the
#   first setup result, and later callers never rerun the installer.
# PI-2 (setup-failure-is-sticky): import, callback construction and
#   registration failures surface as `PeerPolicyNotInstalled` and are
#   recorded. Any other exception that escapes setup, including an error
#   reading the required flag, propagates as itself on that call and is
#   recorded as an interruption. Every later call raises a fresh
#   `PeerPolicyNotInstalled` from the record.
# PI-3 (required-needs-a-policy): if setup registered no policy and the
#   boolean `tls_peer_policy_required` is on, the call fails.
# PI-4 (off-path-is-inert): a process whose first call finds no installer
#   named and the required flag off registers nothing and builds no policy
#   runtime.
# PI-5 (install-before-startup): worker-loop startup (`bootstrap.py`),
#   root-client setup (`actor_mesh.py`), and Python proc bootstrap
#   (`bootstrap_main.py`) call `ensure_peer_policy_installed()` before their
#   native startup. This is a process-startup guarantee: a listener opened
#   later, such as `chain_broadcast.serve()`, doesn't call the installer.

# Concurrent callers wait here until the first call finishes policy setup.
_lock = threading.Lock()
# Set when setup finishes: whether it registered a policy.
_registered: bool | None = None
# Set when setup fails; every later call raises it again.
_failure: _Failure | None = None


def ensure_peer_policy_installed() -> None:
    """Set up the process's TLS peer policy from ``MONARCH_TLS_PEER_POLICY``.

    Only the first call reads the setting. If it names an installer, this
    call loads it, runs it, and registers the callback it returns. Concurrent
    callers wait for that setup to finish.

    If the setting names an installer and the requested policy can't be
    installed, this raises ``PeerPolicyNotInstalled`` with the reason. That happens when
    importing or running the installer raises an ``Exception``, when the
    installer returns ``None`` or something that isn't callable, or when
    registration fails, including when another policy is already registered.
    Anything else that escapes setup, such as a ``SystemExit`` or
    ``KeyboardInterrupt`` from the installer, propagates from this call.
    Either way, every later call raises ``PeerPolicyNotInstalled`` without
    rerunning the installer.

    An empty or unset setting registers nothing. Then every call checks
    ``HYPERACTOR_TLS_PEER_POLICY_REQUIRED``, and raises
    ``PeerPolicyNotInstalled`` if it is on, rather than let the process
    start and refuse every connection. That failure, or any error reading
    the setting, is recorded like the others, so every later call raises it.
    """
    global _registered, _failure
    with _lock:
        if _failure is not None:
            # PI-2
            raise _failure.error()
        try:
            # PI-1
            if _registered is None:
                spec = os.environ.get(PEER_POLICY_ENV)
                # PI-4: an empty or unset setting registers nothing.
                if spec:
                    _install(spec)
                _registered = bool(spec)
            # PI-3
            if not _registered and get_global_config().get("tls_peer_policy_required"):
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

# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Install the TLS peer policy when a worker loop or root client starts.

Set ``MONARCH_TLS_PEER_POLICY`` to ``module:installer``. For example,
``my_job.peer_policy:install`` tells Monarch to import
``my_job.peer_policy`` and call its ``install()`` function. An empty or unset
``MONARCH_TLS_PEER_POLICY`` skips registration.

The worker-loop entry points ``start_worker_loop_forever()``,
``run_worker_loop_forever()``, and ``run_worker_loop_until_shutdown()`` call
``ensure_peer_policy_installed()`` before starting their listeners. Root-client
setup calls it from ``_init_client_context()``, before ``bootstrap_host()``.

The installer runs once per process. It can read the job's configuration at
startup and return a callback that uses it to decide which peers to admit.
The installer can also return ``None`` to skip registration. The callback
takes the certificates the peer presented, leaf first, and a dict of
connection addresses, and returns a ``bool``. TLS authenticates the peer
using the first certificate. The peer supplies the remaining certificates,
which may include entries outside the verified path.

A registered policy applies to incoming ``tls://`` and ``metatls://``
connections in that process. QUIC listeners don't consult it. Processes that
start neither a worker loop nor a root client, such as the MAST component's
``process_allocator`` role, don't run this installer, so it registers no
policy for them.

Procs launched through ``bootstrap_main`` start their channels in Rust and
skip this installer. In the usual worker layout, remote peers reach spawned
procs through the worker's host gateway. If the worker loop registers a
policy, the gateway applies it to incoming ``tls://`` and ``metatls://``
connections. The hop from the gateway to a spawned proc uses a local
channel, which the policy doesn't check.

Keep the installer and its imports independent of Monarch startup. Monarch
holds startup locks while it imports the module and calls the installer.
Calling ``context()`` or ``attach()``, creating a host or proc mesh, or
starting a worker loop from there can try to take those locks again and
deadlock.
"""

import importlib
import logging
import os
import threading

from monarch._rust_bindings.monarch_hyperactor.peer_policy import register_peer_policy

logger: logging.Logger = logging.getLogger(__name__)

# Names the Python installer to run at startup, in module:installer form.
PEER_POLICY_ENV = "MONARCH_TLS_PEER_POLICY"

# Concurrent callers wait here until the first call finishes policy setup.
_lock = threading.Lock()
# Set when the first call starts setup, even if no policy is registered.
_installed = False


def ensure_peer_policy_installed() -> None:
    """Set up the process's TLS peer policy from ``MONARCH_TLS_PEER_POLICY``.

    Only the first call reads the setting. If it names an installer, this
    call loads it, runs it, and registers the callback it returns. Concurrent
    callers wait for that setup to finish.

    An empty or unset setting skips registration. If importing or running
    the installer raises an ``Exception``, or the installer returns something
    that isn't callable, or registration fails, Monarch logs the reason and
    registers nothing. A ``SystemExit`` or ``KeyboardInterrupt`` from the
    installer propagates to the caller.
    A process that requires a policy refuses incoming ``tls://`` and
    ``metatls://`` connections while it has no registered policy.
    """
    global _installed
    with _lock:
        if _installed:
            return
        _installed = True
        spec = os.environ.get(PEER_POLICY_ENV)
        if spec:
            _install(spec)


def _install(spec: str) -> None:
    """Load and run the installer named by ``spec`` (``module:installer``).

    The installer returns the callback to register with Hyperactor, or
    ``None`` to skip registration.
    """
    module_name, _, attribute = spec.partition(":")
    try:
        installer = getattr(importlib.import_module(module_name), attribute)
        admit = installer()
    # Whatever goes wrong, the process registers no policy, and so fails
    # closed where its launcher requires one.
    except Exception:
        logger.exception(
            "the peer policy installer %r failed; no peer policy is registered", spec
        )
        return
    if admit is None:
        logger.warning(
            "the peer policy installer %r returned None; no peer policy is registered",
            spec,
        )
        return
    if not callable(admit):
        logger.error(
            "the peer policy installer %r returned %r, which isn't callable; "
            "no peer policy is registered",
            spec,
            admit,
        )
        return
    try:
        registered = register_peer_policy(admit)
    except ValueError:
        logger.exception("couldn't register the peer policy from %r", spec)
        return
    if not registered:
        logger.info(
            "this process already has a peer policy, so %r isn't registered", spec
        )

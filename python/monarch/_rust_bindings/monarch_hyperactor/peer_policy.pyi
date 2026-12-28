# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from typing import Callable

def register_peer_policy(admit: Callable[[list[bytes], dict[str, str]], bool]) -> bool:
    """Register a Python policy for incoming TLS connections in this process.

    Hyperactor calls ``admit(chain, ctx)`` after the TLS handshake on a
    ``tls://`` or ``metatls://`` listener. ``chain`` holds the certificates the
    peer presented, as DER bytes, leaf first. TLS authenticates the peer using
    the first certificate. The peer supplies the remaining certificates, which
    may include entries outside the verified path. ``ctx["source"]`` is the
    peer's TCP channel address with its IP and source port, such as
    ``tcp:[::1]:52814``, and ``ctx["dest"]`` is the listener's channel
    address, such as ``metatls:host:443``. Both are strings. The callback
    returns ``True`` to admit or ``False`` to refuse.

    Registration returns ``True`` when it installs this callback and
    ``False`` when the process already has a policy. If
    ``TLS_PEER_POLICY_MAX_PENDING`` exceeds Tokio's semaphore limit,
    registration raises ``ValueError`` before checking for an existing policy.
    """
    ...

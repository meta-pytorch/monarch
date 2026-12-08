# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

# pyre-unsafe

"""Unit tests for telemetry hosted by the job sidecar."""

import json
import os
import pickle
import shutil
import socket
import threading
import urllib.error
import urllib.request
import uuid
from typing import cast
from unittest.mock import call, MagicMock, patch

import monarch._src.job.job_sidecar as js
import monarch._src.job.telemetry_config as tc
import pytest
from monarch._src.job.host_metrics_actor import GpuMetricsActor, HostMetricsActor
from monarch._src.job.once_daemon import _Shutdown, _wait_for_socket
from monarch._src.job.telemetry_actor import telemetry_socket_dir, telemetry_socket_path
from monarch.config import ChannelTransport, configured
from monarch.job import TelemetryConfig

pytest_plugins = ["socket_test_utils"]


def _new_apply_id() -> str:
    return f"test_{uuid.uuid4().hex}"


def _remove_socket_dir(apply_id: str) -> None:
    shutil.rmtree(telemetry_socket_dir(apply_id), ignore_errors=True)


def _post_json(url: str, payload: dict[str, object]) -> dict[str, object]:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10.0) as response:
        return json.loads(response.read().decode("utf-8"))


def _post_bytes(
    url: str,
    payload: bytes,
    content_type: str = "application/octet-stream",
) -> dict[str, object]:
    request = urllib.request.Request(
        url,
        data=payload,
        headers={"Content-Type": content_type},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10.0) as response:
        return json.loads(response.read().decode("utf-8"))


def _snapshot_ipc(snapshot_id: str) -> bytes:
    import pyarrow as pa
    import pyarrow.ipc as ipc

    schema = pa.schema(
        [
            pa.field("snapshot_id", pa.string(), nullable=False),
            pa.field("snapshot_ts", pa.int64(), nullable=False),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([snapshot_id], type=pa.string()),
            pa.array([123456], type=pa.int64()),
        ],
        schema=schema,
    )
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, schema) as writer:
        writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


def _cfg_dict(**overrides):
    base = {
        "retention_secs": 0,
        "include_dashboard": False,
        "dashboard_port": 0,
        "host_metrics_interval_secs": 0.0,
        "gpu_metrics_interval_secs": 0.0,
    }
    base.update(overrides)
    return base


def test_worker_socket_startup_propagates_to_nested_procs() -> None:
    socket_path = "/tmp/test-telemetry.sock"

    with (
        patch.object(tc, "_sidecar_socket_path", socket_path),
        patch.object(tc, "install_sidecar_socket_sink") as install_sink,
    ):
        startup = tc._unix_socket_sink_startup()
        assert startup is not None
        startup()

    install_sink.assert_called_once_with(socket_path)


class _FakeTelemetryHandle:
    """Stand-in for `_TelemetryHandle` so the job sidecar command loop can be
    driven without bootstrapping a real actor system / dashboard."""

    def __init__(self) -> None:
        self.calls = []
        self.shutdown_called = False

    def open_or_refresh(self, host_meshes, config, spawn_worker_collectors=True):
        self.calls.append((host_meshes, config, spawn_worker_collectors))
        return self.info()

    def info(self):
        return {
            "telemetry_url": "http://telemetry",
            "dashboard_url": "http://dashboard",
            "socket_path": "/tmp/fake.sock",
        }

    def shutdown(self) -> None:
        self.shutdown_called = True


# ── job sidecar command loop ──────────────────────────────────────────────────


@pytest.mark.timeout(30)
def test_run_job_sidecar_survives_broken_connection(
    unix_socket_path: str, capsys
) -> None:
    """A connection that sends garbage (or breaks mid-request) must drop only
    that connection, not tear down the job sidecar."""
    socket_path = unix_socket_path
    fake = _FakeTelemetryHandle()

    with patch.object(tc, "_TelemetryHandle", return_value=fake):
        thread = threading.Thread(
            target=js._run_job_sidecar,
            args=(socket_path,),
            daemon=True,
        )
        thread.start()
        try:
            _wait_for_socket(socket_path, timeout=10.0)

            info = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            info.connect(socket_path)
            info.sendall(pickle.dumps(js.TelemetryInfoRequest(apply_id="apply")))
            info_error = pickle.load(info.makefile("rb"))
            info.close()
            assert info_error == {
                "error": "distributed telemetry is not running for this job"
            }
            assert "Traceback" in capsys.readouterr().err

            # 1) Unparseable pickle: pickle.load raises (not EOFError), which
            #    must be caught at the connection level, not kill the loop.
            bad = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            bad.connect(socket_path)
            bad.sendall(b"\xff")  # invalid pickle opcode → UnpicklingError
            bad.close()

            # 2) A valid request still gets served → proves the job sidecar lived.
            good = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            good.connect(socket_path)
            good.sendall(
                pickle.dumps(
                    js.TelemetryRequest(
                        apply_id="apply",
                        config={},
                        host_meshes={},
                    )
                )
            )
            response = pickle.load(good.makefile("rb"))
            good.close()

            assert response["telemetry_url"] == "http://telemetry"
            assert len(fake.calls) == 1
        finally:
            stop = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                stop.connect(socket_path)
                stop.sendall(pickle.dumps(_Shutdown()))
                stop.close()
            except OSError:
                pass
            thread.join(timeout=10)

    assert not thread.is_alive(), "job sidecar did not exit on _Shutdown"
    assert fake.shutdown_called


def test_handle_telemetry_refreshes_telemetry_handle() -> None:
    fake = _FakeTelemetryHandle()
    state = js._JobSidecarState()
    with patch.object(tc, "_TelemetryHandle", return_value=fake):
        state.handle_telemetry(
            js.TelemetryRequest(
                apply_id="apply",
                config={},
                host_meshes={},
            )
        )
    assert fake.calls == [({}, {}, True)]


def test_handle_telemetry_info_requires_existing_telemetry() -> None:
    state = js._JobSidecarState()
    with pytest.raises(RuntimeError, match="telemetry is not running"):
        state.handle_telemetry_info(js.TelemetryInfoRequest(apply_id="apply"))

    fake = _FakeTelemetryHandle()
    with patch.object(tc, "_TelemetryHandle", return_value=fake):
        state.handle_telemetry(
            js.TelemetryRequest(
                apply_id="apply",
                config={},
                host_meshes={},
            )
        )

    assert state.handle_telemetry_info(js.TelemetryInfoRequest(apply_id="apply")) == {
        "telemetry_url": "http://telemetry",
        "dashboard_url": "http://dashboard",
        "socket_path": "/tmp/fake.sock",
    }


def test_telemetry_info_reuses_existing_sidecar() -> None:
    sidecar = MagicMock()
    sidecar.send.return_value.get.return_value = {
        "telemetry_url": "http://telemetry",
        "dashboard_url": "http://dashboard",
        "socket_path": "/tmp/fake.sock",
    }
    with patch.object(tc, "find_job_sidecar", return_value=sidecar):
        response = tc.Telemetry(TelemetryConfig()).info("apply")

    assert response["telemetry_url"] == "http://telemetry"
    request = sidecar.send.call_args.args[0]
    assert isinstance(request, js.TelemetryInfoRequest)
    assert request.apply_id == "apply"


def test_telemetry_info_does_not_start_missing_sidecar() -> None:
    with (
        patch.object(tc, "find_job_sidecar", return_value=None),
        pytest.raises(RuntimeError, match="sidecar is not running"),
    ):
        tc.Telemetry(TelemetryConfig()).info("apply")


@pytest.mark.parametrize(
    "response", [{}, {"telemetry_url": None}, {"telemetry_url": ""}]
)
def test_telemetry_info_rejects_invalid_endpoint(response) -> None:
    sidecar = MagicMock()
    sidecar.send.return_value.get.return_value = response
    with (
        patch.object(tc, "find_job_sidecar", return_value=sidecar),
        pytest.raises(RuntimeError, match="invalid job sidecar telemetry response"),
    ):
        tc.Telemetry(TelemetryConfig()).info("apply")


_SNAPSHOTS = (
    "monarch._rust_bindings.monarch_extension.snapshot_integration."
    "_start_periodic_snapshots_http"
)


_CLIENT_HOST = MagicMock()


@pytest.fixture
def add_hosts():
    with patch.object(js, "_add_admin_hosts") as add_hosts:
        yield add_hosts


def _admin_request(
    admin_addr: str = "[::]:1729",
    telemetry_url: str | None = "http://telemetry",
    snapshot_interval_secs: float | None = 5.0,
) -> js.AdminRequest:
    return js.AdminRequest(
        apply_id="apply",
        host_meshes={"hosts": MagicMock()},
        client_host=_CLIENT_HOST,
        client_pid=123,
        admin_addr=admin_addr,
        telemetry_url=telemetry_url,
        snapshot_interval_secs=snapshot_interval_secs,
    )


def test_handle_admin_starts_once_and_reuses(monkeypatch, add_hosts) -> None:
    state = js._JobSidecarState()
    admin_ref = MagicMock()
    monkeypatch.delenv("MONARCH_ADMIN_URL", raising=False)
    with (
        patch.object(js, "_spawn_admin") as spawn_admin,
        patch.object(js, "context") as context,
        patch(_SNAPSHOTS) as start_snapshots,
    ):
        spawn_admin.return_value.get.return_value = ("https://host:1729", admin_ref)
        first = state.handle_admin(_admin_request())
        second = state.handle_admin(_admin_request())

    assert first == second == {"admin_url": "https://host:1729", "warnings": []}
    spawn_admin.assert_called_once()
    assert spawn_admin.call_args.kwargs == {
        "admin_addr": "[::]:1729",
        "telemetry_url": "http://telemetry",
    }
    assert os.environ["MONARCH_ADMIN_URL"] == "https://host:1729"
    assert add_hosts.call_args_list == [call(admin_ref, [_CLIENT_HOST], 123)] * 2
    start_snapshots.assert_called_once_with(
        base_url="http://telemetry",
        admin_ref=admin_ref,
        instance=context.return_value.actor_instance._as_rust.return_value,
        interval_secs=5.0,
    )


def test_handle_admin_rejects_address_change(add_hosts) -> None:
    state = js._JobSidecarState()
    with patch.object(js, "_spawn_admin") as spawn_admin, patch(_SNAPSHOTS):
        spawn_admin.return_value.get.return_value = ("https://host:1729", MagicMock())
        state.handle_admin(_admin_request(telemetry_url=None))
        with pytest.raises(RuntimeError, match="already running at https://host:1729"):
            state.handle_admin(_admin_request(admin_addr="[::]:1730"))
    spawn_admin.assert_called_once()


@pytest.mark.parametrize(
    ("telemetry_url", "interval"),
    [(None, 5.0), ("http://telemetry", 0.0), ("http://telemetry", None)],
)
def test_handle_admin_skips_snapshots(telemetry_url, interval, add_hosts) -> None:
    state = js._JobSidecarState()
    with (
        patch.object(js, "_spawn_admin") as spawn_admin,
        patch(_SNAPSHOTS) as start_snapshots,
    ):
        spawn_admin.return_value.get.return_value = ("https://host:1729", MagicMock())
        state.handle_admin(
            _admin_request(telemetry_url=telemetry_url, snapshot_interval_secs=interval)
        )
    start_snapshots.assert_not_called()


def test_handle_admin_starts_snapshots_when_telemetry_arrives_later(add_hosts) -> None:
    state = js._JobSidecarState()
    admin_ref = MagicMock()
    with (
        patch.object(js, "_spawn_admin") as spawn_admin,
        patch.object(js, "context"),
        patch(_SNAPSHOTS) as start_snapshots,
    ):
        spawn_admin.return_value.get.return_value = ("https://host:1729", admin_ref)
        state.handle_admin(_admin_request(telemetry_url=None))
        start_snapshots.assert_not_called()
        warnings = state.handle_admin(_admin_request())["warnings"]

    assert len(warnings) == 1
    assert "started without telemetry" in warnings[0]

    spawn_admin.assert_called_once()
    start_snapshots.assert_called_once()
    assert start_snapshots.call_args.kwargs["admin_ref"] is admin_ref
    assert start_snapshots.call_args.kwargs["interval_secs"] == 5.0


@pytest.mark.parametrize(
    ("started_with", "requested", "warning"),
    [
        ("http://telemetry", "http://telemetry", None),
        ("http://telemetry", None, None),
        (None, None, None),
        (None, "http://telemetry", "started without telemetry"),
        ("http://telemetry", "http://other", "uses telemetry at http://telemetry"),
    ],
)
def test_handle_admin_warns_on_telemetry_mismatch(
    started_with, requested, warning, add_hosts
) -> None:
    state = js._JobSidecarState()
    with (
        patch.object(js, "_spawn_admin") as spawn_admin,
        patch.object(js, "context"),
        patch(_SNAPSHOTS),
    ):
        spawn_admin.return_value.get.return_value = ("https://host:1729", MagicMock())
        state.handle_admin(_admin_request(telemetry_url=started_with))
        warnings = state.handle_admin(_admin_request(telemetry_url=requested))[
            "warnings"
        ]

    if warning is None:
        assert warnings == []
    else:
        assert len(warnings) == 1
        assert warning in warnings[0]


def test_handle_admin_retries_failed_snapshot_start(add_hosts) -> None:
    state = js._JobSidecarState()
    with (
        patch.object(js, "_spawn_admin") as spawn_admin,
        patch.object(js, "context"),
        patch(_SNAPSHOTS, side_effect=[RuntimeError("snapshot failed"), None]) as start,
    ):
        spawn_admin.return_value.get.return_value = ("https://host:1729", MagicMock())
        first = state.handle_admin(_admin_request())
        assert first["admin_url"] == "https://host:1729"
        assert "snapshot failed" in first["warnings"][0]
        assert state.handle_admin(_admin_request())["warnings"] == []
        assert state.handle_admin(_admin_request())["warnings"] == []

    spawn_admin.assert_called_once()
    assert start.call_count == 2


@pytest.mark.parametrize(
    ("interval", "warned"), [(5.0, False), (10.0, True), (0.0, True), (None, False)]
)
def test_handle_admin_warns_when_running_snapshot_interval_changes(
    interval, warned, add_hosts
) -> None:
    state = js._JobSidecarState()
    with (
        patch.object(js, "_spawn_admin") as spawn_admin,
        patch.object(js, "context"),
        patch(_SNAPSHOTS) as start_snapshots,
    ):
        spawn_admin.return_value.get.return_value = ("https://host:1729", MagicMock())
        state.handle_admin(_admin_request())
        response = state.handle_admin(_admin_request(snapshot_interval_secs=interval))

    start_snapshots.assert_called_once()
    assert bool(response["warnings"]) == warned
    if warned:
        assert "kill the job" in response["warnings"][0]


def test_handle_admin_client_host_failure_is_a_warning(add_hosts) -> None:
    state = js._JobSidecarState()
    add_hosts.return_value.get.side_effect = [RuntimeError("add failed"), None]
    with patch.object(js, "_spawn_admin") as spawn_admin:
        spawn_admin.return_value.get.return_value = ("https://host:1729", MagicMock())
        first = state.handle_admin(_admin_request(telemetry_url=None))
        second = state.handle_admin(_admin_request(telemetry_url=None))

    assert first["admin_url"] == second["admin_url"] == "https://host:1729"
    assert "not listed in the admin topology: add failed" in first["warnings"][0]
    assert second["warnings"] == []
    spawn_admin.assert_called_once()


def test_handle_admin_retries_after_failure(add_hosts) -> None:
    state = js._JobSidecarState()
    with patch.object(js, "_spawn_admin") as spawn_admin:
        spawn_admin.return_value.get.side_effect = [
            RuntimeError("cannot bind [::]:1729"),
            ("https://host:1729", MagicMock()),
        ]
        with pytest.raises(RuntimeError, match="cannot bind"):
            state.handle_admin(_admin_request(telemetry_url=None))
        response = state.handle_admin(_admin_request(telemetry_url=None))
        assert response["admin_url"] == "https://host:1729"
    assert spawn_admin.call_count == 2


# ── _TelemetryHandle.open_or_refresh (bootstrap-once + drift) ─────────────────


def test_open_or_refresh_bootstraps_once_and_ignores_drift() -> None:
    handle = tc._TelemetryHandle("apply")
    bootstrap_calls = []

    def fake_bootstrap(config) -> None:
        bootstrap_calls.append(config)
        handle._dashboard_info = {
            "api_url": "http://api",
            "local_url": "http://local",
            "url": "http://ext",
        }

    with patch.object(handle, "_bootstrap", side_effect=fake_bootstrap):
        expected = {
            "telemetry_url": "http://api",
            "dashboard_url": "http://ext",
            "socket_path": telemetry_socket_path("apply"),
        }

        # First call bootstraps and returns the urls.
        assert handle.open_or_refresh({}, _cfg_dict()) == expected
        assert len(bootstrap_calls) == 1

        # Same config: reuse, no re-bootstrap.
        assert handle.open_or_refresh({}, _cfg_dict()) == expected
        assert len(bootstrap_calls) == 1

        # Drifted config: still no re-bootstrap, first config retained.
        assert handle.open_or_refresh({}, _cfg_dict(retention_secs=600)) == expected
        assert len(bootstrap_calls) == 1
        assert handle._first_config is not None
        assert handle._first_config.retention_secs == 0


def test_open_or_refresh_raises_when_not_open() -> None:
    """If bootstrap fails to stand up the dashboard, open_or_refresh surfaces
    a clear error rather than returning a malformed response."""
    handle = tc._TelemetryHandle("apply")
    with patch.object(handle, "_bootstrap", lambda config: None):
        with pytest.raises(RuntimeError, match="not open"):
            handle.open_or_refresh({}, _cfg_dict())


@pytest.mark.parametrize("spawn_worker_collectors", [True, False])
def test_open_or_refresh_starts_worker_collectors_once(
    spawn_worker_collectors: bool,
) -> None:
    handle = tc._TelemetryHandle("apply")
    host_mesh = MagicMock()
    client_actor = MagicMock()

    def fake_bootstrap(config) -> None:
        handle._client_actor = client_actor
        handle._dashboard_info = {
            "api_url": "http://api",
            "local_url": "http://local",
            "url": "http://ext",
        }

    with patch.object(handle, "_bootstrap", side_effect=fake_bootstrap):
        handle.open_or_refresh(
            {"hosts": host_mesh},
            _cfg_dict(),
            spawn_worker_collectors,
        )
        handle.open_or_refresh(
            {"hosts": host_mesh},
            _cfg_dict(),
            spawn_worker_collectors,
        )

    client_actor.start_worker_collector.call_one.assert_called_once_with(
        host_mesh,
        spawn_worker_collectors,
    )
    client_actor.start_worker_collector.call_one.return_value.get.assert_called_once_with()


def test_shutdown_stops_worker_collectors() -> None:
    client_actor = MagicMock()
    handle = tc._TelemetryHandle("fanout_test")
    handle._client_actor = client_actor

    with patch.object(tc, "shutdown_context") as shutdown_context:
        handle.shutdown()
    client_actor.stop_worker_collectors.call_one.assert_called_once_with()
    client_actor.stop_worker_collectors.call_one.return_value.get.assert_called_once_with(
        timeout=5.0
    )
    shutdown_context.return_value.get.assert_called_once_with(timeout=5.0)


def test_shutdown_closes_persist_log_before_context_shutdown() -> None:
    # `shutdown_context` waits at most 0.5 s for an actor's `__cleanup__`, so
    # the client log must be closed before it.
    client_actor = MagicMock()
    handle = tc._TelemetryHandle("persist_test")
    handle._client_actor = client_actor
    order = []
    client_actor.close_persist.call_one.return_value.get.side_effect = (
        lambda **_: order.append("close_persist")
    )

    with patch.object(tc, "shutdown_context") as shutdown_context:
        shutdown_context.return_value.get.side_effect = lambda **_: order.append(
            "shutdown_context"
        )
        handle.shutdown()

    client_actor.close_persist.call_one.return_value.get.assert_called_once_with(
        timeout=10.0
    )
    assert order == ["close_persist", "shutdown_context"]


def test_start_worker_collector_drops_inactive_actor() -> None:
    actor_mesh = MagicMock()
    proc_mesh = MagicMock()
    host_mesh = MagicMock()
    telemetry_actor = tc.TelemetryActor("fanout_test", 0)

    proc_mesh.spawn.return_value = actor_mesh
    host_mesh.spawn_procs.return_value = proc_mesh
    actor_mesh.activate.call.return_value.get.return_value = [(0, False)]

    worker_collector_mesh = telemetry_actor._start_worker_collector(
        host_mesh,
        tc.TelemetryActor,
        "fanout_test",
        "telemetry_hosts",
    )

    assert worker_collector_mesh is None
    assert telemetry_actor._worker_proc_meshes == [proc_mesh]
    actor_mesh.stop.assert_called_once_with("telemetry collector inactive")
    actor_mesh.stop.return_value.get.assert_called_once_with(timeout=5.0)


def test_start_worker_collector_retains_active_actor() -> None:
    actor_mesh = MagicMock()
    proc_mesh = MagicMock()
    host_mesh = MagicMock()
    telemetry_actor = tc.TelemetryActor("fanout_test", 0)

    proc_mesh.spawn.return_value = actor_mesh
    host_mesh.spawn_procs.return_value = proc_mesh
    actor_mesh.activate.call.return_value.get.return_value = [(0, True)]
    actor_mesh._name.get.return_value = "active"

    assert (
        telemetry_actor._start_worker_collector(
            host_mesh,
            tc.TelemetryActor,
            "fanout_test",
            "telemetry_hosts",
        )
        is actor_mesh
    )
    assert telemetry_actor._worker_proc_meshes == [proc_mesh]
    assert telemetry_actor._worker_collectors == {"active": actor_mesh}
    actor_mesh._name.get.assert_called_once_with()


def test_telemetry_actor_supervision_prunes_only_matching_worker() -> None:
    telemetry_actor = tc.TelemetryActor("fanout_test", 0)
    failed = MagicMock()
    healthy = MagicMock()
    telemetry_actor._worker_collectors = {
        "failed": failed,
        "healthy": healthy,
    }

    failure = MagicMock(mesh_name="failed")
    assert telemetry_actor.__supervise__(failure)
    assert telemetry_actor._worker_collectors == {"healthy": healthy}

    assert telemetry_actor.__supervise__(failure)
    assert telemetry_actor.__supervise__(MagicMock(mesh_name="unknown"))
    assert telemetry_actor._worker_collectors == {"healthy": healthy}


def test_telemetry_actor_suppresses_undeliverable_worker_message() -> None:
    telemetry_actor = tc.TelemetryActor("fanout_test", 0)

    # A message the query root sent to a now-dead worker collector bounces back
    # as undeliverable. Returning True suppresses escalation so the query root
    # is not torn down.
    assert telemetry_actor._handle_undeliverable_message(MagicMock())


def test_config_from_wire_carries_host_metrics_interval() -> None:
    config = tc._config_from_wire(_cfg_dict(host_metrics_interval_secs=2.5))
    assert config.host_metrics_interval_secs == 2.5


def test_start_samplers_spawns_enabled_samplers() -> None:
    actor = tc.TelemetryActor("apply", 0, host_metrics_interval_secs=10.0)
    proc = MagicMock()
    mesh = proc.spawn.return_value
    mesh.start.call_one.return_value.get.return_value = True
    with patch("monarch._src.job.telemetry_actor.this_proc", return_value=proc):
        actor._start_samplers()
    proc.spawn.assert_called_once_with(
        "host_metrics", HostMetricsActor, telemetry_socket_path("apply"), 10.0
    )
    assert actor._sampler_meshes == [mesh]


def test_start_samplers_skips_disabled() -> None:
    actor = tc.TelemetryActor("apply", 0, host_metrics_interval_secs=0.0)
    proc = MagicMock()
    with patch("monarch._src.job.telemetry_actor.this_proc", return_value=proc):
        actor._start_samplers()
    proc.spawn.assert_not_called()
    assert actor._sampler_meshes == []


def test_config_from_wire_carries_gpu_metrics_interval() -> None:
    config = tc._config_from_wire(_cfg_dict(gpu_metrics_interval_secs=30.0))
    assert config.gpu_metrics_interval_secs == 30.0


def test_telemetry_config_samples_host_and_gpu_by_default() -> None:
    assert TelemetryConfig().gpu_metrics_interval_secs == 1.0
    assert TelemetryConfig().host_metrics_interval_secs == 1.0


def test_start_samplers_spawns_gpu_sampler_when_enabled() -> None:
    actor = tc.TelemetryActor(
        "apply", 0, host_metrics_interval_secs=0.0, gpu_metrics_interval_secs=30.0
    )
    proc = MagicMock()
    with patch("monarch._src.job.telemetry_actor.this_proc", return_value=proc):
        actor._start_samplers()
    proc.spawn.assert_called_once_with(
        "gpu_metrics", GpuMetricsActor, telemetry_socket_path("apply"), 30.0
    )


def test_start_samplers_tolerates_failures() -> None:
    actor = tc.TelemetryActor("apply", 0, host_metrics_interval_secs=10.0)
    proc = MagicMock()
    proc.spawn.side_effect = RuntimeError("spawn failed")
    with patch("monarch._src.job.telemetry_actor.this_proc", return_value=proc):
        actor._start_samplers()
    assert actor._sampler_meshes == []


def test_start_samplers_bounds_the_wait_on_a_hung_start() -> None:
    actor = tc.TelemetryActor(
        "apply", 0, host_metrics_interval_secs=10.0, gpu_metrics_interval_secs=30.0
    )
    hung = MagicMock()
    healthy = MagicMock()
    timeouts = []

    def hung_get(timeout: float | None = None) -> bool:
        timeouts.append(timeout)
        raise TimeoutError

    hung.start.call_one.return_value.get.side_effect = hung_get
    healthy.start.call_one.return_value.get.return_value = True
    proc = MagicMock()
    proc.spawn.side_effect = [hung, healthy]
    with patch("monarch._src.job.telemetry_actor.this_proc", return_value=proc):
        actor._start_samplers()
    assert len(timeouts) == 1
    assert timeouts[0] is not None and 0 < timeouts[0] < float("inf")
    assert actor._sampler_meshes == [hung, healthy]


def test_open_or_refresh_continues_after_worker_setup_failure() -> None:
    failed_host_mesh = MagicMock()
    healthy_host_mesh = MagicMock()
    client_actor = MagicMock()
    handle = tc._TelemetryHandle("fanout_test")

    def fake_bootstrap(config) -> None:
        handle._client_actor = client_actor
        handle._dashboard_info = {
            "api_url": "http://api",
            "local_url": "http://local",
            "url": "http://ext",
        }

    client_actor.start_worker_collector.call_one.return_value.get.side_effect = (
        RuntimeError("boom"),
        None,
    )

    with patch.object(handle, "_bootstrap", side_effect=fake_bootstrap):
        handle.open_or_refresh(
            {
                "failed": failed_host_mesh,
                "healthy": healthy_host_mesh,
            },
            _cfg_dict(),
        )

    assert client_actor.start_worker_collector.call_one.call_args_list == [
        call(failed_host_mesh, True),
        call(healthy_host_mesh, True),
    ]
    assert client_actor.start_worker_collector.call_one.return_value.get.call_count == 2


@pytest.mark.parametrize("failure_point", ["spawn", "activate"])
def test_start_worker_collector_stops_partially_started_proc_mesh(
    failure_point: str,
) -> None:
    actor_mesh = MagicMock()
    proc_mesh = MagicMock()
    host_mesh = MagicMock()
    telemetry_actor = tc.TelemetryActor("fanout_test", 0)

    host_mesh.spawn_procs.return_value = proc_mesh
    if failure_point == "spawn":
        proc_mesh.spawn.side_effect = RuntimeError("spawn boom")
    else:
        proc_mesh.spawn.return_value = actor_mesh
        actor_mesh.activate.call.return_value.get.side_effect = RuntimeError(
            "activate boom"
        )

    with pytest.raises(RuntimeError):
        telemetry_actor._start_worker_collector(
            host_mesh,
            tc.TelemetryActor,
            "fanout_test",
            "telemetry_hosts",
        )

    host_mesh.spawn_procs.assert_called_once_with(name="telemetry_hosts")
    proc_mesh.stop.assert_called_once_with("telemetry collector startup failed")
    proc_mesh.stop.return_value.get.assert_called_once_with(timeout=5.0)


def test_ensure_open_requires_apply_id() -> None:
    tel = tc.Telemetry(TelemetryConfig())
    with pytest.raises(RuntimeError, match="apply_id"):
        # pyrefly: ignore [invalid-cast]
        tel.ensure_open(cast(str, None))


def test_ensure_open_reraises_sidecar_error() -> None:
    apply_id = _new_apply_id()
    tel = tc.Telemetry(TelemetryConfig())
    try:
        with patch.object(tc, "get_job_sidecar") as get_sidecar:
            get_sidecar.return_value.send.return_value.get.return_value = {
                "error": "boom"
            }
            with pytest.raises(RuntimeError, match="boom"):
                tel.ensure_open(apply_id)
    finally:
        _remove_socket_dir(apply_id)


def test_persist_dir_crosses_the_wire() -> None:
    apply_id = _new_apply_id()
    tel = tc.Telemetry(
        TelemetryConfig(persist_dir="/tmp/x", client_persist_dir="/tmp/c")
    )
    try:
        with patch.object(tc, "get_job_sidecar") as get_sidecar:
            get_sidecar.return_value.send.return_value.get.return_value = {
                "telemetry_url": "http://api",
                "dashboard_url": None,
                "socket_path": "/tmp/s",
            }
            tel.ensure_open(apply_id)
        request = get_sidecar.return_value.send.call_args.args[0]
    finally:
        _remove_socket_dir(apply_id)

    config = tc._config_from_wire(request.config)
    default = tc._config_from_wire(_cfg_dict())

    assert config.persist_dir == "/tmp/x"
    assert config.client_persist_dir == "/tmp/c"
    assert default.persist_dir is None
    assert default.client_persist_dir is None


def test_bootstrap_passes_persist_dirs_to_client_actor() -> None:
    handle = tc._TelemetryHandle("apply")
    config = TelemetryConfig(persist_dir="/tmp/x", client_persist_dir="/tmp/c")
    with (
        patch.object(tc, "context") as context,
        patch.object(tc, "QueryEngine"),
        patch.object(tc, "QueryEngineAdapter"),
        patch.object(
            tc, "start_telemetry_servers", return_value={"api_url": "", "url": None}
        ),
        patch.object(tc, "_set_unix_socket_sink_path"),
    ):
        handle._bootstrap(config)

    spawn = context.return_value.actor_instance.proc_mesh.spawn
    assert spawn.call_args.args[-2:] == ("/tmp/x", "/tmp/c")


@pytest.mark.parametrize("setting, forwards", [(None, True), ("0", False)])
def test_installing_the_socket_sink_forwards_python_logs(
    monkeypatch, setting, forwards
) -> None:
    import monarch._src.actor.telemetry as actor_telemetry

    if setting is None:
        monkeypatch.delenv("MONARCH_PYTHON_LOG_TRACING", raising=False)
    else:
        monkeypatch.setenv("MONARCH_PYTHON_LOG_TRACING", setting)
    monkeypatch.setattr(tc, "_sidecar_socket_path", None)
    forward = MagicMock()
    monkeypatch.setattr(actor_telemetry, "forward_logs_to_tracing", forward)
    with (
        patch.object(tc, "_ensure_setup_actor_telemetry_provider"),
        patch.object(tc, "_set_unix_socket_sink_path"),
    ):
        tc.install_sidecar_socket_sink("/tmp/telemetry.sock")

    assert forward.called == forwards


def test_worker_collector_receives_persist_dir() -> None:
    actor_mesh = MagicMock()
    proc_mesh = MagicMock()
    host_mesh = MagicMock()
    telemetry_actor = tc.TelemetryActor(
        "fanout_test", 0, persist_dir="/tmp/x", client_persist_dir="/tmp/c"
    )
    proc_mesh.spawn.return_value = actor_mesh
    host_mesh.spawn_procs.return_value = proc_mesh
    actor_mesh.activate.call.return_value.get.return_value = [(0, True)]

    telemetry_actor._start_worker_collector(
        host_mesh,
        tc.TelemetryActor,
        "fanout_test",
        "telemetry_hosts",
    )

    # Workers write to `persist_dir`; the client override is not forwarded.
    assert proc_mesh.spawn.call_args.args[-1] == "/tmp/x"
    assert "/tmp/c" not in proc_mesh.spawn.call_args.args


def test_ensure_job_admin_sends_admin_request() -> None:
    hosts = {"hosts": MagicMock()}
    with patch.object(js, "get_job_sidecar") as get_sidecar:
        send = get_sidecar.return_value.send
        send.return_value.get.return_value = {
            "admin_url": "https://host:1729",
            "warnings": [],
        }
        url = js.ensure_job_admin(
            "apply",
            hosts,
            client_host=_CLIENT_HOST,
            admin_addr="[::]:1730",
            telemetry_url="http://telemetry",
            snapshot_interval_secs=5.0,
        )
    assert url == "https://host:1729"
    get_sidecar.assert_called_once_with("apply")
    assert send.call_args.args[0] == js.AdminRequest(
        apply_id="apply",
        host_meshes=hosts,
        client_host=_CLIENT_HOST,
        client_pid=os.getpid(),
        admin_addr="[::]:1730",
        telemetry_url="http://telemetry",
        snapshot_interval_secs=5.0,
    )


def test_ensure_job_admin_logs_sidecar_warnings() -> None:
    with (
        patch.object(js, "get_job_sidecar") as get_sidecar,
        patch.object(js.logger, "warning") as warning,
    ):
        get_sidecar.return_value.send.return_value.get.return_value = {
            "admin_url": "https://host:1729",
            "warnings": ["snapshots keep running every 30.0s"],
        }
        url = js.ensure_job_admin("apply", {}, _CLIENT_HOST, "[::]:1729", None, 0.0)
    assert url == "https://host:1729"
    warning.assert_called_once_with(
        "mesh admin: %s", "snapshots keep running every 30.0s"
    )


def test_ensure_job_admin_raises_sidecar_error() -> None:
    with patch.object(js, "get_job_sidecar") as get_sidecar:
        get_sidecar.return_value.send.return_value.get.return_value = {
            "error": "cannot bind [::]:1729"
        }
        with pytest.raises(RuntimeError, match="cannot bind"):
            js.ensure_job_admin("apply", {}, _CLIENT_HOST, "[::]:1729", None, 0.0)


@pytest.mark.parametrize(
    ("transport", "expected"),
    [
        (ChannelTransport.MetaTlsWithIpV6, "metatls(IpV6)"),
        (ChannelTransport.MetaTlsWithHostname, "metatls(Hostname)"),
        ("unix", "unix"),
        ("tcp://127.0.0.1:1234", "tcp://127.0.0.1:1234"),
    ],
)
def test_sidecar_transport_from_runtime_serializes_config_transport(
    transport: object,
    expected: str,
) -> None:
    with patch.object(
        js,
        "get_runtime_config",
        return_value={"default_transport": transport},
    ):
        assert js.sidecar_transport_from_runtime() == expected


def test_sidecar_transport_from_runtime_reads_configured_bind_spec() -> None:
    with configured(default_transport=ChannelTransport.MetaTlsWithIpV6):
        assert js.sidecar_transport_from_runtime() == "metatls(IpV6)"


def test_configure_sidecar_transport_enables_parent_transport() -> None:
    with patch.object(js, "enable_transport") as enable_transport:
        js.configure_sidecar_transport("metatls")

    enable_transport.assert_called_once_with("metatls")


# ── End-to-end: real job sidecar subprocess ───────────────────────────────────


@pytest.mark.timeout(120)
def test_job_sidecar_hosts_telemetry_query_api() -> None:
    """Launch the real job sidecar process, open telemetry over the command
    socket, and confirm the data socket is bound and the query API answers."""
    apply_id = _new_apply_id()
    dashboard_port_guard = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    dashboard_port_guard.bind(("127.0.0.1", 0))
    dashboard_port = dashboard_port_guard.getsockname()[1]
    socket_dir = telemetry_socket_dir(apply_id)
    _remove_socket_dir(apply_id)
    os.makedirs(socket_dir, mode=0o700)
    try:
        response = tc.Telemetry(
            TelemetryConfig(
                retention_secs=0,
                include_dashboard=False,
                dashboard_port=dashboard_port,
            )
        ).ensure_open(
            apply_id,
            host_meshes={},
        )
        assert isinstance(response, dict)
        telemetry_url = response["telemetry_url"]
        assert response["dashboard_url"] is None
        socket_path = response["socket_path"]
        assert isinstance(telemetry_url, str)
        assert socket_path == telemetry_socket_path(apply_id)

        dashboard_port_guard.close()
        with pytest.raises(ConnectionRefusedError):
            with socket.create_connection(("127.0.0.1", dashboard_port), timeout=2):
                pass

        client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            client.connect(socket_path)
        finally:
            client.close()

        query_response = _post_json(
            f"{telemetry_url}/api/query",
            {"sql": "SELECT COUNT(*) AS count FROM spans"},
        )
        assert "rows" in query_response

        snapshot_id = f"snapshot_{uuid.uuid4().hex}"
        ingest_response = _post_bytes(
            f"{telemetry_url}/api/ingest_snapshot/snapshots",
            _snapshot_ipc(snapshot_id),
            "application/vnd.apache.arrow.stream",
        )
        assert ingest_response == {"status": "ok"}
        snapshot_response = _post_json(
            f"{telemetry_url}/api/query",
            {
                "sql": (
                    "SELECT snapshot_id FROM snapshots "
                    f"WHERE snapshot_id = '{snapshot_id}'"
                )
            },
        )
        assert snapshot_response["rows"] == [{"snapshot_id": snapshot_id}]

        with pytest.raises(urllib.error.HTTPError) as error:
            _post_bytes(
                f"{telemetry_url}/api/ingest_snapshot/spans",
                b"not-arrow",
                "application/vnd.apache.arrow.stream",
            )
        assert error.value.code == 400
    finally:
        dashboard_port_guard.close()
        js.stop_job_sidecar(apply_id)
        _remove_socket_dir(apply_id)

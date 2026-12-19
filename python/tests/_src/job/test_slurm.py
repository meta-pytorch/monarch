# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

# pyre-unsafe

import json
import pickle
import shlex
import subprocess
from unittest.mock import MagicMock, patch

import pytest
from monarch._src.job import _slurm_batch
from monarch._src.job.job import BatchJob, job_load
from monarch._src.job.slurm import SlurmJob


def _fake_sbatch(*args, **kwargs):
    return subprocess.CompletedProcess(
        args=["sbatch"], returncode=0, stdout="Submitted batch job 12345\n", stderr=""
    )


def _fake_running_slurm(*args, **kwargs):
    command = args[0]
    if command == ["sbatch"]:
        return _fake_sbatch(*args, **kwargs)
    if command[0] == "squeue":
        return subprocess.CompletedProcess(
            args=command,
            returncode=0,
            stdout=json.dumps(
                {
                    "jobs": [
                        {
                            "job_id": 12345,
                            "job_state": ["RUNNING"],
                            "job_resources": {
                                "nodes": {
                                    "allocation": [
                                        {"name": "trainer-host"},
                                        {"name": "generator-host"},
                                    ]
                                }
                            },
                        }
                    ]
                }
            ),
            stderr="",
        )
    raise AssertionError(f"unexpected command: {command}")


def _make_job(**overrides) -> SlurmJob:
    params = {
        "meshes": {"trainer": 1, "generator": 1},
        "gpus_per_node": 8,
        "partition": "gpu",
        "time_limit": "01:00:00",
        "slurm_args": ["--qos=dev", "--account=acct"],
        "python_exe": "/venv/bin/python",
        "exclusive": True,
    }
    params.update(overrides)
    return SlurmJob(**params)


def _submitted_script(mock) -> str:
    """The script piped to the single sbatch call, asserting the call shape."""
    calls = [c for c in mock.call_args_list if c.args and c.args[0] == ["sbatch"]]
    assert len(calls) == 1, f"expected one sbatch call, got {len(calls)}"
    call = calls[0]
    assert call.kwargs.get("check") is True
    assert call.kwargs.get("text") is True
    return call.kwargs["input"]


def test_cleanup_log_context_includes_job_id() -> None:
    job = _make_job()
    job._slurm_job_id = "12345"

    assert job._cleanup_log_context() == {
        "job_type": "SlurmJob",
        "job_id": "12345",
    }


def test_legacy_cache_without_bind_to_defaults_to_none() -> None:
    legacy = _make_job()
    del legacy._bind_to

    restored = pickle.loads(pickle.dumps(legacy))

    assert restored._bind_to is None
    assert restored.can_run(_make_job()) is False


# ---- sbatch script generation ------------------------------------------------


def test_batch_mode_invokes_in_allocation_runner(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    client = "/venv/bin/python -m my.train --config foo"
    with patch(
        "monarch._src.job.slurm.subprocess.run", side_effect=_fake_sbatch
    ) as mock:
        job = _make_job()
        job.apply(client_script=client)

    script = _submitted_script(mock)
    # sbatch body is a single call to the runner with the (quoted) client command
    assert "-m monarch._src.job._slurm_batch" in script
    assert "--port 22222" in script
    assert "--bind-to" not in script
    assert shlex.quote(client) in script
    assert "--nodes=2" in script
    # the shell stays dumb: worker srun + teardown now live in the runner
    assert "srun" not in script
    assert "trap" not in script
    assert "scancel" not in script
    assert "sleep" not in script
    # a BatchJob wrapper is cached so the in-allocation client reconnects
    cached = job_load(str(tmp_path / ".monarch" / "job_state.pkl"))
    assert isinstance(cached, BatchJob)
    # The BatchJob wrapper is the running authority (its _running is always
    # self); the wrapped job is deliberately NOT pre-marked running -- batch
    # mode determines liveness from $SLURM_JOB_ID + squeue. (regression guard
    # for the JobTrait "subclasses must not set _status directly" contract)
    assert cached.active
    assert not cached._job.active


def test_external_controller_mode_has_no_client(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with patch(
        "monarch._src.job.slurm.subprocess.run", side_effect=_fake_sbatch
    ) as mock:
        job = _make_job()
        job.apply()  # no client_script -> workers only

    assert job.job_id == "12345"
    script = _submitted_script(mock)
    assert "srun" in script
    assert "run_worker_loop_forever" in script
    assert "-m monarch._src.job._slurm_batch" not in script
    assert "MONARCH_BATCH_JOB" not in script
    assert "MONARCH_SERVICE_PROC" not in script
    assert not (tmp_path / ".monarch" / "job_state.pkl").exists()


def test_external_controller_mode_uses_bind_alias(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with patch(
        "monarch._src.job.slurm.subprocess.run", side_effect=_fake_sbatch
    ) as mock:
        _make_job(bind_to="0.0.0.0").apply()

    script = _submitted_script(mock)
    assert 'f"tcp://{socket.gethostname()}:22222@tcp://0.0.0.0:22222"' in script


def test_batch_mode_passes_bind_to_to_runner(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with patch(
        "monarch._src.job.slurm.subprocess.run", side_effect=_fake_sbatch
    ) as mock:
        _make_job(bind_to="0.0.0.0").apply(client_script="/venv/bin/python train.py")

    script = _submitted_script(mock)
    assert "--bind-to 0.0.0.0" in script


def test_out_of_cluster_attaches_through_first_worker_before_meshes():
    events = []
    attached_to = [None]
    job = _make_job(out_of_cluster=True)
    job._components.telemetry = MagicMock()

    def _record_attach(address):
        events.append(("attach", address))
        attached_to[0] = address

    def _record_mesh(*, name, **kwargs):
        events.append(("mesh", name))
        return object()

    with (
        patch(
            "monarch._src.job.slurm.subprocess.run",
            side_effect=_fake_running_slurm,
        ),
        patch("monarch._src.job.job.attach", side_effect=_record_attach),
        patch(
            "monarch._src.job.job._client_attached_to",
            side_effect=lambda: attached_to[0],
        ),
        patch("monarch._src.job.slurm.attach_to_workers", side_effect=_record_mesh),
        patch(
            "monarch._src.job.job.create_job_sidecar",
            side_effect=lambda _apply_id, attach_to: events.append(
                ("sidecar", attach_to)
            ),
        ),
    ):
        job.state(cached_path=None)

    assert events == [
        ("attach", "tcp://trainer-host:22222"),
        ("sidecar", "tcp://trainer-host:22222"),
        ("mesh", "trainer"),
        ("mesh", "generator"),
    ]


def test_explicit_attach_to_overrides_automatic_worker_gateway():
    attached_to = [None]

    def _record_attach(address):
        attached_to[0] = address

    with (
        patch(
            "monarch._src.job.slurm.subprocess.run",
            side_effect=_fake_running_slurm,
        ),
        patch("monarch._src.job.job.attach", side_effect=_record_attach) as attach,
        patch(
            "monarch._src.job.job._client_attached_to",
            side_effect=lambda: attached_to[0],
        ),
        patch("monarch._src.job.slurm.attach_to_workers", return_value=object()),
    ):
        _make_job(
            out_of_cluster=True,
            attach_to="tcp://127.0.0.1:45678",
        ).state(cached_path=None)

    attach.assert_called_once_with("tcp://127.0.0.1:45678")


def test_client_cannot_reattach_through_different_gateway():
    job = _make_job()
    attached_to = [None]

    def _record_attach(address):
        if attached_to[0] is not None and attached_to[0] != address:
            raise RuntimeError("use a new process")
        attached_to[0] = address

    with (
        patch("monarch._src.job.job.attach", side_effect=_record_attach) as attach,
        patch(
            "monarch._src.job.job._client_attached_to",
            side_effect=lambda: attached_to[0],
        ),
    ):
        job._attach_client("tcp://trainer-host:22222")
        job._attach_client("tcp://trainer-host:22222")
        with pytest.raises(RuntimeError, match="use a new process"):
            job._attach_client("tcp://other-host:22222")

    assert [entry.args[0] for entry in attach.call_args_list] == [
        "tcp://trainer-host:22222",
        "tcp://other-host:22222",
    ]


def test_out_of_cluster_reuses_process_attachment_after_job_reload():
    attached_to = [None]

    def _record_attach(address):
        attached_to[0] = address

    with (
        patch(
            "monarch._src.job.slurm.subprocess.run",
            side_effect=_fake_running_slurm,
        ),
        patch("monarch._src.job.job.attach", side_effect=_record_attach) as attach,
        patch(
            "monarch._src.job.job._client_attached_to",
            side_effect=lambda: attached_to[0],
        ),
        patch("monarch._src.job.slurm.attach_to_workers", return_value=object()),
    ):
        job = _make_job(out_of_cluster=True)
        job.state(cached_path=None)
        job.state(cached_path=None)

        reloaded = pickle.loads(job.dumps())
        reloaded.state(cached_path=None)

    attach.assert_called_once_with("tcp://trainer-host:22222")


def test_in_cluster_state_does_not_attach_client_gateway():
    with (
        patch(
            "monarch._src.job.slurm.subprocess.run",
            side_effect=_fake_running_slurm,
        ),
        patch("monarch._src.job.job.attach") as attach,
        patch("monarch._src.job.slurm.attach_to_workers", return_value=object()),
    ):
        _make_job().state(cached_path=None)

    attach.assert_not_called()


def test_worker_bootstrap_uses_bare_address():
    with (
        patch("socket.gethostname", return_value="worker-a"),
        patch("monarch.actor.run_worker_loop_forever") as run_worker,
    ):
        exec(_slurm_batch._worker_bootstrap(22222, None), {})

    run_worker.assert_called_once_with(
        address="tcp://worker-a:22222",
        ca="trust_all_connections",
    )


@pytest.mark.parametrize(
    ("bind_to", "expected_bind_url"),
    [
        ("0.0.0.0", "tcp://0.0.0.0:22222"),
        ("::", "tcp://[::]:22222"),
    ],
)
def test_worker_bootstrap_uses_bind_alias(bind_to, expected_bind_url):
    with (
        patch("socket.gethostname", return_value="worker-a"),
        patch("monarch.actor.run_worker_loop_forever") as run_worker,
    ):
        exec(_slurm_batch._worker_bootstrap(22222, bind_to), {})

    run_worker.assert_called_once_with(
        address=f"tcp://worker-a:22222@{expected_bind_url}",
        ca="trust_all_connections",
    )


@pytest.mark.parametrize("bind_to", ["0.0.0.0:22222", "tcp://0.0.0.0", "worker"])
def test_bind_to_rejects_values_that_are_not_ip_addresses(bind_to):
    with pytest.raises(ValueError, match="without a port"):
        _make_job(bind_to=bind_to)


def test_can_run_compares_bind_to():
    job = _make_job(bind_to="0.0.0.0")
    with patch.object(job, "_jobs_active", return_value=True):
        assert job.can_run(_make_job(bind_to="0.0.0.0"))
        assert not job.can_run(_make_job(bind_to="127.0.0.1"))


def test_state_attaches_each_mesh_by_worker_address():
    job = _make_job()
    job._slurm_job_id = "12345"
    job._all_hostnames = ["worker-a", "worker-b"]

    with (
        patch.object(job, "_jobs_active", return_value=True),
        patch(
            "monarch._src.job.slurm.attach_to_workers", return_value=object()
        ) as attach,
    ):
        job._state()

    assert attach.call_count == 2
    assert attach.call_args_list[0].kwargs["workers"] == ["tcp://worker-a:22222"]
    assert attach.call_args_list[1].kwargs["workers"] == ["tcp://worker-b:22222"]


def _fake_slurm_cli(job_info, hostlists=None, other_jobs=()):
    """A ``subprocess.run`` stand-in whose ``squeue`` reports ``job_info`` as job
    12345, after any ``other_jobs``.

    ``hostlists`` maps a hostlist expression to what ``scontrol show hostnames``
    prints for it.
    """
    hostlists = hostlists or {}
    jobs = [*other_jobs, {"job_id": 12345, **job_info}]

    def _run(*args, **kwargs):
        command = args[0]
        if command[0] == "squeue":
            stdout = json.dumps({"jobs": jobs})
        elif command[:3] == ["scontrol", "show", "hostnames"]:
            stdout = hostlists[command[3]]
        elif command[0] == "scancel":
            stdout = ""
        else:
            raise AssertionError(f"unexpected command: {command}")
        return subprocess.CompletedProcess(command, 0, stdout=stdout, stderr="")

    return _run


@pytest.mark.parametrize(
    "job_info, hostlists",
    [
        pytest.param(
            {
                "job_state": ["RUNNING"],
                "job_resources": {
                    "nodes": {"allocation": [{"name": "host-a"}, {"name": "host-b"}]}
                },
            },
            {},
            id="nodes-allocation",
        ),
        pytest.param(
            # ``job_resources`` as printed by ``squeue --json`` on Slurm 23.11
            # (see #2330). Slurm 22.05 uses the same layout, with a plain string
            # as ``job_state``.
            {
                "job_state": "RUNNING",
                "job_resources": {
                    "nodes": "host-[a-b]",
                    "allocated_hosts": 2,
                    "allocated_nodes": [
                        {"nodename": "host-a", "cpus_used": 0},
                        {"nodename": "host-b", "cpus_used": 0},
                    ],
                },
            },
            {},
            id="allocated-nodes",
        ),
        pytest.param(
            # Slurm 21.08 keys ``allocated_nodes`` by index and leaves out the
            # node names, so they have to come from the hostlist expression.
            {
                "job_state": "RUNNING",
                "job_resources": {
                    "nodes": "host-[a-b]",
                    "allocated_hosts": 2,
                    "allocated_nodes": {
                        "0": {"cpus": 1, "memory": 1},
                        "1": {"cpus": 1, "memory": 1},
                    },
                },
            },
            {"host-[a-b]": "host-a\nhost-b\n"},
            id="hostlist-expression",
        ),
    ],
)
def test_wait_for_job_start_reads_hostnames_from_each_squeue_layout(
    job_info, hostlists
):
    job = _make_job()
    job._slurm_job_id = "12345"
    with patch(
        "monarch._src.job.slurm.subprocess.run",
        side_effect=_fake_slurm_cli(job_info, hostlists),
    ):
        hostnames = job._wait_for_job_start("12345", expected_nodes=2, timeout=5)
    assert hostnames == ["host-a", "host-b"]


@pytest.mark.parametrize("other_state", ["COMPLETED", "RUNNING"])
def test_job_info_ignores_other_jobs_listed_by_squeue(other_state, monkeypatch):
    # Slurm 21.08 and 22.05 list every job, even with --job.
    def _job_info(state, hostnames):
        return {
            "job_state": state,
            "job_resources": {"allocated_nodes": [{"nodename": h} for h in hostnames]},
        }

    monkeypatch.setenv("MONARCH_BATCH_JOB", "1")
    other_job = {"job_id": 12344, **_job_info(other_state, ["other-a", "other-b"])}
    job = _make_job()
    job._slurm_job_id = "12345"
    with patch(
        "monarch._src.job.slurm.subprocess.run",
        side_effect=_fake_slurm_cli(
            _job_info("RUNNING", ["host-a", "host-b"]), other_jobs=[other_job]
        ),
    ):
        assert job._jobs_active()
        hostnames = job._wait_for_job_start("12345", expected_nodes=2, timeout=5)
        assert job._get_job_info_json("12346") is None
    assert hostnames == ["host-a", "host-b"]


def _scontrol_fails(command):
    raise subprocess.CalledProcessError(1, command, stderr="no configuration source")


def _scontrol_rejects_hostlist(command):
    # scontrol reports an invalid hostlist on stderr but still exits with 0.
    return subprocess.CompletedProcess(
        command, 0, stdout="", stderr=f"Invalid hostlist: {command[3]}\n"
    )


@pytest.mark.parametrize(
    "scontrol, message",
    [
        (_scontrol_fails, "Failed to expand.*no configuration source"),
        (_scontrol_rejects_hostlist, "Failed to expand.*Invalid hostlist"),
    ],
)
def test_wait_for_job_start_reports_unexpandable_hostlist(scontrol, message):
    job = _make_job()
    job._slurm_job_id = "12345"
    job_info = {"job_state": ["RUNNING"], "job_resources": {"nodes": "host-[a-"}}
    fake_cli = _fake_slurm_cli(job_info)

    def _run(*args, **kwargs):
        if args[0][0] == "scontrol":
            return scontrol(args[0])
        return fake_cli(*args, **kwargs)

    with patch("monarch._src.job.slurm.subprocess.run", side_effect=_run):
        with pytest.raises(RuntimeError, match=message):
            job._wait_for_job_start("12345", expected_nodes=2, timeout=5)


@pytest.mark.parametrize(
    "job_resources, keys",
    [
        pytest.param(None, r"\[\]", id="no-job-resources"),
        pytest.param(
            {"nodes": {"count": 2}, "cpus": 2},
            r"\['cpus', 'nodes'\]",
            id="no-allocation",
        ),
        pytest.param(
            {"allocated_nodes": [{"cpus_used": 0}]},
            r"\['allocated_nodes'\]",
            id="no-nodename",
        ),
    ],
)
def test_wait_for_job_start_reports_unknown_squeue_layout(job_resources, keys):
    job = _make_job()
    job._slurm_job_id = "12345"
    job_info = {
        "job_id": 12345,
        "job_state": ["RUNNING"],
        "job_resources": job_resources,
    }
    with patch(
        "monarch._src.job.slurm.subprocess.run", side_effect=_fake_slurm_cli(job_info)
    ):
        with pytest.raises(
            RuntimeError,
            match=f"Could not find the allocated nodes of SLURM job 12345 .*{keys}",
        ):
            job._wait_for_job_start("12345", expected_nodes=2, timeout=5)


def test_submit_raises_when_job_id_unparseable(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    no_id = subprocess.CompletedProcess(["sbatch"], 0, stdout="(nothing)\n", stderr="")
    with patch("monarch._src.job.slurm.subprocess.run", return_value=no_id):
        with pytest.raises(RuntimeError, match="parse job ID"):
            _make_job()._submit_slurm_job(2)


def test_submit_wraps_sbatch_failure(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    err = subprocess.CalledProcessError(1, ["sbatch"], stderr="boom")
    with patch("monarch._src.job.slurm.subprocess.run", side_effect=err):
        with pytest.raises(RuntimeError, match="Failed to submit SLURM job"):
            _make_job()._submit_slurm_job(2)


def test_account_and_qos_kwargs_emit_sbatch_directives(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with patch(
        "monarch._src.job.slurm.subprocess.run", side_effect=_fake_sbatch
    ) as mock:
        job = _make_job(account="monarch", qos="h100_dev", slurm_args=[])
        job.apply()

    script = _submitted_script(mock)
    assert "#SBATCH --account=monarch" in script
    assert "#SBATCH --qos=h100_dev" in script


def test_account_and_qos_omitted_when_unset(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with patch(
        "monarch._src.job.slurm.subprocess.run", side_effect=_fake_sbatch
    ) as mock:
        job = _make_job(slurm_args=[])  # neither kwarg passed
        job.apply()

    script = _submitted_script(mock)
    assert "--account" not in script
    assert "--qos" not in script


# ---- $SLURM_JOB_ID fallback + _kill lifecycle --------------------------------


def test_job_id_fallback_order(monkeypatch):
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    monkeypatch.delenv("MONARCH_BATCH_JOB", raising=False)
    job = _make_job()
    assert job.job_id is None

    # Outside batch mode the $SLURM_JOB_ID fallback must NOT fire: an external
    # controller could itself be running inside an unrelated SLURM allocation,
    # and adopting that id would query/scancel the wrong job.
    monkeypatch.setenv("SLURM_JOB_ID", "99999")
    assert job.job_id is None

    # Reloaded inside its own batch allocation, it adopts $SLURM_JOB_ID.
    monkeypatch.setenv("MONARCH_BATCH_JOB", "1")
    assert job.job_id == "99999"

    # A submitted id always takes precedence over the env.
    job._slurm_job_id = "12345"
    assert job.job_id == "12345"


def test_kill_is_noop_inside_batch_allocation(monkeypatch):
    # The in-allocation client must not scancel its own allocation; the runner
    # owns teardown. BatchJob registers _kill as the client's atexit hook.
    monkeypatch.setenv("MONARCH_BATCH_JOB", "1")
    monkeypatch.setenv("SLURM_JOB_ID", "99999")
    job = _make_job()
    with patch("monarch._src.job.slurm.subprocess.run") as run:
        job._kill()
    run.assert_not_called()


def test_kill_scancels_for_external_client(monkeypatch):
    monkeypatch.delenv("MONARCH_BATCH_JOB", raising=False)
    job = _make_job()
    job._slurm_job_id = "777"
    seen = []

    def _record(*args, **kwargs):
        seen.append(args[0])
        return subprocess.CompletedProcess(args[0], 0, stdout="", stderr="")

    with patch("monarch._src.job.slurm.subprocess.run", side_effect=_record):
        job._kill()
    assert ["scancel", "777"] in seen
    assert job.job_id is None


def test_job_id_after_reattaching_to_cached_job(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("MONARCH_BATCH_JOB", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    cached_path = str(tmp_path / "job_state.pkl")
    with (
        patch("monarch._src.job.slurm.subprocess.run", side_effect=_fake_running_slurm),
        patch.object(SlurmJob, "_connect_host_meshes", return_value={}),
    ):
        submitted = _make_job()
        submitted.apply()
        submitted.dump(cached_path)

        job = _make_job()
        job.state(cached_path=cached_path)

    assert job.apply_id == submitted.apply_id
    assert job.job_id == "12345"


def test_jobs_active_for_reloaded_batch_job(monkeypatch):
    # A job reloaded inside its own batch allocation pickles as not_running (the
    # launcher never marked it), but batch mode treats it as active and confirms
    # liveness via squeue on $SLURM_JOB_ID rather than the local flag.
    monkeypatch.setenv("MONARCH_BATCH_JOB", "1")
    monkeypatch.setenv("SLURM_JOB_ID", "424242")
    job = _make_job()
    assert not job.active  # freshly unpickled: no local launch state
    assert job._slurm_job_id is None
    with patch.object(
        SlurmJob, "_get_job_info_json", return_value={"job_state": ["RUNNING"]}
    ) as info:
        assert job._jobs_active() is True
    info.assert_called_once_with("424242")


# ---- the in-allocation runner ------------------------------------------------


class _FakeWorkers:
    """Stands in for the backgrounded worker srun Popen."""

    def __init__(self, *, wait_times_out: bool = False):
        self._wait_times_out = wait_times_out
        self.terminated = False
        self.killed = False

    def poll(self):
        return None  # still running when the client exits

    def terminate(self):
        self.terminated = True

    def wait(self, timeout=None):
        if self._wait_times_out:
            raise subprocess.TimeoutExpired(cmd="srun", timeout=timeout)
        return 0

    def kill(self):
        self.killed = True


def _run_runner(
    monkeypatch, workers, client="/venv/bin/python -m my.train --config foo"
):
    captured = {}

    def _fake_run(cmd, *a, **k):
        captured["client_cmd"] = cmd
        captured["env"] = k.get("env")
        return subprocess.CompletedProcess(cmd, 7)

    monkeypatch.setattr(_slurm_batch.subprocess, "Popen", lambda cmd, *a, **k: workers)
    monkeypatch.setattr(_slurm_batch.subprocess, "run", _fake_run)
    with pytest.raises(SystemExit) as exc:
        _slurm_batch.main(["--port", "22222", client])
    return exc.value.code, captured


def test_runner_marks_client_and_tears_down_workers(monkeypatch):
    workers = _FakeWorkers()
    code, captured = _run_runner(monkeypatch, workers)

    assert code == 7  # client's exit status propagates
    # client runs as argv (no shell) with the batch marker set
    assert captured["client_cmd"] == [
        "/venv/bin/python",
        "-m",
        "my.train",
        "--config",
        "foo",
    ]
    assert captured["env"]["MONARCH_BATCH_JOB"] == "1"
    assert workers.terminated is True
    assert workers.killed is False


def test_runner_kills_workers_if_terminate_times_out(monkeypatch):
    workers = _FakeWorkers(wait_times_out=True)
    _run_runner(monkeypatch, workers)
    assert workers.terminated is True
    assert workers.killed is True  # falls back to SIGKILL when terminate hangs

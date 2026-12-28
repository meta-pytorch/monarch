# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

# pyre-unsafe

"""
Decorator to run a test function in an isolated subprocess.

This is useful when a test needs process-level isolation (e.g., because it
uses a per-process singleton). The decorator replaces the test with a wrapper
that spawns a subprocess, runs the original test function in it, and
communicates the result back via OS pipes.

The test function is sent to the subprocess via cloudpickle over a pipe,
so no special import machinery is needed.

Result communication:
  - On success, skip, or exception: the subprocess writes a pickled result
    dict to a result pipe and exits with code 0.
  - On crash (segfault, kill, etc.): nothing is written and exit code != 0.
  The parent uses the result only when the subprocess exits cleanly.
"""

import asyncio
import functools
import os
import pickle
import signal
import subprocess
import sys
import tempfile
import traceback

import cloudpickle
import pytest


def isolate_in_subprocess(test_fn=None, *, env=None, timeout=None):
    """Decorator that runs a test in a separate subprocess.

    Usage::

        @isolate_in_subprocess
        async def test_something():
            ...

        @isolate_in_subprocess(env={"FOO": "bar"})
        async def test_with_env():
            ...

    Args:
        env: Extra environment variables for the subprocess.
        timeout: If set, the most seconds for the whole exchange with the
            subprocess: sending it the test, its run, its result and its exit.
            On expiry, or if the parent fails, the subprocess's process group
            is killed and reaped within a bounded time, and the test fails.
            Without it, the parent waits as long as it takes.

    The decorated function can be sync or async. ``pytest.mark`` decorators
    applied *before* this decorator (i.e. listed after it in source) are
    evaluated by pytest in the parent process as usual.
    """
    if test_fn is None:
        return functools.partial(isolate_in_subprocess, env=env, timeout=timeout)

    if env is None:
        env = {}

    @functools.wraps(test_fn)
    def wrapper(*args, **kwargs):
        if timeout is not None:
            _run_with_deadline(test_fn, args, kwargs, env, timeout)
            return

        # Pipe for sending the pickled test function + args (parent writes, child reads).
        fn_read_fd, fn_write_fd = os.pipe()
        # Pipe for receiving the result (child writes, parent reads).
        result_read_fd, result_write_fd = os.pipe()

        launch_cmd, sub_env = _launch([str(fn_read_fd), str(result_write_fd)], env)

        proc = subprocess.Popen(
            launch_cmd,
            env=sub_env,
            pass_fds=(fn_read_fd, result_write_fd),
            start_new_session=True,
        )
        # Close the child's ends in the parent.
        os.close(fn_read_fd)
        os.close(result_write_fd)

        runtime_config = _runtime_config()

        # Send the test function, its arguments, and the runtime config to the child.
        with os.fdopen(fn_write_fd, "wb") as f:
            cloudpickle.dump((test_fn, args, kwargs, runtime_config), f)

        returncode = proc.wait()

        # Read the result before killing the process group, since we need
        # the pipe data while the child's fd is still valid.
        if returncode == 0:
            with os.fdopen(result_read_fd, "rb") as f:
                data = f.read()
        else:
            os.close(result_read_fd)
            data = None

        # Kill the entire process group to clean up any leaked child
        # processes (e.g. spawned proc meshes, worker processes).
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            pass  # Already gone.

        if returncode != 0:
            pytest.fail(
                f"Subprocess crashed with exit code {returncode}", pytrace=False
            )

        if not data:
            pytest.fail(
                "Subprocess exited cleanly but produced no result", pytrace=False
            )

        _report(pickle.loads(data))

    # pyrefly: ignore [missing-attribute]
    wrapper.__wrapped__ = test_fn
    return wrapper


def _report(result):
    """Pass, skip or fail the test as the subprocess's result says."""
    if result["status"] == "passed":
        return
    elif result["status"] == "skipped":
        pytest.skip(result["reason"])
    elif result["status"] == "failed":
        pytest.fail(
            f"{result['exc_type']}: {result['message']}\n\n"
            f"Subprocess traceback:\n{result['traceback']}",
            pytrace=False,
        )


# How long to wait for a killed subprocess to be reaped.
_REAP_TIMEOUT = 10.0


def _kill_and_reap(proc):
    """Kill the subprocess's process group, and reap the subprocess within
    `_REAP_TIMEOUT` seconds."""
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except OSError:
        pass  # Already gone.
    try:
        proc.wait(timeout=_REAP_TIMEOUT)
    except subprocess.TimeoutExpired:
        pytest.fail(
            f"Subprocess {proc.pid} wasn't reaped within {_REAP_TIMEOUT}s of being killed",
            pytrace=False,
        )


def _launch(child_args, env):
    """The command and environment that run `subprocess_main` with
    `child_args`."""
    sub_env = {**os.environ, **env}

    if "FB_XAR_INVOKED_NAME" in os.environ:
        # PAR/XAR mode: sys.executable is the PAR's bundled Python
        # runtime which cannot run arbitrary scripts.  Re-invoke the
        # PAR binary itself with PAR_MAIN_OVERRIDE pointing at this
        # module, following the pattern from proc_mesh.py.
        launch_cmd = [sys.argv[0], *child_args]
        sub_env["PAR_MAIN_OVERRIDE"] = "isolate_in_subprocess"
        sub_env["PYTHONPATH"] = os.pathsep.join(sys.path)
    else:
        # OSS: use the Python interpreter directly.
        launch_cmd = [sys.executable, os.path.abspath(__file__), *child_args]
        # Ensure sibling test modules are importable.
        my_dir = os.path.dirname(os.path.abspath(__file__))
        sub_env["PYTHONPATH"] = os.pathsep.join(
            filter(None, [my_dir, sub_env.get("PYTHONPATH", "")])
        )
    return launch_cmd, sub_env


def _runtime_config():
    """The current runtime config, to restore in the child."""
    # Some config values contain unpicklable Rust objects, so we filter
    # to only those that survive pickling.
    from monarch.config import get_runtime_config

    runtime_config = {}
    for k, v in get_runtime_config().items():
        try:
            pickle.dumps(v)
            runtime_config[k] = v
        except Exception:
            pass
    return runtime_config


def _after_launch(proc):
    """Called with the subprocess right after it starts. A test replaces it
    to inject a failure there."""


def _run_with_deadline(test_fn, args, kwargs, env, timeout):
    """Run the test in a subprocess with the whole exchange under one
    deadline of `timeout` seconds: the run, the result over its stdout, and
    the exit. The request goes to it as a file on its stdin, written before
    the launch, so no pipe write can block. `communicate` reads the result
    while the subprocess runs, so a large result can't block past the
    deadline either. From the launch, a `finally` owns the subprocess:
    whatever happens, including a failure in the parent, it kills the process
    group, reaps the subprocess within a bounded time, and closes the result
    pipe and the request file."""
    with tempfile.TemporaryFile() as request:
        request.write(cloudpickle.dumps((test_fn, args, kwargs, _runtime_config())))
        request.seek(0)
        launch_cmd, sub_env = _launch(["--stdio"], env)
        proc = subprocess.Popen(
            launch_cmd,
            env=sub_env,
            stdin=request,
            stdout=subprocess.PIPE,
            start_new_session=True,
        )
        result = None
        returncode = None
        try:
            _after_launch(proc)
            result, _ = proc.communicate(timeout=timeout)
            returncode = proc.returncode
        except subprocess.TimeoutExpired:
            pass
        finally:
            try:
                _kill_and_reap(proc)
            finally:
                proc.stdout.close()
    if returncode is None:
        pytest.fail(
            f"Subprocess didn't exit within {timeout}s, so its process group was killed",
            pytrace=False,
        )
    if returncode != 0:
        pytest.fail(f"Subprocess crashed with exit code {returncode}", pytrace=False)
    if not result:
        pytest.fail("Subprocess exited cleanly but produced no result", pytrace=False)
    _report(pickle.loads(result))


def _run_test(test_fn, args=(), kwargs=None):
    """Run *test_fn* and return a result dict."""
    if kwargs is None:
        kwargs = {}
    try:
        if asyncio.iscoroutinefunction(test_fn):
            asyncio.run(test_fn(*args, **kwargs))
        else:
            test_fn(*args, **kwargs)
        return {"status": "passed"}
    except pytest.skip.Exception as e:
        return {"status": "skipped", "reason": str(e)}
    except BaseException as e:
        return {
            "status": "failed",
            "exc_type": type(e).__name__,
            "message": str(e),
            "traceback": traceback.format_exc(),
        }


def subprocess_main() -> None:
    """Entry point: read a cloudpickled test function from a pipe, run it."""
    if sys.argv[1] == "--stdio":
        # The request comes on stdin and the result goes on stdout. Keep the
        # result on a descriptor of its own, which this process's children
        # don't inherit, and send everything else written to stdout to
        # stderr.
        fn_read_fd = os.dup(0)
        result_write_fd = os.dup(1)
        os.dup2(2, 1)
    else:
        fn_read_fd = int(sys.argv[1])
        result_write_fd = int(sys.argv[2])

    with os.fdopen(fn_read_fd, "rb") as f:
        test_fn, args, kwargs, runtime_config = pickle.load(f)

    # Restore the parent's runtime config in this subprocess.
    from monarch.config import configure

    configure(**runtime_config)

    result = _run_test(test_fn, args, kwargs)

    with os.fdopen(result_write_fd, "wb") as f:
        f.write(pickle.dumps(result))

    sys.exit(0)


if __name__ == "__main__":
    subprocess_main()

# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Scatter a batch of prompts across a scheduler-launched pool of generators.

A scheduler starts the application's processes and stays responsible for
them. Each process chooses the actor it exposes, here its `Generator`. The
client ends up with a typed reference to that actor in every process, with no
worker loop and no `attach_to_workers`. No host agent is exchanged, and the
client gets no host-management reference.

The client listens and the workers dial in. The driver, which is the client
and launches the workers as a scheduler would, opens one rendezvous. Before it
starts any worker, it posts one offer per expected worker:
`rendezvous.accept(address, Generator, ...)`, offering its own root client. Each worker
gets only the address as text and its index. The worker parses the address,
spawns its `Generator` in its own process and calls
`rendezvous.connect(address, Actor, actor=generator, ...)`, offering its generator and
taking the driver's root client in return.

The generators that have joined when the driver stops waiting make its
pool. The driver holds a separate one-rank reference to each, not a mesh, so
it scatters a batch of prompts with a loop: one `generate` call per prompt,
round-robin across the pool. It passes when every prompt comes back once. A
generator that returns no rollout is named as missing. One that never joins
gets no prompts, and the batch completes on the others.

In `late_join`, the trainer opens the rendezvous and the client dials it.
Here, the client opens the rendezvous and the generators dial it. In both
examples, the client gets a reference to an actor already running in the
other process.

The driver starts every worker on its own host, so they all talk over Unix
domain sockets. The driver reaches each generator at the address its
reference carries. Use trusted addresses: connected callers can invoke the
offered actors' endpoints.
"""

import argparse
import math
import signal
import subprocess
import sys
import threading
import time
from typing import NamedTuple, TypeVar

from monarch._rust_bindings.monarch_hyperactor.shape import Extent
from monarch._rust_bindings.monarch_hyperactor.supervision import SupervisionError
from monarch._src.actor import rendezvous
from monarch._src.actor.future import Future
from monarch._src.actor.rendezvous import RendezvousAddr
from monarch.actor import (
    Actor,
    ActorError,
    context,
    enable_transport,
    endpoint,
    this_proc,
)

# Prompts in the driver's batch for each worker it starts.
PROMPTS_PER_WORKER = 4
# How long a worker's connection request may wait at the driver's rendezvous,
# in seconds. The driver posts every offer before it starts a worker, so a
# request normally pairs at once.
CONNECT_TIMEOUT = 30.0
# Seconds the driver allows for all `generate` replies together, after its
# wait for the pairings ends.
REPLY_TIMEOUT = 10.0
# Seconds a worker gets to exit after SIGTERM, and again after SIGKILL.
STOP_GRACE = 10.0
# Longest the driver waits at a time before checking for a stop request.
POLL_INTERVAL = 0.2
# Failures that leave an offer, or a prompt's rollout, uncredited.
CALL_FAILURES = (TimeoutError, RuntimeError, ActorError, SupervisionError)

R = TypeVar("R")


def say(line: str) -> None:
    """Print one line at once, even when stdout is a file."""
    print(line, flush=True)


class Rollout(NamedTuple):
    """One generator's answer to one prompt, as `Generator.generate` returns
    it."""

    # The prompt this rollout answers.
    prompt: int
    # The generator's worker index, assigned by the driver when it started the
    # worker.
    generator: int
    # A simulated completion.
    text: str


class Generator(Actor):
    """A rollout generator running inside the worker process that spawned
    it."""

    def __init__(self, index: int) -> None:
        self._index = index

    @endpoint
    def generate(self, prompt: int) -> Rollout:
        """Return a rollout for `prompt`, tagged with this generator's index."""
        return Rollout(prompt, self._index, f"completion {prompt}.{self._index}")


class StopRequest:
    """Whether the driver has been asked to stop. The driver's SIGINT and
    SIGTERM handler sets it, and only the main thread reads it. It is a plain
    attribute because a signal handler can interrupt another, and a lock taken
    in one would deadlock the next."""

    def __init__(self) -> None:
        self.requested = False

    def request(self, signum: int, frame: object) -> None:
        self.requested = True


class Stopped(Exception):
    """The driver was asked to stop, by SIGINT or SIGTERM."""


def wait_for(future: Future[R], deadline: float, stop: StopRequest) -> R:
    """Return `future`'s result. Wait at most `POLL_INTERVAL` at a time, raise
    `Stopped` once a stop is requested, and raise `TimeoutError` once
    `deadline` passes. A timed-out `get` doesn't consume these futures, so
    waiting again still sees the result."""
    while True:
        if stop.requested:
            raise Stopped
        try:
            return future.get(
                timeout=max(min(deadline - time.monotonic(), POLL_INTERVAL), 0.0)
            )
        except TimeoutError:
            if time.monotonic() >= deadline:
                raise


def start_worker(
    address: RendezvousAddr,
    index: int,
    stall: bool,
    log_dir: str,
    workers: list[subprocess.Popen[bytes]],
) -> None:
    """Start one worker as a scheduler would: this same executable, given only
    the driver's address and the worker's index, and add it to `workers` at
    once. It stays in the driver's process group, so a Ctrl-C at the terminal
    reaches it too."""
    command = [sys.argv[0], "worker", str(address), str(index)]
    if stall:
        command.append("--stall")
    with open(f"{log_dir}/worker-{index}.log", "wb") as log:
        workers.append(
            subprocess.Popen(
                command, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT
            )
        )


def wait_for_pairings(
    pending_generators: list[Generator],
    deadline: float,
    stop: StopRequest,
) -> list[Generator]:
    """Collect the client's pool of generators.

    The client posts one offer per expected worker and gets a pending
    generator mesh from each. Start all their `initialized` futures, then
    wait in offer order and keep each mesh whose future succeeds.

    All waits share one deadline. After it passes, check the remaining
    futures for results that are already ready. A pairing that finishes
    after the client has moved on gets no prompts.
    """
    pending = [(generator, generator.initialized) for generator in pending_generators]
    paired = []
    timed_out = False
    for generator, initialized in pending:
        try:
            wait_for(initialized, deadline, stop)
        except TimeoutError:
            timed_out = True
            continue
        except RuntimeError as e:
            say(f"driver: an offer failed: {e}")
            continue
        paired.append(generator)
    if timed_out:
        say(
            f"driver: deadline reached with {len(paired)} of {len(pending_generators)} offers taken"
        )
    return paired


def scatter(pool: list[Generator], batch: int, stop: StopRequest) -> list[Rollout]:
    """Deal prompts `0` to `batch - 1` round-robin across the pool, prompt `k`
    to member `k mod m`, and return the rollouts read in one pass over the
    calls. The pool is separate one-rank references, not a mesh, so the
    scatter is a loop with one call per prompt. Every call is sent before any
    is observed. A deadline `REPLY_TIMEOUT` after the first request bounds
    the blocking waits; once it has passed, each remaining call is read
    without waiting. A prompt that gets no rollout is not dealt again."""
    deadline = time.monotonic() + REPLY_TIMEOUT
    calls = [(k, pool[k % len(pool)].generate.call_one(k)) for k in range(batch)]
    rollouts = []
    for prompt, call in calls:
        try:
            rollouts.append(wait_for(call, deadline, stop))
        except CALL_FAILURES as e:
            say(f"driver: prompt {prompt} got no rollout: {type(e).__name__}")
    return rollouts


def stop_workers(workers: list[subprocess.Popen[bytes]]) -> bool:
    """Stop every worker started: SIGTERM, then SIGKILL to any still running
    after `STOP_GRACE`, and reap each, waiting at most `STOP_GRACE` after the
    SIGKILL. `Popen` signals only a child it hasn't reaped, so a reused pid is
    never hit. Return whether every worker was reaped."""
    for worker in workers:
        worker.terminate()
    deadline = time.monotonic() + STOP_GRACE
    survivors = []
    for worker in workers:
        try:
            worker.wait(timeout=max(deadline - time.monotonic(), 0.0))
        except subprocess.TimeoutExpired:
            worker.kill()
            survivors.append(worker)
    reaped = True
    for worker in survivors:
        try:
            worker.wait(timeout=STOP_GRACE)
        except subprocess.TimeoutExpired:
            say(f"driver: worker pid {worker.pid} still runs after SIGKILL")
            reaped = False
    if reaped:
        say(f"driver: stopped and reaped {len(workers)} workers")
    return reaped


def report(batch: int, rollouts: list[Rollout], alive: list[bool], reaped: bool) -> int:
    """Log each rollout and the generators reached, name each missing
    generator, and return the driver's exit status: 0 only if every prompt
    came back once and every worker was reaped. A generator counts as reached
    only through a rollout it returned. `alive[i]` says whether worker `i` was
    running when the wait for pairings ended."""
    for rollout in sorted(rollouts):
        say(
            f"driver: prompt {rollout.prompt} answered by generator {rollout.generator}"
        )
    reached = sorted({rollout.generator for rollout in rollouts})
    say(f"driver: reached generators {reached}")
    for index in sorted(set(range(len(alive))) - set(reached)):
        state = "still running" if alive[index] else "exited"
        say(f"driver: missing generator {index} ({state} when the wait ended)")
    # Each prompt is sent once, so the rollouts answer every prompt once
    # exactly when none is unanswered.
    unanswered = sorted(set(range(batch)) - {rollout.prompt for rollout in rollouts})
    if unanswered:
        say(f"driver: unanswered prompts {unanswered}")
    else:
        say(f"driver: all {batch} prompts answered")
    passed = reaped and not unanswered
    say(f"driver: result: {'PASS' if passed else 'FAIL'}")
    return 0 if passed else 1


def run_driver(
    count: int, stall: int | None, deadline: float, log_dir: str, stop: StopRequest
) -> int:
    address = rendezvous.open()
    # Offer the driver's root client once per worker before launching them.
    # Expect each worker to connect and offer its own `Generator`. Each
    # generator runs on one proc, so expect the scalar region. Each `accept`
    # returns a pending mesh typed as `Generator`.
    scalar = Extent([], []).region
    pending_generators = [
        rendezvous.accept(
            address, Generator, actor=context().actor_instance, region=scalar
        )
        for _ in range(count)
    ]
    say(f"driver: {count} offers posted at {address}")
    workers: list[subprocess.Popen[bytes]] = []
    batch = PROMPTS_PER_WORKER * count
    rollouts: list[Rollout] = []
    alive: list[bool] = []
    try:
        for index in range(count):
            if stop.requested:
                break
            start_worker(address, index, index == stall, log_dir, workers)
            say(f"driver: started worker {index} (pid {workers[-1].pid})")
        pool = wait_for_pairings(pending_generators, time.monotonic() + deadline, stop)
        alive = [worker.poll() is None for worker in workers]
        if pool:
            rollouts = scatter(pool, batch, stop)
        else:
            say("driver: no generators joined")
    except Stopped:
        pass
    finally:
        reaped = stop_workers(workers)
    if stop.requested:
        say("driver: interrupted")
        return 130
    return report(batch, rollouts, alive, reaped)


def run_worker(address: RendezvousAddr, index: int, stall: bool) -> None:
    # `this_proc()` is this process, so the generator runs inside the process
    # the scheduler started.
    generator = this_proc().spawn("generator", Generator, index)
    generator.initialized.get()
    if stall:
        say(f"worker {index}: stalling before connecting")
        threading.Event().wait()
    # The driver offers its root client, a single actor in no mesh, so expect
    # the scalar region. Naming `Actor` accepts any class.
    driver = rendezvous.connect(
        address,
        Actor,
        actor=generator,
        region=Extent([], []).region,
        timeout=CONNECT_TIMEOUT,
    )
    driver.initialized.get()
    say(f"worker {index}: connected to driver {driver.actor_addrs()[0]}")
    # Keep serving the generator until the driver stops this worker.
    threading.Event().wait()


def main() -> None:
    parser = argparse.ArgumentParser(prog="generator_pool")
    roles = parser.add_subparsers(dest="role", required=True)
    driver = roles.add_parser(
        "driver", help="launch workers and scatter prompts across their generators"
    )
    driver.add_argument("--workers", type=int, default=3)
    driver.add_argument(
        "--stall",
        type=int,
        default=None,
        help="index of a worker that stalls instead of connecting",
    )
    driver.add_argument(
        "--deadline",
        type=float,
        default=60.0,
        help="seconds to wait for every pairing, once every worker has started",
    )
    driver.add_argument(
        "--log-dir", required=True, help="directory for the workers' logs"
    )
    worker = roles.add_parser("worker", help="started by the driver")
    worker.add_argument("address")
    worker.add_argument("index", type=int)
    worker.add_argument("--stall", action="store_true")
    args = parser.parse_args()
    if args.role == "driver":
        if args.workers < 1:
            parser.error("--workers must be at least 1")
        if args.stall is not None and not 0 <= args.stall < args.workers:
            parser.error(f"--stall must be an index below --workers ({args.workers})")
        if not (math.isfinite(args.deadline) and args.deadline > 0):
            parser.error("--deadline must be a positive number of seconds")

    # Unix domain sockets: the driver starts every worker on this host, so
    # they reach each other locally, with no host name to resolve. Workers on
    # other hosts would need a network transport instead.
    enable_transport("ipc")
    try:
        if args.role == "driver":
            # SIGINT and SIGTERM only ask the driver to stop. It notices at its
            # next check, stops its workers in ordinary control flow and exits
            # 130, so no signal can interrupt the teardown.
            stop = StopRequest()
            for signum in (signal.SIGINT, signal.SIGTERM):
                signal.signal(signum, stop.request)
            sys.exit(
                run_driver(args.workers, args.stall, args.deadline, args.log_dir, stop)
            )
        run_worker(RendezvousAddr.from_str(args.address), args.index, args.stall)
    except Exception as e:
        print(f"{args.role}: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
        sys.exit(1)

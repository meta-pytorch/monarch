# Scatter prompts across a scheduler-launched pool of generators

A scheduler starts the application's processes and stays responsible for them. Each process chooses the actor it exposes, here its `Generator`. The client ends up with a typed reference to that actor in every process, with no worker loop and no `attach_to_workers`. No host agent is exchanged, and the client gets no host-management reference.

Today a job's workers run `run_worker_loop_forever` at addresses the client collects and dials with `attach_to_workers`, which gives the client a `HostMesh` over their host agents. Here the roles are reversed: the client listens and the workers dial in, each offering its own actor.

The workers are a pool of rollout generators. Each joins on its own, in any order, and the client uses whichever joined.

## How it works

The driver is the client, and it launches the workers the way a scheduler would.

1. The driver calls `rendezvous.open()`. Before it starts any worker, it posts one offer per expected worker, offering its own root client and asking for a `Generator`:

   ```python
   rendezvous.accept(address, Generator, actor=context().actor_instance, region=Extent([], []).region)
   ```

   Each `accept` returns a pending `Generator` mesh at once.
2. It starts N workers, passing each `str(address)` and its index on the command line.
3. Each worker parses that text with `RendezvousAddr.from_str`. It spawns its `Generator` on its own proc, so the generator runs inside the process the scheduler started. It then connects, offering its generator and taking the driver's root client in return:

   ```python
   rendezvous.connect(address, Actor, actor=generator, region=Extent([], []).region, timeout=...)
   ```

   No worker opens a rendezvous, writes an address file, runs a worker loop or offers a host agent.
4. The driver reads each pairing once, in offer order. One deadline bounds its waits; once that has passed, it reads each remaining pairing without waiting. The generators this pass saw paired are its pool, in offer order. A worker that pairs after its pairing was read gets no prompts and is reaped with the others. Offers pair in the order workers arrive, so which worker takes which offer is arbitrary.
5. The driver scatters a batch of prompts across the pool, four for each worker it started. It holds a separate one-rank reference to each generator, not a mesh, so the scatter is a loop: prompt `k` goes to generator `k mod m` of the `m` in the pool, as one `generate` call. It sends every call before it waits for any, and reads each call once, against one deadline taken before the first call; once that has passed, it reads each remaining call without waiting. Each rollout carries its prompt and the index of the generator that produced it, so the driver knows which generators it reached. A generator that returned no rollout, because it never joined or because it failed, is named as missing. If none joined, the driver deals no batch and fails.
6. The driver passes when every prompt in the batch came back once. A prompt that gets no rollout is not dealt again, so a generator that joins and then fails fails the run.
7. The driver stops and reaps every worker it started before it reports a result: SIGTERM, then SIGKILL after a bounded wait. Ctrl-C or SIGTERM only asks the driver to stop. It notices within a fraction of a second, stops its workers the same way, and exits with status 130. The workers stay in the driver's process group, so a Ctrl-C at the terminal reaches them too.

The rendezvous checks both directions before it pairs a worker. The worker's offer must be a `Generator`, or a subclass, over the scalar region, and the driver's offer must be an actor over the scalar region. Each side checks the reference it receives again before releasing calls on it.

In [late join](../late_join/README.md), the trainer opens the rendezvous and the client dials it. Here, the client opens the rendezvous and the generators dial it. In both examples, the client gets a reference to an actor already running in the other process.

## Transport

The driver starts every worker on its own host, so both roles call `enable_transport("ipc")` and talk over Unix domain sockets. Nothing depends on the host's name or network. The driver reaches each generator at the address its reference carries. Workers that a scheduler places on other hosts would need a network transport such as `"tcp"`, reachable in both directions; workers that can only make outbound connections are a later stage.

Use trusted addresses. Connected callers can invoke the offered actors' endpoints.

## Run it

```sh
cd ~/fbsource
mkdir -p /tmp/generator-pool
buck2 run @fbcode//mode/dev-nosan fbcode//monarch/examples/token_join/generator_pool:generator_pool -- \
  driver --workers 3 --log-dir /tmp/generator-pool
```

The driver prints each worker's pid, the generator that answered each prompt, the generators it reached and `driver: result: PASS`. Each worker's output goes to `worker-<index>.log` in the log directory.

`--stall <index>` makes that worker stall instead of connecting. The driver then waits out its `--deadline`, scatters the batch across the generators that joined, names the stalled one as missing and still running, and stops every worker. It passes if the generators that joined answer every prompt and every worker is reaped. With one worker, stalling it leaves no generator, and the driver fails.

The driver needs at least one worker, a stall index below the worker count, and a positive deadline.

## Automated tests

```sh
cd ~/fbsource
buck2 test @fbcode//mode/dev-nosan fbcode//monarch/examples/token_join/generator_pool:generator_pool_test
buck2 test @fbcode//mode/dev-nosan fbcode//monarch/examples/token_join/generator_pool:generator_pool_stall_test
buck2 test @fbcode//mode/dev-nosan fbcode//monarch/examples/token_join/generator_pool:generator_pool_interrupt_test
```

- **The normal run.** Three workers. The test checks that every offer was posted before any worker started, that every prompt came back once, that all three generators answered with counts that differ by at most one, and that the driver passed.
- **The stalled worker.** Worker 1 stalls. The test checks that the stalled worker logged its stall, and that the driver reached its deadline with two of three offers taken. It checks that every prompt came back once from generators 0 and 2, with counts that differ by at most one, that the driver named exactly generator 1 as missing and still running, and that it passed.
- **The interrupted driver.** Worker 1 stalls. Once the driver has started every worker and worker 1 has logged its stall, the test sends SIGTERM to the driver alone while the driver waits for that pairing. The test checks that it exits with status 130 without reporting a result.

Each test checks that the driver logged stopping and reaping all three workers, and that no worker, or anything a worker started, is still running once the driver exits.

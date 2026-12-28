# DevX Loop

Monarch lets you and your agents develop and iterate at cluster scale with the
speed and simplicity of local development. Code and test locally, then
provision and reuse [jobs](jobs) with persistent workers across popular
schedulers without repeated queue waits. Efficiently sync and resync code,
workspaces, and artifacts across the fleet with [Remote Mount](remote-mount) as
your project evolves.

When debugging, read remote logs locally on your machine with
[Gather Mount](gather-mount), query live host, GPU, and application state with
[native SQL](distributed-telemetry), and traverse the live object tree or run
commands like `py-spy` from [local APIs and CLIs](admin-tui). Easily stop and
re-launch your distributed app with your changes as you find issues.

Together, these tools give you and your agents an easy-to-use and tightly
optimized development loop for distributed systems to help you finish the same
work faster.

```{image} _static/devx-loop-light.svg
:alt: Monarch iterative development loop: allocate once on Slurm, Kubernetes, PBS, or Custom; edit locally, sync via remote_mount, rerun on the same hosts, and inspect via gather_mount, SQL, and TUI
:class: only-light monarch-diagram
:width: 100%
```

```{image} _static/devx-loop-dark.svg
:alt: Monarch iterative development loop: allocate once on Slurm, Kubernetes, PBS, or Custom; edit locally, sync via remote_mount, rerun on the same hosts, and inspect via gather_mount, SQL, and TUI
:class: only-dark monarch-diagram
:width: 100%
```

## Built for Coding Agents

Coding agents already excel at editing local files, running shell commands,
reading logs, and writing SQL. Monarch exposes your entire distributed cluster
through those exact local primitives:

- **Local filesystem interface:** Agents edit code in your workspace
  ([Remote Mount](remote-mount)) and read every worker's logs and profiler
  outputs as ordinary local files ([Gather Mount](gather-mount)).
- **Structured live state:** `monarch query --format json` runs DataFusion SQL
  over live actors, failures, message queues, and metrics without external
  monitoring infrastructure.
- The Mesh Admin API exposes live state as JSON and can capture `py-spy`
  stacks on workers.

### Offline help

Run `monarch --help` to list commands, guides, and Python modules in your
installed version. Look up one topic at a time, even without a running job
or network access.

```bash
monarch help jobs                       # Read the job quick start
monarch help exec                       # Same flags as monarch exec --help
monarch help context use                # Inspect a subcommand
monarch help monarch.actor              # List public names
monarch help monarch.actor.ProcMesh.spawn
```

Python lookups show the signature and docstring you can also read with
`help(ProcMesh.spawn)` after `from monarch.actor import ProcMesh`.
If you mistype a name, the CLI suggests a close match when available.
For example, `monarch help monarch.actro` suggests `monarch help monarch.actor`.

## Traditional vs. Monarch Workflow

| Step | Traditional cluster workflow | Monarch DevX loop |
|------|------------------------------|-------------------|
| **Change code or deps** | Rebuild/push container images, `rsync` environments, or depend on cluster-specific shared filesystems | Edit locally; [Remote Mount](remote-mount) serves changes scalably on demand over FUSE—portable across schedulers |
| **Stop and re-run a workload** | Cancel and submit a new batch job to wait in the queue, or manually manage interactive allocations | Stop with `Ctrl-C`, edit locally, and reconnect to a cached [Job](jobs) via `job.state()` or `monarch exec`—same workflow on Slurm, PBS, Kubernetes, and custom schedulers |
| **Understand and debug** | Attach to individual nodes (`srun`/`kubectl exec`) or rely on cluster-specific monitoring stacks | Query live state with `monarch query` (SQL), inspect the live actor tree and capture `py-spy` stacks via the [Admin API & TUI](admin-tui), or collect [Perfetto traces](profiling) |
| **Read worker logs** | SSH into nodes, fan out `kubectl logs`, or chase per-rank files across shared storage | `grep` and `tail -f` every host's logs locally in one tree via [Gather Mount](gather-mount) |

## End-to-End Example

Declare your allocation, mounts, and telemetry once in a job file (for example
`myjob.py`):

```python
from monarch.job import SlurmJob, TelemetryConfig

job = SlurmJob(meshes={"trainers": 4}, partition="gpu", gpus_per_node=8)
job.remote_mount("/home/me/project")  # Serves code & .venv on every worker
job.gather_mount("/tmp/logs", "./worker_logs")  # Surfaces every host's logs locally
job.enable_telemetry(TelemetryConfig(include_dashboard=True))
```

Then allocate once and iterate in seconds from your terminal:

```bash
# 1. Allocate workers once (sidecar keeps mounts & telemetry alive across runs)
monarch apply myjob.job

# 2. Launch across all ranks
monarch exec --all --per-host gpu=8 python train.py

# 3. Inspect worker logs locally and query live cluster state
grep -h "loss" worker_logs/hosts_*/train.log
monarch query 'SELECT new_status, COUNT(*) AS count FROM actor_status_events GROUP BY new_status'
monarch tui --addr <admin_url>

# 4. Stop with Ctrl-C, edit train.py locally, and re-run on the same hosts
#    (remote_mount refreshes workers automatically—no queue wait, no rebuild)
monarch exec --all --per-host gpu=8 python train.py

# 5. Release the allocation when finished
monarch kill
```

Because the mounts and telemetry live in the job's sidecar process, they stay
active between runs and tear down automatically on `monarch kill` (or
`job.kill()`).

## DevX Building Blocks

:::::{div} monarch-grid

::::{grid} 1 2 3 3
:gutter: 3

:::{grid-item-card} <i class="fa-solid fa-server monarch-pillar-icon"></i> Persistent Jobs &amp; CLI
:link: jobs
:link-type: doc

Allocate once on Slurm, PBS, Kubernetes, or local hosts and reuse live workers via cached <code>job.state()</code> or <code>monarch exec</code>.
:::

:::{grid-item-card} <i class="fa-solid fa-upload monarch-pillar-icon"></i> Remote Mount
:link: remote-mount
:link-type: doc

Serve a local directory—code and virtual environment—on every worker via chain-broadcast FUSE with no image rebuilds.
:::

:::{grid-item-card} <i class="fa-solid fa-download monarch-pillar-icon"></i> Gather Mount
:link: gather-mount
:link-type: doc

View every worker's logs and output files as one local directory with a subdirectory per host.
:::

:::{grid-item-card} <i class="fa-solid fa-magnifying-glass-chart monarch-pillar-icon"></i> Live Observability &amp; SQL
:link: observability
:link-type: doc

Query live actors, queues, and metrics with DataFusion SQL (<code>monarch query</code>) and inspect topology in the Monarch Dashboard.
:::

:::{grid-item-card} <i class="fa-solid fa-terminal monarch-pillar-icon"></i> Mesh Admin TUI &amp; py-spy
:link: admin-tui
:link-type: doc

Browse running host and actor meshes from your terminal and capture live <code>py-spy</code> stack traces on any worker.
:::

:::{grid-item-card} <i class="fa-solid fa-arrows-rotate monarch-pillar-icon"></i> Interactive SPMD
:link: generated/examples/ddp/spmd_job
:link-type: doc

Run torchrun-style SPMD training interactively with <code>serve()</code> and <code>run_spmd()</code> on a cached allocation.
:::

::::

:::::

```{toctree}
:maxdepth: 1
:hidden:
jobs
remote-mount
gather-mount
observability
generated/examples/ddp/spmd_job
```

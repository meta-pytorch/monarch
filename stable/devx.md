# DevX Loop

Monarch lets you and your agents develop and iterate at cluster scale with the
speed and simplicity of local development. Code and test locally, then
provision and reuse [jobs](jobs.html) with persistent workers across popular
schedulers without repeated queue waits. Efficiently sync and resync code,
workspaces, and artifacts across the fleet with [Remote Mount](remote-mount.html) as
your project evolves.

When debugging, read remote logs locally on your machine with
[Gather Mount](gather-mount.html), query live host, GPU, and application state with
[native SQL](distributed-telemetry.html), and traverse the live object tree or run
commands like `py-spy` from [local APIs and CLIs](admin-tui.html). Easily stop and
re-launch your distributed app with your changes as you find issues.

Together, these tools give you and your agents an easy-to-use and tightly
optimized development loop for distributed systems to help you finish the same
work faster.

[![Monarch iterative development loop: allocate once on Slurm, Kubernetes, PBS, or Custom; edit locally, sync via remote_mount, rerun on the same hosts, and inspect via gather_mount, SQL, and TUI](_images/devx-loop-light.svg)](_images/devx-loop-light.svg)
[![Monarch iterative development loop: allocate once on Slurm, Kubernetes, PBS, or Custom; edit locally, sync via remote_mount, rerun on the same hosts, and inspect via gather_mount, SQL, and TUI](_images/devx-loop-dark.svg)](_images/devx-loop-dark.svg)

## Built for Coding Agents

Coding agents already excel at editing local files, running shell commands,
reading logs, and writing SQL. Monarch exposes your entire distributed cluster
through those exact local primitives:

- **Local filesystem interface:** Agents edit code in your workspace
([Remote Mount](remote-mount.html)) and read every worker's logs and profiler
outputs as ordinary local files ([Gather Mount](gather-mount.html)).
- **Structured live state:** `monarch query --format json` runs DataFusion SQL
over live actors, failures, message queues, and metrics without external
monitoring infrastructure.
- **Self-discoverable CLI & Admin API:** `monarch --help` embeds a concise
usage guide (`SKILL.md`), and the Mesh Admin server exposes structured JSON
introspection and live `py-spy` capture endpoints.

## Traditional vs. Monarch Workflow

| Step | Traditional cluster workflow | Monarch DevX loop |
| --- | --- | --- |
| **Change code or deps** | Rebuild/push container images, `rsync` environments, or depend on cluster-specific shared filesystems | Edit locally; [Remote Mount](remote-mount.html) serves changes scalably on demand over FUSE--portable across schedulers |
| **Stop and re-run a workload** | Cancel and submit a new batch job to wait in the queue, or manually manage interactive allocations | Stop with `Ctrl-C`, edit locally, and reconnect to a cached [Job](jobs.html) via `job.state()` or `monarch exec`--same workflow on Slurm, PBS, Kubernetes, and custom schedulers |
| **Understand and debug** | Attach to individual nodes (`srun`/`kubectl exec`) or rely on cluster-specific monitoring stacks | Query live state with `monarch query` (SQL), inspect the live actor tree and capture `py-spy` stacks via the [Admin API & TUI](admin-tui.html), or collect [Perfetto traces](profiling.html) |
| **Read worker logs** | SSH into nodes, fan out `kubectl logs`, or chase per-rank files across shared storage | `grep` and `tail -f` every host's logs locally in one tree via [Gather Mount](gather-mount.html) |

## End-to-End Example

Declare your allocation, mounts, and telemetry once in a job file (for example
`myjob.py`):

```
from monarch.job import SlurmJob, TelemetryConfig

job = SlurmJob(meshes={"trainers": 4}, partition="gpu", gpus_per_node=8)
job.remote_mount("/home/me/project") # Serves code & .venv on every worker
job.gather_mount("/tmp/logs", "./worker_logs") # Surfaces every host's logs locally
job.enable_telemetry(TelemetryConfig(include_dashboard=True))
```

Then allocate once and iterate in seconds from your terminal:

```
# 1. Allocate workers once (sidecar keeps mounts & telemetry alive across runs)
monarch apply myjob.job

# 2. Launch across all ranks
monarch exec --all --per-host gpu=8 python train.py

# 3. Inspect worker logs locally and query live cluster state
grep -h "loss" worker_logs/hosts_*/train.log
monarch query 'SELECT new_status, COUNT(*) AS count FROM actor_status_events GROUP BY new_status'
monarch tui --addr <admin_url>

# 4. Stop with Ctrl-C, edit train.py locally, and re-run on the same hosts
# (remote_mount refreshes workers automatically--no queue wait, no rebuild)
monarch exec --all --per-host gpu=8 python train.py

# 5. Release the allocation when finished
monarch kill
```

Because the mounts and telemetry live in the job's sidecar process, they stay
active between runs and tear down automatically on `monarch kill` (or
`job.kill()`).

## DevX Building Blocks

 Persistent Jobs & CLI

Allocate once on Slurm, PBS, Kubernetes, or local hosts and reuse live workers via cached `job.state()` or `monarch exec`.

[Jobs](jobs.html)

 Remote Mount

Serve a local directory--code and virtual environment--on every worker via chain-broadcast FUSE with no image rebuilds.

[Remote Mount](remote-mount.html)

 Gather Mount

View every worker's logs and output files as one local directory with a subdirectory per host.

[Gather Mount](gather-mount.html)

 Live Observability & SQL

Query live actors, queues, and metrics with DataFusion SQL (`monarch query`) and inspect topology in the Monarch Dashboard.

[Observability](observability.html)

 Mesh Admin TUI & py-spy

Browse running host and actor meshes from your terminal and capture live `py-spy` stack traces on any worker.

[Mesh Admin TUI](admin-tui.html)

 Interactive SPMD

Run torchrun-style SPMD training interactively with `serve()` and `run_spmd()` on a cached allocation.

[SPMD Job Example](generated/examples/ddp/spmd_job.html)
# Jobs

`monarch.job` separates **where** your workers run from **what** your actor
code does. Declare a job for local processes, Slurm, PBS, Kubernetes, or a
custom cluster, call `job.state()` to get named `HostMesh` handles, and reuse
the same hardware allocation across runs without paying repeated queue or image
rebuild costs.

## Choose a Backend

| Backend | Import | When to use |
|---------|--------|-------------|
| **Local** | `from monarch.job import LocalJob` | Single-machine prototyping on the current host |
| **Local Multi-Host** | `from monarch.job import ProcessJob` | Simulate multiple hosts locally using separate subprocesses |
| **Slurm** | `from monarch.job import SlurmJob` | HPC and GPU clusters managed by Slurm (`sbatch` / `squeue`) |
| **PBS** | `from monarch.job import PBSJob` | HPC clusters managed by PBS (`qsub` / `qstat` + `mpiexec`) |
| **Kubernetes** | `from monarch.job.kubernetes import KubernetesJob` | Kubernetes clusters via `MonarchMesh` CRDs or existing pods (install `torchmonarch[kubernetes]`) |
| **SkyPilot / Custom** | `from monarch.job import JobTrait` | Cloud VMs via [SkyPilot](https://github.com/meta-pytorch/monarch/tree/main/examples/skypilot) or any custom scheduler |

## Declaring and Connecting to a Job

Every backend follows the same pattern: declare your named host meshes, call
`job.state()`, and access each `HostMesh` as an attribute on the returned
`JobState`.

:::::{div} monarch-tabs

::::{tab-set}

:::{tab-item} ProcessJob (Local)

```python
from monarch.job import ProcessJob

# Two simulated hosts for "trainers", one for "dataloaders"
job = ProcessJob({"trainers": 2, "dataloaders": 1})
state = job.state()

trainer_procs = state.trainers.spawn_procs(per_host={"workers": 2})
loader_procs = state.dataloaders.spawn_procs(per_host={"workers": 1})
```

:::

:::{tab-item} SlurmJob

```python
from monarch.job import SlurmJob

job = SlurmJob(
    meshes={"trainers": 4, "generators": 2},
    partition="gpu",
    gpus_per_node=8,
    time_limit="02:00:00",
)
state = job.state()

trainer_procs = state.trainers.spawn_procs(per_host={"gpus": 8})
gen_procs = state.generators.spawn_procs(per_host={"gpus": 8})
```

:::

:::{tab-item} KubernetesJob

```python
from monarch.job.kubernetes import ImageSpec, KubeConfig, KubernetesJob

# Omit kubeconfig when running inside the cluster
job = KubernetesJob(
    namespace="monarch",
    kubeconfig=KubeConfig.from_path("~/.kube/config"),
)
job.add_mesh(
    "trainers",
    num_replicas=4,
    image_spec=ImageSpec(
        image="ghcr.io/meta-pytorch/monarch:latest",
        resources={"nvidia.com/gpu": 8},
    ),
)
state = job.state()

trainer_procs = state.trainers.spawn_procs(per_host={"gpus": 8})
```

:::

:::{tab-item} PBSJob

```python
from monarch.job import PBSJob

job = PBSJob(
    meshes={"trainers": 4},
    queue="gpu",
    account="my_project",
    time_limit="02:00:00",
)
state = job.state()

trainer_procs = state.trainers.spawn_procs(per_host={"gpus": 8})
```

:::

::::

:::::

For `KubernetesJob`, passing `image_spec` (or `pod_template`) provisions pods
through the `MonarchMesh` CRD operator. Omitting both switches to **attach-only**
mode, discovering pre-created pods by `label_selector`. See
[Kubernetes DDP](./generated/examples/ddp/kubernetes_ddp) and
[Kubernetes GRPO](./generated/examples/grpo/kubernetes_grpo) for complete
manifests and examples.

## Allocation Caching and Lifecycle

Cluster allocations can take minutes to schedule. By default, `job.state()`
caches the running allocation in `.monarch/job_state.pkl` (`DEFAULT_JOB_PATH`):

1. **First run:** `job.state()` calls `apply()` to submit the job to the
   scheduler, waits for hosts to come online, saves the allocation to
   `.monarch/job_state.pkl`, and returns the `JobState`.
2. **Subsequent runs:** `job.state()` loads the cached job and checks
   `cached.can_run(job)`. If the live allocation still satisfies your spec,
   Monarch reconnects immediately—no queue wait.
3. **Fresh allocation:** Pass `cached_path=None` (for example in tests or
   one-shot scripts) to bypass the cache.
4. **Teardown:** Call `job.kill()` (or `monarch kill` from the CLI) to unmount
   any active file mounts, stop the sidecar, and release the cluster allocation.

```python
# Reconnect to the cached allocation, or allocate if none is active
state = job.state()

# Always create an uncached allocation
state = job.state(cached_path=None)

# Release the allocation when you are finished
job.kill()
```

## Composing DevX and Observability

Configure file mounts and telemetry on the job **before** calling `state()`.
Both live in the job's sidecar process, so they persist across reruns on a
cached allocation and clean up automatically on `job.kill()`:

```python
from monarch.job import SlurmJob, TelemetryConfig

job = SlurmJob(meshes={"trainers": 4}, partition="gpu", gpus_per_node=8)
job.remote_mount("/home/me/project")             # Sync local code & .venv
job.gather_mount("/tmp/logs", "./worker_logs")   # Read worker logs locally
job.enable_telemetry(TelemetryConfig(include_dashboard=True))

state = job.state()
print(state.dashboard_url)  # Live topology & metrics UI
print(state.admin_url)      # Connect with `monarch-tui --addr`
```

See the [DevX](devx) ([Remote Mount](remote-mount),
[Gather Mount](gather-mount)) and [Observability](observability) guides for full
configuration options.

## Managing Jobs with the `monarch` CLI

The `monarch` CLI lets you provision an allocation once from a Python job spec,
then iterate from the command line without modifying your training script.

Define a job object in a Python file (for example `myjob.py`):

```python
from monarch.job import ProcessJob

job = ProcessJob({"hosts": 2})
job.remote_mount("/path/to/src", mntpoint="/path/to/mnt", python_exe=None)  # omit python_exe if .venv exists
job.gather_mount("/worker/logs", "./worker_logs")
job.enable_telemetry()
```

Then operate on the live allocation with `monarch`:

```bash
# Provision the allocation once (module.attribute import path)
monarch apply myjob.job

# Run a command on rank 0 (streams output)
monarch exec python train.py

# Run across all hosts with 4 GPU processes per host
monarch exec --all --per-host gpu=4 python train.py

# Open an interactive shell on rank 0
monarch shell

# Inspect live telemetry, traces, or topology (admin URL is printed by `monarch apply`)
monarch query 'SHOW TABLES'
monarch profile
monarch tui --addr <admin_url>

# Release the allocation when finished
monarch kill
```

You can also manage multiple named allocations with `monarch context`
(`create`, `use`, `ls`, `rm`) to switch `.monarch/job_state.pkl` between
clusters or experiments.

## Batch Mode (Slurm and PBS)

By default, `SlurmJob` and `PBSJob` run in **external-controller** mode: your
local script or devserver connects to the worker nodes and keeps the allocation
alive until `kill()`.

For unattended runs, pass `client_script` to `apply()` to launch in **batch
mode**—the controller script runs inside the cluster allocation itself, and the
allocation is released automatically when the script exits:

```python
job.apply(client_script="train.py")
```

## Custom Schedulers (`JobTrait`)

To integrate another scheduler, subclass `JobTrait` and implement four methods:

- `_create(self, client_script)` — submit the allocation to your scheduler.
- `_state(self) -> JobState` — wait for workers and return their named `HostMesh` handles.
- `can_run(self, spec: JobTrait) -> bool` — return `True` if a cached allocation can satisfy `spec`.
- `_kill(self)` — cancel the allocation and release resources.

Once implemented, your custom job automatically inherits allocation caching,
`remote_mount()`, `gather_mount()`, `enable_telemetry()`, and `monarch` CLI
support. See the [monarch.job API Reference](api/monarch.job) for full method
signatures.

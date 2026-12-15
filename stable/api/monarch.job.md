# monarch.job

The `monarch.job` module provides a declarative interface for managing
distributed job resources. Jobs abstract away the details of different
schedulers (SLURM, PBS, Kubernetes, local execution, etc.) and provide a unified
way to allocate hosts and create HostMesh objects. See the [Jobs](../jobs.html) guide
for an end-to-end walkthrough of backends, allocation caching, and the
`monarch` CLI.

# Job Model

A job object comprises a declarative specification and optionally the job's
*state*. The `apply()` operation applies the job's specification to the
scheduler, creating or updating the job as required. Once applied, you can
query the job's `state()` to get the allocated HostMesh objects.

Example:

```
from monarch.job import SlurmJob

# Create a job specification
job = SlurmJob(
 meshes={"trainers": 4, "dataloaders": 2},
 partition="gpu",
 time_limit="01:00:00",
)

# Get the state (applies the job if needed)
state = job.state()

# Access host meshes by name
trainer_hosts = state.trainers
dataloader_hosts = state.dataloaders
```

# Job State

*class*monarch.job.JobState(*hosts*)[[source]](../_modules/monarch/_src/job/job_state.html#JobState)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Container for the current state of a job.

Provides access to the HostMesh objects for each mesh requested in the job
specification. Each mesh is accessible as an attribute.

Example:

```
state = job.state()
state.trainers # HostMesh for the "trainers" mesh
state.dataloaders # HostMesh for the "dataloaders" mesh
```

__init__(*hosts*)[[source]](../_modules/monarch/_src/job/job_state.html#JobState.__init__)

# Interactive Shell

Use a singleton slice of a job's host mesh to open an interactive terminal on
that host.

monarch.job.shell(*host_mesh_singleton*, ***, *env=None*, *workdir=None*)[[source]](../_modules/monarch/_src/job/shell.html#shell)

Run an interactive shell on a singleton host mesh.

The Python actors establish two native Monarch channels, then terminal
input and output travel directly through their Rust ports.

Parameters:

- **host_mesh_singleton** ([*HostMesh*](monarch.actor.html#monarch.actor.HostMesh)) - A HostMesh containing exactly one host.
- **env** ([*dict*](https://docs.python.org/3/builtins/stdtypes.html#dict)*[*[*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*,*[*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*]**|**None*) - Extra environment variables for the remote shell.
- **workdir** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*|**None*) - Working directory on the remote host. If omitted, the
client's working directory is used when it exists remotely.

Returns:

The remote shell's exit status.

Return type:

[int](https://docs.python.org/3/builtins/functions.html#int)

# Port Forwarding

*class*monarch.job.PortForwarder[[source]](../_modules/monarch/_src/job/port_forward.html#PortForwarder)

Local actor that owns point-to-point port forwards.

Spawn one on the local process, call `forward()` for each desired
forward, and stop the actor to close every forward it started.

forward

# File Mounts

`JobTrait.remote_mount()` serves a local directory on every worker of a
job. Declare it before calling `state()`; the job's sidecar keeps the mount
open between runs, and each `state()` call refreshes it. See the
[Remote Mount](../remote-mount.html) guide for how it works and what workers need.

To mount a directory on a host mesh without a job, use `remotemount`
directly:

monarch.remotemount.remotemount(*host_mesh*, *sourcepath*, *mntpoint=None*)[[source]](../_modules/monarch/remotemount/remotemount.html#remotemount)

Mount a local directory on remote hosts via FUSE, delivered on demand.

The full directory tree (the FUSE meta) ships immediately, small "code"
files are prefilled, and big libraries/data stream in when a read faults
them. Each block is delivered down a pipelined broadcast chain sourced by the
client (client -> w[0] -> ... -> w[N-1]), so the venv crosses the DC boundary once
and the source egresses ~one copy regardless of worker count.
`refresh()` advances the freshness fence. See [Remote Mount](../remote-mount.html) for a guide.

*class*monarch.remotemount.remotemount.MountHandler(*host_mesh*, *sourcepath*, *mntpoint=None*)[[source]](../_modules/monarch/remotemount/remotemount.html#MountHandler)

Owner-facing handle returned by `remotemount`: a thin wrapper that drives
the spawned `MountHandlerClient` actor through plain method calls, so callers
use the same `handler.open()` / `close()` / `refresh()` form as the other
mount handlers instead of `handler.open.call_one(handler).get()`. The actor
is the remote surface (the worker FUSEActors call its `enqueue` on a fault);
this wrapper is the local owner's control surface.

open(*via_gateway=False*)[[source]](../_modules/monarch/remotemount/remotemount.html#MountHandler.open)

Spawn the workers, mount, wire the broadcast chain, and deliver the prefill.

`via_gateway` says this caller reaches the workers only through a scheduler
gateway and so cannot dial the broadcast chain's head; only the caller's job knows
that. It rides the endpoint call, which already crosses into the client actor's
own proc, so it needs no constructor argument of its own.

close()[[source]](../_modules/monarch/remotemount/remotemount.html#MountHandler.close)

Unmount the workers' FUSE mounts and tear the workers down.

refresh(*sourcepath=None*)[[source]](../_modules/monarch/remotemount/remotemount.html#MountHandler.refresh)

Re-sync the live mount to the current source, without unmounting.

`sourcepath` is accepted for the mount-config interface (which calls
`handler.refresh(handler.sourcepath)`) but is unused - the spawned actor
already holds its own source path from `open()`.

`JobTrait.gather_mount()` does the reverse: it shows a directory from every
worker in one local directory, with one subdirectory per host. The job's sidecar
keeps it mounted between runs. See the [Gather Mount](../gather-mount.html) guide, which also
covers reading Kubernetes worker logs and `monarch exec` output. Without a
job, use `gather_mount`:

monarch.gather_mount.gather_mount(*host_mesh*, *remote_mount_point*, *local_mount_point*)[[source]](../_modules/monarch/_src/gather_mount/gather_mount.html#gather_mount)

Mount the file systems of hosts in a Monarch mesh as a local directory.

Uses FUSE on Linux and a read-only NFSv3 loopback server on macOS. The
macOS server binds only to 127.0.0.1 and is stopped when the mount closes.

The mount is live immediately on return. Use the returned
`GatherMount` as a context manager to close it automatically, or
call `close()` explicitly.

Each host in *host_mesh* exposes its `remote_mount_point` as a
read-only sub-directory of `local_mount_point` named after the host's
mesh coordinates, e.g. `machine_3_gpu_2`. For a 0-dim mesh (single
host) files are mounted directly inside `local_mount_point` with no
sub-directory.

The special token `$SUBDIR` in *remote_mount_point* is replaced on each
remote host with that host's sub-directory key (e.g. `hosts_0`). Use
this to serve a different path on each host:

```
gather_mount(host_mesh, "/data/$SUBDIR/train.log", "/mnt/logs")
```

Cached files are watched individually via inotify -- no directory scans or
recursive tree walks. Stat entries are evicted and re-fetched only when
inotify reports a change for that specific file. Invalidation
notifications are delivered directly to the local `GatherClientActor`
endpoint; no thread blocks waiting for events.

Parameters:

- **host_mesh** ([*HostMesh*](monarch.actor.html#monarch.actor.HostMesh)) - A [`HostMesh`](monarch.actor.html#monarch.actor.HostMesh) providing the remote
hosts. One process per host is spawned internally.
- **remote_mount_point** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)) - The absolute path served from each remote host.
The token `$SUBDIR` is replaced with the host's mesh-coordinate
key (e.g. `hosts_0`).
- **local_mount_point** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)) - Local directory path where the filesystem is
mounted. Created automatically if it does not exist.

Returns:

A `GatherMount` that is already mounted.

Return type:

*GatherMount*

Example:

```
with gather_mount(host_mesh, "/var/log/training", "/mnt/logs") as m:
 subprocess.run(["tail", "-f", "/mnt/logs/machine_0/train.log"])
```

See [Gather Mount](../gather-mount.html) for a guide.

# Job Base Class

All job implementations inherit from `JobTrait`, which defines the core
interface for job lifecycle management.

*class*monarch.job.JobTrait[[source]](../_modules/monarch/_src/job/job.html#JobTrait)

Bases: [`ABC`](https://docs.python.org/3/library/abc.html#abc.ABC)

A job object represents a specification and set of machines that can be
used to create monarch HostMeshes and run actors on them.

A job object comprises a declarative specification for the job and
optionally the job's *state*. The `apply()` operation applies the job's
specification to the scheduler, creating or updating the job as
required. If the job exists and there are no changes in its
specification, `apply()` is a no-op. Once applied, we can query the
job's *state*. The state of the job contains the set of hosts currently
allocated, arranged into the requested host meshes. Conceptually, the
state can be retrieved directly from the scheduler, but we may also
cache snapshots of the state locally.

The state is the interface to the job consumed by Monarch: Monarch
bootstraps host meshes from the state alone, and is not concerned with
any other aspect of the job.

Conceptually, dynamic jobs (e.g., to enable consistently fast restarts,
elasticity, etc.) can simply poll the state for changes. In practice,
notification mechanisms would be developed so that polling isn't
required. The model allows for late resolution of some parts of the
job's *specification*. For example, a job that does not specify a
name may instead resolve the name on the first `apply()`. In this way,
jobs can also be "templates". But the model also supports having the job
refer to a *specific instance* by including the resolved job name in the
specification itself.

Note

Subclasses must NOT set `_status` directly. The `state()` method
manages status transitions and pickle caching. If a subclass
pre-emptively sets `_status = "running"`, the `state()` method
will skip the cache dump, breaking job persistence. Instead, let
`apply()` set the status after `_create()` returns.

enable_telemetry(*config=None*, ***, *mesh_admin_config=None*, ***kwargs*)[[source]](../_modules/monarch/_src/job/job.html#JobTrait.enable_telemetry)

Configure telemetry services on the next `state()` call.

Parameters:

- **config** (*TelemetryConfig**|**None*) - A `TelemetryConfig` instance. If omitted, one is
constructed from *kwargs* (forwarded to `TelemetryConfig`).
- **mesh_admin_config** (*MeshAdminConfig**|**None*) - A `MeshAdminConfig` instance. If omitted,
the default is configured unless mesh admin was already configured.

Returns:

`self`, for chaining.

Return type:

[*Self*](https://docs.python.org/3/library/typing.html#typing.Self)

profile(***, *on_trace_ready=None*)[[source]](../_modules/monarch/_src/job/job.html#JobTrait.profile)

Profile a block of work using this job's distributed telemetry.

telemetry_query_client()[[source]](../_modules/monarch/_src/job/job.html#JobTrait.telemetry_query_client)

Return a query client for a healthy job's existing telemetry service.

This checks the saved allocation without connecting host meshes or
starting job services.

enable_admin(*config=None*, ***kwargs*)[[source]](../_modules/monarch/_src/job/job.html#JobTrait.enable_admin)

Configure automatic mesh admin agent startup on the next `state()` call.

Parameters:

**config** (*MeshAdminConfig**|**None*) - A `MeshAdminConfig` instance. If omitted, one is
constructed from *kwargs*.

Returns:

`self`, for chaining.

Return type:

[*Self*](https://docs.python.org/3/library/typing.html#typing.Self)

apply(*client_script=None*)[[source]](../_modules/monarch/_src/job/job.html#JobTrait.apply)

Request the job as specified is brought into existence or modified to the current specification/
The worker machines launched in the job should call run_worker_forever to join the job.

Calling apply when the job as specified has already been applied is a no-op.

If client_script is not None, then creating the job arranges for the job to run train.py as the client.

Implementation note: To batch launch the job, we will first write .monarch/job_state.pkl with a Job
that instructs the client to connect to the job that it is running in.
Then we will schedule the job including that .monarch/job_state.pkl.
When the client calls .state(), it will find the .monarch/job_state.pkl and connect to it.

*property*apply_id*: [str](https://docs.python.org/3/builtins/stdtypes.html#str) | [None](https://docs.python.org/3/builtins/constants.html#None)*

A UUID identifying the current allocation of this job.

Generated fresh each time `apply()` creates a new allocation.
`None` if the job has not been applied yet. When a job is loaded
from a cached file, the original `apply_id` is preserved.

*property*active*: [bool](https://docs.python.org/3/builtins/functions.html#bool)*

state(*cached_path='.monarch/job_state.pkl'*)[[source]](../_modules/monarch/_src/job/job.html#JobTrait.state)

Connect and run component state hooks on the final host meshes.

dump(*filename*)[[source]](../_modules/monarch/_src/job/job.html#JobTrait.dump)

Save job to a file, following any symlink at *filename*.

If *filename* is a symlink, writes to the symlink target rather than
replacing the link itself. Creates the target's parent directory if
it does not yet exist.

dumps()[[source]](../_modules/monarch/_src/job/job.html#JobTrait.dumps)

kill()[[source]](../_modules/monarch/_src/job/job.html#JobTrait.kill)

remote_mount(*source*, *mntpoint=None*, *meshes=None*, *python_exe='.venv/bin/python'*, ***kwargs*)[[source]](../_modules/monarch/_src/job/job.html#JobTrait.remote_mount)

Declare a local directory to be mounted on workers via FUSE.

This is configuration-only -- no mount is established immediately.
The mount is applied (and re-applied on reconnect) on the next call
to `state()`. See [Remote Mount](../remote-mount.html) for how the mount works
and what workers need.

Parameters:

- **source** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)) - Local directory path to mount.
- **mntpoint** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*|**None*) - Mount point on workers. Defaults to `source`.
- **meshes** ([*List*](https://docs.python.org/3/library/typing.html#typing.List)*[*[*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*]**|**None*) - Names of meshes to mount on. `None` means all meshes
returned by `state()`.
- **python_exe** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*|**None*) - Path to the Python executable relative to the mount
point, used to set `python_executable` on the returned mesh.
Set to `None` to skip. Defaults to `".venv/bin/python"`.
- ****kwargs** ([*Any*](https://docs.python.org/3/library/typing.html#typing.Any)) - Forwarded to `remotemount()`.

gather_mount(*remote_mount_point*, *local_mount_point*, *meshes=None*)[[source]](../_modules/monarch/_src/job/job.html#JobTrait.gather_mount)

Declare a remote directory to be mounted locally via gather mount.

This is configuration-only -- no mount is established immediately.
The mount is applied (and re-applied on reconnect) on the next call
to `state()`. See [Gather Mount](../gather-mount.html) for how the mount works,
including reading worker logs.

Parameters:

- **remote_mount_point** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)) - Path on workers to expose. The token
`$SUBDIR` is replaced with each host's mesh-coordinate key
(e.g. `hosts_0`).
- **local_mount_point** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)) - Local path where the remote directory will be
mounted.
- **meshes** ([*List*](https://docs.python.org/3/library/typing.html#typing.List)*[*[*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*]**|**None*) - Names of meshes to gather from. `None` means all meshes
returned by `state()`.

*abstract*can_run(*spec*)[[source]](../_modules/monarch/_src/job/job.html#JobTrait.can_run)

Is this job capable of running the job spec? This is used to check if a
cached job can be used to run spec instead of creating a new reserveration.

It is also used by the batch run infrastructure to indicate that the batch job can certainly run itself.

# Observability

See the [Observability](../observability.html) guide for the relationship between distributed
telemetry, the Monarch Dashboard, and the Mesh Admin TUI.

*class*monarch.job.TelemetryConfig(*retention_secs=3600*, *include_dashboard=False*, *dashboard_port=8265*, *snapshot_interval_secs=30.0*, *host_metrics_interval_secs=1.0*, *gpu_metrics_interval_secs=1.0*, *persist_dir=None*, *client_persist_dir=None*)[[source]](../_modules/monarch/_src/job/telemetry_config.html#TelemetryConfig)

Configuration for automatic telemetry and snapshot startup.

When configured via `JobTrait.enable_telemetry`, telemetry, mesh admin,
and optionally snapshots and a dashboard are started when `state()` is
called.

Parameters:

- **retention_secs** ([*int*](https://docs.python.org/3/builtins/functions.html#int)) - Retention window in seconds for message and trace data
and command heartbeats. Final command outcomes, metadata, and rank
results follow actor history for the sidecar lifetime. 0 disables
time expiry.
- **include_dashboard** ([*bool*](https://docs.python.org/3/builtins/functions.html#bool)) - Whether to start the monarch dashboard web server.
- **dashboard_port** ([*int*](https://docs.python.org/3/builtins/functions.html#int)) - Preferred port for the dashboard.
- **snapshot_interval_secs** ([*float*](https://docs.python.org/3/builtins/functions.html#float)) - Interval in seconds between periodic mesh
introspection snapshots. Snapshots capture the mesh topology
into the telemetry query surface. The default is 30 seconds;
0 disables periodic capture.
- **host_metrics_interval_secs** ([*float*](https://docs.python.org/3/builtins/functions.html#float)) - Interval in seconds between host resource
samples (CPU, load, memory, swap, network, and disk) written to the
`host_metrics` table on every telemetry host. The default is
1 second; 0 disables host sampling.
- **gpu_metrics_interval_secs** ([*float*](https://docs.python.org/3/builtins/functions.html#float)) - Interval in seconds between per-device GPU
samples (utilization, memory, temperature, and power) written to
the `gpu_metrics` table through NVML. The default is 1 second;
0 disables GPU sampling, and hosts without NVIDIA GPUs or NVML
skip it.
- **persist_dir** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*|**None*) - Directory for crash-tolerant telemetry files; each
collector writes `{persist_dir}/{apply_id}/{hostname}-{pid}/`.
Use a path that outlives the host, such as a shared mount. `None`
disables persistence.
Use graceful job shutdown to drain queued batches and finalize the
log, then check readback's `clean` flag. After unexpected
termination, readback recovers complete frames and reports an
unclean log and any torn tail. Recent queued or unsynced data may
be missing.
- **client_persist_dir** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*|**None*) - Overrides `persist_dir` for the client collector
in the job sidecar, which runs where the job was applied. Defaults
to `persist_dir`.

retention_secs*: [int](https://docs.python.org/3/builtins/functions.html#int)**= 3600*

include_dashboard*: [bool](https://docs.python.org/3/builtins/functions.html#bool)**= False*

dashboard_port*: [int](https://docs.python.org/3/builtins/functions.html#int)**= 8265*

snapshot_interval_secs*: [float](https://docs.python.org/3/builtins/functions.html#float)**= 30.0*

host_metrics_interval_secs*: [float](https://docs.python.org/3/builtins/functions.html#float)**= 1.0*

gpu_metrics_interval_secs*: [float](https://docs.python.org/3/builtins/functions.html#float)**= 1.0*

persist_dir*: [str](https://docs.python.org/3/builtins/stdtypes.html#str) | [None](https://docs.python.org/3/builtins/constants.html#None)**= None*

client_persist_dir*: [str](https://docs.python.org/3/builtins/stdtypes.html#str) | [None](https://docs.python.org/3/builtins/constants.html#None)**= None*

__init__(*retention_secs=3600*, *include_dashboard=False*, *dashboard_port=8265*, *snapshot_interval_secs=30.0*, *host_metrics_interval_secs=1.0*, *gpu_metrics_interval_secs=1.0*, *persist_dir=None*, *client_persist_dir=None*)

*class*monarch.job.MeshAdminConfig(*admin_addr=None*)[[source]](../_modules/monarch/_src/job/job_components.html#MeshAdminConfig)

Configuration for automatic mesh admin agent startup.

The job sidecar starts a MeshAdminAgent HTTP server on the first
`state()` call; later calls, from any process using the job, reuse it.
The server aggregates topology across all host meshes and exposes it via a
REST API that the admin TUI can attach to. If the address is taken,
`state()` raises.

Parameters:

**admin_addr** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*|**None*) - Bind address for the admin HTTP server. When `None`, the
server uses this process's `mesh_admin_addr` config.

admin_addr*: [str](https://docs.python.org/3/builtins/stdtypes.html#str) | [None](https://docs.python.org/3/builtins/constants.html#None)**= None*

__init__(*admin_addr=None*)

# Job Implementations

## LocalJob

*class*monarch.job.LocalJob(*hosts=('hosts',)*)[[source]](../_modules/monarch/_src/job/job.html#LocalJob)

Bases: `JobTrait`

Job that runs on the local host.

This job calls `this_host()` for each host mesh requested. It serves as a
stand-in in configuration so a job can be switched between remote and local
execution by changing the job configuration.

can_run(*spec*)[[source]](../_modules/monarch/_src/job/job.html#LocalJob.can_run)

Local jobs are the same regardless of what was saved, so just
use the spec, which has the correct 'hosts' sequence.

*property*process

## ProcessJob

*class*monarch.job.ProcessJob(*meshes*, *env=None*)[[source]](../_modules/monarch/_src/job/process.html#ProcessJob)

Bases: `JobTrait`

Job where each host is a local subprocess communicating over IPC.

Suitable for local testing of multi-host scenarios without SSH or a
scheduler. Each host runs `run_worker_loop_forever` in a child
process, listening on a Unix socket.

Example:

```
job = ProcessJob({"trainers": 2, "dataloaders": 1})
state = job.state(cached_path=None)
state.trainers # HostMesh with 2 hosts
state.dataloaders # HostMesh with 1 host
```

can_run(*spec*)[[source]](../_modules/monarch/_src/job/process.html#ProcessJob.can_run)

Is this job capable of running the job spec? This is used to check if a
cached job can be used to run spec instead of creating a new reserveration.

It is also used by the batch run infrastructure to indicate that the batch job can certainly run itself.

## SlurmJob

*class*monarch.job.SlurmJob(*meshes*, *python_exe='python'*, *slurm_args=()*, *monarch_port=22222*, *job_name='monarch_job'*, *ntasks_per_node=1*, *time_limit=None*, *partition=None*, *log_dir=None*, *exclusive=True*, *gpus_per_node=None*, *cpus_per_task=None*, *mem=None*, *job_start_timeout=None*, *account=None*, *qos=None*, *out_of_cluster=False*, *attach_to=None*, *bind_to=None*)[[source]](../_modules/monarch/_src/job/slurm.html#SlurmJob)

Bases: `JobTrait`

A job scheduler that uses SLURM command line tools to schedule jobs.

This implementation:
1. Uses sbatch to submit SLURM jobs that start monarch workers
2. Queries job status with squeue to get allocated hostnames
3. Uses the hostnames to connect to the started workers

Two launch modes are supported:
- External controller (default): `apply()` submits the workers; a separate

> controller process attaches via `state()`.

- Batch (`apply(client_script=...)`): one allocation runs both the workers
and the client; the allocation is released when the client exits.

add_mesh(*name*, *num_nodes*)[[source]](../_modules/monarch/_src/job/slurm.html#SlurmJob.add_mesh)

*property*job_id*: [str](https://docs.python.org/3/builtins/stdtypes.html#str) | [None](https://docs.python.org/3/builtins/constants.html#None)*

The SLURM job ID, or `None` if no job was submitted or it was killed.

Inside the job's own batch allocation, falls back to `$SLURM_JOB_ID`.

can_run(*spec*)[[source]](../_modules/monarch/_src/job/slurm.html#SlurmJob.can_run)

Check if this job can run the given spec.

share_node(*tasks_per_node*, *gpus_per_task*, *partition*)[[source]](../_modules/monarch/_src/job/slurm.html#SlurmJob.share_node)

Share a node with other jobs.

## PBSJob

*class*monarch.job.PBSJob(*meshes*, *python_exe='python'*, *pbs_args=()*, *monarch_port=26600*, *job_name='monarch_job'*, *time_limit=None*, *queue=None*, *account=None*, *log_dir=None*, *job_start_timeout=None*, *mpiexec='mpiexec'*, *mpiexec_args=()*, *bind_to=None*)[[source]](../_modules/monarch/_src/job/pbs.html#PBSJob)

Bases: `JobTrait`

A job scheduler that uses PBS command line tools to schedule jobs.

This implementation:
1. Uses qsub to submit a PBS job that starts monarch workers with mpiexec
2. Queries job status with qstat to get allocated hostnames
3. Uses the hostnames to connect to the started workers

Two launch modes are supported:
- External controller (default): `apply()` submits the workers; a separate

> controller process gets their host meshes with `state()`.

- Batch (`apply(client_script=...)`): one allocation runs both the workers
and the client (a `BatchJob` wrapper); the allocation is released when the client exits. A
hand-written PBS script can run the same in-allocation runner
(`python -m monarch._src.job._pbs_batch`); its client then gets the job
with `state()` on a `PBSJob` with the same meshes.

add_mesh(*name*, *num_nodes*)[[source]](../_modules/monarch/_src/job/pbs.html#PBSJob.add_mesh)

*property*job_id*: [str](https://docs.python.org/3/builtins/stdtypes.html#str) | [None](https://docs.python.org/3/builtins/constants.html#None)*

The PBS job ID, or `None` if no job was submitted or it was killed.

Inside the job's own batch allocation, falls back to `$PBS_JOBID`.

can_run(*spec*)[[source]](../_modules/monarch/_src/job/pbs.html#PBSJob.can_run)

Check if this job can run the given spec.

## KubernetesJob

*class*monarch.job.kubernetes.KubernetesJob(*namespace*, *timeout=None*, *kubeconfig=None*, *attach_to=None*, *capture_worker_logs=False*)[[source]](../_modules/monarch/_src/job/kubernetes.html#KubernetesJob)

Bases: `JobTrait`

Job implementation for Kubernetes that discovers and connects to pods.

Supports two modes:

*Pre-provisioned* - connect to pre-provisioned pods discovered via label
selectors. Compatible with the MonarchMesh operator, third-party
schedulers, or manually created pods. Used when `image_spec` or
`pod_template` is not specified in `add_mesh`.

*Provisioning* - create MonarchMesh CRDs via the K8s API so the
pre-installed operator provisions StatefulSets and Services
automatically. Pass `image_spec` or `pod_template` (a
`V1PodTemplateSpec`) to `add_mesh` to enable provisioning for that
mesh. If the MonarchMesh CRD already exists, it is patched instead
of created.

add_mesh(*name*, *num_replicas*, *label_selector=None*, *pod_rank_label='apps.kubernetes.io/pod-index'*, *image_spec=None*, *port=26600*, *pod_template=None*, *labels=None*, *annotations=None*)[[source]](../_modules/monarch/_src/job/kubernetes.html#KubernetesJob.add_mesh)

Add a mesh specification.

In *attach-only* mode (default), meshes are discovered by label
selector. In *provisioning* mode (`image_spec` or `pod_template`
supplied), a MonarchMesh CRD is created so the operator can
provision the pods.

Parameters:

- **name** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)) - Name of the mesh. Must follow RFC 1123 DNS label standard and Monarch hostname restriction:
* At most 63 characters
* only lowercase alphanumeric characters
* must start with an alphabetic character,
* and end with an alphanumeric character.
- **num_replicas** ([*int*](https://docs.python.org/3/builtins/functions.html#int)) - Number of pod replicas (expects all ranks 0 to num_replicas-1)
- **label_selector** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*|**None*) - Custom label selector for pod discovery. Cannot be set when provisioning.
- **pod_rank_label** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)) - Label key containing the pod rank. Cannot be customized when provisioning.
- **image_spec** (*ImageSpec**|**None*) - `ImageSpec` with container image and optional resources for simple provisioning.
Mutually exclusive with `pod_template`.
- **port** ([*int*](https://docs.python.org/3/builtins/functions.html#int)) - Monarch worker port (default: 26600).
- **pod_template** (*V1PodTemplateSpec**|**None*) - `V1PodTemplateSpec` for advanced provisioning (e.g. custom volumes, sidecars,
pod-level labels/annotations). Mutually exclusive with `image_spec`.
The worker should start from a bare channel URL so that each container
start gets a fresh service identity, discovered when the client attaches.
Each apply adds a `monarch.pytorch.org/allocation-id` pod label, which
the client uses to select only the current allocation's pods.
- **labels** ([*dict*](https://docs.python.org/3/builtins/stdtypes.html#dict)*[*[*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*,*[*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*]**|**None*) - Optional labels to apply to the MonarchMesh CRD metadata.
Propagated by the operator to the StatefulSet metadata. To set
labels on the worker pods, use `pod_template.metadata.labels`.
Only used when provisioning (`image_spec` or `pod_template` supplied).
- **annotations** ([*dict*](https://docs.python.org/3/builtins/stdtypes.html#dict)*[*[*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*,*[*str*](https://docs.python.org/3/builtins/stdtypes.html#str)*]**|**None*) - Optional annotations to apply to the MonarchMesh CRD metadata.
Propagated by the operator to the StatefulSet metadata. To set
annotations on the worker pods, use `pod_template.metadata.annotations`.
Only used when provisioning (`image_spec` or `pod_template` supplied).

Raises:

[**ValueError**](https://docs.python.org/3/builtins/exceptions.html#ValueError) - On invalid name or conflicting parameters.

can_run(*spec*)[[source]](../_modules/monarch/_src/job/kubernetes.html#KubernetesJob.can_run)

Check if this job can run the given spec.

Verifies that:
1. The spec is a KubernetesJob with matching configuration
2. The required pods are available and ready

Parameters:

**spec** (*JobTrait*) - JobTrait specification to check

Returns:

True if this job matches the spec and all required pods are available

Return type:

[bool](https://docs.python.org/3/builtins/functions.html#bool)

*class*monarch.job.kubernetes.ImageSpec(*image*, *resources=None*, *enable_fuse=False*, *shared_memory_size=None*)[[source]](../_modules/monarch/_src/job/kubernetes.html#ImageSpec)

Container image specification for provisioning worker pods.

Use this to provision MonarchMesh workers with a specific container
image and optional K8s resource requests/limits:

```
# Simple -- image only
ImageSpec("ghcr.io/meta-pytorch/monarch:latest")

# With GPU resources
ImageSpec("ghcr.io/meta-pytorch/monarch:latest",
 resources={"nvidia.com/gpu": 4})

# With the FUSE device required by remote mounts
ImageSpec("ghcr.io/meta-pytorch/monarch:latest", enable_fuse=True)

# With memory-backed shared memory for NCCL
ImageSpec(
 "ghcr.io/meta-pytorch/monarch:latest",
 shared_memory_size="16Gi",
)
```

Pass the resulting object to `KubernetesJob.add_mesh(image_spec=...)`.

`enable_fuse` runs the worker container in [privileged mode](https://kubernetes.io/docs/concepts/security/linux-kernel-security-constraints/#privileged-containers)
and mounts the host's `/dev/fuse` device. The cluster's [admission policy](https://kubernetes.io/docs/concepts/security/pod-security-admission/)
must allow privileged containers in the worker namespace, and its worker
nodes must provide `/dev/fuse`. The option defaults to `False` and does
not affect jobs that do not need FUSE. See [Remote Mount](../remote-mount.html).

image*: [str](https://docs.python.org/3/builtins/stdtypes.html#str)*

Required container image to use for worker pods.

resources*: [dict](https://docs.python.org/3/builtins/stdtypes.html#dict)[[str](https://docs.python.org/3/builtins/stdtypes.html#str), [str](https://docs.python.org/3/builtins/stdtypes.html#str) | [int](https://docs.python.org/3/builtins/functions.html#int)] | [None](https://docs.python.org/3/builtins/constants.html#None)**= None*

Optional K8s resource requests/limits (e.g. `{"nvidia.com/gpu": 4}`).

enable_fuse*: [bool](https://docs.python.org/3/builtins/functions.html#bool)**= False*

Whether to configure the worker pod for FUSE-backed mounts.

shared_memory_size*: [str](https://docs.python.org/3/builtins/stdtypes.html#str) | [None](https://docs.python.org/3/builtins/constants.html#None)**= None*

Optional size limit for a memory-backed `/dev/shm` volume.

__init__(*image*, *resources=None*, *enable_fuse=False*, *shared_memory_size=None*)

# Serialization

Jobs can be serialized and deserialized for persistence and caching.

monarch.job.job_load(*filename='.monarch/job_state.pkl'*)[[source]](../_modules/monarch/_src/job/job.html#job_load)

Load a job from a file.

Parameters:

**filename** ([*str*](https://docs.python.org/3/builtins/stdtypes.html#str)) - Path to the pickled job file, typically from `JobTrait.dump()`.
Defaults to `.monarch/job_state.pkl`.

Returns:

The deserialized job object.

Return type:

*JobTrait*

monarch.job.job_loads(*data*)[[source]](../_modules/monarch/_src/job/job.html#job_loads)

Deserialize a job from bytes.

Parameters:

**data** ([*bytes*](https://docs.python.org/3/builtins/stdtypes.html#bytes)) - Pickled job bytes, typically from `JobTrait.dumps()`.

Returns:

The deserialized job object.

Return type:

*JobTrait*

# SPMD Jobs

The `monarch.job.spmd` submodule provides job primitives for launching
torchrun-style SPMD training over Monarch. It parses torchrun arguments from
an AppDef and executes the training script across the mesh.
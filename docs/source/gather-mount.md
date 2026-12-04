# Gather Mount

View worker logs and files on the client as they change. The client is the
machine that runs your Monarch script, such as your laptop or devserver. A gather
mount shows a directory from every host of a job as one read-only directory on
the client, with one subdirectory per host. Use it to read logs, profiler
output, or `monarch exec` results there with ordinary tools such as `tail -f`,
`grep`, and `less`, or to let a coding agent read them.

A gather mount moves files from the workers to the client. For the opposite
direction, serving your code on the workers, see [Remote mount](remote-mount).

## Quick start

Declare the mount on the job before calling `state()`:

```python
from monarch.job import SlurmJob

job = SlurmJob(meshes={"trainers": 4}, partition="gpu")
job.gather_mount("/tmp/logs", "./worker_logs")
state = job.state()
```

Each host's `/tmp/logs` appears under a subdirectory named after the host's mesh
coordinates:

```text
worker_logs/
├── hosts_0/    /tmp/logs on host 0
├── hosts_1/    /tmp/logs on host 1
├── hosts_2/
└── hosts_3/
```

On the client, read it like any local directory:

```bash
tail -f worker_logs/hosts_0/train.log
grep -h "loss" worker_logs/hosts_*/train.log
```

The mount lives in the job's sidecar process, so it stays mounted after your
script exits and between runs on a cached job. Killing the job (`job.kill()` or
`monarch kill`) unmounts it.

### Options

| `gather_mount` argument | Default | Effect |
|-------------------------|---------|--------|
| `remote_mount_point` | Required | Path to serve from each host. `$SUBDIR` is replaced with the host's subdirectory name, so `/data/$SUBDIR` serves `/data/hosts_3` on host 3. |
| `local_mount_point` | Required | Directory on the client to mount on. With one mesh, the host subdirectories go directly inside it; with several, each mesh gets `<local_mount_point>/<mesh name>/`. |
| `meshes` | All meshes | Names of the meshes to gather from |

A mesh with a single host and no dimensions mounts its files directly in
`local_mount_point`, without a subdirectory.

### Without a job

Use `gather_mount` directly with any host mesh. It returns a mount that is
already live; use it as a context manager to unmount on exit:

```python
import subprocess

from monarch.gather_mount import gather_mount

with gather_mount(host_mesh, "/tmp/logs", "/tmp/worker_logs"):
    subprocess.run(["tail", "-n", "20", "/tmp/worker_logs/hosts_0/train.log"])
```

## Recipes

### Read Kubernetes worker logs

Kubernetes sends a pod's output to its log stream (`kubectl logs`), not to a
file inside the pod. `KubernetesJob(capture_worker_logs=True)` also writes the
output of every process Monarch starts in a pod to files in that pod, and a
gather mount brings those files to the client:

```python
from monarch.job.kubernetes import ImageSpec, KubernetesJob

job = KubernetesJob(namespace="monarch", capture_worker_logs=True)
job.add_mesh("workers", 4, image_spec=ImageSpec("ghcr.io/meta-pytorch/monarch:latest"))
job.gather_mount("/tmp/root", "./worker_logs")
```

Each `worker_logs/hosts_<N>/` directory then contains:

- `monarch_log_<pod>__<id>.stdout` and `.stderr`: the output of every process in
  the pod, with each line prefixed by the process's rank, for example
  `[3] step=60 loss=0.0164`.
- `monarch_log.log`: Monarch's internal log for the pod.

`kubectl logs` keeps receiving the same output. The files live in the
container's filesystem under `/tmp/<user>` (`/tmp/root` in the stock images), so
a container restart loses them; use `kubectl logs --previous` for a container
that crashed. For pods that you create yourself rather than through
`add_mesh(image_spec=...)`, still pass `capture_worker_logs=True`, and set
`HYPERACTOR_FORCE_FILE_LOG=true` and `HYPERACTOR_MESH_ENABLE_FILE_CAPTURE=true`
in the pod spec.

### Find `monarch exec` output

When a job has a gather mount, `monarch exec` writes each process's stdout and
stderr under the first gather mount's remote path and prints where to find them
on the client:

```text
$ monarch exec --all -- hostname
Output → ./worker_logs/<host>/exec_outputs/bad1b8c3/<process>/
  e.g. ./worker_logs/hosts_0/exec_outputs/bad1b8c3/hosts_0/stdout.txt
```

Without a gather mount, the output stays on each worker under
`/tmp/monarch_exec_<id>/`.

## Requirements

- **Client:** Linux with FUSE (`/dev/fuse` and `fusermount3`; in a
  container, run privileged with `/dev/fuse`), or macOS. On macOS the mount is a
  read-only NFSv3 server bound to `127.0.0.1` that the built-in NFS client
  mounts, so it needs no extra software.
- **Hosts:** Linux, because change notification uses inotify, and read access to
  the served path. Hosts do not need FUSE.

## How it works

Two kinds of actors implement a mount:

- `GatherSourceActor`, one per host in its own process, serves files and watches
  the ones the client has cached.
- `GatherClientActor`, on the client in the process that created the mount
  (the job sidecar when you use the job API), owns the caches and answers every
  filesystem request. The FUSE (Linux) and NFS (macOS) front ends keep no cache
  of their own: each kernel request becomes one or more calls to this actor.

```mermaid
flowchart LR
    subgraph local["Client"]
        tools["tail, grep, less, agents"] --> fs["FUSE (Linux)<br/>NFS loopback (macOS)"]
        fs --> client["GatherClientActor<br/>attribute and data cache"]
    end
    subgraph cluster["Worker hosts"]
        s0["GatherSourceActor<br/>host 0"]
        s1["GatherSourceActor<br/>host 1"]
        sn["GatherSourceActor<br/>host N-1"]
    end
    client <-->|"stat, list, read;<br/>change notices"| s0
    client <-->|"stat, list, read;<br/>change notices"| s1
    client <-->|"stat, list, read;<br/>change notices"| sn
```

Every link is point to point: the client talks to each host directly, and
hosts never talk to each other.

### Push invalidation

The client caches file attributes and data until the file changes, and the hosts
tell it when that happens:

```mermaid
sequenceDiagram
    participant T as Tool on the client
    participant C as GatherClientActor
    participant S as GatherSourceActor (host)
    T->>C: open and read train.log
    C->>S: stat and watch train.log
    Note over S: inotify watch on that file only
    S-->>C: size, mtime, mode
    C->>S: read bytes
    S-->>C: bytes
    T->>C: later reads
    Note over C: served from the cache
    Note over S: train.log is appended to
    S->>C: invalidate [train.log] (batched)
    Note over C: drop train.log's cache entry
    T->>C: next stat or read
    C->>S: stat and watch again (re-arms the watch)
    C->>S: read the bytes it needs
```

- The first lookup of a file registers an inotify watch for that one file on its
  host. Listing a directory looks up every entry in it, so each listed file gets
  its own watch. There are no recursive watches and no periodic scans.
- When watched files change, the host collects the changes briefly and pushes
  the changed paths to the client, which drops their cache entries. A watch fires
  once; the next lookup of the file registers it again. Nothing polls.
- The names in a directory are fetched from the host on every listing; each
  entry's attributes come from the cache when it holds them.

New lines in a growing log therefore appear almost immediately.

### Large files

- A small file is fetched whole on its first read, in one transfer. One round
  trip suits high-latency links.
- For a large file, the client keeps only a bounded window at the end of the
  file (the tail window) plus a few fixed-size blocks, discarding the least
  recently used block first, and prefetches the next block during sequential
  reads. Tail reads, such as `tail -f`, fetch only the new bytes, and reading a
  multi-gigabyte file holds a bounded amount of memory on each side.

### Transport

Large transfers use Monarch RDMA buffers: with RDMA NICs on both ends, the bytes
move by RDMA; otherwise, the buffers fall back to TCP. Small transfers, and every
transfer to a macOS client, use ordinary actor messages.

## Limits

- The mount is read-only.
- Each kernel read request is one round trip to `GatherClientActor`, and one
  client actor serves every host, so throughput is well below local-disk speed.
  Reading several hosts at once shares that rate.
- The large-file cache is per file. Re-reading a large file fetches it again.
- Each file you look up, including every file in a listed directory, holds one
  inotify watch on its host until it changes. A directory with more files than
  the host's inotify watch limit (`fs.inotify.max_user_watches`) shows the
  files past the limit as missing.
- If a host dies or its container restarts, its subdirectory returns `EIO` until
  the job is applied again.

## Troubleshooting

- **`gather_mount target ... is already mounted`:** an earlier mount at that path
  is still there, for example after a crash. Unmount it (`fusermount3 -u <path>`
  on Linux, `umount <path>` on macOS) and retry.
- **Reads of large files fail with `EIO`, but small files work:** the client
  has RDMA NICs that cannot reach the hosts' RDMA network, such as a workstation
  outside a cluster's isolated training fabric. Set
  `MONARCH_RDMA_DISABLE_IBVERBS=1` before starting your client script so
  transfers use TCP.
- **Kubernetes capture files exist but stay empty:** the pods have the capture
  variables, but the client does not. Pass `capture_worker_logs=True` to
  `KubernetesJob`.

## Related documentation

- [Remote mount](remote-mount)
- [Observability](observability)
- [`monarch.job` API reference](api/monarch.job)

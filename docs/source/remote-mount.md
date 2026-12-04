# Remote Mount

Sync local code and artifacts to workers efficiently. A remote mount serves a
directory from your machine, such as your code and its virtual environment, as a
read-only directory on every host of a job. Workers read files on demand, so you
can edit code locally and rerun it on an existing allocation without building or
pushing an image.

Distribution stays efficient however many hosts the job has: your machine sends
each piece of data once, and the hosts pass it along a chain, each forwarding it
to the next as it arrives. See [Chain broadcast](#chain-broadcast) for details.

A remote mount moves files from you to the workers. For the opposite direction,
reading every host's files locally, see [Gather mount](gather-mount).

## Quick start

Declare the mount on the job before calling `state()`:

```python
from monarch.job import SlurmJob

job = SlurmJob(meshes={"trainers": 4}, partition="gpu")
job.remote_mount("/home/me/project")  # serves /home/me/project/.venv too
state = job.state()

procs = state.trainers.spawn_procs(per_host={"gpus": 8})
```

The directory appears at the same path on every worker. Processes spawned on
`state.trainers` run `/home/me/project/.venv/bin/python` from the mount, so they
use the packages installed in that environment exactly as they are on your
machine. Worker processes do not start in the mounted directory, so to import
the project's own modules, install the project into the environment (for
example, `pip install -e .`), which puts its path on every process's
`sys.path`.

The mount lives in the job's sidecar process, which outlives your script. A
later run that reconnects to the cached job (`.monarch/job_state.pkl`) reuses
the mount, and each `state()` call re-syncs it with your edits. The iteration
loop is:

```text
edit locally  ──>  rerun your script (job.state() refreshes the mount)  ──>  workers see the edits
```

Killing the job (`job.kill()` or `monarch kill`) unmounts it.

### Options

| `remote_mount` argument | Default | Effect |
|-------------------------|---------|--------|
| `source` | Required | Local directory to serve |
| `mntpoint` | `source` | Path of the mount on the workers |
| `meshes` | All meshes | Names of the meshes to mount on |
| `python_exe` | `".venv/bin/python"` | Interpreter, relative to the mount, that processes spawned on the mesh run. It must exist locally, or `remote_mount` raises `ValueError`. Pass `None` to mount files only. |

### Without a job

Use `remotemount` directly with any host mesh:

```python
from monarch.remotemount import remotemount

mount = remotemount(host_mesh, "/home/me/project")
mount.open()     # mount on every host and deliver the code files
...              # spawn processes and run work
mount.refresh()  # pick up local edits
mount.close()    # unmount and stop the mount's worker processes
```

## Requirements

- **Workers:** Linux with FUSE (`/dev/fuse` and `fusermount3`). On Kubernetes,
  set `ImageSpec(..., enable_fuse=True)`, which runs worker pods privileged
  with the node's `/dev/fuse`.
- **Matching platforms:** workers run binaries from your directory, such as the
  virtual environment's interpreter and compiled extensions, so your machine and
  the workers need the same CPU architecture and compatible system libraries.
- **Symlinks:** the mount keeps symlinks as symlinks. A target outside the
  source directory, such as a virtual environment's `bin/python` that points to
  a system interpreter, must exist at the same path on the workers.

## How it works

Three actors implement a mount:

- `MountHandlerClient` runs in its own process on your machine, which the job
  sidecar starts when you use the job API. It indexes the source directory and
  reads file contents only to send blocks: small files when the mount opens, and
  everything else when a worker reads it.
- `FUSEActor`, one per host, serves the mount from memory through a FUSE
  filesystem written in Rust.
- `RemoteMountLeader`, on host 0, collects block requests from every host and
  forwards each one to the client at most once.

```mermaid
flowchart TB
    subgraph local["Your machine"]
        direction LR
        src[("Source directory")] --> client["MountHandlerClient"]
    end
    subgraph cluster["Worker hosts"]
        direction LR
        h0["Host 0<br/>FUSEActor<br/>RemoteMountLeader"] --> h1["Host 1<br/>FUSEActor"] --> hn["Host N-1<br/>FUSEActor"]
        h1 -.-> h0
        hn -. "block requests" .-> h0
    end
    client == "blocks, sent once" ==> h0
    h0 -. "block requests,<br/>deduplicated" .-> client
```

Solid arrows carry block data down the chain; dotted arrows carry block
requests.

### On-demand delivery

The client lays the directory out as one virtual byte range, split into
fixed-size blocks. Opening the mount ships the directory tree (names, sizes, and
permissions) and every block that holds a small file, which covers your code and
configuration. Large files, such as shared libraries, model weights, and
datasets, stay on your machine until a worker reads them. `ls` and `find` work
at once, and importing a large package fetches only the blocks the import
touches.

```mermaid
sequenceDiagram
    participant P as Worker process
    participant F as FUSEActor (each host)
    participant L as RemoteMountLeader
    participant C as MountHandlerClient
    P->>F: read a file in block b
    F->>L: request block b
    Note over L: drop requests for blocks<br/>already requested
    L->>C: request block b
    C->>C: read block b from the source
    C->>F: send block b to host 0,<br/>which relays it host to host
    C->>L: wait for block b
    L->>F: wait until every host holds b
    F-->>L: block b committed
    F-->>P: file bytes
    L-->>C: block b delivered
    Note over C: one block in flight at a time
```

Each host keeps every block it receives in memory for the life of the mount, so
later reads of that block on any host stay local.

### Chain broadcast

The client sends each block once, into the head of a pipelined chain:

```mermaid
flowchart LR
    c["Client<br/>sends one copy"] -- "chunks" --> h0["Host 0"]
    h0 -- "forward on arrival" --> h1["Host 1"]
    h1 -- "forward on arrival" --> h2["Host 2"]
    h2 -.-> hn["Host N-1"]
```

Each host forwards every chunk to its successor the moment the chunk arrives, so
all hosts receive a block at nearly the same time, and your machine sends about
one copy no matter how many hosts there are. This is the same bandwidth-optimal
pattern as NCCL's ring and MPI's pipelined broadcast. It helps most when your
machine sits across a slow or distant link from the cluster: the slow hop
carries one copy, and the cluster's own network carries the rest.

A few details keep the chain fast:

- Each hop that is a direct connection uses many parallel streams, and a block
  travels as small chunks spread across them, which fills high-latency links.
- When your machine can connect to host 0 directly, its hop uses BBR congestion
  control, which suits long-haul links. Hops inside the cluster keep the system
  default.
- A block that files only partly fill is sent only up to its last used byte.
- When the client reaches the workers only through a gateway, such as the
  automatic port-forward of an out-of-cluster `KubernetesJob`, host 0 receives
  through a Monarch mailbox port, which the gateway routes, instead of a direct
  connection. That hop skips the stream and congestion-control tuning.

### Refresh

`refresh()`, and every `state()` call on a job, rescans the source directory.
Unchanged files keep their place in the layout, and new or changed files are
appended in fresh blocks, so blocks the hosts already hold stay valid and
nothing is invalidated. A refresh ships only the new directory tree. Changed
files reach the hosts when something reads them, and a refresh that finds no
change sends nothing. Open files stay valid across a refresh, and reads through
them see the new data.

### Consistency

The mount serves the directory as of the last refresh. Before delivering a
block, the client checks each file's size and modification time against that
snapshot. A file that changed since then is not served: reads of it fail with
`EIO` until the next refresh, so a worker never sees a mix of old and new bytes.
Other files in the same block are not affected.

## Limits

- The mount is read-only on the workers.
- Every host keeps the blocks it has received in memory until the mount closes.
  Reading a 20 GiB dataset through the mount holds 20 GiB of memory on each host,
  so keep large data on shared storage.
- The client delivers one block at a time.
- The directory scan does not cross into other filesystems: a mount point inside
  the source directory appears as an empty directory. The `.monarch` directory,
  which holds cached job state, is never mounted.
- The layout grows with each change. Reopening the mount, for example on a new
  allocation, lays the directory out from scratch.

## Troubleshooting

- **`ValueError: python_exe '.venv/bin/python' not found locally`:** create the
  virtual environment inside the source directory, or pass `python_exe=None`.
- **The mount fails on the workers with a FUSE error:** the workers lack
  `/dev/fuse` or `fusermount3`. On Kubernetes, set `enable_fuse=True` on the
  mesh's `ImageSpec`.
- **Reads fail with `EIO`:** the file changed after the last refresh. Call
  `state()` or `refresh()` again.
- **Workers cannot start the interpreter:** check that symlink targets outside
  the source directory exist on the workers, and that the workers match your
  machine's architecture.

## Related documentation

- [DevX](devx)
- [Gather mount](gather-mount)
- [`monarch.job` API reference](api/monarch.job)
- [Observability](observability)

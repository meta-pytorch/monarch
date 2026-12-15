PyTorch Ecosystem

# PyTorch Monarch

Program thousands of CPUs and GPUs portably from one Python script. Workload orchestration, live cluster introspection, and local-speed DevX at distributed scale for humans and agents alike.

[Get Started](generated/examples/getting_started.html)
[Install](installation.html)
[Examples](generated/examples/index.html)

`$ pip install torchmonarch`
Slurm · Kubernetes · Local · Custom | Linux · MacOS

 Process Orchestration

Orchestrate processes across thousands of CPUs and GPUs with scalable multicast and native supervision.

 Live Introspection

Query live state with SQL, inspect meshes in the dashboard or TUI, gather logs, and capture `py-spy` or Perfetto traces.

 Fast DevX

Iterate faster; reuse hardware allocations, rapidly re-sync code changes, and leverage powerful debugging.

 Batteries Included

Fully portable FUSE filesystems, RDMA, metrics, profiling, and more; work across schedulers with ease.

## See Monarch in action

Orchestration

```
from monarch.actor import Actor, context, endpoint, this_host

class Generator(Actor):
 @endpoint
 def sample(self, prompt: str) -> str:
 rank = context().actor_instance.rank["gpus"]
 return f"rollout from gpu {rank}: {prompt}"

class Trainer(Actor):
 def __init__(self, generators: Generator):
 self.generators = generators

 @endpoint
 async def step(self, prompt: str) -> str:
 rollout = await self.generators.sample.choose(prompt)
 return f"trained on ({rollout})"

gen_procs = this_host().spawn_procs(per_host={"gpus": 4})
train_procs = this_host().spawn_procs(per_host={"gpus": 4})

generators = gen_procs.spawn("generators", Generator)
trainers = train_procs.spawn("trainers", Trainer, generators)
results = trainers.step.call("hello monarch").get()
```

Fault Tolerance

```
from monarch.actor import Actor, HostMesh, MeshFailure, endpoint

class TrainerSupervisor(Actor):
 def __init__(self, hosts: HostMesh, max_restarts: int = 3):
 self.hosts = hosts
 self.restarts_left = max_restarts
 self.procs = hosts.spawn_procs(per_host={"gpus": 8})
 self.trainers = self.procs.spawn("trainers", Trainer)

 @endpoint
 async def run_step(self, step: int):
 return await self.trainers.train.call(step=step)

 async def __supervise__(self, failure: MeshFailure) -> bool:
 if self.restarts_left == 0:
 return False # Escalate up the supervision tree
 self.restarts_left -= 1
 print(f"Recovering {failure.mesh_name}: {failure.report()}")
 await self.procs.stop()
 self.procs = self.hosts.spawn_procs(per_host={"gpus": 8})
 self.trainers = self.procs.spawn("trainers", Trainer)
 return True # Handled; stop propagating
```

Observability & SQL

```
import urllib.request
from monarch.job import ProcessJob, TelemetryConfig

job = ProcessJob({"workers": 2}).enable_telemetry(
 TelemetryConfig(include_dashboard=True)
)
state = job.state(cached_path=None)

# Check live actor message queue depths with DataFusion SQL
queues = state.query_engine_client.query(
 "SELECT actor, MAX(value_u64) AS max_depth "
 "FROM metric_gauges WHERE name = 'actor.message_queue_size' "
 "GROUP BY actor ORDER BY max_depth DESC"
)["rows"]

# Capture a live py-spy stack trace from any proc via the Admin API
stack = urllib.request.urlopen(f"{state.admin_url}/v1/pyspy/{proc_ref}").read()
```

Portable Mounts

```
from monarch.job import SlurmJob

job = SlurmJob(meshes={"trainers": 4}, partition="gpu", gpus_per_node=8)
job.remote_mount("/home/me/project") # Sync local code & .venv on demand
job.gather_mount("/tmp/logs", "./worker_logs") # Read every host's logs locally

state = job.state() # Reuses cached allocation & refreshes edits on rerun
```

Native RDMA

```
import torch
from monarch.actor import Actor, endpoint, this_host
from monarch.rdma import RDMABuffer

class ParameterServer(Actor):
 def __init__(self):
 self.weights = torch.rand(1000, 1000)
 self.buf = RDMABuffer(self.weights.flatten())

 @endpoint
 def get_weights(self) -> RDMABuffer:
 return self.buf # Lightweight handle over the control plane

class Worker(Actor):
 def __init__(self):
 self.local = torch.zeros(1000, 1000)

 @endpoint
 def sync(self, server: ParameterServer):
 ref = server.get_weights.call_one().get()
 ref.read_into(self.local.flatten()).get() # One-sided RDMA

server = this_host().spawn_procs().spawn("server", ParameterServer)
worker = this_host().spawn_procs().spawn("worker", Worker)
worker.sync.call_one(server).get()
```

## Understand your job and its performance

Turn on telemetry once to inspect any live job. No external monitoring stack required, and built for both engineers and coding agents.

- **Dashboard** -- live mesh topology, health, and message traffic.
- **SQL Telemetry** -- DataFusion SQL over actors, queues, traces, and metrics.
- **Admin API & TUI** -- HTTP introspection endpoints, terminal tree view, and live `py-spy` stack traces.
- **Profiler** -- Perfetto traces linking controller calls to workers.

[Observability guide](observability.html)

[![Monarch Dashboard Topology showing Host, Proc, and Actor meshes](_static/dashboard-dag-meshes.png)](observability.html)

## Explore the docs

 Installation

PyPI wheels (`pip`/`uv`), PyTorch & Kubernetes extras, and Docker images.

[Installation](installation.html)

 Getting Started

Core concepts: actors, meshes, supervision trees, and RDMA.

[Getting Started](generated/examples/getting_started.html)

 Jobs

Run and reuse allocations on local hosts, Slurm, PBS, Kubernetes, or custom schedulers.

[Jobs](jobs.html)

 DevX

Fast iteration with remote mounts and gather mounts.

[DevX Loop](devx.html)

 Examples

End-to-end DDP, GRPO, and multi-host PyTorch workloads.

[Examples](generated/examples/index.html)

 Cookbook

Short, CI-tested recipes for common mesh patterns.

[Monarch Cookbook](cookbook.html)

 Actors Guide

Lifecycles, mesh slicing, channels, and failure handling.

[Monarch Actors: Complete Guide](actors.html)

 Python API

Full reference for actors, jobs, RDMA, and telemetry.

[Python API](api/index.html)

 Rust API

Crate documentation for `hyperactor` and Monarch's Rust internals.

[Internal APIs](rust-api.html)

## Talks, blogs, and tutorials

 Talks

- [Monarch: Single-Machine DevX at Distributed Scale](https://www.youtube.com/watch?v=sg_9q7jjquw), PyTorch Conference North America 2026
- [Monarch: An API to Your Supercomputer](https://www.youtube.com/watch?v=-HTfoNvqUiM) (lightning talk), PyTorch Conference Europe 2026
- [Bringing PyTorch Monarch to AMD GPUs](https://www.youtube.com/watch?v=c1NfpLF8PcM), PyTorch Conference Europe 2026
- [TorchStore: Distributed Storage for Async RL](https://www.youtube.com/watch?v=9F6hyfrAQq0), PyTorch Conference Europe 2026
- [Monarch: A Distributed Execution Engine for PyTorch](https://www.youtube.com/watch?v=rX1ar5lcZy4), PyTorch Conference 2025
- [PyTorch-Native Stack for Agents (TorchForge)](https://www.youtube.com/watch?v=oiAK4f3_o_0), PyTorch Conference 2025

 Blog posts

- [Monarch: An API to Your Supercomputer](https://pytorch.org/blog/monarch-an-api-to-your-supercomputer/), PyTorch blog, April 2026
- [Bringing PyTorch Monarch to AMD GPUs: Single-Controller Distributed Training on ROCm](https://pytorch.org/blog/bringing-pytorch-monarch-to-amd-gpus-single-controller-distributed-training-on-rocm/), PyTorch blog
- [Introducing PyTorch Monarch](https://pytorch.org/blog/introducing-pytorch-monarch/), PyTorch blog, October 2025
- [Monarch + Lightning AI: Unlocking New Possibilities in Distributed Training](https://pytorch.org/blog/integration-idea-monarch/), PyTorch blog, October 2025

 Tutorials & notebooks

- [Interactive Distributed Applications with Monarch](https://docs.pytorch.org/tutorials/intermediate/monarch_distributed_tutorial.html), PyTorch tutorials
- [Monarch for GPU Mode](https://allenwang28.github.io/monarch-gpu-mode/), a hands-on walkthrough
- [Large-scale interactive training with Monarch](https://lightning.ai/meta-ai/environments/large-scale-interactive-training-with-monarch), Lightning AI Studio
- [Demo notebook](https://github.com/meta-pytorch/monarch/blob/main/examples/presentation/presentation.ipynb)

### Community & License

Contributions welcome on [GitHub](https://github.com/meta-pytorch/monarch) -- browse open issues or send a PR.

BSD-3 licensed ([LICENSE](https://github.com/meta-pytorch/monarch/blob/main/LICENSE)) · [Terms of Use](https://opensource.fb.com/legal/terms) · [Privacy Policy](https://opensource.fb.com/legal/privacy)

### Citation

BibTeX citation for Monarch

```
@software{monarch2025,
 title = {Monarch: A distributed programming framework for PyTorch},
 author = {{Monarch maintainers and contributors}},
 url = {https://github.com/meta-pytorch/monarch},
 license = {BSD-3-Clause},
 year = {2025}
}
```
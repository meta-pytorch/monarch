---
html_theme.sidebar_secondary.remove: true
---

```{title} PyTorch Monarch
```

:::::::{div} monarch-landing

::::{div} monarch-hero

<div class="monarch-hero-eyebrow"><i class="fa-solid fa-diagram-project"></i> PyTorch Ecosystem</div>

# PyTorch Monarch

<p class="monarch-hero-lead">
Program thousands of CPUs and GPUs portably from one Python script. Workload orchestration, live cluster introspection, and local-speed DevX at distributed scale for humans and agents alike.
</p>

<div class="monarch-hero-actions">
  <a class="monarch-btn-primary" href="generated/examples/getting_started.html">Get Started <i class="fa-solid fa-arrow-right"></i></a>
  <a class="monarch-btn-secondary" href="installation.html"><i class="fa-solid fa-download"></i> Install</a>
  <a class="monarch-btn-secondary" href="generated/examples/index.html"><i class="fa-solid fa-code"></i> Examples</a>
</div>

<div class="monarch-install-row">
  <code class="monarch-install-cmd"><span class="monarch-prompt">$</span> pip install torchmonarch</code>
  <span class="monarch-platform-note">Slurm &middot; Kubernetes &middot; Local &middot; Custom &nbsp;|&nbsp; Linux &middot; MacOS</span>
</div>

::::

:::::{div} monarch-grid monarch-pillars

::::{grid} 1 2 2 4
:gutter: 3

:::{grid-item-card} <i class="fa-solid fa-cubes monarch-pillar-icon"></i> Process Orchestration
Orchestrate processes across thousands of CPUs and GPUs with scalable multicast and native supervision.
:::

:::{grid-item-card} <i class="fa-solid fa-magnifying-glass-chart monarch-pillar-icon"></i> Live Introspection
Query live state with SQL, inspect meshes in the dashboard or TUI, gather logs, and capture <code>py-spy</code> or Perfetto traces.
:::

:::{grid-item-card} <i class="fa-solid fa-terminal monarch-pillar-icon"></i> Fast DevX
Iterate faster; reuse hardware allocations, rapidly re-sync code changes, and leverage powerful debugging.
:::

:::{grid-item-card} <i class="fa-solid fa-bolt monarch-pillar-icon"></i> Batteries Included
Fully portable FUSE filesystems, RDMA, metrics, profiling, and more; work across schedulers with ease.
:::

::::

:::::

:::::{div} monarch-section monarch-tabs

## See Monarch in action

::::{tab-set}

:::{tab-item} Orchestration

```python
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

:::

:::{tab-item} Fault Tolerance

```python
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
            return False  # Escalate up the supervision tree
        self.restarts_left -= 1
        print(f"Recovering {failure.mesh_name}: {failure.report()}")
        await self.procs.stop()
        self.procs = self.hosts.spawn_procs(per_host={"gpus": 8})
        self.trainers = self.procs.spawn("trainers", Trainer)
        return True  # Handled; stop propagating
```

:::

:::{tab-item} Observability & SQL

```python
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

:::

:::{tab-item} Portable Mounts

```python
from monarch.job import SlurmJob

job = SlurmJob(meshes={"trainers": 4}, partition="gpu", gpus_per_node=8)
job.remote_mount("/home/me/project")  # Sync local code & .venv on demand
job.gather_mount("/tmp/logs", "./worker_logs")  # Read every host's logs locally

state = job.state()  # Reuses cached allocation & refreshes edits on rerun
```

:::

:::{tab-item} Native RDMA

```python
import torch
from monarch.actor import Actor, endpoint, this_host
from monarch.rdma import RDMABuffer


class ParameterServer(Actor):
    def __init__(self):
        self.weights = torch.rand(1000, 1000)
        self.buf = RDMABuffer(self.weights.flatten())

    @endpoint
    def get_weights(self) -> RDMABuffer:
        return self.buf  # Lightweight handle over the control plane


class Worker(Actor):
    def __init__(self):
        self.local = torch.zeros(1000, 1000)

    @endpoint
    def sync(self, server: ParameterServer):
        ref = server.get_weights.call_one().get()
        ref.read_into(self.local.flatten()).get()  # One-sided RDMA


server = this_host().spawn_procs().spawn("server", ParameterServer)
worker = this_host().spawn_procs().spawn("worker", Worker)
worker.sync.call_one(server).get()
```

:::

::::

:::::

<div class="monarch-showcase">
  <div>
    <h2>Understand your job and its performance</h2>
    <p>
      Turn on telemetry once to inspect any live job. No external monitoring stack required, and built for both engineers and coding agents.
    </p>
    <ul>
      <li><strong>Dashboard</strong> &mdash; live mesh topology, health, and message traffic.</li>
      <li><strong>SQL Telemetry</strong> &mdash; DataFusion SQL over actors, queues, traces, and metrics.</li>
      <li><strong>Admin API &amp; TUI</strong> &mdash; HTTP introspection endpoints, terminal tree view, and live <code>py-spy</code> stack traces.</li>
      <li><strong>Profiler</strong> &mdash; Perfetto traces linking controller calls to workers.</li>
    </ul>
    <a class="monarch-btn-secondary" href="observability.html">Observability guide <i class="fa-solid fa-arrow-right"></i></a>
  </div>
  <div class="monarch-showcase-media">
    <a href="observability.html">
      <img src="_static/dashboard-dag-meshes.png" alt="Monarch Dashboard Topology showing Host, Proc, and Actor meshes" />
    </a>
  </div>
</div>

:::::{div} monarch-section monarch-grid

## Explore the docs

::::{grid} 1 2 3 3
:gutter: 3

:::{grid-item-card} <i class="fa-solid fa-download monarch-pillar-icon"></i> Installation
:link: installation
:link-type: doc

PyPI wheels (<code>pip</code>/<code>uv</code>), PyTorch &amp; Kubernetes extras, and Docker images.
:::

:::{grid-item-card} <i class="fa-solid fa-rocket monarch-pillar-icon"></i> Getting Started
:link: generated/examples/getting_started
:link-type: doc

Core concepts: actors, meshes, supervision trees, and RDMA.
:::

:::{grid-item-card} <i class="fa-solid fa-server monarch-pillar-icon"></i> Jobs
:link: jobs
:link-type: doc

Run and reuse allocations on local hosts, Slurm, PBS, Kubernetes, or custom schedulers.
:::

:::{grid-item-card} <i class="fa-solid fa-terminal monarch-pillar-icon"></i> DevX
:link: devx
:link-type: doc

Fast iteration with remote mounts and gather mounts.
:::

:::{grid-item-card} <i class="fa-solid fa-flask monarch-pillar-icon"></i> Examples
:link: generated/examples/index
:link-type: doc

End-to-end DDP, GRPO, and multi-host PyTorch workloads.
:::

:::{grid-item-card} <i class="fa-solid fa-book-open monarch-pillar-icon"></i> Cookbook
:link: cookbook
:link-type: doc

Short, CI-tested recipes for common mesh patterns.
:::

:::{grid-item-card} <i class="fa-solid fa-diagram-project monarch-pillar-icon"></i> Actors Guide
:link: actors
:link-type: doc

Lifecycles, mesh slicing, channels, and failure handling.
:::

:::{grid-item-card} <i class="fa-solid fa-code monarch-pillar-icon"></i> Python API
:link: api/index
:link-type: doc

Full reference for actors, jobs, RDMA, and telemetry.
:::

:::{grid-item-card} <i class="fa-brands fa-rust monarch-pillar-icon"></i> Rust API
:link: rust-api
:link-type: doc

Crate documentation for <code>hyperactor</code> and Monarch's Rust internals.
:::

::::

:::::

:::::{div} monarch-section monarch-grid monarch-resources

## Talks, blogs, and tutorials

::::{grid} 1 1 3 3
:gutter: 3

:::{grid-item-card} <i class="fa-brands fa-youtube monarch-pillar-icon"></i> Talks

- [Monarch: Single-Machine DevX at Distributed Scale](https://www.youtube.com/watch?v=sg_9q7jjquw), PyTorch Conference North America 2026
- [Monarch: An API to Your Supercomputer](https://www.youtube.com/watch?v=-HTfoNvqUiM) (lightning talk), PyTorch Conference Europe 2026
- [Bringing PyTorch Monarch to AMD GPUs](https://www.youtube.com/watch?v=c1NfpLF8PcM), PyTorch Conference Europe 2026
- [TorchStore: Distributed Storage for Async RL](https://www.youtube.com/watch?v=9F6hyfrAQq0), PyTorch Conference Europe 2026
- [Monarch: A Distributed Execution Engine for PyTorch](https://www.youtube.com/watch?v=rX1ar5lcZy4), PyTorch Conference 2025
- [PyTorch-Native Stack for Agents (TorchForge)](https://www.youtube.com/watch?v=oiAK4f3_o_0), PyTorch Conference 2025
:::

:::{grid-item-card} <i class="fa-solid fa-newspaper monarch-pillar-icon"></i> Blog posts

- [Monarch: An API to Your Supercomputer](https://pytorch.org/blog/monarch-an-api-to-your-supercomputer/), PyTorch blog, April 2026
- [Bringing PyTorch Monarch to AMD GPUs: Single-Controller Distributed Training on ROCm](https://pytorch.org/blog/bringing-pytorch-monarch-to-amd-gpus-single-controller-distributed-training-on-rocm/), PyTorch blog
- [Introducing PyTorch Monarch](https://pytorch.org/blog/introducing-pytorch-monarch/), PyTorch blog, October 2025
- [Monarch + Lightning AI: Unlocking New Possibilities in Distributed Training](https://pytorch.org/blog/integration-idea-monarch/), PyTorch blog, October 2025
:::

:::{grid-item-card} <i class="fa-solid fa-graduation-cap monarch-pillar-icon"></i> Tutorials &amp; notebooks

- [Interactive Distributed Applications with Monarch](https://docs.pytorch.org/tutorials/intermediate/monarch_distributed_tutorial.html), PyTorch tutorials
- [Monarch for GPU Mode](https://allenwang28.github.io/monarch-gpu-mode/), a hands-on walkthrough
- [Large-scale interactive training with Monarch](https://lightning.ai/meta-ai/environments/large-scale-interactive-training-with-monarch), Lightning AI Studio
- [Demo notebook](https://github.com/meta-pytorch/monarch/blob/main/examples/presentation/presentation.ipynb)
:::

::::

:::::

::::::{div} monarch-footer-band

:::::{grid} 1 1 2 2
:gutter: 4

::::{grid-item}
<h3 class="monarch-footer-heading">Community &amp; License</h3>

<p class="monarch-footer-meta">
Contributions welcome on <a href="https://github.com/meta-pytorch/monarch">GitHub</a> &mdash; browse open issues or send a PR.
</p>

<p class="monarch-footer-meta">
BSD-3 licensed (<a href="https://github.com/meta-pytorch/monarch/blob/main/LICENSE">LICENSE</a>) &middot; <a href="https://opensource.fb.com/legal/terms">Terms of Use</a> &middot; <a href="https://opensource.fb.com/legal/privacy">Privacy Policy</a>
</p>
::::

::::{grid-item}
<h3 class="monarch-footer-heading">Citation</h3>

:::{dropdown} BibTeX citation for Monarch
```bibtex
@software{monarch2025,
  title = {Monarch: A distributed programming framework for PyTorch},
  author = {{Monarch maintainers and contributors}},
  url = {https://github.com/meta-pytorch/monarch},
  license = {BSD-3-Clause},
  year = {2025}
}
```
:::
::::

:::::

::::::

:::::::

```{toctree}
:maxdepth: 2
:caption: Contents
:hidden:
installation
./generated/examples/getting_started
jobs
DevX <devx>
observability
./generated/examples/index
cookbook
api/index
rust-api
actors
```

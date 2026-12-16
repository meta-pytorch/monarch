<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/source/_static/torch-monarch-logo-light.svg" />
  <source media="(prefers-color-scheme: light)" srcset="docs/source/_static/torch-monarch-logo.svg" />
  <img alt="PyTorch Monarch" src="docs/source/_static/torch-monarch-logo.svg" width="320" />
</picture>

<p>
  <strong>Program thousands of CPUs and GPUs portably from one Python script.</strong><br />
  Workload orchestration, live cluster introspection, and local-speed DevX at distributed scale for humans and agents alike.
</p>

<p>
  <a href="https://meta-pytorch.org/monarch/"><img alt="Docs" src="https://img.shields.io/badge/docs-meta--pytorch.org-ee4c2c?style=flat-square" /></a>
  <a href="https://pypi.org/project/torchmonarch/"><img alt="PyPI" src="https://img.shields.io/pypi/v/torchmonarch?style=flat-square&color=blue" /></a>
  <a href="https://github.com/meta-pytorch/monarch/pkgs/container/monarch"><img alt="Docker" src="https://img.shields.io/badge/docker-ghcr.io-2496ed?style=flat-square&logo=docker&logoColor=white" /></a>
  <a href="https://pypi.org/project/torchmonarch/"><img alt="Python" src="https://img.shields.io/pypi/pyversions/torchmonarch?style=flat-square" /></a>
  <a href="LICENSE"><img alt="License" src="https://img.shields.io/badge/license-BSD--3--Clause-green?style=flat-square" /></a>
</p>

<p>
  <a href="https://meta-pytorch.org/monarch/stable/generated/examples/getting_started.html">Getting Started</a> &middot;
  <a href="https://meta-pytorch.org/monarch/stable/installation.html">Installation</a> &middot;
  <a href="https://meta-pytorch.org/monarch/stable/jobs.html">Jobs</a> &middot;
  <a href="https://meta-pytorch.org/monarch/stable/devx.html">DevX</a> &middot;
  <a href="https://meta-pytorch.org/monarch/stable/observability.html">Observability</a> &middot;
  <a href="https://meta-pytorch.org/monarch/stable/generated/examples/index.html">Examples</a> &middot;
  <a href="https://meta-pytorch.org/monarch/stable/api/index.html">API Reference</a>
</p>

<sub>Slurm &middot; Kubernetes &middot; Local &middot; Custom &nbsp;|&nbsp; Linux &middot; macOS</sub>

</div>

---

<table>
  <tr>
    <td width="50%" valign="top">
      <strong>Process Orchestration</strong><br />
      Orchestrate processes across thousands of CPUs and GPUs by defining <a href="https://meta-pytorch.org/monarch/stable/actors.html">actors and meshes</a> with scalable multicast comms and native supervision trees that enable fine-grained fault recovery.
    </td>
    <td width="50%" valign="top">
      <strong>Live Introspection</strong><br />
      Query live state with <a href="https://meta-pytorch.org/monarch/stable/distributed-telemetry.html">built-in SQL</a>, inspect meshes in the <a href="https://meta-pytorch.org/monarch/stable/monarch-dashboard.html">dashboard</a> or <a href="https://meta-pytorch.org/monarch/stable/admin-tui.html">TUI</a>, <a href="https://meta-pytorch.org/monarch/stable/gather-mount.html">view worker logs centrally</a>, and capture <code>py-spy</code> or <a href="https://meta-pytorch.org/monarch/stable/profiling.html">Perfetto traces</a> via CLIs &amp; APIs.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <strong>Fast DevX</strong><br />
      Iterate faster with <a href="https://meta-pytorch.org/monarch/stable/devx.html">DevX tooling</a>; reuse hardware allocations, rapidly re-sync code changes via <a href="https://meta-pytorch.org/monarch/stable/remote-mount.html">remote mounts</a>, and leverage powerful <a href="https://meta-pytorch.org/monarch/stable/observability.html">debugging</a>.
    </td>
    <td width="50%" valign="top">
      <strong>Batteries Included</strong><br />
      Fully portable FUSE filesystems (<a href="https://meta-pytorch.org/monarch/stable/remote-mount.html">remote</a> and <a href="https://meta-pytorch.org/monarch/stable/gather-mount.html">gather mounts</a>), cheap registration point-to-point/one-sided <a href="https://meta-pytorch.org/monarch/stable/generated/examples/getting_started.html#point-to-point-rdma">RDMA</a> (CPU &amp; GPU), <a href="https://meta-pytorch.org/monarch/stable/metrics.html">built-in metrics</a>, <a href="https://meta-pytorch.org/monarch/stable/profiling.html">profiling</a>, and more; works across schedulers with ease.
    </td>
  </tr>
</table>

## Quick Start

Install from PyPI (no PyTorch dependency required—works standalone or alongside any PyTorch build):

```bash
pip install torchmonarch
# or with uv:
uv add torchmonarch
```

Define actors, spawn meshes, and communicate across processes in plain Python:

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

<details>
<summary><strong>More examples: Observability &amp; SQL, Portable Mounts, and Native RDMA</strong></summary>

#### Observability & SQL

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

#### Portable Mounts (`remote_mount` & `gather_mount`)

```python
from monarch.job import SlurmJob

job = SlurmJob(meshes={"trainers": 4}, partition="gpu", gpus_per_node=8)
job.remote_mount("/home/me/project")  # Sync local code & .venv on demand
job.gather_mount("/tmp/logs", "./worker_logs")  # Read every host's logs locally

state = job.state()  # Reuses cached allocation & refreshes edits on rerun
```

#### Native RDMA (`RDMABuffer`)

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

</details>

## Understand Your Job and Its Performance

Turn on telemetry once to inspect any live job—no external monitoring stack required:

<div align="center">
  <a href="https://meta-pytorch.org/monarch/stable/observability.html">
    <img src="docs/source/_static/dashboard-dag-meshes.png" alt="Monarch Dashboard Topology showing Host, Proc, and Actor meshes" width="820" />
  </a>
</div>

- **[Monarch Dashboard](https://meta-pytorch.org/monarch/stable/monarch-dashboard.html)** — live Host, Proc, and Actor mesh topology, health, and message traffic.
- **[SQL Telemetry](https://meta-pytorch.org/monarch/stable/distributed-telemetry.html)** — in-situ DataFusion SQL over actors, queues, traces, and metrics.
- **[Admin API & TUI](https://meta-pytorch.org/monarch/stable/admin-tui.html)** — HTTP introspection endpoints, terminal tree view, and live `py-spy` stack traces.
- **[Actor Profiling](https://meta-pytorch.org/monarch/stable/profiling.html)** — Perfetto traces linking controller calls to remote workers.

## Documentation

View Monarch's hosted documentation at **[meta-pytorch.org/monarch](https://meta-pytorch.org/monarch/)**:

| Guide | What it covers |
| :--- | :--- |
| [Installation](https://meta-pytorch.org/monarch/stable/installation.html) | PyPI wheels (`pip`/`uv`), PyTorch & Kubernetes extras, GHCR Docker images |
| [Getting Started](https://meta-pytorch.org/monarch/stable/generated/examples/getting_started.html) | Core concepts: actors, meshes, supervision trees, and RDMA |
| [Jobs](https://meta-pytorch.org/monarch/stable/jobs.html) | Local, Slurm, PBS, Kubernetes, and custom schedulers; allocation caching and `monarch` CLI |
| [DevX](https://meta-pytorch.org/monarch/stable/devx.html) | Fast iteration with `remote_mount` and `gather_mount` |
| [Observability](https://meta-pytorch.org/monarch/stable/observability.html) | Dashboard, DataFusion SQL telemetry, Admin TUI, and Perfetto profiling |
| [Examples](https://meta-pytorch.org/monarch/stable/generated/examples/index.html) & [Cookbook](https://meta-pytorch.org/monarch/stable/cookbook.html) | End-to-end DDP, GRPO, Kubernetes setups, and short CI-tested recipes |
| [Actors Guide](https://meta-pytorch.org/monarch/stable/actors.html) | Lifecycles, mesh slicing, channels, and failure propagation |
| [Python API](https://meta-pytorch.org/monarch/stable/api/index.html) & [Rust API](https://meta-pytorch.org/monarch/stable/rust-api.html) | Complete Python and Rust crate reference documentation |

## Installation

### Installing from Pre-built Wheels

Monarch provides pre-built wheels for Linux (`x86_64`, `aarch64`) and macOS (`universal2`) on Python 3.11+, regardless of what version of PyTorch you have installed. For pinned nightlies, replace `YYYYMMDD` with the build date.

- **Using `pip`**:
  - stable: `pip install torchmonarch`
  - nightly: `pip install --pre torchmonarch`
  - specific: `pip install torchmonarch==0.9.0.devYYYYMMDD`
  - with Kubernetes support: `pip install "torchmonarch[kubernetes]"`
- **Using `uv`** (you can also use `uv pip install ...` with the `pip` commands above; `uv add` adds Monarch to your `uv` project):
  - stable: `uv add torchmonarch`
  - nightly: `uv add --prerelease=allow torchmonarch`
  - specific: `uv add torchmonarch==0.9.0.devYYYYMMDD`
- **Using Docker (GHCR, `x86_64` CUDA 13.2)**:
  - stable: `docker pull ghcr.io/meta-pytorch/monarch:latest`
  - nightly: `docker pull ghcr.io/meta-pytorch/monarch-nightly:latest`

Browse all releases on [PyPI](https://pypi.org/project/torchmonarch/#history) and container tags on [GHCR](https://github.com/meta-pytorch/monarch/pkgs/container/monarch). See the full [Installation guide](https://meta-pytorch.org/monarch/stable/installation.html) for GPU/CPU setups and verification steps.

### Build and Install from Source

**Note**: Building from source requires additional system dependencies. These
are needed at **build time** only, not at runtime.

Monarch uses `uv` for fast, reliable Python package management. If you don't
have `uv` installed:

```sh
# Install uv
curl -LsSf https://astral.sh/uv/install.sh | sh
# Or on macOS
brew install uv
```

**Configuring PyTorch Index**: By default, Monarch builds with PyTorch from the
`pytorch-cu132` index (CUDA 13.2). To use a different CUDA version:

- Edit `[tool.uv.sources]` in `pyproject.toml` to point to a different index
  (e.g., `pytorch-cu130`, or `pytorch-cpu`)
- Or use `--extra-index-url` when running uv:
  ```sh
  uv sync --extra-index-url https://download.pytorch.org/whl/cu130
  ```

#### Understanding Tensor Engine

Monarch includes
[distributed tensor](https://meta-pytorch.org/monarch/stable/generated/examples/getting_started.html#distributed-tensors)
and
[RDMA](https://meta-pytorch.org/monarch/stable/generated/examples/getting_started.html#point-to-point-rdma)
APIs. The tensor engine builds on any platform, including CPU-only hosts and
macOS; GPU-specific pieces (NCCL, RDMA, rdmaxcel) layer on top and only build on
Linux with a CUDA or ROCm toolchain installed. If you want a lighter-weight
version of Monarch (actors only, no torch dependency), set
`USE_TENSOR_ENGINE=0`.

By default, Monarch builds with tensor_engine enabled. To build without it:

```sh
USE_TENSOR_ENGINE=0 uv sync
```

**Note**: Building without tensor_engine means you won't have access to the
distributed tensor or RDMA APIs. Torch is required to use tensor_engine, and the latest stable torch is ABI compatible with the latest versioned torchmonarch.

**Selecting a GPU platform**: The `MONARCH_GPU_PLATFORM` environment variable
controls which GPU libraries the build links against. It accepts:

- `cuda` — build against CUDA (NCCL + RDMA).
- `rocm` — build against ROCm.
- `none` — force a CPU-only tensor engine even on a host where CUDA or ROCm is
  installed.

Leaving it unset auto-detects whichever toolchain is present. Setting it
explicitly is required when both CUDA and ROCm are installed, and `none` is the
explicit opt-out when you want the CPU tensor engine on a GPU-capable host.

```sh
# Force a CPU-only tensor engine (no CUDA/ROCm/RDMA libraries required)
MONARCH_GPU_PLATFORM=none uv sync

# Force CUDA on a host that also has ROCm
MONARCH_GPU_PLATFORM=cuda uv sync
```

#### Build Dependencies by Platform

<details>
<summary><strong>Fedora distributions</strong></summary>

```sh
# Install nightly rust toolchain
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
rustup toolchain install nightly
rustup default nightly

# Install non-python dependencies
sudo dnf install -y cmake ninja-build protobuf-compiler libunwind

# Install the correct cuda and cuda-toolkit versions for your machine
sudo dnf install cuda-toolkit-13-2 cuda-13-2

# Install clang-devel, nccl-devel, and libstdc++-static
sudo dnf install clang-devel libnccl-devel libstdc++-static

# Install RDMA libraries (needed for tensor_engine builds)
sudo dnf install -y libibverbs rdma-core libmlx5 libibverbs-devel rdma-core-devel

# Clone and sync dependencies
git clone https://github.com/meta-pytorch/monarch.git
cd monarch

# Install in development mode with all dependencies
uv sync

# Or install without tensor_engine
USE_TENSOR_ENGINE=0 uv sync

# Verify installation
uv run python -c "from monarch import actor; print('Monarch installed successfully')"

# Rebuild (e.g., after changing Rust code)
USE_TENSOR_ENGINE=0 uv pip install -e .
```

</details>

<details>
<summary><strong>Ubuntu distributions</strong></summary>

```sh
# Install nightly rust toolchain
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source $HOME/.cargo/env
rustup toolchain install nightly
rustup default nightly

# Install Ubuntu-specific system dependencies
sudo apt install -y cmake ninja-build protobuf-compiler libunwind-dev clang

# Set clang as the default C/C++ compiler
export CC=clang
export CXX=clang++

# Install the correct cuda and cuda-toolkit versions for your machine
sudo apt install -y cuda-toolkit-13-2 cuda-13-2

# Install RDMA libraries (needed for tensor_engine builds)
sudo apt install -y rdma-core libibverbs1 libmlx5-1 libibverbs-dev

# Clone and sync dependencies
git clone https://github.com/meta-pytorch/monarch.git
cd monarch

# Install in development mode with all dependencies
uv sync

# Or install without tensor_engine (CPU-only)
USE_TENSOR_ENGINE=0 uv sync

# Verify installation
uv run python -c "from monarch import actor; print('Monarch installed successfully')"

# Rebuild (e.g., after changing Rust code)
USE_TENSOR_ENGINE=0 uv pip install -e .
```

</details>

<details>
<summary><strong>Non-CUDA machines (macOS / CPU-only Linux)</strong></summary>

You can also build Monarch on non-CUDA machines (e.g., macOS laptops) for
CPU-only usage. The tensor engine itself works on CPU; only the GPU-specific
bits (NCCL, RDMA, rdmaxcel) are skipped. Auto-detection handles hosts with no
CUDA or ROCm installed. If your host does have a GPU toolchain installed but
you want the CPU tensor engine anyway, set `MONARCH_GPU_PLATFORM=none`.

```sh
# Install nightly rust toolchain
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
rustup toolchain install nightly
rustup default nightly

# Clone and sync dependencies
git clone https://github.com/meta-pytorch/monarch.git
cd monarch

# Build the CPU tensor engine (auto-detects no GPU)
uv sync

# Or, to skip the tensor engine entirely (actors only, no torch required)
USE_TENSOR_ENGINE=0 uv sync

# Verify installation
uv run python -c "from monarch import actor; print('Monarch installed successfully')"
```

</details>

<details>
<summary><strong>Alternative: Using pip</strong></summary>

```sh
# After installing system dependencies (see above)

# Build and install Monarch
pip install .

# Or for development
pip install -e .

# Without tensor_engine
USE_TENSOR_ENGINE=0 pip install -e .
```

</details>

<details>
<summary><strong>Building a Docker Image from Source</strong></summary>

To build a Docker image that bundles your from-source build of Monarch — for
example, to run Monarch on a Kubernetes cluster — first build a wheel, then build
the image from that wheel. This picks up changes to both the Rust and Python
code.

```bash
# Make sure to build for python 3.12 since the pytorch base image uses that python version
uv python pin 3.12
# Build the binary distribution, outputs to "dist/" directory.
# --no-build-isolation allows using cached rust builds which speeds up subsequent
# iterations.
uv build --no-build-isolation --wheel

# With docker:
# Build and tag a docker image with your build of monarch. You can update the
# PYTORCH_TAG to use a different base image depending on your needs.
# The nightly dockerfile is used because it uses the package you already built,
# rather than downloading from PyPI. The wheels are supplied through the
# "monarch-wheels" named build context, which the Dockerfile copies from.
docker build -f Dockerfile.nightly \
  -t $USER/monarch:local-tag \
  --build-arg PYTORCH_TAG=2.16.0.dev20261102-cuda13.2-cudnn9-runtime \
  --build-context monarch-wheels=dist \
  .

# Push so it's available to the kubernetes cluster.
# Either (a) push to a container registry so your cluster can access it.
# Might be slow based on your upload speed and the size of the container.
docker push $USER/monarch:latest
# Or (b) if you have a fully local kubernetes cluster you can change it to
# imagePullPolicy: Never in the manifest and it'll use the image locally. This
# is the fastest iteration speed.

# With podman + kind:
# Same build command, replace "docker" with "podman"
# Save image to archive
podman save localhost/$USER/monarch:local-tag -o /tmp/monarch-image
# Then push to your kind cluster for local dev:
KIND_EXPERIMENTAL_PROVIDER=podman kind load image-archive /tmp/monarch-image -n monarch-cluster
```

Then point your deployment at the new image. Make sure to prepend the registry
you used for docker login, like `ghcr.io` or `docker.io`, and that you have
pushed the image first.

</details>

## Contributing

Before opening a pull request, run `bash scripts/lint.sh` from the repository
root. See [Checking formatting and license headers](#checking-formatting-and-license-headers)
for options to check individual files or apply fixes.

Check out the `examples/` directory for demonstrations of how to use Monarch's APIs.

### Checking formatting and license headers

Run this command from the repository root to use the same lint check as GitHub Actions.

```bash
bash scripts/lint.sh
```

The script checks files changed since the common ancestor with `origin/main`,
including local edits and untracked files. Pass `--base <ref>` for a different
PR base, or pass repository-relative file paths to check only those files.
It requires Python 3.11 or newer with `venv` support and `rustup`. It installs
the pinned tools as needed and prints formatting diffs and license errors.

Pass `-a` or `--apply-patches` to apply Rust and Python formatting fixes and add
missing BSD headers. The check skips empty and whitespace-only Python files.
Existing license notices flagged by the check need manual review. The script
exits nonzero if any issue remains.

### Running tests

We have both Rust and Python unit tests. Rust tests are run with `cargo-nextest`
and Python tests are run with `pytest`.

#### Rust tests

**Important:** Monarch's Rust code uses PyO3 to interface with Python, which
means the Rust binaries need to link against Python libraries. Before running
Rust tests, you need to have a Python environment activated (conda, venv, or
uv):

```sh
# If using uv (recommended)
uv sync  # This creates and activates a virtual environment
uv run cargo nextest run  # Run tests within the uv environment

# Or if using conda
conda activate monarchenv
cargo nextest run

# Or if using venv
source .venv/bin/activate
cargo nextest run
```

Without an active Python environment, you'll get Python linking errors like:

```
error: could not find native static library `python3.12`, perhaps an -L flag is missing?
```

**Installing cargo-nextest:**

```sh
# We use cargo-nextest to run our tests, as they provide strong process isolation
# between every test.
# Here we install it from source, but you can instead use a pre-built binary described
# here: https://nexte.st/docs/installation/pre-built-binaries/
cargo install cargo-nextest --locked
```

cargo-nextest supports all of the filtering flags of "cargo test".

#### Python tests

```sh
# Install test dependencies (if not already installed via uv sync)
uv sync --group test

# Run unit tests with uv
uv run pytest python/tests/ -v -m "not oss_skip"

# Or if using pip
pip install --group test -e .
pytest python/tests/ -v -m "not oss_skip"
```

### Disabling flaky CI tests

If a test is consistently failing in OSS CI and needs to be temporarily
disabled without a code change, open a GitHub issue on this repo with a title
of the form:

```
DISABLED <test-name>
```

At the start of each CI run, `scripts/fetch_disabled_tests.py` fetches all
open issues whose titles start with `DISABLED ` and skips the named tests.
Closing the issue re-enables the test on the next run.

**Naming format:**

- **Rust (cargo nextest):** use the test name exactly as it appears in nextest
  output: `<binary> <module::path::test_fn>`, e.g.
  `DISABLED hyperactor proc::tests::test_child_lifecycle`
- **Python (pytest):** use a test function name, full node ID, or structural
  node-ID prefix. For example, `DISABLED test_my_function` skips that function
  (including all parameterizations), while
  `DISABLED python/tests/test_example.py` skips the entire file.

#### Overriding skips locally

To run a test that is currently disabled via a GitHub issue, you can override
the fetched skip lists by creating the files before running
`scripts/fetch_disabled_tests.py`. The script will not overwrite files that
already exist:

- **`disabled_tests.txt`** — controls which Python tests are skipped. Create
  this file with only the tests you want to skip (or leave it empty to skip
  none).
- **`.config/nextest-filter.txt`** — controls which Rust tests are skipped.
  Write a nextest filter expression here (e.g. `all()` to run all tests, or
  `not (test(some_test))` to skip only specific ones).

For example, to run all tests locally regardless of open issues:

```sh
echo -n "" > disabled_tests.txt
echo "all()" > .config/nextest-filter.txt
uv run python scripts/fetch_disabled_tests.py   # will skip both writes
uv run pytest python/tests/ -v -m "not oss_skip"
```

## Citation

If you use Monarch in your research, please cite it as:

```bibtex
@software{monarch2025,
  title = {Monarch: A distributed programming framework for PyTorch},
  author = {{Monarch maintainers and contributors}},
  url = {https://github.com/meta-pytorch/monarch},
  license = {BSD-3-Clause},
  year = {2025}
}
```

## License

Monarch is BSD-3 licensed, as found in the [LICENSE](LICENSE) file.

### Third Party Notice

#### RDMA Core

When built with RDMA support, Monarch statically links these libraries from
rdma-core: libibverbs, libmlx5, libefa and librdma_util. Monarch's source
file `rdmaxcel-sys/src/mlx5_ifc_subset.h` is also derived from rdma-core.

- Source: https://github.com/linux-rdma/rdma-core
- Commit: 224154663a9ad5b1ad5629fb76a0c40c675fb936

Most rdma-core files are offered under a choice of GPL-2.0 or a BSD license.
Monarch uses them under the BSD license. Copies of applicable licenses can be
found at:

- https://github.com/linux-rdma/rdma-core/blob/224154663a9ad5b1ad5629fb76a0c40c675fb936/COPYING.BSD_MIT
- https://github.com/linux-rdma/rdma-core/blob/224154663a9ad5b1ad5629fb76a0c40c675fb936/COPYING.BSD_FB
- https://github.com/linux-rdma/rdma-core/blob/224154663a9ad5b1ad5629fb76a0c40c675fb936/ccan/LICENSE.MIT

For file-by-file copyright attribution and licensing, refer to the rdma-core
repository linked above.

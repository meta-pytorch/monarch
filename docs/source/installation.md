# Installation

Monarch ships pre-built wheels on PyPI (`torchmonarch`) for **Linux** (`x86_64`, `aarch64`) and **macOS** (`universal2`) on **Python 3.11+**. No PyTorch dependency is required—you can install Monarch standalone or alongside any PyTorch build.

## Quick Install

:::::{div} monarch-tabs

::::{tab-set}

:::{tab-item} pip

```bash
# Latest stable release
pip install torchmonarch

# Nightly build
pip install --pre torchmonarch

# Specific nightly (replace YYYYMMDD with the build date)
pip install torchmonarch==0.9.0.devYYYYMMDD
```

:::

:::{tab-item} uv

```bash
# Add to a uv project (or use `uv pip install ...` with the pip commands)
uv add torchmonarch

# Nightly build
uv add --prerelease=allow torchmonarch

# Specific nightly (replace YYYYMMDD with the build date)
uv add torchmonarch==0.9.0.devYYYYMMDD
```

:::

::::

:::::

Browse all available stable and nightly releases on [PyPI](https://pypi.org/project/torchmonarch/#history).

Installing `torchmonarch` also puts the `monarch` CLI, `monarch-tui`, and `monarch-dashboard` commands on your `PATH`.

## PyTorch and Optional Extras

`torchmonarch` does **not** pull in `torch` as a dependency, so it works with whichever PyTorch version you already have installed—or without PyTorch if you only need actor and process orchestration.

- **Linux GPU (x86\_64 or ARM64):** Install PyTorch alongside Monarch:

  ```bash
  pip install torch torchmonarch
  ```

  For a specific CUDA or ROCm index, see [pytorch.org/get-started](https://pytorch.org/get-started/locally/).

- **CPU-only (Linux without a GPU, or macOS):**

  ```bash
  pip install torchmonarch
  # Optional: add CPU-only PyTorch
  pip install torch --index-url https://download.pytorch.org/whl/cpu
  ```

- **Kubernetes job support:** `KubernetesJob` requires the Python `kubernetes` client, which is packaged as an optional extra:

  ```bash
  pip install "torchmonarch[kubernetes]"
  ```

## Docker Images

Pre-built `x86_64` container images (Python 3.12 with PyTorch CUDA 13.2 runtime) are published to GitHub Container Registry and work out of the box with `KubernetesJob` and cluster schedulers:

```bash
# Latest stable release
docker pull ghcr.io/meta-pytorch/monarch:latest

# Specific stable version
docker pull ghcr.io/meta-pytorch/monarch:0.8.1-cuda13.2

# Latest nightly
docker pull ghcr.io/meta-pytorch/monarch-nightly:latest
```

Browse available image tags on GitHub Container Registry: [monarch](https://github.com/meta-pytorch/monarch/pkgs/container/monarch) (stable) and [monarch-nightly](https://github.com/meta-pytorch/monarch/pkgs/container/monarch-nightly) (nightly).

## Verify Your Installation

Run a quick two-process actor check locally:

```python
from monarch.actor import Actor, endpoint, this_host


class Greeter(Actor):
    @endpoint
    def hello(self, name: str) -> str:
        return f"hello {name}"


procs = this_host().spawn_procs(per_host={"procs": 2})
greeters = procs.spawn("greeters", Greeter)
print(list(greeters.hello.call("monarch").get().values()))
procs.stop().get()
```

Expected output:

```text
['hello monarch', 'hello monarch']
```

You can also confirm the CLI and TUI are on your `PATH`:

```bash
monarch --help
monarch-tui --help
```

## Supported Platforms

| Platform | Architectures | Python | Notes |
|----------|---------------|--------|-------|
| Linux | `x86_64`, `aarch64` | 3.11–3.14 | Full support: CPU, CUDA/ROCm GPUs, and RDMA (InfiniBand, AWS EFA, ROCm) |
| macOS | Apple Silicon & Intel (`universal2`) | 3.11–3.14 | CPU-only; GPU and RDMA features require Linux |

## Building from Source

End users should use the pre-built wheels or Docker images above. If you are contributing to Monarch or need a custom build (`USE_TENSOR_ENGINE=0`, `MONARCH_GPU_PLATFORM=cuda|rocm|none`), see the [Build and Install from Source](https://github.com/meta-pytorch/monarch?tab=readme-ov-file#build-and-install-from-source) section of the GitHub README.

## Next Steps

- Walk through actors, meshes, supervision, and RDMA in [Getting Started](./generated/examples/getting_started).
- Provision and reuse allocations across local hosts, Slurm, PBS, and Kubernetes in [Jobs](jobs).
- Set up fast remote iteration with [DevX](devx) (`remote_mount` and `gather_mount`).
- Explore live SQL telemetry, the dashboard, and the TUI in [Observability](observability).
- Browse runnable workloads in [Examples](./generated/examples/index) and recipes in the [Cookbook](cookbook).
- Explore the [Python API](api/index) and [Rust API](rust-api) reference documentation.

If you hit an issue, check existing reports or [file a new issue on GitHub](https://github.com/meta-pytorch/monarch/issues/new).

# Monarch 🦋

**Monarch** is a distributed programming framework for PyTorch based on scalable
actor messaging. It provides:

1. Remote actors with scalable messaging: Actors are grouped into collections
   called meshes and messages can be broadcast to all members.
2. Fault tolerance through supervision trees: Actors and processes form a tree
   and failures propagate up the tree, providing good default error behavior and
   enabling fine-grained fault recovery.
3. Point-to-point RDMA transfers: cheap registration of any GPU or CPU memory in
   a process, with the one-sided transfers based on libibverbs
4. Distributed tensors: actors can work with tensor objects sharded across
   processes

Monarch code imperatively describes how to create processes and actors using a
simple python API:

```python
from monarch.actor import Actor, endpoint, this_host

# spawn 8 trainer processes one for each gpu
training_procs = this_host().spawn_procs({"gpus": 8})


# define the actor to run on each process
class Trainer(Actor):
    @endpoint
    def train(self, step: int): ...


# create the trainers
trainers = training_procs.spawn("trainers", Trainer)

# tell all the trainers to take a step
fut = trainers.train.call(step=0)

# wait for all trainers to complete
fut.get()
```

The
[introduction to monarch concepts](https://meta-pytorch.org/monarch/stable/generated/examples/getting_started.html)
provides an introduction to using these features.

## 📖 Documentation

View Monarch's hosted documentation
[at this link](https://meta-pytorch.org/monarch/). The
[DevX guides](https://meta-pytorch.org/monarch/stable/devx.html) cover features
that help agents and users iterate faster, such as remote and gather mounts.

## Contributing

Before opening a pull request, run `bash scripts/lint.sh` from the repository
root. See [Checking formatting and license headers](#checking-formatting-and-license-headers)
for options to check individual files or apply fixes.

## Installation

### Installing from Pre-built Wheels

Monarch provides pre-built wheels that work regardless of what version of
PyTorch you have installed.  You can get these with `pip` or `uv`:
For the pinned nightly examples, replace `YYYYMMDD` with the build date.

- **Using PIP**:
  - stable: `pip install torchmonarch`
  - nightly: `pip install --pre torchmonarch`
  - specific: `pip install torchmonarch==0.9.0.devYYYYMMDD`
- **Using UV** - note, you can also just use `uv pip install ...` and match the above pip commands; but the ones below add monarch to your UV project properly.
  - stable: `uv add torchmonarch`
  - nightly: `uv add --prerelease=allow torchmonarch`
  - specific: `uv add torchmonarch==0.9.0.devYYYYMMDD`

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
distributed tensor or RDMA APIs. Torch is required to use tensor_engine, and the latest stable torch is ABI compatible with the latest versioned torchmonarch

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

##### On Fedora distributions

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

##### On Ubuntu distributions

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

##### On non-CUDA machines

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

#### Alternative: Using pip

If you prefer to use pip instead of uv:

```sh
# After installing system dependencies (see above)

# Install build dependencies

# Build and install Monarch
pip install .

# Or for development
pip install -e .

# Without tensor_engine
USE_TENSOR_ENGINE=0 pip install -e .
```

### Building a Docker Image from Source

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

## Running examples

Check out the `examples/` directory for demonstrations of how to use Monarch's
APIs.

We'll be adding more examples as we stabilize and polish functionality!

## Checking formatting and license headers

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

## Running tests

We have both Rust and Python unit tests. Rust tests are run with `cargo-nextest`
and Python tests are run with `pytest`.

### Rust tests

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

### Python tests

```sh
# Install test dependencies (if not already installed via uv sync)
uv sync --group test

# Run unit tests with uv
uv run pytest python/tests/ -v -m "not oss_skip"

# Or if using pip
pip install --group test -e .
pytest python/tests/ -v -m "not oss_skip"
```

## Disabling flaky CI tests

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

### Overriding skips locally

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

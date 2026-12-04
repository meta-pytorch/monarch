# Monarch 🦋

**Monarch** is a distributed programming framework for PyTorch based on scalable
actor messaging. It provides:

1. Remote actors with scalable messaging: Actors are grouped into collections called meshes and messages can be broadcast to all members.
2. Fault tolerance through supervision trees: Actors and processes form a tree and failures propagate up the tree, providing good default error behavior and enabling fine-grained fault recovery.
3. Point-to-point RDMA transfers: cheap registration of any GPU or CPU memory in a process, with the one-sided transfers based on libibverbs
4. Distributed tensors: actors can work with tensor objects sharded across processes

Monarch code imperatively describes how to create processes and actors using a simple python API:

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

Note: Monarch runs on Linux and macOS.
  - The CPU-only tensor engine works on macOS and on Linux hosts without a GPU
  - GPU features require Linux with a supported GPU toolchain

## Getting Started

Here are some suggested steps to get started with Monarch:

1. **Installation**: Check out the [Install guide](installation) for getting monarch installed.
2. **Getting Started**: The [getting started](./generated/examples/getting_started) provides an introduction to Monarch's core API
3. **DevX**: [DevX features](devx) help agents and users iterate on solutions faster and more easily. A [remote mount](remote-mount) serves a local directory, such as your code and virtual environment, on every host of a job. A [gather mount](gather-mount) shows every host's files, such as logs, in one directory on the client.
4. **Observe and Diagnose**: Start with the [Observability guide](observability), then query [Distributed Telemetry](distributed-telemetry), [profile actor activity](profiling), open the [Monarch Dashboard](monarch-dashboard), or diagnose a live mesh with the [Admin TUI](admin-tui).
5. **Explore Examples**: Review the [Examples](./generated/examples/index) to see Monarch in action
6. **Cookbook**: Browse the [Cookbook](cookbook) for short, task-oriented recipes.
7. **Dive Deeper**: Explore the API Documentation for more detailed information:
    - [Python API](api/index)
    - [Rust API](rust-api)
8. **Deep Understanding of Actors**: Gain comprehensive knowledge of [Actors](actors), the foundational building blocks of Monarch.

```{toctree}
:maxdepth: 2
:caption: Contents
:hidden:
installation
./generated/examples/getting_started
devx
observability
./generated/examples/index
cookbook
api/index
rust-api
actors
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

Monarch is BSD-3 licensed, as found in the [LICENSE](https://github.com/meta-pytorch/monarch/blob/main/LICENSE) file.

* [Terms of Use](https://opensource.fb.com/legal/terms)
* [Privacy Policy](https://opensource.fb.com/legal/privacy)

## Community

We welcome contributions from the community! If you're interested in contributing, please:

1. Check the [GitHub repository](https://github.com/meta-pytorch/monarch)
2. Review existing issues or create a new one
3. Discuss your proposed changes before starting work
4. Submit a pull request with your changes

## Talks, blogs, and tutorials

### Talks

- [Monarch: Single-Machine DevX at Distributed Scale](https://www.youtube.com/watch?v=sg_9q7jjquw), PyTorch Conference North America 2026
- [Monarch: An API to Your Supercomputer](https://www.youtube.com/watch?v=-HTfoNvqUiM) (lightning talk), PyTorch Conference Europe 2026
- [Bringing PyTorch Monarch to AMD GPUs](https://www.youtube.com/watch?v=c1NfpLF8PcM), PyTorch Conference Europe 2026
- [TorchStore: Distributed Storage for Async RL](https://www.youtube.com/watch?v=9F6hyfrAQq0), PyTorch Conference Europe 2026
- [Monarch: A Distributed Execution Engine for PyTorch](https://www.youtube.com/watch?v=rX1ar5lcZy4), PyTorch Conference 2025
- [PyTorch-Native Stack for Agents (TorchForge)](https://www.youtube.com/watch?v=oiAK4f3_o_0), PyTorch Conference 2025

### Blog posts

- [Monarch: An API to Your Supercomputer](https://pytorch.org/blog/monarch-an-api-to-your-supercomputer/), PyTorch blog, April 2026
- [Bringing PyTorch Monarch to AMD GPUs: Single-Controller Distributed Training on ROCm](https://pytorch.org/blog/bringing-pytorch-monarch-to-amd-gpus-single-controller-distributed-training-on-rocm/), PyTorch blog
- [Introducing PyTorch Monarch](https://pytorch.org/blog/introducing-pytorch-monarch/), PyTorch blog, October 2025
- [Monarch + Lightning AI: Unlocking New Possibilities in Distributed Training](https://pytorch.org/blog/integration-idea-monarch/), PyTorch blog, October 2025

### Tutorials and notebooks

- [Interactive Distributed Applications with Monarch](https://docs.pytorch.org/tutorials/intermediate/monarch_distributed_tutorial.html), PyTorch tutorials
- [Monarch for GPU Mode](https://allenwang28.github.io/monarch-gpu-mode/), a hands-on walkthrough
- [Large-scale interactive training with Monarch](https://lightning.ai/meta-ai/environments/large-scale-interactive-training-with-monarch), Lightning AI Studio
- [Demo notebook](https://github.com/meta-pytorch/monarch/blob/main/examples/presentation/presentation.ipynb)

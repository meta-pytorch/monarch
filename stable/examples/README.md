# Examples

End-to-end Monarch workloads covering actor messaging, RL and post-training,
distributed PyTorch training, cluster schedulers, and live observability.
New to Monarch? Start with [Getting Started](../generated/examples/getting_started.html),
or see the [Cookbook](../cookbook.html) for short, task-oriented recipes.

## Core Basics

Ping Pong

Minimal walkthrough of Monarch's `Actor` and `@endpoint` API with
two-actor ping-pong messaging.

[Monarch Actor API: Ping Pong](../generated/examples/ping_pong.html)

Web Crawler

Many-to-one actor communication and fan-out/fan-in coordination with a
distributed web crawler.

[Distributed Web Crawler](../generated/examples/crawler.html)

## RL & Post-Training

GRPO with Actors

Distributed PPO/GRPO reinforcement learning loop built with Monarch
actor meshes.

[Reinforcement Learning with Actors](../generated/examples/grpo_actor.html)

GRPO with Ports & RDMA

Same GRPO workload wired with direct port messaging and `RDMABuffer`,
using generator-style `run` endpoints that yield between ring stages.

[GRPO with Direct Port Messaging](../generated/examples/grpo_yield.html)

Kubernetes GRPO (Qwen3.5-0.8B)

Fine-tune Qwen3.5-0.8B on GSM8K across heterogeneous `MonarchMesh`
CRDs on Kubernetes.

[GRPO on Kubernetes (Qwen3.5-0.8B-Base on GSM8K)](../generated/examples/grpo/kubernetes_grpo.html)

SGLang Rollout Fleet

In-process SGLang engine replicas on Kubernetes for RL rollouts, with
sticky routing, versioned weight updates, and replica failover.

[SGLang Rollout Engines](../generated/examples/sglang_actors.html)

## Distributed Training & SPMD

Interactive SPMD Job

Use `serve()` and `run_spmd()` for interactive SPMD training with
cached job allocations and live debugging.

[SPMD Job Example](../generated/examples/ddp/spmd_job.html)

SPMD DDP

Run PyTorch Distributed Data Parallel (DDP) using `SPMDActor`.

[DDP using SPMDActor](../generated/examples/ddp/spmd_ddp.html)

Kubernetes DDP

Scale PyTorch DDP across Kubernetes pods using the `MonarchMesh` CRD
and operator.

[DDP on Kubernetes](../generated/examples/ddp/kubernetes_ddp.html)

GPU Sharing & Colocation

Place multiple actor roles on the same GPUs--concurrently or taking
turns--with per-process memory caps and co-located actors.

[Sharing GPUs Between Actors](../generated/examples/gpu_sharing.html)

## Cluster Schedulers

Multinode Slurm Tutorial

Multinode distributed training tutorial using Monarch and Slurm to run
an SPMD training job (PyTorch Tutorials).

[https://docs.pytorch.org/tutorials/intermediate/monarch_distributed_tutorial.html](https://docs.pytorch.org/tutorials/intermediate/monarch_distributed_tutorial.html)

Kubernetes & Cloud via SkyPilot

Launch Monarch workloads on Kubernetes clusters and cloud VMs via
SkyPilot.

[https://github.com/meta-pytorch/monarch/tree/main/examples/skypilot](https://github.com/meta-pytorch/monarch/tree/main/examples/skypilot)

## Debugging, Observability & Research

Distributed Debugger

Use the Monarch debugger to step through and inspect a live
distributed program.

[Debugging Python Actors with pdb in Monarch](../generated/examples/debugging.html)

OpenTelemetry & Grafana on Kubernetes

Export Monarch metrics and logs to an OpenTelemetry Collector on
Kubernetes with Grafana dashboards.

[Exporting Metrics, Logs, and Traces with OpenTelemetry](../generated/examples/otel_collector.html)

Distributed Tensors

Dispatch tensor and tensor-level operations across a distributed mesh
of workers and GPUs.

[Distributed Tensors in Monarch](../generated/examples/distributed_tensors.html)
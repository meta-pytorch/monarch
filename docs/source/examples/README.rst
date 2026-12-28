Examples
========

End-to-end Monarch workloads covering actor messaging, RL and post-training,
distributed PyTorch training, cluster schedulers, and live observability.
New to Monarch? Start with :doc:`Getting Started </generated/examples/getting_started>`,
or see the :doc:`Cookbook </cookbook>` for short, task-oriented recipes.

Core Basics
-----------

.. container:: monarch-grid

   .. grid:: 1 2 2 2
      :gutter: 3

      .. grid-item-card:: Ping Pong
         :link: /generated/examples/ping_pong
         :link-type: doc

         Minimal walkthrough of Monarch's ``Actor`` and ``@endpoint`` API with
         two-actor ping-pong messaging.

      .. grid-item-card:: Web Crawler
         :link: /generated/examples/crawler
         :link-type: doc

         Many-to-one actor communication and fan-out/fan-in coordination with a
         distributed web crawler.

RL & Post-Training
------------------

.. container:: monarch-grid

   .. grid:: 1 2 2 2
      :gutter: 3

      .. grid-item-card:: GRPO with Actors
         :link: /generated/examples/grpo_actor
         :link-type: doc

         Distributed PPO/GRPO reinforcement learning loop built with Monarch
         actor meshes.

      .. grid-item-card:: GRPO with Ports & RDMA
         :link: /generated/examples/grpo_yield
         :link-type: doc

         Same GRPO workload wired with direct port messaging and ``RDMABuffer``,
         using generator-style ``run`` endpoints that yield between ring stages.

      .. grid-item-card:: Kubernetes GRPO (Qwen3.5-0.8B)
         :link: /generated/examples/grpo/kubernetes_grpo
         :link-type: doc

         Fine-tune Qwen3.5-0.8B on GSM8K across heterogeneous ``MonarchMesh``
         CRDs on Kubernetes.

      .. grid-item-card:: SGLang Rollout Fleet
         :link: /generated/examples/sglang_actors
         :link-type: doc

         In-process SGLang engine replicas on Kubernetes for RL rollouts, with
         sticky routing, versioned weight updates, and replica failover.

Distributed Training & SPMD
---------------------------

.. container:: monarch-grid

   .. grid:: 1 2 2 2
      :gutter: 3

      .. grid-item-card:: Interactive SPMD Job
         :link: /generated/examples/ddp/spmd_job
         :link-type: doc

         Use ``serve()`` and ``run_spmd()`` for interactive SPMD training with
         cached job allocations and live debugging.

      .. grid-item-card:: SPMD DDP
         :link: /generated/examples/ddp/spmd_ddp
         :link-type: doc

         Run PyTorch Distributed Data Parallel (DDP) using ``SPMDActor``.

      .. grid-item-card:: Kubernetes DDP
         :link: /generated/examples/ddp/kubernetes_ddp
         :link-type: doc

         Scale PyTorch DDP across Kubernetes pods using the ``MonarchMesh`` CRD
         and operator.

      .. grid-item-card:: GPU Sharing & Colocation
         :link: /generated/examples/gpu_sharing
         :link-type: doc

         Place multiple actor roles on the same GPUs—concurrently or taking
         turns—with per-process memory caps and co-located actors.

Cluster Schedulers
------------------

.. container:: monarch-grid

   .. grid:: 1 2 2 2
      :gutter: 3

      .. grid-item-card:: Multinode Slurm Tutorial
         :link: https://docs.pytorch.org/tutorials/intermediate/monarch_distributed_tutorial.html
         :link-type: url

         Multinode distributed training tutorial using Monarch and Slurm to run
         an SPMD training job (PyTorch Tutorials).

      .. grid-item-card:: Kubernetes & Cloud via SkyPilot
         :link: https://github.com/meta-pytorch/monarch/tree/main/examples/skypilot
         :link-type: url

         Launch Monarch workloads on Kubernetes clusters and cloud VMs via
         SkyPilot.

Debugging, Observability & Research
-----------------------------------

.. container:: monarch-grid

   .. grid:: 1 2 3 3
      :gutter: 3

      .. grid-item-card:: Distributed Debugger
         :link: /generated/examples/debugging
         :link-type: doc

         Use the Monarch debugger to step through and inspect a live
         distributed program.

      .. grid-item-card:: OpenTelemetry & Grafana on Kubernetes
         :link: /generated/examples/otel_collector
         :link-type: doc

         Export Monarch metrics and logs to an OpenTelemetry Collector on
         Kubernetes with Grafana dashboards.

      .. grid-item-card:: Distributed Tensors
         :link: /generated/examples/distributed_tensors
         :link-type: doc

         Dispatch tensor and tensor-level operations across a distributed mesh
         of workers and GPUs.

.. The cards above are the curated entry points. This toctree reaches the
   DDP and Kubernetes GRPO examples through their generated sub-gallery
   indexes, and it also lists the GRPO simulation examples, which have no
   card, so every generated page sits in the navigation once.

.. toctree::
   :hidden:

   /generated/examples/ping_pong
   /generated/examples/crawler
   /generated/examples/ddp/index
   /generated/examples/grpo/index
   /generated/examples/grpo_actor
   /generated/examples/grpo_yield
   /generated/examples/grpo_actor_te
   /generated/examples/grpo_sim
   /generated/examples/grpo_te_sim
   /generated/examples/grpo_forge_sim
   /generated/examples/grpo_forge_lib
   /generated/examples/gpu_sharing
   /generated/examples/sglang_actors
   /generated/examples/distributed_tensors
   /generated/examples/debugging
   /generated/examples/otel_collector
   Multinode Slurm Tutorial <https://docs.pytorch.org/tutorials/intermediate/monarch_distributed_tutorial.html>

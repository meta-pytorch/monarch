monarch.job
===========

.. currentmodule:: monarch.job

The ``monarch.job`` module provides a declarative interface for managing
distributed job resources. Jobs abstract away the details of different
schedulers (SLURM, PBS, Kubernetes, local execution, etc.) and provide a unified
way to allocate hosts and create HostMesh objects. See the :doc:`../jobs` guide
for an end-to-end walkthrough of backends, allocation caching, and the
``monarch`` CLI.

Job Model
=========

A job object comprises a declarative specification and optionally the job's
*state*. The ``apply()`` operation applies the job's specification to the
scheduler, creating or updating the job as required. Once applied, you can
query the job's ``state()`` to get the allocated HostMesh objects.

Example::

    from monarch.job import SlurmJob

    # Create a job specification
    job = SlurmJob(
        meshes={"trainers": 4, "dataloaders": 2},
        partition="gpu",
        time_limit="01:00:00",
    )

    # Get the state (applies the job if needed)
    state = job.state()

    # Access host meshes by name
    trainer_hosts = state.trainers
    dataloader_hosts = state.dataloaders


Job State
=========

.. autoclass:: JobState
   :members:
   :undoc-members:
   :show-inheritance:


Interactive Shell
=================

Use a singleton slice of a job's host mesh to open an interactive terminal on
that host.

.. autofunction:: shell


Port Forwarding
===============

.. autoclass:: PortForwarder
   :members:


File Mounts
===========

:meth:`JobTrait.remote_mount` serves a local directory on every worker of a
job. Declare it before calling ``state()``; the job's sidecar keeps the mount
open between runs, and each ``state()`` call refreshes it. See the
:doc:`../remote-mount` guide for how it works and what workers need.

To mount a directory on a host mesh without a job, use ``remotemount``
directly:

.. autofunction:: monarch.remotemount.remotemount

.. autoclass:: monarch.remotemount.remotemount.MountHandler
   :members: open, refresh, close
   :exclude-members: __init__

:meth:`JobTrait.gather_mount` does the reverse: it shows a directory from every
worker in one local directory, with one subdirectory per host. The job's sidecar
keeps it mounted between runs. See the :doc:`../gather-mount` guide, which also
covers reading Kubernetes worker logs and ``monarch exec`` output. Without a
job, use ``gather_mount``:

.. autofunction:: monarch.gather_mount.gather_mount


Job Base Class
==============

All job implementations inherit from ``JobTrait``, which defines the core
interface for job lifecycle management.

.. autoclass:: JobTrait
   :members:
   :undoc-members:
   :show-inheritance:
   :exclude-members: __init__


Observability
=============

See the :doc:`../observability` guide for the relationship between distributed
telemetry, the Monarch Dashboard, and the Mesh Admin TUI.

.. autoclass:: TelemetryConfig
   :members:
   :undoc-members:

.. autoclass:: MeshAdminConfig
   :members:
   :undoc-members:


Job Implementations
===================

LocalJob
--------

.. autoclass:: LocalJob
   :members:
   :undoc-members:
   :show-inheritance:
   :exclude-members: __init__

ProcessJob
----------

.. autoclass:: ProcessJob
   :members:
   :undoc-members:
   :show-inheritance:
   :exclude-members: __init__

SlurmJob
--------

.. autoclass:: SlurmJob
   :members:
   :undoc-members:
   :show-inheritance:
   :exclude-members: __init__

PBSJob
------

.. autoclass:: PBSJob
   :members:
   :undoc-members:
   :show-inheritance:
   :exclude-members: __init__

KubernetesJob
-------------

.. autoclass:: monarch.job.kubernetes.KubernetesJob
   :members:
   :undoc-members:
   :show-inheritance:
   :exclude-members: __init__

.. autoclass:: monarch.job.kubernetes.ImageSpec
   :members:
   :undoc-members:


Serialization
=============

Jobs can be serialized and deserialized for persistence and caching.

.. autofunction:: job_load

.. autofunction:: job_loads


SPMD Jobs
=========

The ``monarch.job.spmd`` submodule provides job primitives for launching
torchrun-style SPMD training over Monarch. It parses torchrun arguments from
an AppDef and executes the training script across the mesh.

.. currentmodule:: monarch.job.spmd

.. autofunction:: serve

.. autoclass:: SPMDJob
   :members:
   :undoc-members:
   :show-inheritance:
   :exclude-members: __init__

.. autoclass:: StoreJob
   :members:
   :undoc-members:
   :show-inheritance:
   :exclude-members: __init__

# Hyperactor Mesh

This book describes the design and implementation of meshes in hyperactor: how a single process that can speak hyperactor brings up hosts, how those hosts start procs, and how actors come to run on those procs as a mesh.

[Meshes](meshes/index.md) covers bootstrapping, the host and proc agents that manage each layer, and what happens when part of a mesh fails. [Logging](logging/index.md) covers the subsystem that streams `stdout` and `stderr` from remote procs back to the client.

The Hyperactor book covers the runtime underneath all of this. Work in progress.

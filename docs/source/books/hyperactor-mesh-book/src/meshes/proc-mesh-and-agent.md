# Proc meshes & ProcAgent

## What the `ProcAgent` Is

Every proc in a mesh runs a `ProcAgent`. It plays the same role on the proc
side that the `HostAgent` plays on the host side: it is the proc's
control-plane actor.

`ProcAgent::boot_v1` installs the proc's system actors before the agent
itself:

- a `CastActor`, which delivers mesh casts on this proc,
- an `ActorSpawner` (from `hyperactor_remote`) at its well-known uid, which
  accepts remote actor spawns,
- a `ServiceRegistry`, which owns the proc's singleton services, and
- the `ProcAgent`, at the well-known name `proc_agent`.

## Spawning actors

The `ProcAgent` does not spawn actors. An actor mesh is spawned by sending
`SpawnActor` to the `ActorSpawner` on each proc: the spawning actor becomes
the supervisor of each remote actor, and each actor's lifetime is held by a
supervision session between the two procs. See the `actor_spawner` module in
`hyperactor_remote` for the protocol.

## What the `ProcAgent` does

- **Supervision coordinator.** The agent registers itself as the proc's
  supervision coordinator, so supervision events that no actor handles end up
  here. It logs them and schedules an introspection republish so that
  `is_poisoned` and `failed_actor_count` stay current.
- **Introspection.** It publishes the proc's properties (children, stopped
  children, memory, and queue depth) and answers `QueryChild` for the proc and
  for terminated actors. It also emits periodic process memory metrics.
- **Shutdown.** `StopAll` drains and stops the `ActorSpawner`. Once the
  spawner and its descendants have stopped, the agent flushes the forwarder,
  joins the mailbox server, and exits the process (or hands the exit code to
  the bootstrap runtime).
- **Diagnostics.** It handles `PySpyDump`, `PySpyProfile`, and `ConfigDump`
  for the mesh admin server.
- **Local access.** `NewClientInstance` and `GetProc` give in-process callers
  a client instance on the proc, or the proc itself.

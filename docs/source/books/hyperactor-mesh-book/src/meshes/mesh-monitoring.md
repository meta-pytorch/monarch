# Mesh Monitoring

A `MeshMonitor` watches the actors of a mesh directly, with no controller in
between. It reports the first member failure as a `MeshFailure` that names the
failed rank. Data actor meshes use it for supervision: `next_supervision_event`,
`guard`, `cast_and_collect`, and `wait_all_terminal` all observe a monitor.
Monitoring is not supervision: the monitor only observes, and the owner decides
what a failure means.

This page specifies the monitor's design and its costs. The implementation is
in `hyperactor_mesh/src/monitor.rs`.

## Goals

- Learn each member's terminal status from its proc when the proc can report
  it, and by polling when it cannot, because the member is hung or its proc is
  unreachable.
- Keep the monitor actor's per-poll message count independent of mesh size:
  the monitor sends one cast per poll target, and the cast tree spreads the
  per-member work over its relays.
- Share one monitor actor among a mesh ref, its copies, and its slices for each
  calling actor.
- Report failures consistently: a failure is final, and each view reports
  failures in its own rank order.

Non-goals:

- Restarting or stopping anything. The owner handles failures.
- Deduplicating partially overlapping slices. Equal slices share a poll
  target; slices that overlap without being equal are polled separately.

## Structure

**Monitor actor.** `MeshMonitorActor` holds a status table for one mesh's
members. A data mesh ref lazily spawns one per calling actor
(`SharedMeshMonitor`, in actor-local storage), and the ref's copies and slices
share it. `ActorMeshRef::monitor`, `MeshMonitor::spawn_persistent`, and
`MeshMonitor::spawn_dormant` spawn an independent one. The actor is a child of
the caller and stops when its last view drops.

**Views.** A `MeshMonitor` is a view of a region within the mesh. It holds the
region's cast domain, which shares its destinations with the mesh ref, and the
region's ranks in the mesh. The whole-mesh view is cached per caller. An
observation through a slice creates a view for that slice. A view is active
while it holds an activation; persistent views hold one throughout.

**Status table.** The table maps each mesh rank to its latest status, and keeps
an append-only log of failed ranks so that each waiter examines each new failure
once. Views read the table through a `watch` channel.

## Status sources

### Terminal subscriptions

When a view registers, the monitor sends `StatusMessage::SubscribeTerminal`
directly to each member it has not yet subscribed to, tagged with the member's
mesh rank. The member's proc answers once the actor is terminal, at once if it
already is. A dead-proc route answers with the proc's terminal status.
Notifications update their rank whether or not any view is active. Subscriptions
last until the monitor actor stops, which unsubscribes them, even when the view
that added them drops.

Subscriptions are not cast: each monitor actor sends one per member.

### Poll rounds

The monitor polls only while an active view has a rank without a recorded
failure. The first poll starts `DEFAULT_INITIAL_DELAY` (2s) after activation.
Each later poll starts `actor_monitor_poll_interval` after the previous round
finishes. At most one round is in flight. It runs in a background task, so the
monitor keeps handling notifications, registrations, and activations during a
poll.

**Targets.** If an active view covers the whole mesh, the round polls only the
mesh's root domain. Otherwise it polls each distinct cast domain among the
active views. Cast domain ids are derived from their destinations
(`CastDomainId::for_destinations`), so equal slices share a target. A target
whose ranks have all failed is skipped.

**Cast.** The monitor materializes a target's domain on first use and keeps the
routing handle while the view lives. It casts `StatusMessage::GetStatusOverlay`
to the domain's control status port. The proc runtime handles control messages
outside the actor's work queue, so a busy actor still answers. Cast delivery
stamps each destination's domain rank into its copy of the message, and the
proc replies with a one-rank `ActorStatusOverlay`: the actor's status, or `None`
for an unknown actor. A dead-proc route replies with the proc's terminal status.

The reply port is an idle-flush port with a reducer. Each relay merges the
replies from its subtree by rank before forwarding them toward the monitor:

- at once, when it has a reply from every rank in its subtree;
- after 50ms without a new reply, for a partial batch;
- and it releases the port after 2s without a new reply.

**Applying replies.** The monitor applies each reduced reply when it arrives.
It stops waiting for a target once every polled member has replied, or after 1s
without a new reply. Replies for ranks that have already failed are dropped.

**Direct fallback.** The monitor then sends `StatusMessage::GetStatus` directly
to each polled member that no target's reply covered, with up to 64 requests in
flight. A member that does not answer within `actor_monitor_request_timeout`
fails with `StatusRequestTimedOut`.

### Status mapping

| Reported status | Outcome |
| --- | --- |
| `Stopped` | Failure: `ActorStopped` |
| `Failed`, `Stopping(Zombie)`, or `Unknown` | Failure: `ActorFailed` |
| `None` (unknown actor) | Failure: `ActorGone` |
| No direct reply in time | Failure: `StatusRequestTimedOut` |
| Any other status | Alive |

## Invariants (MM-*)

- **MM-1 (final failures):** The first failure recorded for a rank is final.
  Later statuses for that rank, from any source, are ignored.
- **MM-2 (notifications):** A terminal notification updates its rank whether or
  not any view is active.
- **MM-3 (polling while active):** The monitor polls only while an active view
  has a rank without a recorded failure, and polls the active views' ranks
  only.
- **MM-4 (one round):** At most one poll round is in flight, and it does not
  block the monitor actor's handlers.
- **MM-5 (prompt application):** A poll result is applied when its reply
  arrives, not when the round ends.
- **MM-6 (coverage):** In each round, every polled member gets a status: from a
  cast reply, a direct reply, or a `StatusRequestTimedOut` failure. A lost cast
  reply never leaves a member unpolled.
- **MM-7 (rank order):** Each view reports failures in its own rank order: among
  the failures it has not yet examined, a view reports the lowest of its ranks.
- **MM-8 (sharing):** A mesh ref, its copies, and its slices share one monitor
  actor per calling actor. A view subscribes only to its own ranks.
- **MM-9 (detection bound):** While a view is active, an unreachable member fails
  within one poll delay (the initial delay or the poll interval), plus the cast
  latency, plus the 1s cast idle timeout, plus `actor_monitor_request_timeout`.

## Costs

These are algorithmic costs for data meshes at fixed dimensionality. `N` is the
size of the root mesh, `S` is the size of the selected region, and `F` is the
number of root failures a waiter examines. `T` is the number of poll targets,
`S_t` is the size of target `t`, `k` is the cast fanout, and `M` is the number
of members whose cast replies are missing.

| Operation | Time | Additional memory |
| --- | --- | --- |
| `DataActorMeshRef::clone`, `region`, `activate`, `status` | O(1) at the call site | O(1) |
| `try_new`, full-mesh `monitor` / `spawn_*`, or first shared observation of the full mesh | **O(N)** | **O(N)** for monitor state. A view shares the mesh's cast destinations. Full-mesh monitoring sends one subscription per rank per monitor actor. |
| `DataActorMeshRef::sliced` and first supervised observation of that slice | **O(S)** amortized | **O(S)** for the slice and newly enrolled ranks |
| `next_supervision_event` / `guard` on an existing view | O(F) worst case. An observation that creates a slice view adds O(S) setup. | O(1) for the waiter, plus O(S) when creating a slice view |
| `wait_all_terminal` | **O(F + S)** | **O(S)** for the returned outcomes |
| `cast_and_collect` | **O(S)** to collect replies, plus cast setup and failure bookkeeping | **O(S)** for the reply vector |
| First poll of a target domain | **O(S_t)** to build the routing nodes and materialize the domain | **O(S_t)**, held by the monitor actor while the view lives. Relay state is keyed by domain id, so a domain the caller already casts to adds none. Nothing releases it before the mesh's actors stop. |
| Poll round | **O(Σ S_t)** at the monitor | **O(Σ S_t)** transient at the monitor. Relays hold run-length-encoded partial replies until they flush or release the port. |

Per poll round:

| Quantity | Cost |
| --- | --- |
| Messages the monitor sends | T casts, plus M direct requests |
| Replies the monitor receives | Usually O(k) per target, plus M |
| Deliveries to members | Σ S_t, plus M |
| Round latency when every member replies | O(log_k S_t) relay hops |
| Round latency with missing replies | Up to 1s after the last new reply, plus ⌈M/64⌉ direct round trips, each bounded by `actor_monitor_request_timeout` |

### Known costs

- **Partial overlaps.** Targets are deduplicated by domain, not by rank. Active
  slices that overlap without being equal cost Σ S_t deliveries per round,
  rather than the size of their union.
- **Failed ranks.** A target is cast in full while any of its ranks lacks a
  recorded failure, so ranks that have already failed still receive the cast.
- **Subscriptions.** Each monitor actor sends one direct subscription per
  member, O(N) messages for a full-mesh monitor.
- **Fallback bursts.** A subtree whose relay cannot reply turns into one direct
  request per member of that subtree, with up to 64 in flight.

## Configuration

| Setting | Default | Effect |
| --- | --- | --- |
| `actor_monitor_poll_interval` | 1s | Delay between poll rounds |
| `actor_monitor_request_timeout` | 20s | Timeout for each direct status request |
| Initial delay (constant) | 2s | Delay before the first poll after activation |
| Cast idle timeout (constant) | 1s | Wait without a new reply before the direct fallback |
| Relay flush timeout (constant) | 50ms | Wait without a new reply before a relay forwards a partial batch |
| Relay release timeout (constant) | 2s | Wait without a new reply before a relay releases its port |
| Direct requests in flight (constant) | 64 | Concurrency of the direct fallback |

See [Supervision and Monitoring Timeouts](mesh-supervision.md#supervision-and-monitoring-timeouts)
for how these interact with data mesh keepalives.

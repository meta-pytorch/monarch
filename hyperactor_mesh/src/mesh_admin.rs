/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Mesh-level admin surface for topology introspection and reference
//! walking.
//!
//! This module defines `MeshAdminAgent`, an actor that exposes a
//! uniform, reference-based HTTP API over an entire host mesh. Every
//! addressable entity in the mesh is represented as a `NodePayload`
//! and resolved via typed `NodeRef` references (parsed from HTTP
//! path strings at the request boundary).
//!
//! Incoming HTTP requests are bridged into the actor message loop
//! using `ResolveReferenceMessage`, ensuring that all topology
//! resolution and data collection happens through actor messaging.
//! The agent fans out to `HostAgent` instances to fetch host,
//! proc, and actor details, then normalizes them into a single
//! tree-shaped model (`NodeProperties` + children references)
//! suitable for topology-agnostic clients such as the admin TUI.
//!
//! # Schema strategy
//!
//! The external API contract is schema-first: the JSON Schema
//! (Draft 2020-12) served at `GET /v1/schema` is the
//! authoritative definition of the response shape. The error
//! envelope schema is at `GET /v1/schema/error`.
//!
//! Schema and OpenAPI are derived from the HTTP boundary DTO types
//! in [`crate::introspect::dto`] (`NodePayloadDto`,
//! `NodePropertiesDto`, `FailureInfoDto`) via
//! `schemars::JsonSchema`. The domain types (`NodePayload`,
//! `NodeProperties`, `FailureInfo`) do not carry `JsonSchema` —
//! they own the typed internal model; the DTOs own the wire
//! contract.
//!
//! This follows the "Admin Gateway Pattern" RFC
//! ([doc](https://fburl.com/1dvah88uutaiyesebojouen2)):
//! schema is the product; transports and tooling are projections.
//!
//! ## Schema generation pipeline
//!
//! 1. `#[derive(JsonSchema)]` on `NodePayloadDto`,
//!    `NodePropertiesDto`, `FailureInfoDto`, `ApiError`,
//!    `ApiErrorEnvelope`.
//! 2. `schemars::schema_for!(T)` produces a `Schema` value at
//!    runtime (Draft 2020-12).
//! 3. The `serve_schema` / `serve_error_schema` handlers inject a
//!    `$id` field (SC-4) and serve the result as JSON.
//! 4. Snapshot tests in `introspect::tests` compare the raw
//!    schemars output (without `$id`) against checked-in golden
//!    files to detect drift (SC-2).
//! 5. Validation tests construct domain payloads, convert to DTOs,
//!    and confirm the serialized DTOs pass schema validation
//!    (SC-3).
//!
//! ## Regenerating snapshots
//!
//! After intentional changes to the DTO types
//! (`NodePayloadDto`, `NodePropertiesDto`, `FailureInfoDto`),
//! `ApiError`, or `ApiErrorEnvelope`, regenerate the golden
//! files:
//!
//! ```sh
//! buck run fbcode//monarch/hyperactor_mesh:generate_api_artifacts \
//!   @fbcode//mode/dev-nosan -- \
//!   fbcode/monarch/hyperactor_mesh/src/testdata
//! ```
//!
//! Or via cargo:
//!
//! ```sh
//! cargo run -p hyperactor_mesh --bin generate_api_artifacts -- \
//!   hyperactor_mesh/src/testdata
//! ```
//!
//! Then re-run tests to confirm the new snapshot passes.
//!
//! ## Schema invariants (SC-*)
//!
//! - **SC-1 (schema-derived):** Schema is derived from the DTO
//!   types via `schemars::JsonSchema`, not hand-written.
//! - **SC-2 (schema-snapshot-stability):** Schema changes must
//!   be explicit — a snapshot test catches unintentional drift.
//! - **SC-3 (schema-payload-conformance):** Domain payloads
//!   converted to DTOs validate against the generated schema.
//! - **SC-4 (schema-version-identity):** Served schemas carry a
//!   `$id` tied to the API version (e.g.
//!   `https://monarch.meta.com/schemas/v1/node_payload`).
//! - **SC-5 (route-precedence):** Literal schema routes are
//!   matched by specificity before the `{*reference}` wildcard
//!   (axum 0.8 specificity-based routing).
//!
//! Note on `ApiError.details`: the derived schema is maximally
//! permissive for `details` (any valid JSON). This is intentional
//! for v1 — `details` is a domain-specific escape hatch.
//! Consumers must not assume a fixed shape.
//!
//! # Introspection visibility policy
//!
//! Admin tooling only displays **introspectable** nodes: entities
//! that are reachable via actor messaging and respond to
//! [`IntrospectMessage`]. Infrastructure procs that are
//! **non-routable** are intentionally **opaque** to introspection and
//! are omitted from the navigation graph.
//!
//! ## Definitions
//!
//! **Routable** — an entity is routable if the system can address it
//! via the routing layer and successfully deliver a message to it
//! using a `Addr` / `ActorAddr` (i.e., there exists a live mailbox
//! sender reachable through normal routing). Practical test: "can I
//! send `IntrospectMessage::Query` to it and get a reply?"
//!
//! **Non-routable** — an entity is non-routable if it has no
//! externally reachable mailbox sender in the routing layer, so
//! message delivery is impossible by construction (even if you know
//! its name). Examples: `hyperactor_runtime[0]`, `mailbox_server[N]`,
//! `local[N]` — these use `PanickingMailboxSender` and are never
//! bound to the router.
//!
//! **Introspectable** — tooling can obtain a `NodePayload` for this
//! node by sending `IntrospectMessage` to a routable actor.
//!
//! **Opaque** — the node exists but is not introspectable via
//! messaging; tooling cannot observe it through the introspection
//! protocol.
//!
//! ## Proc visibility
//!
//! A proc is not directly introspected; actors are. Tooling
//! synthesizes proc-level nodes by grouping introspectable actors by
//! `ProcAddr`.
//!
//! A proc is visible iff there exists at least one actor on that proc
//! whose `ActorAddr` is deliverable via the routing layer (i.e., the
//! actor has a bound mailbox sender reachable through normal routing)
//! and responds to `IntrospectMessage`.
//!
//! The rule is: **if an entity is routable via the mesh routing layer
//! (i.e., tooling can deliver `IntrospectMessage::Query` to one of its
//! actors), then it is introspectable and appears in the admin graph.**
//!
//! ## Navigation identity invariants (NI-*)
//!
//! Every `NodePayload` in the topology tree satisfies:
//!
//! - **NI-1 (identity = reference):** A node's `identity: NodeRef`
//!   must correspond to the reference used to resolve it. The
//!   display form of `identity` round-trips through `NodeRef::from_str`.
//!
//! - **NI-2 (parent = containment parent):** A node's
//!   `parent: Option<NodeRef>` records its canonical containment
//!   parent, not the inverse of every navigation edge. Specifically:
//!   root → `None`, host → `Root`, proc → `Host(…)`,
//!   actor → `Proc(…)`. An actor's parent is always its owning proc,
//!   even when the actor also appears as a child of another actor via
//!   supervision.
//!
//! - **NI-3 (children = navigation graph):** A node's `children`
//!   is the admin navigation graph. Actor-to-actor supervision links
//!   coexist with proc→actor membership links without changing
//!   `parent`. The same actor may therefore appear in `children` of
//!   both its proc and its supervising actor.
//!
//! Together these ensure that the TUI can correlate responses to tree
//! nodes, and that upward/downward navigation is consistent.
//!
//! ## Link-classification invariants (LC-*)
//!
//! These describe which nodes emit `system_children` and
//! `stopped_children` classification sets, and what those sets
//! contain.
//!
//! - **LC-1 (root system_children empty):** Root payloads always
//!   emit `system_children: vec![]`. Root children are host nodes,
//!   which are not classified as system.
//!
//! - **LC-2 (host system_children empty):** Host payloads always
//!   emit `system_children: vec![]`. Host children are procs, which
//!   are not classified as system — only actors carry the system
//!   classification.
//!
//! - **LC-3 (proc system_children subset):** Proc payloads emit
//!   `system_children ⊆ children`, containing only `NodeRef::Actor`
//!   refs where `cell.is_system()` is true.
//!
//! - **LC-4 (proc stopped_children subset):** Proc payloads emit
//!   `stopped_children ⊆ children`, containing only
//!   `NodeRef::Actor` refs for terminated actors retained for
//!   post-mortem inspection.
//!
//! - **LC-5 (actor/error no classification sets):** Actor and Error
//!   payloads do not carry `system_children` or `stopped_children`.
//!
//! ## Proc-resolution invariants (SP-*)
//!
//! When a proc reference is resolved, the returned `NodePayload`
//! satisfies:
//!
//! - **SP-1 (identity):** The identity matches the ProcAddr reference
//!   from the parent's children list.
//! - **SP-2 (properties):** The properties are `NodeProperties::Proc`.
//! - **SP-3 (parent):** The parent is `NodeRef::Host(actor_id)`.
//! - **SP-4 (as_of):** The `as_of` field is present and valid
//!   (internally `SystemTime`; serialized as ISO 8601 string over
//!   the HTTP JSON API per HB-1).
//!
//! Enforced by `test_system_proc_identity`.
//!
//! ## Proc-agent invariants (PA-*)
//!
//! - **PA-1 (live children):** Proc-node children used by admin/TUI
//!   must be derived from live proc state at query time. No
//!   additional publish event is required for a newly spawned actor
//!   to appear.
//!
//! Enforced by `test_proc_children_reflect_directly_spawned_actors`.
//!
//! ## Robustness invariant (MA-R1)
//!
//! - **MA-R1 (no-crash):** `MeshAdminAgent` must never crash the OS
//!   process it resides in. Every handler catches errors and converts
//!   them into structured error payloads
//!   (`ResolveReferenceResponse(Err(..))`, `NodeProperties::Error`,
//!   etc.) rather than propagating panics or unwinding. Failed reply
//!   sends (the caller went away) are silently swallowed.
//!
//! ## TLS transport invariants (MA-T*)
//!
//! - **MA-T1 (tls):** At Meta (`fbcode_build`), the admin HTTP
//!   server **requires** mutual TLS. At startup it resolves a paired
//!   acceptor and credential bundle via
//!   `try_tls_acceptor_with_pem_bundle` with client cert enforcement
//!   enabled. If no usable certificate bundle is found, `init()`
//!   returns an error — no plain HTTP fallback. In OSS, TLS is
//!   best-effort with plain HTTP fallback.
//!
//! - **MA-T2 (scheme-in-url):** The URL returned by `GetAdminAddr`
//!   is always `https://host:port` or `http://host:port`, never a
//!   bare `host:port`. All callers receive and use this full URL
//!   directly.
//!
//! - **MA-T3 (access-instructions):** `MeshAdminAgent::init` emits one
//!   startup access block. For HTTPS, runnable `curl` flags come from
//!   the exact `PemBundle` paired with the selected acceptor and are
//!   rendered only when the CA, certificate, and key are `Pem::File`
//!   or `Pem::StaticPath`. If any credential is `Pem::Value`, the
//!   block shows endpoint URLs without claiming a runnable `curl`
//!   command. Plain HTTP endpoints retain runnable `curl` commands.
//!
//! ## Client host invariants (CH-*)
//!
//! Let **A** denote the aggregated host set (the union of hosts
//! from all meshes passed to
//! [`host_mesh::spawn_admin`](crate::host_mesh::spawn_admin),
//! deduplicated by `HostAgent` `ActorId` — see SA-3), and let
//! **C** denote the process-global singleton client host mesh in
//! the caller process (whose local proc hosts the root client
//! actor).
//!
//! - **CH-1 (deduplication):** When C ∈ A, the client host appears
//!   exactly once in the admin host list (deduplicated by `HostAgent`
//!   `ActorId` identity). When C ∉ A, `spawn_admin` includes C
//!   alongside A's hosts so the admin introspects C as a normal host
//!   subtree, not as a standalone proc.
//!
//! - **CH-2 (reachability):** In both cases, the root client actor
//!   is reachable through the standard host → proc → actor walk.
//!
//! - **CH-3 (ordering):** C must be initialized before
//!   `spawn_admin` executes. In Rust, calling `context()` /
//!   `this_host()` / `this_proc()` triggers `GLOBAL_CONTEXT`
//!   bootstrap, which initializes C. In Python, `bootstrap_host()`
//!   calls `register_client_host()` before any actor code runs.
//!   Either path ensures C is available by the time `spawn_admin`
//!   reads it via `try_this_host()`. Any refactor must preserve
//!   this ordering.
//!
//! - **CH-4 (runtime-agnostic client-host discovery):** `spawn_admin`
//!   discovers C via `try_this_host()`, which checks two sources
//!   in order: the Rust `GLOBAL_CONTEXT` (initialized via
//!   `context()` / `this_host()` / `this_proc()`) and the
//!   externally registered client host (set by
//!   `register_client_host()` from Python's `bootstrap_host()`).
//!   Aggregation logic must not branch on which source provided C.
//!
//! **Mechanism:**
//! [`host_mesh::spawn_admin`](crate::host_mesh::spawn_admin)
//! aggregates hosts from
//! all input meshes (SA-3), reads C from the caller process (via
//! `try_this_host()`), merges it with the aggregated set (SA-6),
//! deduplicates by `HostAgent` `ActorId`, and spawns the
//! `MeshAdminAgent` on the caller's local proc via
//! `cx.instance().proc().spawn(...)`. Placement now follows the
//! caller context rather than mesh topology.
//!
//! ## Spawn/aggregation invariants (SA-*)
//!
//! [`host_mesh::spawn_admin`](crate::host_mesh::spawn_admin)
//! aggregates hosts from one or more
//! meshes into a single admin host set.
//!
//! - **SA-1 (non-empty mesh set):** The input must yield at least
//!   one mesh.
//! - **SA-2 (non-empty hosts):** Every input mesh must contain at
//!   least one host.
//! - **SA-3 (host-agent identity dedup):** The admin host set is
//!   the ordered union of host agents from all input meshes,
//!   deduplicated by `HostAgent` `ActorId` in first-seen order.
//! - **SA-4 (single-mesh degeneracy):** `spawn_admin([mesh], ...)`
//!   is behaviorally equivalent to the former `mesh.spawn_admin(...)`.
//!   Established by existing single-mesh integration tests (e.g.
//!   `dining_philosophers`); no dedicated unit test.
//! - **SA-5 (caller-local placement):** The admin is spawned on the
//!   caller's local proc — the `Proc` of the actor context passed to
//!   `spawn_admin()`. In common remote launch flows, the caller is
//!   typically the root client/control process.
//! - **SA-6 (client-host merge after aggregation):** Client-host
//!   inclusion/dedup (CH-1) operates on the already-aggregated host
//!   set, not per-mesh independently.
//!
//! ## Host identity and proc ownership
//!
//! The root lists hosts by the `HostAgent`'s unique `ActorId`. A channel
//! address is not a host identity: a client attached through a
//! gateway advertises the gateway host's channel address, so two
//! hosts can share one.
//!
//! A host alone at its channel address owns the procs at that
//! address. Where several hosts share an address, the address only
//! selects them as candidates, and the host whose introspection child
//! list includes the exact proc owns it. Resolving a configured host
//! records the procs it lists, so the ordinary root → host → proc walk
//! needs no further ownership queries. Ownership is never read from
//! the routing hops of a proc's location.
//!
//! ## MAST resolution (disabled)
//!
//! `mast_conda:///` resolution is disabled. The old topology-based
//! resolution assumed the admin lived on the first mesh head host,
//! which is no longer true after SA-5 changed to caller-local
//! placement. All resolution paths now return explicit errors.
//! A publication-based discovery mechanism will replace this in a
//! future change. Until then, discover the admin URL from
//! startup output or another launch-time publication.
//!
//! ## Admin self-identification invariants (AI-*)
//!
//! - **AI-1 (live identity):** `GET /v1/admin` returns the live
//!   admin actor identity as `AdminInfo`.
//! - **AI-2 (reported proc):** `proc_id` reports the hosting proc.
//!   Placement equality (SA-5) is proved by unit tests; integration
//!   tests validate that `proc_id` is populated and well-formed.
//! - **AI-3 (url consistency):** `url` matches `GetAdminAddr`.
//!
//! The relationship between `host` and `url` (formerly AI-4) is
//! now a constructor guarantee of [`AdminInfo::new`] rather than a
//! live invariant. It is not in this registry.

use std::collections::HashMap;
use std::collections::HashSet;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::RwLock;
use std::time::Duration;

use async_trait::async_trait;
use axum::Json;
use axum::Router;
use axum::extract::Path as AxumPath;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::routing::post;
use futures::StreamExt;
use hyperactor::Actor;
use hyperactor::ActorHandle;
use hyperactor::ActorId;
use hyperactor::ActorRef;
use hyperactor::Context;
use hyperactor::Endpoint as _;
use hyperactor::HandleClient;
use hyperactor::Handler;
use hyperactor::Instance;
use hyperactor::OncePortRef;
use hyperactor::ProcAddr;
use hyperactor::RefClient;
use hyperactor::channel::ChannelAddr;
use hyperactor::channel::try_tls_acceptor_with_pem_bundle;
use hyperactor::config::Pem;
use hyperactor::config::PemBundle;
use hyperactor::introspect::IntrospectMessage;
use hyperactor::introspect::IntrospectResult;
use hyperactor::introspect::IntrospectView;
use hyperactor::mailbox::open_once_port;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use typeuri::Named;

use crate::config_dump::ConfigDump;
use crate::config_dump::ConfigDumpResult;
use crate::host_mesh::host_agent::HOST_MESH_AGENT_ACTOR_NAME;
use crate::host_mesh::host_agent::HostAgent;
use crate::introspect::NodePayload;
use crate::introspect::NodeProperties;
use crate::introspect::dto::NodePayloadDto;
use crate::introspect::to_node_payload;
use crate::proc_agent::PROC_AGENT_ACTOR_NAME;
use crate::proc_agent::ProcAgent;
use crate::pyspy::PySpyDump;
use crate::pyspy::PySpyOpts;
use crate::pyspy::PySpyProfile;
use crate::pyspy::PySpyProfileOpts;
use crate::pyspy::PySpyProfileResult;
use crate::pyspy::PySpyResult;
use crate::pyspy::ValidatedProfileRequest;

/// Builds user-facing commands for accessing a mesh admin server.
fn mesh_admin_access_instructions(admin_url: &str, tls_bundle: Option<&PemBundle>) -> String {
    fn path(pem: &Pem) -> Option<&Path> {
        match pem {
            Pem::File(path) => Some(path),
            Pem::StaticPath(path) => Some(Path::new(*path)),
            Pem::Value(_) => None,
        }
    }

    let curl_prefix = if admin_url.starts_with("https://") {
        tls_bundle.and_then(|bundle| {
            Some(format!(
                "curl --cacert {} --cert {} --key {} ",
                path(&bundle.ca)?.display(),
                path(&bundle.cert)?.display(),
                path(&bundle.key)?.display(),
            ))
        })
    } else {
        Some("curl ".to_string())
    };
    let access = |path: &str| match &curl_prefix {
        Some(prefix) => format!("{prefix}{admin_url}{path}"),
        None => format!("{admin_url}{path}"),
    };

    format!(
        concat!(
            "Mesh admin server listening on {admin_url}\n",
            "  - Root node:     {root_access}\n",
            "  - Mesh tree:     {tree_access}\n",
            "  - API docs:      {docs_access}\n",
            "  - TUI:           buck2 run ",
            "fbcode//monarch/hyperactor_mesh_admin_tui:hyperactor_mesh_admin_tui ",
            "-- --addr {admin_url}\n",
            "                   cargo run -p hyperactor_mesh_admin_tui_lib ",
            "--bin hyperactor_mesh_admin_tui -- --addr {admin_url}",
        ),
        admin_url = admin_url,
        root_access = access("/v1/root"),
        tree_access = access("/v1/tree"),
        docs_access = access("/SKILL.md"),
    )
}

/// Send an `IntrospectMessage` to an actor and receive the reply.
/// Encapsulates open_once_port + send + timeout + error handling.
async fn query_introspect(
    cx: &hyperactor::Context<'_, MeshAdminAgent>,
    actor_id: &hyperactor::ActorAddr,
    view: hyperactor::introspect::IntrospectView,
    timeout: Duration,
    err_ctx: &str,
) -> Result<IntrospectResult, anyhow::Error> {
    let introspect_port = actor_id.introspect_port();
    let (reply_handle, reply_rx) = open_once_port::<IntrospectResult>(cx);
    let mut reply_ref = reply_handle.bind();
    reply_ref.return_undeliverable(false);
    introspect_port.post(
        cx,
        IntrospectMessage::Query {
            view,
            reply: reply_ref,
        },
    );
    tokio::time::timeout(timeout, reply_rx.recv())
        .await
        .map_err(|_| anyhow::anyhow!("timed out {}", err_ctx))?
        .map_err(|e| anyhow::anyhow!("failed to receive {}: {}", err_ctx, e))
}

/// The exact procs that a host payload lists, or an error if the
/// payload does not describe a host.
fn host_snapshot(payload: &NodePayload) -> Result<HashSet<ProcAddr>, anyhow::Error> {
    anyhow::ensure!(
        matches!(payload.properties, NodeProperties::Host { .. }),
        "{} did not answer as a host",
        payload.identity
    );
    Ok(payload
        .children
        .iter()
        .filter_map(|child| match child {
            crate::introspect::NodeRef::Proc(proc) => Some(proc.clone()),
            _ => None,
        })
        .collect())
}

/// Send an `IntrospectMessage::QueryChild` to an actor.
async fn query_child_introspect(
    cx: &hyperactor::Context<'_, MeshAdminAgent>,
    actor_id: &hyperactor::ActorAddr,
    child_ref: hyperactor::Addr,
    timeout: Duration,
    err_ctx: &str,
) -> Result<IntrospectResult, anyhow::Error> {
    let introspect_port = actor_id.introspect_port();
    let (reply_handle, reply_rx) = open_once_port::<IntrospectResult>(cx);
    let mut reply_ref = reply_handle.bind();
    reply_ref.return_undeliverable(false);
    introspect_port.post(
        cx,
        IntrospectMessage::QueryChild {
            child_ref,
            reply: reply_ref,
        },
    );
    tokio::time::timeout(timeout, reply_rx.recv())
        .await
        .map_err(|_| anyhow::anyhow!("timed out {}", err_ctx))?
        .map_err(|e| anyhow::anyhow!("failed to receive {}: {}", err_ctx, e))
}

/// Actor name used when spawning the mesh admin agent.
pub const MESH_ADMIN_ACTOR_NAME: &str = "mesh_admin";

/// Actor name for the HTTP bridge client mailbox on the service proc.
///
/// Unlike `MESH_ADMIN_ACTOR_NAME`, this is not a full actor: it is a
/// client-mode `Instance<()>` created via
/// `Proc::introspectable_instance()` and driven by Axum's Tokio task
/// pool rather than an actor message loop. A separate instance is
/// required because `MeshAdminAgent`'s own `Instance<Self>` is only
/// accessible inside its message loop and cannot be shared with
/// external tasks. This instance gives the HTTP handlers a routable
/// proc identity so they can open one-shot reply ports
/// (`open_once_port`) to receive responses from `MeshAdminAgent`.
///
/// Unlike a plain `client()`, this uses
/// `Proc::introspectable_instance()` so the bridge responds to
/// `IntrospectMessage::Query` and appears as a navigable node in the
/// mesh TUI rather than causing a 504 when selected.
pub const MESH_ADMIN_BRIDGE_NAME: &str = "mesh_admin_bridge";

/// Structured error response following the gateway RFC envelope
/// pattern.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ApiError {
    /// Machine-readable error code (e.g. "not_found", "bad_request").
    pub code: String,
    /// Human-readable error message.
    pub message: String,
    /// Additional context about the error. Schema is permissive
    /// (any valid JSON) — `details` is a domain-specific escape
    /// hatch. Do not assume a fixed shape.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

/// Wrapper for the structured error envelope.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ApiErrorEnvelope {
    pub error: ApiError,
}

impl ApiError {
    /// Create a "not_found" error.
    pub fn not_found(message: impl Into<String>, details: Option<Value>) -> Self {
        Self {
            code: "not_found".to_string(),
            message: message.into(),
            details,
        }
    }

    /// Create a "bad_request" error.
    pub fn bad_request(message: impl Into<String>, details: Option<Value>) -> Self {
        Self {
            code: "bad_request".to_string(),
            message: message.into(),
            details,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        let status = match self.code.as_str() {
            "not_found" => StatusCode::NOT_FOUND,
            "bad_request" => StatusCode::BAD_REQUEST,
            "gateway_timeout" => StatusCode::GATEWAY_TIMEOUT,
            "service_unavailable" => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let envelope = ApiErrorEnvelope { error: self };
        (status, Json(envelope)).into_response()
    }
}

/// Response payload for `MeshAdminMessage::GetAdminAddr`.
///
/// `addr` is `None` until the admin HTTP server has successfully
/// bound a listening socket during `MeshAdminAgent::init`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Named)]
pub struct MeshAdminAddrResponse {
    pub addr: Option<String>,
}
wirevalue::register_type!(MeshAdminAddrResponse);

/// Messages handled by the `MeshAdminAgent`.
///
/// These are mesh-admin control-plane queries (as opposed to topology
/// resolution). They’re wirevalue-serializable and come with
/// generated client/ref helpers via `HandleClient`/`RefClient`.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Serialize,
    Deserialize,
    Handler,
    HandleClient,
    RefClient,
    Named
)]
pub enum MeshAdminMessage {
    /// Return the HTTP admin server address that this agent bound in
    /// `init`.
    ///
    /// The reply contains `None` if the server hasn't started yet.
    GetAdminAddr {
        #[reply]
        reply: OncePortRef<MeshAdminAddrResponse>,
    },

    /// Add hosts to the topology, such as the host of a client that
    /// connects after the admin started. Hosts already listed are
    /// ignored. `owner_pid` is the process on the admin's machine
    /// that runs these hosts; an added host is dropped only when it
    /// fails to answer and that process has exited.
    AddHosts {
        hosts: Vec<ActorRef<HostAgent>>,
        owner_pid: u32,
        #[reply]
        reply: OncePortRef<()>,
    },
}
wirevalue::register_type!(MeshAdminMessage);

/// Newtype wrapper around `Result<NodePayload, String>` for the
/// resolve reply port (`OncePortRef` requires `Named`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Named)]
pub struct ResolveReferenceResponse(pub Result<NodePayload, String>);
wirevalue::register_type!(ResolveReferenceResponse);

/// Message for resolving a reference (string from HTTP path) into a
/// `NodePayload`.
///
/// This is the primary “navigation” request used by the admin HTTP
/// bridge: the caller provides a reference (e.g. `"root"`, a `ProcAddr`
/// string, or an `ActorAddr` string) and the `MeshAdminAgent` returns a
/// uniformly shaped `NodePayload` plus child references to continue
/// walking the topology.
///
/// The work happens inside the admin actor's message loop so
/// resolution can:
/// - parse and validate the reference format,
/// - dispatch to the right host/proc/actor via existing admin
///   queries, and
/// - return a structured payload without blocking HTTP handlers on
///   mesh logic.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Serialize,
    Deserialize,
    Handler,
    HandleClient,
    RefClient,
    Named
)]
pub enum ResolveReferenceMessage {
    /// Resolve `reference_string` to a `NodePayload`.
    ///
    /// On success the reply contains `payload=Some(..), error=None`; on failure
    /// it contains `payload=None, error=Some(..)`.
    Resolve {
        /// Addr string from the HTTP path, parsed into a typed
        /// `NodeRef` at the resolve boundary.
        reference_string: String,
        /// Reply port receiving the resolution result.
        #[reply]
        reply: OncePortRef<ResolveReferenceResponse>,
    },
}
wirevalue::register_type!(ResolveReferenceMessage);

/// Actor that serves a mesh-level admin HTTP endpoint.
///
/// `MeshAdminAgent` is the mesh-wide aggregation point for
/// introspection: it holds `ActorRef<HostAgent>` handles for each
/// host, and answers admin queries by forwarding targeted requests to
/// the appropriate host agent and assembling a uniform `NodePayload`
/// response for the client.
///
/// The agent also exposes an HTTP server (spawned from `init`) and
/// supports reference-based navigation (`GET /v1/{reference}`) by
/// resolving HTTP path references into typed `NodePayload` values
/// plus child references.
#[hyperactor::export(handlers = [MeshAdminMessage, ResolveReferenceMessage])]
pub struct MeshAdminAgent {
    /// The configured hosts in first-seen order. The root lists
    /// exactly these.
    hosts: Vec<ActorRef<HostAgent>>,

    /// Host identity → host entry, for configured and added hosts.
    ///
    /// The host agent itself is an actor that can appear in multiple
    /// places (e.g., as a host node and as a child actor under a
    /// system proc). Its identities let reference resolution treat
    /// that actor as a *Host* node (via `resolve_host_node`) rather
    /// than a generic *Actor* node, avoiding cycles / dropped nodes
    /// in clients like the TUI.
    hosts_by_identity: HashMap<ActorId, HostEntry>,

    /// Terminal channel address → the configured hosts at that
    /// address. A channel address is not a host identity: a client
    /// attached through a gateway (`attach(...)`) advertises the
    /// gateway host's channel address, so both hosts appear here
    /// under one key. See [`Self::owning_host`].
    host_candidates_by_addr: HashMap<ChannelAddr, Vec<ActorId>>,

    /// Proc → owning host, learned from successful host snapshots.
    /// Every value is a key of `hosts_by_identity`. See
    /// [`Self::apply_host_snapshots`].
    proc_owners: HashMap<ProcAddr, ActorId>,

    /// The keys of `hosts_by_identity`, shared with the HTTP bridge.
    bridge_host_agents: Arc<RwLock<HashSet<ActorId>>>,

    /// `ActorAddr` of the process-global root client (`client[0]` on
    /// the singleton Host's `local_proc`), exposed as a first-class
    /// child of the root node. Routable and introspectable via the
    /// blanket `Handler<IntrospectMessage>`.
    root_client_actor_id: Option<hyperactor::ActorAddr>,

    /// This agent's own `ActorAddr`, captured during `init`. Used to
    /// include the admin proc as a visible node in the introspection
    /// tree (the principle: "if you can send it a message, you can
    /// introspect it").
    self_actor_id: Option<hyperactor::ActorAddr>,

    // -- HTTP server address fields --
    //
    // The admin HTTP server has three address representations:
    //
    //   1. `listener` — the bound server socket (constructor
    //      param). `spawn_admin` binds it before spawning the agent.
    //
    //   2. `admin_addr` — the actual `SocketAddr` the OS assigned
    //      to `listener`. Populated during `init`.
    //
    //   3. `admin_host` — human-friendly URL with the machine
    //      hostname (not the raw IP) so it works with DNS and TLS
    //      certificate validation. Returned via `GetAdminAddr`.
    /// Bound, non-blocking HTTP server socket. `init` takes it to
    /// serve requests.
    listener: Option<std::net::TcpListener>,

    /// Actual bound address of `listener`, populated during `init`.
    admin_addr: Option<std::net::SocketAddr>,

    /// Hostname-based URL (e.g. `"https://myhost.facebook.com:1729"`)
    /// for the admin HTTP server. Returned via `GetAdminAddr`.
    admin_host: Option<String>,

    /// Base URL of the Monarch dashboard. Passed at construction.
    /// Used by proxy routes that forward requests to the dashboard's
    /// `/api/*` endpoints.
    telemetry_url: Option<String>,

    /// When the mesh was started (ISO-8601 timestamp).
    started_at: String,

    /// Username who started the mesh.
    started_by: String,
}

impl MeshAdminAgent {
    /// Construct a `MeshAdminAgent` from a list of `(host_addr,
    /// host_agent_ref)` pairs and an optional root client `ActorAddr`.
    ///
    /// `hosts` must hold each host-agent identity once, as
    /// `spawn_admin` guarantees (SA-3). Hosts with different
    /// identities may share a channel address. A host's channel
    /// address is read from its `ActorRef`; the `host_addr` string is
    /// not used.
    ///
    /// When `root_client_actor_id` is `Some`, the root client appears
    /// as a first-class child of the root node in the introspection
    /// tree.
    ///
    /// `listener` must be bound and non-blocking; `init` serves HTTP
    /// on it.
    pub fn new(
        hosts: Vec<(String, ActorRef<HostAgent>)>,
        root_client_actor_id: Option<hyperactor::ActorAddr>,
        listener: std::net::TcpListener,
        telemetry_url: Option<String>,
    ) -> Self {
        let mut hosts_by_identity = HashMap::new();
        let mut host_candidates_by_addr: HashMap<ChannelAddr, Vec<ActorId>> = HashMap::new();
        let mut ordered = Vec::with_capacity(hosts.len());
        for (_, agent_ref) in hosts {
            let key = agent_ref.actor_addr().id().clone();
            assert!(
                hosts_by_identity
                    .insert(
                        key.clone(),
                        HostEntry {
                            agent: agent_ref.clone(),
                            owner: None,
                        }
                    )
                    .is_none(),
                "host agent {} is listed more than once",
                agent_ref.actor_addr()
            );
            host_candidates_by_addr
                .entry(agent_ref.actor_addr().addr().clone())
                .or_default()
                .push(key);
            ordered.push(agent_ref);
        }

        // Capture start time and username
        let started_at = chrono::Utc::now().to_rfc3339();
        let started_by = std::env::var("USER")
            .or_else(|_| std::env::var("USERNAME"))
            .unwrap_or_else(|_| "unknown".to_string());

        let bridge_host_agents = Arc::new(RwLock::new(hosts_by_identity.keys().cloned().collect()));
        Self {
            hosts: ordered,
            hosts_by_identity,
            host_candidates_by_addr,
            proc_owners: HashMap::new(),
            bridge_host_agents,
            root_client_actor_id,
            self_actor_id: None,
            listener: Some(listener),
            admin_addr: None,
            admin_host: None,
            telemetry_url,
            started_at,
            started_by,
        }
    }
}

impl std::fmt::Debug for MeshAdminAgent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MeshAdminAgent")
            .field("hosts", &self.hosts)
            .field("proc_owners", &self.proc_owners.len())
            .field("root_client_actor_id", &self.root_client_actor_id)
            .field("self_actor_id", &self.self_actor_id)
            .field("admin_addr", &self.admin_addr)
            .field("admin_host", &self.admin_host)
            .field("started_at", &self.started_at)
            .field("started_by", &self.started_by)
            .finish()
    }
}

/// Self-identification payload returned by `GET /v1/admin`.
///
/// Construct via [`AdminInfo::new`]. AI-1, AI-2, AI-3 are live
/// invariants. The relationship between `host` and `url` is a
/// constructor guarantee — `AdminInfo::new()` rejects URLs with no
/// host, so `host` always derives from `url` at construction.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct AdminInfo {
    /// Stringified `ActorAddr` of the `MeshAdminAgent`.
    pub actor_id: String,
    /// Stringified `ProcAddr` of the proc hosting `MeshAdminAgent`.
    pub proc_id: String,
    /// Hostname the admin HTTP server bound on (derived from `url`).
    pub host: String,
    /// Full admin URL (e.g. `"https://myhost.facebook.com:1729"`).
    pub url: String,
}

impl AdminInfo {
    /// Construct from identity components and a full admin URL.
    ///
    /// Parses `url` strictly using the `url` crate. Returns an error
    /// if the URL is invalid or has no host component. `host` is
    /// derived from the parsed URL — the relationship between `host`
    /// and `url` holds by construction, not by test.
    pub fn new(actor_id: String, proc_id: String, url: String) -> anyhow::Result<Self> {
        let parsed = url::Url::parse(&url)
            .map_err(|e| anyhow::anyhow!("invalid admin URL '{}': {}", url, e))?;
        let host = parsed
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("admin URL '{}' has no host", url))?
            .to_string();
        Ok(Self {
            actor_id,
            proc_id,
            host,
            url,
        })
    }
}

/// Shared state for the reference-based `/v1/{*reference}` bridge
/// route.
///
/// The HTTP handler itself is intentionally thin and does not perform
/// any routing logic. Instead, it forwards each request into the
/// `MeshAdminAgent` actor via `ResolveReferenceMessage`, ensuring
/// resolution happens inside the actor message loop (with access to
/// actor messaging, timeouts, and indices).
struct BridgeState {
    /// Addr to the `MeshAdminAgent` actor that performs
    /// reference resolution.
    admin_ref: ActorRef<MeshAdminAgent>,
    /// Exact actor identities of the HostAgents managed by this admin.
    host_agents: Arc<RwLock<HashSet<ActorId>>>,
    /// Dedicated client mailbox on system_proc for HTTP bridge reply
    /// ports. Using a separate `Instance<()>` avoids sharing the
    /// actor's own mailbox with the HTTP bridge and ensures the
    /// bridge context is routable via system_proc's frontend address.
    // Previous approach used `this.clone_for_py()` which cloned the
    // admin actor's Instance:
    //   bridge_cx: Instance<MeshAdminAgent>,
    bridge_cx: Instance<()>,
    /// Limits the number of in-flight resolve requests to prevent
    /// introspection queries from overwhelming the shared tokio
    /// runtime and starving user actor workloads.
    resolve_semaphore: tokio::sync::Semaphore,
    /// Keep the handle alive so the bridge mailbox is not dropped.
    _bridge_handle: ActorHandle<()>,
    /// Base URL of the Monarch dashboard (e.g.
    /// `"http://localhost:5000"`). Passed from `MeshAdminAgent` at
    /// init time. Used by proxy routes that forward requests to the
    /// dashboard's `/api/*` endpoints.
    telemetry_url: Option<String>,
    /// Shared HTTP client for outbound proxy requests to the
    /// dashboard. Reuses connection pool across requests.
    http_client: reqwest::Client,
    /// Self-identification metadata, populated during admin init.
    admin_info: AdminInfo,
}

/// Build an HTTP client for outbound proxy requests to the dashboard.
///
/// Loads the root CA via the same bundle-probing logic used by every
/// other mesh-admin client so the reqwest client can verify the
/// dashboard's TLS cert. Falls back to the default trust store (and
/// a default client) when no bundle is available.
fn build_http_client() -> reqwest::Client {
    use std::io::Read;

    if let Some(bundle) = hyperactor::channel::try_tls_pem_bundle() {
        let mut ca_bytes = Vec::new();
        if let Ok(mut reader) = bundle.ca.reader()
            && reader.read_to_end(&mut ca_bytes).is_ok()
        {
            let (builder, ca_installed) = crate::mesh_admin_client::add_tls(
                reqwest::Client::builder(),
                &ca_bytes,
                None,
                None,
            );
            if ca_installed {
                if let Ok(client) = builder.build() {
                    return client;
                }
                tracing::warn!(
                    "mesh admin: failed to build reqwest client with root CA; \
                         falling back to default trust store"
                );
            }
        }
    }
    reqwest::Client::new()
}

/// A TCP listener that performs a TLS handshake on each accepted
/// connection before handing it to axum.
///
/// Implements [`axum::serve::Listener`] so it can be passed directly
/// to [`axum::serve`].  Per the trait contract, `accept` handles
/// errors internally (logging + retrying) and never returns `Err`.
struct TlsListener {
    tcp: TcpListener,
    acceptor: TlsAcceptor,
}

impl axum::serve::Listener for TlsListener {
    type Io = tokio_rustls::server::TlsStream<tokio::net::TcpStream>;
    type Addr = std::net::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (stream, addr) = match self.tcp.accept().await {
                Ok(conn) => conn,
                Err(e) => {
                    tracing::warn!("TCP accept error: {}", e);
                    continue;
                }
            };

            match self.acceptor.accept(stream).await {
                Ok(tls_stream) => return (tls_stream, addr),
                Err(e) => {
                    tracing::warn!("TLS handshake failed from {}: {}", addr, e);
                    continue;
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.tcp.local_addr()
    }
}

#[async_trait]
impl Actor for MeshAdminAgent {
    fn supervision_is_transparent(&self) -> bool {
        true
    }

    /// Initializes the mesh admin agent and its HTTP server.
    ///
    /// 1. Binds well-known handler ports (`proc.spawn_with_label()` does not
    ///    call `bind()` — unlike `gspawn` — so the actor must do it
    ///    itself before becoming reachable).
    /// 2. Binds a TCP listener (ephemeral or fixed port).
    /// 3. Builds a TLS acceptor and retains its selected credential
    ///    bundle (explicit env vars, then Meta default paths). At Meta
    ///    (`fbcode_build`), mTLS is mandatory and init fails if no certs
    ///    are found. In OSS, falls back to plain HTTP.
    /// 4. Creates a dedicated `Instance<()>` client mailbox on
    ///    system_proc for the HTTP bridge's reply ports, keeping
    ///    bridge traffic off the actor's own mailbox.
    /// 5. Spawns the axum server in a background task (HTTPS with
    ///    mTLS at Meta, HTTPS or HTTP in OSS depending on step 3).
    /// 6. Prints one access block derived from the selected bundle.
    ///
    /// The hostname-based listen address is stored in `admin_host` so
    /// it can be returned via `GetAdminAddr`. The scheme (`https://`
    /// or `http://`) is included so clients know which protocol to
    /// use.
    async fn init(&mut self, this: &Instance<Self>) -> Result<(), anyhow::Error> {
        // Bind well-known ports before the HTTP server is spawned, so
        // messages (including Undeliverable bounces) can be delivered
        // as soon as the admin is reachable.
        this.bind::<Self>();
        this.set_system();
        self.self_actor_id = Some(this.self_addr().clone());

        let listener = TcpListener::from_std(
            self.listener
                .take()
                .expect("init takes the listener exactly once"),
        )?;
        let bound_addr = listener.local_addr()?;
        self.admin_addr = Some(bound_addr);

        // At Meta: mTLS is mandatory — fail if no certs are found.
        // In OSS: TLS is best-effort with plain HTTP fallback.
        // See MA-T1 in module doc.
        let enforce_mtls = cfg!(fbcode_build);
        let tls = try_tls_acceptor_with_pem_bundle(enforce_mtls);

        if enforce_mtls && tls.is_none() {
            return Err(anyhow::anyhow!(
                "mesh admin requires mTLS but no TLS certificates found; \
                 set HYPERACTOR_TLS_CERT/KEY/CA or ensure Meta cert paths exist \
                 (/var/facebook/x509_identities/server.pem, /var/facebook/rootcanal/ca.pem)"
            ));
        }

        let scheme = if tls.is_some() { "https" } else { "http" };

        // Build the host portion of the admin URL.
        //
        // Explicit bind (loopback, specific IP): honour the caller's
        // choice — they bound that address intentionally.
        //
        // Wildcard bind: choose an advertised host that the loaded
        // TLS certificate actually authorizes. Extract SANs from the
        // cert and pick the first candidate that matches. This avoids
        // emitting a URL that fails TLS verification.
        let host = if !bound_addr.ip().is_unspecified() {
            let ip = bound_addr.ip();
            if ip.is_loopback() {
                "localhost".to_string()
            } else if let std::net::IpAddr::V6(v6) = ip {
                format!("[{}]", v6)
            } else {
                ip.to_string()
            }
        } else {
            advertised_host::from_cert_sans()
        };
        self.admin_host = Some(format!("{}://{}:{}", scheme, host, bound_addr.port()));

        // Create a dedicated client mailbox on system_proc for the
        // HTTP bridge's reply ports. This avoids sharing the admin
        // actor's own mailbox with async HTTP handlers.
        let (bridge_cx, bridge_handle) = this
            .proc()
            .introspectable_instance(MESH_ADMIN_BRIDGE_NAME)?;
        bridge_cx.set_system();
        let admin_url = self
            .admin_host
            .clone()
            .unwrap_or_else(|| "unknown".to_string());
        let access_instructions =
            mesh_admin_access_instructions(&admin_url, tls.as_ref().map(|(_, bundle)| bundle));
        let bridge_state = Arc::new(BridgeState {
            admin_ref: ActorRef::attest(this.self_addr().clone()),
            host_agents: self.bridge_host_agents.clone(),
            bridge_cx,
            resolve_semaphore: tokio::sync::Semaphore::new(hyperactor_config::global::get(
                crate::config::MESH_ADMIN_MAX_CONCURRENT_RESOLVES,
            )),
            _bridge_handle: bridge_handle,
            telemetry_url: self.telemetry_url.clone(),
            http_client: build_http_client(),
            admin_info: AdminInfo::new(
                this.self_addr().to_string(),
                this.self_addr().proc_addr().to_string(),
                admin_url,
            )?,
        });
        let router = create_mesh_admin_router(bridge_state);

        if let Some((acceptor, _)) = tls {
            let tls_listener = TlsListener {
                tcp: listener,
                acceptor,
            };
            tokio::spawn(async move {
                if let Err(e) = axum::serve(tls_listener, router).await {
                    tracing::error!("mesh admin server (mTLS) error: {}", e);
                }
            });
        } else {
            // OSS fallback: plain HTTP (only reachable when !fbcode_build).
            tokio::spawn(async move {
                if let Err(e) = axum::serve(listener, router).await {
                    tracing::error!("mesh admin server error: {}", e);
                }
            });
        }

        println!("{access_instructions}");
        tracing::info!(
            "mesh admin server listening on {}",
            self.admin_host.as_deref().unwrap_or("unknown")
        );
        Ok(())
    }

    /// Swallow undeliverable message bounces instead of crashing.
    ///
    /// The admin agent sends `IntrospectMessage` to actors that may
    /// not have the introspection port bound (e.g. actors spawned
    /// via `cx.spawn()` whose `#[export]` list does not include it).
    /// When the message cannot be delivered, the routing layer
    /// bounces an `Undeliverable` back to the sender. The default
    /// delivery-failure handling would fail the actor, which
    /// would kill this admin agent and — via supervision cascade —
    /// take down the entire admin process with `exit(1)`.
    ///
    /// Since the admin agent is best-effort infrastructure, an
    /// undeliverable introspection probe is not a fatal error.
    async fn handle_undeliverable_message(
        &mut self,
        _cx: &Instance<Self>,
        _reason: hyperactor::mailbox::UndeliverableReason,
        undeliverable: hyperactor::mailbox::Undeliverable<hyperactor::mailbox::MessageEnvelope>,
    ) -> Result<(), anyhow::Error> {
        match undeliverable {
            hyperactor::mailbox::Undeliverable::Returned(envelope) => {
                tracing::debug!(
                    "admin agent: undeliverable message to {} (port not bound?), ignoring",
                    envelope.dest(),
                );
            }
            hyperactor::mailbox::Undeliverable::Report(report) => {
                tracing::debug!(
                    "admin agent: undeliverable message report to {} ({}), ignoring",
                    report.dest,
                    report.error_msg().unwrap_or_default(),
                );
            }
        }
        Ok(())
    }

    async fn handle_invalid_reference(
        &mut self,
        _cx: &Instance<Self>,
        invalid: hyperactor::mailbox::InvalidReference,
        undeliverable: hyperactor::mailbox::Undeliverable<hyperactor::mailbox::MessageEnvelope>,
    ) -> Result<(), anyhow::Error> {
        tracing::debug!(
            %invalid,
            "admin agent: invalid reference from introspection probe, ignoring",
        );
        match undeliverable {
            hyperactor::mailbox::Undeliverable::Returned(envelope) => {
                tracing::debug!(
                    "admin agent: undeliverable message to {} (invalid reference), ignoring",
                    envelope.dest(),
                );
            }
            hyperactor::mailbox::Undeliverable::Report(report) => {
                tracing::debug!(
                    "admin agent: undeliverable message report to {} ({}), ignoring",
                    report.dest,
                    report.error_msg().unwrap_or_default(),
                );
            }
        }
        Ok(())
    }
}

/// Manual Handler impl — swallows `reply.send()` failures so the
/// admin agent stays alive when the HTTP caller disconnects.
#[async_trait]
impl Handler<MeshAdminMessage> for MeshAdminAgent {
    /// Dispatches `MeshAdminMessage` variants.
    ///
    /// Reply-send failures are swallowed because a dropped receiver
    /// (e.g. the HTTP bridge timed out) is not an error — the caller
    /// simply went away. Propagating the failure would crash the admin
    /// agent and take down the entire process.
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        msg: MeshAdminMessage,
    ) -> Result<(), anyhow::Error> {
        match msg {
            MeshAdminMessage::GetAdminAddr { reply } => {
                let resp = MeshAdminAddrResponse {
                    addr: self.admin_host.clone(),
                };
                reply.post(cx, resp);
            }
            MeshAdminMessage::AddHosts {
                hosts,
                owner_pid,
                reply,
            } => {
                for host in hosts {
                    self.add_host(host, owner_pid);
                }
                reply.post(cx, ());
            }
        }
        Ok(())
    }
}

/// Manual Handler impl — swallows `reply.send()` failures so the
/// admin agent stays alive when the HTTP caller disconnects.
#[async_trait]
impl Handler<ResolveReferenceMessage> for MeshAdminAgent {
    /// Dispatches `ResolveReferenceMessage` variants.
    ///
    /// The inner `resolve_reference` call never returns `Err` to the
    /// handler — failures are captured in the response payload.
    /// Reply-send failures are swallowed for the same reason as
    /// `MeshAdminMessage`: a dropped receiver means the caller (HTTP
    /// bridge) went away, which must not crash the admin agent.
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        msg: ResolveReferenceMessage,
    ) -> Result<(), anyhow::Error> {
        match msg {
            ResolveReferenceMessage::Resolve {
                reference_string,
                reply,
            } => {
                let response = ResolveReferenceResponse(
                    self.resolve_reference(cx, &reference_string)
                        .await
                        .map_err(|e| format!("{:#}", e)),
                );
                reply.post(cx, response);
            }
        }
        Ok(())
    }
}

impl MeshAdminAgent {
    /// Core resolver for the reference-based admin API.
    ///
    /// Parses the caller-provided `reference_string` (or handles the
    /// special `"root"` case), then dispatches to
    /// `resolve_host_node`, `resolve_proc_node`, or
    /// `resolve_actor_node` to assemble a fully-populated
    /// `NodePayload` (properties + child references).
    ///
    /// The returned payload satisfies the **navigation identity
    /// invariant** (see module docs): `payload.identity ==
    /// reference_string`, and `payload.parent` equals the identity of
    /// the node this one appears under.
    ///
    /// Note: this returns `Err` for internal use; the public
    /// `resolve` handler converts failures into
    /// `ResolveReferenceResponse(Err(..))` so the actor never crashes
    /// on
    /// lookup errors.
    async fn resolve_reference(
        &mut self,
        cx: &Context<'_, Self>,
        reference_string: &str,
    ) -> Result<NodePayload, anyhow::Error> {
        let node_ref: crate::introspect::NodeRef = reference_string
            .parse()
            .map_err(|e| anyhow::anyhow!("invalid reference '{}': {}", reference_string, e))?;

        self.drop_hosts_of_exited_processes();
        match &node_ref {
            crate::introspect::NodeRef::Root => Ok(self.build_root_payload()),
            crate::introspect::NodeRef::Host(actor_id) => {
                self.resolve_host_node(cx, actor_id).await
            }
            crate::introspect::NodeRef::Proc(proc_id) => {
                match self.resolve_proc_node(cx, proc_id).await {
                    Ok(payload) => Ok(payload),
                    Err(_) if self.standalone_proc_anchor(proc_id).is_some() => {
                        self.resolve_standalone_proc_node(cx, proc_id).await
                    }
                    Err(e) => Err(e),
                }
            }
            crate::introspect::NodeRef::Actor(actor_id) => {
                self.resolve_actor_node(cx, actor_id).await
            }
        }
    }

    /// Returns the known actors on standalone procs — procs not
    /// managed by any host but whose actors are routable and
    /// introspectable. Each proc appears as a root child; the
    /// actor is the "anchor" used to discover the proc's contents.
    ///
    /// The root client is no longer standalone: spawn_admin registers
    /// C (the bootstrap host) as a normal host entry (A/C invariant).
    fn standalone_proc_actors(&self) -> impl Iterator<Item = &hyperactor::ActorAddr> {
        std::iter::empty()
    }

    /// If `proc_id` belongs to a standalone proc, return the anchor
    /// actor on that proc. Returns `None` for host-managed procs.
    fn standalone_proc_anchor(&self, proc_id: &ProcAddr) -> Option<&hyperactor::ActorAddr> {
        self.standalone_proc_actors()
            .find(|actor_id| actor_id.proc_addr() == *proc_id)
    }

    /// Returns true if `actor_id` lives on a standalone proc.
    fn is_standalone_proc_actor(&self, actor_id: &hyperactor::ActorAddr) -> bool {
        self.standalone_proc_actors()
            .any(|a| a.proc_addr() == actor_id.proc_addr())
    }

    /// Construct the synthetic root node for the reference tree.
    ///
    /// The root is not a real actor/proc; it's a convenience node
    /// that anchors navigation. Its children are `NodeRef::Host`
    /// entries for each configured `HostAgent`.
    fn build_root_payload(&self) -> NodePayload {
        use crate::introspect::NodeRef;

        let children: Vec<NodeRef> = self
            .hosts
            .iter()
            .map(|agent| NodeRef::Host(agent.actor_addr().clone()))
            .collect();
        let system_children: Vec<NodeRef> = Vec::new(); // LC-1
        let mut attrs = hyperactor_config::Attrs::new();
        attrs.set(crate::introspect::NODE_TYPE, "root".to_string());
        attrs.set(crate::introspect::NUM_HOSTS, self.hosts.len());
        if let Ok(t) = humantime::parse_rfc3339(&self.started_at) {
            attrs.set(crate::introspect::STARTED_AT, t);
        }
        attrs.set(crate::introspect::STARTED_BY, self.started_by.clone());
        attrs.set(crate::introspect::SYSTEM_CHILDREN, system_children.clone());
        let attrs_json = serde_json::to_string(&attrs).unwrap_or_else(|_| "{}".to_string());
        NodePayload {
            identity: NodeRef::Root,
            properties: crate::introspect::derive_properties(&attrs_json),
            children,
            parent: None,
            as_of: std::time::SystemTime::now(),
        }
    }

    /// Find the `HostAgent` that owns `proc_id`.
    ///
    /// An owner already learned from a host snapshot is read from
    /// `proc_owners`. Otherwise the proc's terminal channel address
    /// selects the configured candidates: with none there is no host,
    /// and a sole candidate owns every proc at its address. When
    /// several hosts share the address, the address cannot choose, so
    /// every candidate's snapshot is fetched and the host that lists
    /// the exact proc owns it.
    ///
    /// Returns `Ok(None)` if every candidate answers and none lists
    /// the proc. Returns an error if two hosts claim it, or if a
    /// candidate fails and no answering host lists it.
    async fn owning_host(
        &mut self,
        cx: &Context<'_, Self>,
        proc_id: &ProcAddr,
    ) -> Result<Option<ActorRef<HostAgent>>, anyhow::Error> {
        if let Some(owner) = self.proc_owners.get(proc_id) {
            return Ok(Some(self.configured_host(owner).clone()));
        }
        let Some(candidates) = self.host_candidates_by_addr.get(proc_id.addr()) else {
            return Ok(None);
        };
        let candidates: Vec<(ActorId, ActorRef<HostAgent>)> = candidates
            .iter()
            .map(|key| (key.clone(), self.configured_host(key).clone()))
            .collect();
        if let [(_, only)] = candidates.as_slice() {
            return Ok(Some(only.clone()));
        }

        // Half the request budget, so that a slow candidate leaves time
        // for the proc query that follows.
        let timeout =
            hyperactor_config::global::get(crate::config::MESH_ADMIN_SINGLE_HOST_TIMEOUT) / 2;
        let queries: Vec<_> = candidates
            .iter()
            .map(|(_, agent)| self.query_host_node(cx, agent.actor_addr(), timeout))
            .collect();
        let answers: Vec<_> = futures::stream::iter(queries)
            .buffered(candidates.len())
            .collect()
            .await;

        let mut snapshots = Vec::new();
        let mut failure = None;
        for ((key, _), answer) in candidates.into_iter().zip(answers) {
            match answer.and_then(|payload| host_snapshot(&payload)) {
                Ok(procs) => snapshots.push((key, procs)),
                Err(e) => {
                    failure.get_or_insert(e);
                }
            }
        }
        self.apply_host_snapshots(snapshots)?;

        if let Some(owner) = self.proc_owners.get(proc_id) {
            return Ok(Some(self.configured_host(owner).clone()));
        }
        match failure {
            Some(e) => Err(e.context(format!(
                "cannot tell which host at {} owns {}",
                proc_id.addr(),
                proc_id
            ))),
            None => Ok(None),
        }
    }

    /// List `host` after the configured hosts, unless it is already
    /// listed.
    fn add_host(&mut self, host: ActorRef<HostAgent>, owner_pid: u32) {
        let key = host.actor_addr().id().clone();
        if self.hosts_by_identity.contains_key(&key) {
            return;
        }
        self.host_candidates_by_addr
            .entry(host.actor_addr().addr().clone())
            .or_default()
            .push(key.clone());
        self.hosts_by_identity.insert(
            key.clone(),
            HostEntry {
                agent: host.clone(),
                owner: Some(ProcessIdentity::of(owner_pid)),
            },
        );
        self.hosts.push(host);
        self.bridge_host_agents.write().unwrap().insert(key);
    }

    /// Drop added hosts whose owner process has exited, so a walk does
    /// not wait on their timeouts. Each query of a dead host would
    /// otherwise block this actor for `MESH_ADMIN_SINGLE_HOST_TIMEOUT`.
    fn drop_hosts_of_exited_processes(&mut self) {
        let exited: Vec<ActorId> = self
            .hosts_by_identity
            .iter()
            .filter(|(_, entry)| entry.owner.is_some_and(|owner| !owner.is_alive()))
            .map(|(key, _)| key.clone())
            .collect();
        for key in exited {
            tracing::info!(host = %key, "mesh admin: dropping host of exited process");
            self.remove_added_host(&key);
        }
    }

    /// Stop listing the added host `key` and forget the procs it owned.
    fn remove_added_host(&mut self, key: &ActorId) {
        self.hosts.retain(|host| host.actor_addr().id() != key);
        self.hosts_by_identity.remove(key);
        self.host_candidates_by_addr.retain(|_, candidates| {
            candidates.retain(|candidate| candidate != key);
            !candidates.is_empty()
        });
        self.proc_owners.retain(|_, owner| owner != key);
        self.bridge_host_agents.write().unwrap().remove(key);
    }

    /// The listed host with identity `key`.
    fn configured_host(&self, key: &ActorId) -> &ActorRef<HostAgent> {
        &self
            .hosts_by_identity
            .get(key)
            .expect("ownership refers only to listed hosts")
            .agent
    }

    /// Record the procs listed by successful host snapshots, all or
    /// nothing. Each snapshot is a configured host's identity and the
    /// exact procs it lists.
    ///
    /// If any proc would have two owners, because two snapshots list it
    /// or because a snapshot lists a proc another host owns, nothing
    /// changes and the error names both hosts. Otherwise each host's
    /// entries are replaced by its snapshot, which drops procs the host
    /// no longer lists.
    fn apply_host_snapshots(
        &mut self,
        snapshots: Vec<(ActorId, HashSet<ProcAddr>)>,
    ) -> Result<(), anyhow::Error> {
        let mut claims: HashMap<&ProcAddr, &ActorId> = HashMap::new();
        for (host, procs) in &snapshots {
            anyhow::ensure!(
                self.hosts_by_identity.contains_key(host),
                "host agent {:?} is not configured",
                host
            );
            for proc in procs {
                let other = claims
                    .insert(proc, host)
                    .filter(|other| *other != host)
                    .or_else(|| self.proc_owners.get(proc).filter(|owner| *owner != host));
                if let Some(other) = other {
                    anyhow::bail!(
                        "proc {} is claimed by host agents {} and {}",
                        proc,
                        self.configured_host(other).actor_addr(),
                        self.configured_host(host).actor_addr()
                    );
                }
            }
        }
        for (host, procs) in snapshots {
            self.proc_owners
                .retain(|proc, owner| *owner != host || procs.contains(proc));
            self.proc_owners
                .extend(procs.into_iter().map(|proc| (proc, host.clone())));
        }
        Ok(())
    }

    /// Resolve a `HostAgent` actor reference into a host-level
    /// `NodePayload`.
    ///
    /// When the host is configured, the procs it lists are recorded in
    /// `proc_owners`, so that a walk from the root through a host to
    /// its procs needs no further ownership queries.
    async fn resolve_host_node(
        &mut self,
        cx: &Context<'_, Self>,
        actor_id: &hyperactor::ActorAddr,
    ) -> Result<NodePayload, anyhow::Error> {
        let key = actor_id.id().clone();
        let payload = match self
            .query_host_node(
                cx,
                actor_id,
                hyperactor_config::global::get(crate::config::MESH_ADMIN_SINGLE_HOST_TIMEOUT),
            )
            .await
        {
            Ok(payload) => payload,
            Err(error) => {
                if let Some(owner) = self
                    .hosts_by_identity
                    .get(&key)
                    .and_then(|entry| entry.owner)
                    && !owner.is_alive()
                {
                    tracing::info!(host = %actor_id, owner_pid = owner.pid, "mesh admin: dropping unreachable host of exited process");
                    self.remove_added_host(&key);
                }
                return Err(error);
            }
        };
        if self.hosts_by_identity.contains_key(&key)
            && let Ok(procs) = host_snapshot(&payload)
        {
            self.apply_host_snapshots(vec![(key, procs)])?;
        }
        Ok(payload)
    }

    /// Query a `HostAgent` for its host-level `NodePayload`.
    ///
    /// Sends `IntrospectMessage::Query` directly to the
    /// `HostAgent`, which returns a `NodePayload` with
    /// `NodeProperties::Host` and the host's children. The resolver
    /// overrides `parent` to `"root"` since the host agent
    /// doesn't know its position in the navigation tree.
    async fn query_host_node(
        &self,
        cx: &Context<'_, Self>,
        actor_id: &hyperactor::ActorAddr,
        timeout: Duration,
    ) -> Result<NodePayload, anyhow::Error> {
        let err_ctx = format!("querying host agent {}", actor_id);
        let result = query_introspect(
            cx,
            actor_id,
            hyperactor::introspect::IntrospectView::Entity,
            timeout,
            &err_ctx,
        )
        .await?;
        Ok(crate::introspect::to_node_payload_with(
            result,
            crate::introspect::NodeRef::Host(actor_id.clone()),
            Some(crate::introspect::NodeRef::Root),
        ))
    }

    /// Resolve a `ProcAddr` reference into a proc-level `NodePayload`.
    ///
    /// First tries `IntrospectMessage::QueryChild` against the owning
    /// `HostAgent` (which recognizes service and local procs). If
    /// that returns an error payload, falls back to `ProcAgent` for
    /// user procs by querying
    /// `QueryChild(hyperactor::Addr::Proc(proc_id))`
    /// on `<proc_id>/proc_agent[0]`.
    ///
    /// See PA-1 in module doc.
    async fn resolve_proc_node(
        &mut self,
        cx: &Context<'_, Self>,
        proc_id: &ProcAddr,
    ) -> Result<NodePayload, anyhow::Error> {
        let agent = self
            .owning_host(cx, proc_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("no host found for proc {}", proc_id))?;

        // Try the host agent's QueryChild first.
        let result = query_child_introspect(
            cx,
            agent.actor_addr(),
            hyperactor::Addr::Proc(proc_id.clone()),
            hyperactor_config::global::get(crate::config::MESH_ADMIN_QUERY_CHILD_TIMEOUT),
            "querying proc details",
        )
        .await?;

        // If the host recognized the proc, normalize identity and parent.
        // The host's QueryChild returns IntrospectRef::Actor(self_id) as
        // parent, which lifts to NodeRef::Actor. We need NodeRef::Host.
        let payload = crate::introspect::to_node_payload_with(
            result,
            crate::introspect::NodeRef::Proc(proc_id.clone()),
            Some(crate::introspect::NodeRef::Host(agent.actor_addr().clone())),
        );
        if !matches!(payload.properties, NodeProperties::Error { .. }) {
            return Ok(payload);
        }

        // Fall back to querying the ProcAgent directly (user procs).
        let mesh_agent_id = proc_id.actor_addr(PROC_AGENT_ACTOR_NAME);
        let result = query_child_introspect(
            cx,
            &mesh_agent_id,
            hyperactor::Addr::Proc(proc_id.clone()),
            hyperactor_config::global::get(crate::config::MESH_ADMIN_RESOLVE_ACTOR_TIMEOUT),
            "querying proc mesh agent",
        )
        .await?;

        Ok(crate::introspect::to_node_payload_with(
            result,
            crate::introspect::NodeRef::Proc(proc_id.clone()),
            Some(crate::introspect::NodeRef::Host(agent.actor_addr().clone())),
        ))
    }

    /// Resolve a standalone proc into a proc-level `NodePayload`.
    ///
    /// Standalone procs (e.g. the admin proc) are not managed by any
    /// `HostAgent`, so
    /// `resolve_proc_node` cannot resolve them. Instead, we query the
    /// anchor actor on the proc for its introspection data, collect
    /// its supervision children, and build a synthetic proc node.
    ///
    /// Special case: when the anchor actor is this agent itself, we
    /// build the children list directly (just `[self]`) to avoid a
    /// self-deadlock — the actor loop cannot process an
    /// `IntrospectMessage` it sends to itself while handling a
    /// resolve request.
    async fn resolve_standalone_proc_node(
        &self,
        cx: &Context<'_, Self>,
        proc_id: &ProcAddr,
    ) -> Result<NodePayload, anyhow::Error> {
        let actor_id = self
            .standalone_proc_anchor(proc_id)
            .ok_or_else(|| anyhow::anyhow!("no anchor actor for standalone proc {}", proc_id))?;

        use crate::introspect::NodeRef;

        let (children, system_children) = if self.self_actor_id.as_ref() == Some(actor_id) {
            let self_ref = NodeRef::Actor(actor_id.clone());
            (vec![self_ref.clone()], vec![self_ref])
        } else {
            let actor_result = query_introspect(
                cx,
                actor_id,
                hyperactor::introspect::IntrospectView::Actor,
                hyperactor_config::global::get(crate::config::MESH_ADMIN_SINGLE_HOST_TIMEOUT),
                &format!("querying anchor actor on {}", proc_id),
            )
            .await?;
            let actor_payload = to_node_payload(actor_result);
            let anchor_ref = NodeRef::Actor(actor_id.clone());
            let anchor_is_system = matches!(
                &actor_payload.properties,
                NodeProperties::Actor {
                    is_system: true,
                    ..
                }
            );

            let mut children = vec![anchor_ref.clone()];
            let mut system_children = Vec::new();
            if anchor_is_system {
                system_children.push(anchor_ref);
            }

            for child_ref in actor_payload.children {
                let child_actor_id = match &child_ref {
                    NodeRef::Actor(id) => Some(id),
                    _ => None,
                };
                if let Some(child_actor_id) = child_actor_id {
                    let child_is_system = if let Ok(r) = query_introspect(
                        cx,
                        child_actor_id,
                        hyperactor::introspect::IntrospectView::Actor,
                        hyperactor_config::global::get(
                            crate::config::MESH_ADMIN_RESOLVE_ACTOR_TIMEOUT,
                        ),
                        "querying child actor is_system",
                    )
                    .await
                    {
                        let p = to_node_payload(r);
                        matches!(
                            &p.properties,
                            NodeProperties::Actor {
                                is_system: true,
                                ..
                            }
                        )
                    } else {
                        false
                    };
                    if child_is_system {
                        system_children.push(child_ref.clone());
                    }
                }
                children.push(child_ref);
            }
            (children, system_children)
        };

        let proc_name = proc_id
            .label()
            .map(|l| l.as_str().to_string())
            .unwrap_or_else(|| proc_id.id().to_string());

        let mut attrs = hyperactor_config::Attrs::new();
        attrs.set(crate::introspect::NODE_TYPE, "proc".to_string());
        attrs.set(crate::introspect::PROC_NAME, proc_name.clone());
        attrs.set(crate::introspect::NUM_ACTORS, children.len());
        attrs.set(crate::introspect::SYSTEM_CHILDREN, system_children.clone());
        let attrs_json = serde_json::to_string(&attrs).unwrap_or_else(|_| "{}".to_string());

        Ok(NodePayload {
            identity: NodeRef::Proc(proc_id.clone()),
            properties: crate::introspect::derive_properties(&attrs_json),
            children,
            as_of: std::time::SystemTime::now(),
            parent: Some(NodeRef::Root),
        })
    }

    /// Resolve a non-host-agent `ActorAddr` reference into an
    /// actor-level `NodePayload`.
    ///
    /// Sends `IntrospectMessage::Query` directly to the target actor
    /// via `PortRef::attest_handler_port`. The blanket handler
    /// returns a `NodePayload` with `NodeProperties::Actor` (or a
    /// domain-specific override like `NodeProperties::Proc` for
    /// `ProcAgent`).
    ///
    /// The resolver sets `parent` based on the actor's position
    /// in the topology: if the actor lives in a system proc, the
    /// parent is the system proc ref; otherwise it's the proc's
    /// `ProcAddr` string.
    async fn resolve_actor_node(
        &mut self,
        cx: &Context<'_, Self>,
        actor_id: &hyperactor::ActorAddr,
    ) -> Result<NodePayload, anyhow::Error> {
        // Self-resolution: we cannot send IntrospectMessage to our
        // own actor loop while handling a resolve request (deadlock).
        // Use introspect_payload() to snapshot our own state
        // directly.
        let result = if self.self_actor_id.as_ref() == Some(actor_id) {
            cx.introspect_payload()
        } else if self.is_standalone_proc_actor(actor_id) {
            // Standalone procs have no ProcAgent — query directly.
            query_introspect(
                cx,
                actor_id,
                hyperactor::introspect::IntrospectView::Actor,
                hyperactor_config::global::get(crate::config::MESH_ADMIN_SINGLE_HOST_TIMEOUT),
                &format!("querying actor {}", actor_id),
            )
            .await?
        } else {
            // Check terminated snapshots first — fast, no ambiguity.
            let proc_id = actor_id.proc_addr();
            let mesh_agent_id = proc_id.actor_addr(PROC_AGENT_ACTOR_NAME);
            let terminated = query_child_introspect(
                cx,
                &mesh_agent_id,
                hyperactor::Addr::Actor(actor_id.clone()),
                hyperactor_config::global::get(crate::config::MESH_ADMIN_QUERY_CHILD_TIMEOUT),
                "querying terminated snapshot",
            )
            .await
            .ok()
            .filter(|r| {
                let p = crate::introspect::derive_properties(&r.attrs);
                !matches!(p, NodeProperties::Error { .. })
            });

            match terminated {
                Some(snapshot) => snapshot,
                None => {
                    // Not terminated — query the live actor.
                    query_introspect(
                        cx,
                        actor_id,
                        hyperactor::introspect::IntrospectView::Actor,
                        hyperactor_config::global::get(
                            crate::config::MESH_ADMIN_RESOLVE_ACTOR_TIMEOUT,
                        ),
                        &format!("querying actor {}", actor_id),
                    )
                    .await?
                }
            }
        };
        let mut payload = to_node_payload(result);

        if self.is_standalone_proc_actor(actor_id) {
            payload.parent = Some(crate::introspect::NodeRef::Proc(actor_id.proc_addr()));
            return Ok(payload);
        }

        let proc_id = actor_id.proc_addr();
        match &payload.properties {
            NodeProperties::Proc { .. } => {
                if let Some(agent) = self.owning_host(cx, &proc_id).await? {
                    payload.parent =
                        Some(crate::introspect::NodeRef::Host(agent.actor_addr().clone()));
                }
            }
            _ => {
                payload.parent = Some(crate::introspect::NodeRef::Proc(proc_id.clone()));
            }
        }

        Ok(payload)
    }
}

/// Build the Axum router for the mesh admin HTTP server.
///
/// Routes:
/// - `GET /v1/schema` — JSON Schema (Draft 2020-12) for `NodePayload`.
/// - `GET /v1/schema/error` — JSON Schema for `ApiErrorEnvelope`.
/// - `GET /v1/openapi.json` — OpenAPI 3.1 spec (embeds JSON Schemas).
/// - `GET /v1/tree` — ASCII topology dump.
/// - `POST /v1/query` — proxy SQL query to the dashboard server.
/// - `GET /v1/pyspy/{*proc_reference}` — py-spy stack dump for a proc.
/// - `POST /v1/pyspy_dump/{*proc_reference}` — py-spy dump + store in Datafusion.
/// - `POST /v1/pyspy_profile_svg/{*proc_reference}` — py-spy profile → SVG flamegraph.
/// - `GET /v1/config/{*proc_reference}` — config snapshot for a proc.
/// - `GET /v1/admin` — admin self-identification (`AdminInfo`).
/// - `GET /v1/{*reference}` — JSON `NodePayload` for a single reference.
/// - `GET /SKILL.md` — agent-facing API documentation (markdown).
fn create_mesh_admin_router(bridge_state: Arc<BridgeState>) -> Router {
    Router::new()
        .route("/SKILL.md", get(serve_skill_md))
        // Literal paths matched by specificity before wildcard (SC-5).
        .route("/v1/admin", get(serve_admin_info))
        .route("/v1/schema", get(serve_schema))
        .route("/v1/schema/admin", get(serve_admin_schema))
        .route("/v1/schema/error", get(serve_error_schema))
        .route("/v1/openapi.json", get(serve_openapi))
        .route("/v1/tree", get(tree_dump))
        .route("/v1/query", post(query_proxy))
        .route("/v1/pyspy/{*proc_reference}", get(pyspy_bridge))
        .route(
            "/v1/pyspy_dump/{*proc_reference}",
            post(pyspy_dump_and_store),
        )
        .route(
            "/v1/pyspy_profile_svg/{*proc_reference}",
            post(pyspy_profile_svg),
        )
        .route("/v1/config/{*proc_reference}", get(config_bridge))
        .route("/v1/{*reference}", get(resolve_reference_bridge))
        .with_state(bridge_state)
}

/// Raw markdown template for the SKILL.md API document.
const SKILL_MD_TEMPLATE: &str = include_str!("mesh_admin_skill.md");

/// Extract base URL from request headers.
///
/// Defaults to `https` when `x-forwarded-proto` is absent — the
/// admin server uses TLS in production, so `http` is the wrong
/// default for direct connections.
fn extract_base_url(headers: &axum::http::HeaderMap) -> String {
    let host = headers
        .get(axum::http::header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost");
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("https");
    format!("{scheme}://{host}")
}

/// Self-identification endpoint: returns `AdminInfo` (AI-1..AI-3;
/// AI-4 is a constructor guarantee of `AdminInfo::new()`).
async fn serve_admin_info(
    State(state): State<Arc<BridgeState>>,
) -> axum::response::Json<AdminInfo> {
    axum::response::Json(state.admin_info.clone())
}

/// JSON Schema for `AdminInfo`.
async fn serve_admin_schema() -> Result<axum::response::Json<serde_json::Value>, ApiError> {
    Ok(axum::response::Json(schema_with_id::<AdminInfo>(
        "https://monarch.meta.com/schemas/v1/admin_info",
    )?))
}

/// Serves the self-describing API document with the base URL
/// interpolated so examples are copy-pasteable.
async fn serve_skill_md(headers: axum::http::HeaderMap) -> impl axum::response::IntoResponse {
    let base = extract_base_url(&headers);
    let body = SKILL_MD_TEMPLATE.replace("{base}", &base);
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/markdown; charset=utf-8",
        )],
        body,
    )
}

/// Build a JSON Schema value with a `$id` field.
fn schema_with_id<T: schemars::JsonSchema>(id: &str) -> Result<serde_json::Value, ApiError> {
    let schema = schemars::schema_for!(T);
    let mut value = serde_json::to_value(schema).map_err(|e| ApiError {
        code: "internal_error".to_string(),
        message: format!("failed to serialize schema: {e}"),
        details: None,
    })?;
    if let Some(obj) = value.as_object_mut() {
        obj.insert("$id".into(), serde_json::Value::String(id.into()));
    }
    Ok(value)
}

/// JSON Schema for the `NodePayload` response type.
async fn serve_schema() -> Result<axum::response::Json<serde_json::Value>, ApiError> {
    Ok(axum::response::Json(schema_with_id::<NodePayloadDto>(
        "https://monarch.meta.com/schemas/v1/node_payload",
    )?))
}

/// JSON Schema for the `ApiErrorEnvelope` error response.
async fn serve_error_schema() -> Result<axum::response::Json<serde_json::Value>, ApiError> {
    Ok(axum::response::Json(schema_with_id::<ApiErrorEnvelope>(
        "https://monarch.meta.com/schemas/v1/error",
    )?))
}

/// Hoist `$defs` from a schemars-generated schema into a shared
/// map and rewrite internal `$ref` pointers from `#/$defs/X` to
/// `#/components/schemas/X` so OpenAPI tools can resolve them.
fn hoist_defs(
    schema: &mut serde_json::Value,
    shared: &mut serde_json::Map<String, serde_json::Value>,
) {
    if let Some(obj) = schema.as_object_mut() {
        if let Some(defs) = obj.remove("$defs")
            && let Some(defs_map) = defs.as_object()
        {
            for (k, v) in defs_map {
                shared.insert(k.clone(), v.clone());
            }
        }
        // Also remove $schema from embedded schemas — it's
        // only valid at the root of a JSON Schema document,
        // not inside an OpenAPI components/schemas entry.
        obj.remove("$schema");
    }
    rewrite_refs(schema);
}

/// Recursively rewrite `$ref: "#/$defs/X"` →
/// `$ref: "#/components/schemas/X"`.
fn rewrite_refs(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::String(r)) = map.get_mut("$ref")
                && r.starts_with("#/$defs/")
            {
                *r = r.replace("#/$defs/", "#/components/schemas/");
            }
            for v in map.values_mut() {
                rewrite_refs(v);
            }
        }
        serde_json::Value::Array(arr) => {
            for v in arr {
                rewrite_refs(v);
            }
        }
        _ => {}
    }
}

/// Build the OpenAPI 3.1 spec, embedding schemars-derived JSON
/// Schemas into `components/schemas`.
pub fn build_openapi_spec() -> serde_json::Value {
    let mut node_schema = serde_json::to_value(schemars::schema_for!(NodePayloadDto))
        .expect("NodePayload schema must be serializable");
    let mut error_schema = serde_json::to_value(schemars::schema_for!(ApiErrorEnvelope))
        .expect("ApiErrorEnvelope schema must be serializable");
    let mut pyspy_schema = serde_json::to_value(schemars::schema_for!(PySpyResult))
        .expect("PySpyResult schema must be serializable");
    let mut query_request_schema = serde_json::to_value(schemars::schema_for!(QueryRequest))
        .expect("QueryRequest schema must be serializable");
    let mut query_response_schema = serde_json::to_value(schemars::schema_for!(QueryResponse))
        .expect("QueryResponse schema must be serializable");
    let mut pyspy_dump_response_schema =
        serde_json::to_value(schemars::schema_for!(PyspyDumpAndStoreResponse))
            .expect("PyspyDumpAndStoreResponse schema must be serializable");
    let mut admin_info_schema = serde_json::to_value(schemars::schema_for!(AdminInfo))
        .expect("AdminInfo schema must be serializable");
    let mut profile_opts_schema = serde_json::to_value(schemars::schema_for!(PySpyProfileOpts))
        .expect("PySpyProfileOpts schema must be serializable");

    // Hoist $defs into a shared components/schemas map so
    // OpenAPI tools can resolve references.
    let mut shared_schemas = serde_json::Map::new();
    hoist_defs(&mut node_schema, &mut shared_schemas);
    hoist_defs(&mut error_schema, &mut shared_schemas);
    hoist_defs(&mut pyspy_schema, &mut shared_schemas);
    hoist_defs(&mut query_request_schema, &mut shared_schemas);
    hoist_defs(&mut query_response_schema, &mut shared_schemas);
    hoist_defs(&mut pyspy_dump_response_schema, &mut shared_schemas);
    hoist_defs(&mut admin_info_schema, &mut shared_schemas);
    hoist_defs(&mut profile_opts_schema, &mut shared_schemas);
    shared_schemas.insert("NodePayload".into(), node_schema);
    shared_schemas.insert("ApiErrorEnvelope".into(), error_schema);
    shared_schemas.insert("PySpyResult".into(), pyspy_schema);
    shared_schemas.insert("QueryRequest".into(), query_request_schema);
    shared_schemas.insert("QueryResponse".into(), query_response_schema);
    shared_schemas.insert(
        "PyspyDumpAndStoreResponse".into(),
        pyspy_dump_response_schema,
    );
    shared_schemas.insert("AdminInfo".into(), admin_info_schema);
    shared_schemas.insert("PySpyProfileOpts".into(), profile_opts_schema);

    // Rewrite any remaining $defs refs in the hoisted component schemas.
    for value in shared_schemas.values_mut() {
        rewrite_refs(value);
    }

    let error_response = |desc: &str| -> serde_json::Value {
        serde_json::json!({
            "description": desc,
            "content": {
                "application/json": {
                    "schema": { "$ref": "#/components/schemas/ApiErrorEnvelope" }
                }
            }
        })
    };

    let success_payload = serde_json::json!({
        "description": "Resolved NodePayload",
        "content": {
            "application/json": {
                "schema": { "$ref": "#/components/schemas/NodePayload" }
            }
        }
    });

    let mut spec = serde_json::json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Monarch Mesh Admin API",
            "version": "1.0.0",
            "description": "Address-walking introspection API for a Monarch actor mesh. See the Admin Gateway Pattern RFC."
        },
        "paths": {
            "/v1/root": {
                "get": {
                    "summary": "Fetch root node",
                    "operationId": "getRoot",
                    "responses": {
                        "200": success_payload,
                        "500": error_response("Internal error"),
                        "503": error_response("Service unavailable (at capacity, retry with backoff)"),
                        "504": error_response("Gateway timeout (downstream host unresponsive)")
                    }
                }
            },
            "/v1/{reference}": {
                "get": {
                    "summary": "Resolve a reference to a NodePayload",
                    "operationId": "resolveReference",
                    "parameters": [{
                        "name": "reference",
                        "in": "path",
                        "required": true,
                        "description": "URL-encoded opaque reference string",
                        "schema": { "type": "string" }
                    }],
                    "responses": {
                        "200": success_payload,
                        "400": error_response("Bad request (malformed reference)"),
                        "404": error_response("Address not found"),
                        "500": error_response("Internal error"),
                        "503": error_response("Service unavailable (at capacity, retry with backoff)"),
                        "504": error_response("Gateway timeout (downstream host unresponsive)")
                    }
                }
            },
            "/v1/schema": {
                "get": {
                    "summary": "JSON Schema for NodePayload (Draft 2020-12)",
                    "operationId": "getSchema",
                    "responses": {
                        "200": {
                            "description": "JSON Schema document",
                            "content": { "application/json": {} }
                        }
                    }
                }
            },
            "/v1/schema/error": {
                "get": {
                    "summary": "JSON Schema for ApiErrorEnvelope (Draft 2020-12)",
                    "operationId": "getErrorSchema",
                    "responses": {
                        "200": {
                            "description": "JSON Schema document",
                            "content": { "application/json": {} }
                        }
                    }
                }
            },
            "/v1/admin": {
                "get": {
                    "summary": "Admin self-identification (placement, identity, URL)",
                    "operationId": "getAdminInfo",
                    "description": "Returns the admin actor's identity, proc placement, hostname, and URL. Used for placement verification and operational discovery.",
                    "responses": {
                        "200": {
                            "description": "AdminInfo — admin actor placement metadata",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/AdminInfo" }
                                }
                            }
                        }
                    }
                }
            },
            "/v1/tree": {
                "get": {
                    "summary": "ASCII topology dump (debug)",
                    "operationId": "getTree",
                    "responses": {
                        "200": {
                            "description": "Human-readable topology tree",
                            "content": { "text/plain": {} }
                        }
                    }
                }
            },
            "/v1/config/{proc_reference}": {
                "get": {
                    "summary": "Config snapshot for a proc",
                    "operationId": "getConfig",
                    "description": "Returns the effective CONFIG-marked configuration entries from the target process. Routes to ProcAgent (worker procs) or HostAgent (service proc).",
                    "parameters": [{
                        "name": "proc_reference",
                        "in": "path",
                        "required": true,
                        "description": "URL-encoded proc reference (ProcAddr)",
                        "schema": { "type": "string" }
                    }],
                    "responses": {
                        "200": {
                            "description": "ConfigDumpResult — sorted list of config entries",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {
                                            "entries": {
                                                "type": "array",
                                                "items": {
                                                    "type": "object",
                                                    "properties": {
                                                        "name": { "type": "string" },
                                                        "value": { "type": "string" },
                                                        "default_value": { "type": ["string", "null"] },
                                                        "source": { "type": "string" },
                                                        "changed_from_default": { "type": "boolean" },
                                                        "env_var": { "type": ["string", "null"] }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        },
                        "404": error_response("Proc not found or handler not reachable"),
                        "500": error_response("Internal error"),
                        "504": error_response("Gateway timeout")
                    }
                }
            },
            "/v1/pyspy/{proc_reference}": {
                "get": {
                    "summary": "Py-spy stack dump for a proc",
                    "operationId": "getPyspy",
                    "description": "Runs py-spy against the target process and returns structured stack traces. Routes to ProcAgent (worker procs) or HostAgent (service proc).",
                    "parameters": [{
                        "name": "proc_reference",
                        "in": "path",
                        "required": true,
                        "description": "URL-encoded proc reference (ProcAddr)",
                        "schema": { "type": "string" }
                    }],
                    "responses": {
                        "200": {
                            "description": "PySpyResult — one of Ok, BinaryNotFound, or Failed",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/PySpyResult" }
                                }
                            }
                        },
                        "400": error_response("Bad request (malformed proc reference)"),
                        "404": error_response("Proc not found or handler not reachable"),
                        "500": error_response("Internal error"),
                        "504": error_response("Gateway timeout")
                    }
                }
            },
            "/v1/query": {
                "post": {
                    "summary": "Proxy SQL query to the telemetry dashboard",
                    "operationId": "queryProxy",
                    "description": "Forwards a SQL query to the Monarch dashboard's DataFusion engine. Requires telemetry_url to be configured.",
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/QueryRequest" }
                            }
                        }
                    },
                    "responses": {
                        "200": {
                            "description": "Query results",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/QueryResponse" }
                                }
                            }
                        },
                        "400": error_response("Bad request (invalid SQL or missing sql field)"),
                        "404": error_response("Dashboard not configured"),
                        "500": error_response("Internal error"),
                        "504": error_response("Gateway timeout")
                    }
                }
            },
            "/v1/pyspy_dump/{proc_reference}": {
                "post": {
                    "summary": "Trigger py-spy dump and store in telemetry",
                    "operationId": "pyspyDumpAndStore",
                    "description": "Runs py-spy against the target process, stores a successful result in the dashboard's DataFusion pyspy tables, and returns the dump_id. Failed captures return an error without a dump_id.",
                    "parameters": [{
                        "name": "proc_reference",
                        "in": "path",
                        "required": true,
                        "description": "URL-encoded proc reference (ProcAddr)",
                        "schema": { "type": "string" }
                    }],
                    "responses": {
                        "200": {
                            "description": "Dump stored successfully",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/PyspyDumpAndStoreResponse" }
                                }
                            }
                        },
                        "400": error_response("Bad request (malformed proc reference)"),
                        "404": error_response("Proc or dashboard not found"),
                        "500": error_response("Capture, storage, or internal error"),
                        "503": error_response("py-spy binary unavailable"),
                        "504": error_response("Gateway timeout")
                    }
                }
            }
        },
        "components": {
            "schemas": serde_json::Value::Object(shared_schemas)
        }
    });

    // Insert paths outside the json! macro to avoid hitting the
    // serde_json recursion limit.
    if let Some(paths) = spec.pointer_mut("/paths").and_then(|v| v.as_object_mut()) {
        paths.insert(
            "/v1/schema/admin".into(),
            serde_json::json!({
                "get": {
                    "summary": "JSON Schema for AdminInfo (Draft 2020-12)",
                    "operationId": "getAdminSchema",
                    "responses": {
                        "200": {
                            "description": "JSON Schema document",
                            "content": { "application/json": {} }
                        }
                    }
                }
            }),
        );
        paths.insert(
            "/v1/pyspy_profile_svg/{proc_reference}".into(),
            serde_json::json!({
                "post": {
                    "summary": "Profile a proc and return SVG flamegraph",
                    "operationId": "pyspyProfileSvg",
                    "description": "Runs py-spy record against the target process for the requested duration and returns an SVG flamegraph. Timeout scales with duration_s.",
                    "parameters": [{
                        "name": "proc_reference",
                        "in": "path",
                        "required": true,
                        "description": "URL-encoded proc reference (ProcAddr)",
                        "schema": { "type": "string" }
                    }],
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/PySpyProfileOpts" }
                            }
                        }
                    },
                    "responses": {
                        "200": {
                            "description": "SVG flamegraph",
                            "content": { "image/svg+xml": {} }
                        },
                        "400": error_response("Bad request (invalid duration/rate or malformed proc reference)"),
                        "404": error_response("Proc not found or handler not reachable"),
                        "500": error_response("Internal error (profile failed or SVG generation failed)"),
                        "503": error_response("Service unavailable (py-spy not available on target host)"),
                        "504": error_response("Gateway timeout (subprocess timed out)")
                    }
                }
            }),
        );
    }

    spec
}

/// OpenAPI 3.1 spec for the mesh admin API.
async fn serve_openapi() -> Result<axum::response::Json<serde_json::Value>, ApiError> {
    Ok(axum::response::Json(build_openapi_spec()))
}

/// Validate and parse a raw proc reference path segment into a
/// decoded reference string and `ProcAddr`. Extracted for testability.
fn parse_proc_reference(raw: &str) -> Result<(String, ProcAddr), ApiError> {
    let trimmed = raw.trim_start_matches('/');
    if trimmed.is_empty() {
        return Err(ApiError::bad_request("empty proc reference", None));
    }
    let decoded = urlencoding::decode(trimmed)
        .map(|cow| cow.into_owned())
        .map_err(|_| {
            ApiError::bad_request(
                "malformed percent-encoding: decoded bytes are not valid UTF-8",
                None,
            )
        })?;
    let proc_id: ProcAddr = decoded
        .parse()
        .map_err(|e| ApiError::bad_request(format!("invalid proc reference: {}", e), None))?;
    Ok((decoded, proc_id))
}

/// Probe whether an actor is reachable by sending a lightweight
/// introspect query bounded by `MESH_ADMIN_QUERY_CHILD_TIMEOUT`.
///
/// Returns `Ok(true)` if the actor responds, `Ok(false)` if the
/// actor is absent or unresponsive (timeout / recv error).
async fn probe_actor(
    cx: &Instance<()>,
    agent_id: &hyperactor::ActorAddr,
) -> Result<bool, ApiError> {
    let port = agent_id.introspect_port();
    let (handle, rx) = open_once_port::<IntrospectResult>(cx);
    port.post(
        cx,
        IntrospectMessage::Query {
            view: IntrospectView::Entity,
            reply: handle.bind(),
        },
    );

    let timeout = hyperactor_config::global::get(crate::config::MESH_ADMIN_QUERY_CHILD_TIMEOUT);
    match tokio::time::timeout(timeout, rx.recv()).await {
        Ok(Ok(_)) => Ok(true),
        Ok(Err(e)) => {
            tracing::debug!(
                name = "pyspy_probe_recv_failed",
                %agent_id,
                error = %e,
            );
            Ok(false)
        }
        Err(_elapsed) => {
            tracing::debug!(
                name = "pyspy_probe_timeout",
                %agent_id,
            );
            Ok(false)
        }
    }
}

/// Core py-spy dump logic shared by `pyspy_bridge` and
/// `pyspy_dump_and_store`.
///
/// Typed proc-handler target. Private to this module. The single
/// minting point is `route_proc_handler` via `ActorRef::attest`.
/// After minting, all sends go through typed `ActorRef::send`.
enum ResolvedProcHandler {
    Host(ActorRef<HostAgent>),
    Proc(ActorRef<ProcAgent>),
}

impl ResolvedProcHandler {
    fn agent_id(&self) -> hyperactor::ActorAddr {
        match self {
            Self::Host(r) => r.actor_addr().clone(),
            Self::Proc(r) => r.actor_addr().clone(),
        }
    }

    async fn pyspy_dump(
        &self,
        cx: &impl hyperactor::context::Actor,
        opts: PySpyOpts,
        timeout: std::time::Duration,
    ) -> Result<PySpyResult, ApiError> {
        let (reply_handle, reply_rx) = open_once_port::<PySpyResult>(cx);
        let mut reply_ref = reply_handle.bind();
        reply_ref.return_undeliverable(false);
        let msg = PySpyDump {
            opts,
            result: reply_ref,
        };
        match self {
            Self::Host(r) => r.post(cx, msg),
            Self::Proc(r) => r.post(cx, msg),
        };
        tokio::time::timeout(timeout, reply_rx.recv())
            .await
            .map_err(|_| ApiError {
                code: "gateway_timeout".to_string(),
                message: "timed out waiting for py-spy dump".to_string(),
                details: None,
            })?
            .map_err(|e| ApiError {
                code: "internal_error".to_string(),
                message: format!("failed to receive PySpyResult: {}", e),
                details: None,
            })
    }

    async fn pyspy_profile(
        &self,
        cx: &impl hyperactor::context::Actor,
        request: ValidatedProfileRequest,
        timeout: std::time::Duration,
    ) -> Result<PySpyProfileResult, ApiError> {
        let (reply_handle, reply_rx) = open_once_port::<PySpyProfileResult>(cx);
        let mut reply_ref = reply_handle.bind();
        reply_ref.return_undeliverable(false);
        let msg = PySpyProfile {
            request,
            result: reply_ref,
        };
        match self {
            Self::Host(r) => r.post(cx, msg),
            Self::Proc(r) => r.post(cx, msg),
        };
        tokio::time::timeout(timeout, reply_rx.recv())
            .await
            .map_err(|_| ApiError {
                code: "gateway_timeout".to_string(),
                message: "timed out waiting for py-spy profile".to_string(),
                details: None,
            })?
            .map_err(|e| ApiError {
                code: "internal_error".to_string(),
                message: format!("failed to receive PySpyProfileResult: {}", e),
                details: None,
            })
    }

    async fn config_dump(
        &self,
        cx: &impl hyperactor::context::Actor,
        timeout: std::time::Duration,
    ) -> Result<ConfigDumpResult, ApiError> {
        let (reply_handle, reply_rx) = open_once_port::<ConfigDumpResult>(cx);
        let mut reply_ref = reply_handle.bind();
        reply_ref.return_undeliverable(false);
        let msg = ConfigDump { result: reply_ref };
        match self {
            Self::Host(r) => r.post(cx, msg),
            Self::Proc(r) => r.post(cx, msg),
        };
        tokio::time::timeout(timeout, reply_rx.recv())
            .await
            .map_err(|_| ApiError {
                code: "gateway_timeout".to_string(),
                message: "timed out waiting for config dump".to_string(),
                details: None,
            })?
            .map_err(|e| ApiError {
                code: "internal_error".to_string(),
                message: format!("failed to receive ConfigDumpResult: {}", e),
                details: None,
            })
    }
}

/// A host the admin lists.
#[derive(Debug, Clone)]
struct HostEntry {
    agent: ActorRef<HostAgent>,
    /// The local process that runs the host, for a host added by
    /// `MeshAdminMessage::AddHosts`. The host is dropped once this
    /// process exits. `None` for a configured host, which is never
    /// dropped.
    owner: Option<ProcessIdentity>,
}

/// A process on this machine, identified so that a reused pid is not
/// mistaken for it. On Linux the identity includes the process start
/// time from `/proc`; elsewhere it is the pid alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProcessIdentity {
    pid: u32,
    start_time: Option<u64>,
}

impl ProcessIdentity {
    fn of(pid: u32) -> Self {
        Self {
            pid,
            start_time: proc_stat(pid).map(|(_, start_time)| start_time),
        }
    }

    /// Whether the process still runs. An exited process that its
    /// parent has not reaped yet (a zombie) counts as exited.
    #[cfg(target_os = "linux")]
    fn is_alive(&self) -> bool {
        match proc_stat(self.pid) {
            Some((state, start_time)) => {
                !matches!(state, 'Z' | 'X') && Some(start_time) == self.start_time
            }
            None => false,
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn is_alive(&self) -> bool {
        // SAFETY: signal 0 sends nothing; it only checks that the pid exists.
        let rc = unsafe { libc::kill(self.pid as libc::pid_t, 0) };
        rc == 0 || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
}

/// The state and start time of `pid`, read from `/proc/<pid>/stat`
/// (fields 3 and 22). `None` if the process does not exist or `/proc`
/// is unavailable.
fn proc_stat(pid: u32) -> Option<(char, u64)> {
    // `/proc` is served from kernel memory, so this read does not block on disk.
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command name (field 2) is parenthesized and may contain spaces.
    let mut fields = stat.get(stat.rfind(')')? + 1..)?.split_whitespace();
    let state = fields.next()?.chars().next()?;
    let start_time = fields.nth(18)?.parse().ok()?;
    Some((state, start_time))
}

/// Parse + route + attest. No probe. The single `ActorRef::attest`
/// minting point. Used by `config_bridge` which intentionally skips
/// the probe (CFG-4).
fn route_proc_handler(
    host_agents: &HashSet<ActorId>,
    raw_proc_reference: &str,
) -> Result<ResolvedProcHandler, ApiError> {
    let (_proc_reference, proc_id) = parse_proc_reference(raw_proc_reference)?;
    let host_agent_id = proc_id.actor_addr(HOST_MESH_AGENT_ACTOR_NAME);
    if host_agents.contains(host_agent_id.id()) {
        return Ok(ResolvedProcHandler::Host(ActorRef::attest(host_agent_id)));
    }

    let proc_agent_id = proc_id.actor_addr(PROC_AGENT_ACTOR_NAME);
    Ok(ResolvedProcHandler::Proc(ActorRef::attest(proc_agent_id)))
}

/// Parse + route + attest + probe (PS-13).
async fn resolve_proc_handler(
    state: &BridgeState,
    raw_proc_reference: &str,
) -> Result<ResolvedProcHandler, ApiError> {
    let handler = route_proc_handler(&state.host_agents.read().unwrap(), raw_proc_reference)?;
    let cx = &state.bridge_cx;
    if !probe_actor(cx, &handler.agent_id()).await? {
        return Err(ApiError::not_found(
            format!(
                "proc does not have a reachable handler ({})",
                raw_proc_reference,
            ),
            None,
        ));
    }
    Ok(handler)
}

async fn do_pyspy_dump(
    state: &BridgeState,
    raw_proc_reference: &str,
) -> Result<PySpyResult, ApiError> {
    let handler = resolve_proc_handler(state, raw_proc_reference).await?;
    let timeout = hyperactor_config::global::get(crate::config::MESH_ADMIN_PYSPY_BRIDGE_TIMEOUT);
    handler
        .pyspy_dump(
            &state.bridge_cx,
            PySpyOpts {
                threads: false,
                native: true,
                native_all: true,
                nonblocking: false,
            },
            timeout,
        )
        .await
}

/// HTTP bridge for py-spy stack dump requests.
///
/// Parses the proc reference, routes to the appropriate actor
/// (ProcAgent on worker procs, HostAgent on the service proc),
/// probes for reachability, and sends `PySpyDump` directly.
/// See PS-12, PS-13 in `introspect` module doc.
async fn pyspy_bridge(
    State(state): State<Arc<BridgeState>>,
    AxumPath(proc_reference): AxumPath<String>,
) -> Result<Json<PySpyResult>, ApiError> {
    Ok(Json(do_pyspy_dump(&state, &proc_reference).await?))
}

async fn do_pyspy_profile(
    state: &BridgeState,
    raw_proc_reference: &str,
    opts: PySpyProfileOpts,
) -> Result<PySpyProfileResult, ApiError> {
    let max_duration =
        hyperactor_config::global::get(crate::config::MESH_ADMIN_PYSPY_MAX_PROFILE_DURATION);
    let request = ValidatedProfileRequest::try_new(&opts, max_duration)
        .map_err(|msg| ApiError::bad_request(msg, None))?;
    let bridge_timeout = request.bridge_timeout();
    let handler = resolve_proc_handler(state, raw_proc_reference).await?;
    handler
        .pyspy_profile(&state.bridge_cx, request, bridge_timeout)
        .await
}

/// HTTP bridge for py-spy profile SVG requests.
///
/// Accepts `PySpyProfileOpts` as JSON POST body, profiles the target
/// process, and returns raw SVG.
async fn pyspy_profile_svg(
    State(state): State<Arc<BridgeState>>,
    AxumPath(proc_reference): AxumPath<String>,
    Json(opts): Json<PySpyProfileOpts>,
) -> Result<axum::response::Response, ApiError> {
    let result = do_pyspy_profile(&state, &proc_reference, opts).await?;
    match result {
        PySpyProfileResult::Ok { svg, .. } => Ok(axum::response::Response::builder()
            .header("content-type", "image/svg+xml")
            .body(axum::body::Body::from(svg))
            .unwrap()),
        PySpyProfileResult::BinaryNotFound { searched } => Err(ApiError {
            code: "service_unavailable".to_string(),
            message: format!(
                "py-spy not available on target host; searched: {}",
                searched.join(", ")
            ),
            details: None,
        }),
        PySpyProfileResult::TimedOut {
            timeout_s, stderr, ..
        } => Err(ApiError {
            code: "gateway_timeout".to_string(),
            message: format!(
                "py-spy record subprocess timed out after {}s: {}",
                timeout_s,
                stderr.trim()
            ),
            details: None,
        }),
        PySpyProfileResult::ExitFailure { stderr, .. } => Err(ApiError {
            code: "profile_failed".to_string(),
            message: stderr,
            details: None,
        }),
        PySpyProfileResult::OutputMissing { pid, binary } => Err(ApiError {
            code: "profile_output_unusable".to_string(),
            message: format!("py-spy exited 0 but SVG file is missing (pid {pid}, {binary})"),
            details: None,
        }),
        PySpyProfileResult::OutputEmpty { pid, binary } => Err(ApiError {
            code: "profile_output_unusable".to_string(),
            message: format!("py-spy exited 0 but SVG output is empty (pid {pid}, {binary})"),
            details: None,
        }),
        PySpyProfileResult::OutputReadFailure { error, .. } => Err(ApiError {
            code: "internal_error".to_string(),
            message: format!("failed to read SVG output: {error}"),
            details: None,
        }),
        PySpyProfileResult::WorkerSpawnFailure { error } => Err(ApiError {
            code: "internal_error".to_string(),
            message: format!("failed to spawn profile worker actor: {error}"),
            details: None,
        }),
        PySpyProfileResult::SubprocessSpawnFailure { error, .. } => Err(ApiError {
            code: "internal_error".to_string(),
            message: format!("failed to execute py-spy: {error}"),
            details: None,
        }),
        PySpyProfileResult::WaitFailure { error, .. } => Err(ApiError {
            code: "internal_error".to_string(),
            message: format!("failed to wait for child: {error}"),
            details: None,
        }),
        PySpyProfileResult::TempDirFailure { error, .. } => Err(ApiError {
            code: "internal_error".to_string(),
            message: format!("failed to create temp dir: {error}"),
            details: None,
        }),
    }
}

/// Request body for `POST /v1/query`.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct QueryRequest {
    /// SQL query string.
    pub sql: String,
}

/// Response body from `POST /v1/query`.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct QueryResponse {
    /// Query result rows.
    pub rows: serde_json::Value,
}

/// Request body sent to the dashboard's `/api/pyspy_dump` endpoint.
#[derive(Debug, Serialize)]
struct StorePyspyDumpRequest {
    dump_id: String,
    proc_ref: String,
    pyspy_result_json: String,
}

/// Response body from `POST /v1/pyspy_dump/{*proc_reference}`.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PyspyDumpAndStoreResponse {
    /// Unique identifier for the stored dump.
    pub dump_id: String,
}

fn serialize_storable_pyspy_result(pyspy_result: &PySpyResult) -> Result<String, ApiError> {
    match pyspy_result {
        PySpyResult::Ok { .. } => serde_json::to_string(pyspy_result).map_err(|e| ApiError {
            code: "internal_error".to_string(),
            message: format!("failed to serialize PySpyResult: {}", e),
            details: None,
        }),
        PySpyResult::BinaryNotFound { searched } => Err(ApiError {
            code: "service_unavailable".to_string(),
            message: format!(
                "py-spy not available on target host; searched: {}",
                searched.join(", ")
            ),
            details: None,
        }),
        PySpyResult::Failed {
            pid,
            binary,
            exit_code,
            stderr,
        } => {
            let exit_code =
                exit_code.map_or_else(|| "unknown".to_string(), |code| code.to_string());
            let stderr = stderr.trim();
            let message = if stderr.is_empty() {
                format!("py-spy dump failed for pid {pid} using {binary} (exit code {exit_code})")
            } else {
                format!(
                    "py-spy dump failed for pid {pid} using {binary} (exit code {exit_code}): {stderr}"
                )
            };
            Err(ApiError {
                code: "pyspy_failed".to_string(),
                message,
                details: None,
            })
        }
    }
}

/// Resolve the telemetry URL from bridge state, returning an
/// `ApiError` if not configured.
fn require_telemetry_url(state: &BridgeState) -> Result<&str, ApiError> {
    state.telemetry_url.as_deref().ok_or_else(|| {
        ApiError::not_found("dashboard not configured (no telemetry_url provided)", None)
    })
}

/// Proxy SQL queries to the Monarch dashboard's `/api/query`
/// endpoint.
///
/// Requires `telemetry_url` to be set. The request body must
/// contain a `sql` field. The dashboard response rows are returned
/// verbatim.
async fn query_proxy(
    State(state): State<Arc<BridgeState>>,
    axum::Json(body): axum::Json<QueryRequest>,
) -> Result<axum::Json<QueryResponse>, ApiError> {
    let telemetry_url = require_telemetry_url(&state)?;

    let resp = state
        .http_client
        .post(format!("{}/api/query", telemetry_url))
        .json(&body)
        .send()
        .await
        .map_err(|e| ApiError {
            code: "proxy_error".to_string(),
            message: format!("failed to proxy query to dashboard: {}", e),
            details: None,
        })?;

    let status = resp.status();
    let resp_body = resp.bytes().await.map_err(|e| ApiError {
        code: "proxy_error".to_string(),
        message: format!("failed to read dashboard response: {}", e),
        details: None,
    })?;

    if !status.is_success() {
        // Try to extract error message from dashboard response.
        let msg = serde_json::from_slice::<serde_json::Value>(&resp_body)
            .ok()
            .and_then(|v| v.get("error")?.as_str().map(String::from))
            .unwrap_or_else(|| format!("dashboard returned HTTP {status}"));
        let code = if status.is_client_error() {
            "bad_request"
        } else {
            "proxy_error"
        };
        return Err(ApiError {
            code: code.to_string(),
            message: msg,
            details: None,
        });
    }

    let result: QueryResponse = serde_json::from_slice(&resp_body).map_err(|e| ApiError {
        code: "proxy_error".to_string(),
        message: format!("failed to parse dashboard response: {}", e),
        details: None,
    })?;

    Ok(axum::Json(result))
}

/// Trigger a py-spy dump and store the result in the dashboard's
/// DataFusion pyspy tables.
///
/// 1. Performs a py-spy dump via `do_pyspy_dump` (same as
///    `pyspy_bridge`).
/// 2. Rejects unsuccessful captures without generating a dump id.
/// 3. POSTs the serialized successful result to the dashboard's
///    `/api/pyspy_dump` endpoint for persistent storage.
/// 4. Returns the generated dump id.
async fn pyspy_dump_and_store(
    State(state): State<Arc<BridgeState>>,
    AxumPath(proc_reference): AxumPath<String>,
) -> Result<axum::Json<PyspyDumpAndStoreResponse>, ApiError> {
    let telemetry_url = require_telemetry_url(&state)?;
    let pyspy_result = do_pyspy_dump(&state, &proc_reference).await?;

    let pyspy_json = serialize_storable_pyspy_result(&pyspy_result)?;
    let dump_id = uuid::Uuid::new_v4().to_string();

    let store_body = StorePyspyDumpRequest {
        dump_id: dump_id.clone(),
        proc_ref: proc_reference,
        pyspy_result_json: pyspy_json,
    };

    let store_resp = state
        .http_client
        .post(format!("{}/api/pyspy_dump", telemetry_url))
        .json(&store_body)
        .send()
        .await
        .map_err(|e| ApiError {
            code: "proxy_error".to_string(),
            message: format!("failed to store pyspy dump in dashboard: {}", e),
            details: None,
        })?;

    if !store_resp.status().is_success() {
        return Err(ApiError {
            code: "proxy_error".to_string(),
            message: format!(
                "dashboard rejected pyspy dump store: HTTP {}",
                store_resp.status()
            ),
            details: None,
        });
    }

    Ok(axum::Json(PyspyDumpAndStoreResponse { dump_id }))
}

/// HTTP bridge for config dump requests.
///
/// Config dump bridge. No preflight probe — the send + bridge
/// timeout handles both absent and busy actors correctly (CFG-4).
async fn config_bridge(
    State(state): State<Arc<BridgeState>>,
    AxumPath(proc_reference): AxumPath<String>,
) -> Result<Json<ConfigDumpResult>, ApiError> {
    let handler = route_proc_handler(&state.host_agents.read().unwrap(), &proc_reference)?;
    let timeout =
        hyperactor_config::global::get(crate::config::MESH_ADMIN_CONFIG_DUMP_BRIDGE_TIMEOUT);
    let result = handler.config_dump(&state.bridge_cx, timeout).await?;
    Ok(Json(result))
}

/// Resolve an opaque reference string to a `NodePayload` via the
/// actor-based resolver.
///
/// Implements `GET /v1/{*reference}` for the reference-walking client
/// (e.g. the TUI):
/// - Decodes the wildcard path segment into the original reference
///   string (Axum does not percent-decode `{*reference}` captures).
/// - Sends `ResolveReferenceMessage::Resolve` to `MeshAdminAgent` and
///   awaits the reply.
/// - Maps resolver failures into appropriate `ApiError`s
///   (`bad_request`, `not_found`, `gateway_timeout`, or
///   `internal_error`).
async fn resolve_reference_bridge(
    State(state): State<Arc<BridgeState>>,
    AxumPath(reference): AxumPath<String>,
) -> Result<Json<NodePayloadDto>, ApiError> {
    // Axum's wildcard may include a leading slash; strip it.
    let reference = reference.trim_start_matches('/');
    if reference.is_empty() {
        return Err(ApiError::bad_request("empty reference", None));
    }
    let reference = urlencoding::decode(reference)
        .map(|cow| cow.into_owned())
        .map_err(|_| {
            ApiError::bad_request(
                "malformed percent-encoding: decoded bytes are not valid UTF-8",
                None,
            )
        })?;

    // Limit concurrent resolves to avoid starving user workloads
    // that share this tokio runtime.
    let _permit = state.resolve_semaphore.try_acquire().map_err(|_| {
        tracing::warn!("mesh admin: rejecting resolve request (503): too many concurrent requests");
        ApiError {
            code: "service_unavailable".to_string(),
            message: "too many concurrent introspection requests".to_string(),
            details: None,
        }
    })?;

    let cx = &state.bridge_cx;
    let resolve_start = std::time::Instant::now();
    let response = tokio::time::timeout(
        hyperactor_config::global::get(crate::config::MESH_ADMIN_SINGLE_HOST_TIMEOUT),
        state.admin_ref.resolve(cx, reference.clone()),
    )
    .await
    .map_err(|_| {
        tracing::warn!(
            reference = %reference,
            elapsed_ms = resolve_start.elapsed().as_millis() as u64,
            "mesh admin: resolve timed out (gateway_timeout)",
        );
        ApiError {
            code: "gateway_timeout".to_string(),
            message: "timed out resolving reference".to_string(),
            details: None,
        }
    })?
    .map_err(|e| ApiError {
        code: "internal_error".to_string(),
        message: format!("failed to resolve reference: {}", e),
        details: None,
    })?;

    match response.0 {
        Ok(payload) => Ok(Json(NodePayloadDto::from(payload))),
        Err(error) => Err(ApiError::not_found(error, None)),
    }
}

// TODO: MESH_ADMIN_TREE_TIMEOUT is applied per-call, not as a total
// budget. On a mesh with N hosts and M procs, the worst case is
// N*(1+M) sequential calls each up to 10s. This should use a single
// deadline for the entire walk.
/// `GET /v1/tree` — ASCII topology dump.
///
/// Walks the reference graph starting from `"root"`, resolving each
/// host and its proc children, and formats the result as a
/// human-readable ASCII tree suitable for quick `curl` inspection.
/// Each line includes a clickable URL for drilling into that node via
/// the reference API. Built on top of the same
/// `ResolveReferenceMessage` protocol used by the TUI.
///
/// Output format:
/// ```text
/// unix:@hash  ->  https://host:port/v1/...  (or http:// in OSS)
/// ├── service  ->  https://host:port/v1/...
/// │   ├── agent[0]  ->  https://host:port/v1/...
/// │   └── client[0]  ->  https://host:port/v1/...
/// ├── local  ->  https://host:port/v1/...
/// └── philosophers_0  ->  https://host:port/v1/...
///     ├── agent[0]  ->  https://host:port/v1/...
///     └── philosopher[0]  ->  https://host:port/v1/...
/// ```
async fn tree_dump(
    State(state): State<Arc<BridgeState>>,
    headers: axum::http::header::HeaderMap,
) -> Result<String, ApiError> {
    // Limit concurrent resolves to avoid starving user workloads.
    let _permit = state.resolve_semaphore.try_acquire().map_err(|_| {
        tracing::warn!(
            "mesh admin: rejecting tree_dump request (503): too many concurrent requests"
        );
        ApiError {
            code: "service_unavailable".to_string(),
            message: "too many concurrent introspection requests".to_string(),
            details: None,
        }
    })?;

    let cx = &state.bridge_cx;

    // Build base URL from the Host header for clickable links.
    let host = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost");
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("http");
    let base_url = format!("{}://{}", scheme, host);

    // Resolve root.
    let root_resp = tokio::time::timeout(
        hyperactor_config::global::get(crate::config::MESH_ADMIN_TREE_TIMEOUT),
        state.admin_ref.resolve(cx, "root".to_string()),
    )
    .await
    .map_err(|_| ApiError {
        code: "gateway_timeout".to_string(),
        message: "timed out resolving root".to_string(),
        details: None,
    })?
    .map_err(|e| ApiError {
        code: "internal_error".to_string(),
        message: format!("failed to resolve root: {}", e),
        details: None,
    })?;

    let root = root_resp.0.map_err(|e| ApiError {
        code: "internal_error".to_string(),
        message: e,
        details: None,
    })?;

    let mut output = String::new();

    // Resolve each root child. Hosts get the full host→proc→actor
    // subtree; non-host children (e.g. the root client actor) are
    // rendered as single leaf lines.
    for child_ref in &root.children {
        let child_ref_str = child_ref.to_string();
        let resp = tokio::time::timeout(
            hyperactor_config::global::get(crate::config::MESH_ADMIN_TREE_TIMEOUT),
            state.admin_ref.resolve(cx, child_ref_str.clone()),
        )
        .await;

        let payload = match resp {
            Ok(Ok(r)) => r.0.ok(),
            _ => None,
        };

        match payload {
            Some(node) if matches!(node.properties, NodeProperties::Host { .. }) => {
                let header = match &node.properties {
                    NodeProperties::Host { addr, .. } => addr.clone(),
                    _ => child_ref_str.clone(),
                };
                let host_url = format!("{}/v1/{}", base_url, urlencoding::encode(&child_ref_str));
                output.push_str(&format!("{}  ->  {}\n", header, host_url));

                let num_procs = node.children.len();
                for (i, proc_ref) in node.children.iter().enumerate() {
                    let proc_ref_str = proc_ref.to_string();
                    let is_last_proc = i == num_procs - 1;
                    let proc_connector = if is_last_proc {
                        "└── "
                    } else {
                        "├── "
                    };
                    let proc_name = derive_tree_label(proc_ref);
                    let proc_url =
                        format!("{}/v1/{}", base_url, urlencoding::encode(&proc_ref_str));
                    output.push_str(&format!(
                        "{}{}  ->  {}\n",
                        proc_connector, proc_name, proc_url
                    ));

                    let proc_resp = tokio::time::timeout(
                        hyperactor_config::global::get(crate::config::MESH_ADMIN_TREE_TIMEOUT),
                        state.admin_ref.resolve(cx, proc_ref_str),
                    )
                    .await;
                    let proc_payload = match proc_resp {
                        Ok(Ok(r)) => r.0.ok(),
                        _ => None,
                    };
                    if let Some(proc_node) = proc_payload {
                        let num_actors = proc_node.children.len();
                        let child_prefix = if is_last_proc { "    " } else { "│   " };
                        for (j, actor_ref) in proc_node.children.iter().enumerate() {
                            let actor_ref_str = actor_ref.to_string();
                            let actor_connector = if j == num_actors - 1 {
                                "└── "
                            } else {
                                "├── "
                            };
                            let actor_label = derive_actor_label(actor_ref);
                            let actor_url =
                                format!("{}/v1/{}", base_url, urlencoding::encode(&actor_ref_str));
                            output.push_str(&format!(
                                "{}{}{}  ->  {}\n",
                                child_prefix, actor_connector, actor_label, actor_url
                            ));
                        }
                    }
                }
                output.push('\n');
            }
            Some(node) if matches!(node.properties, NodeProperties::Proc { .. }) => {
                let proc_name = match &node.properties {
                    NodeProperties::Proc { proc_name, .. } => proc_name.clone(),
                    _ => child_ref_str.clone(),
                };
                let proc_url = format!("{}/v1/{}", base_url, urlencoding::encode(&child_ref_str));
                output.push_str(&format!("{}  ->  {}\n", proc_name, proc_url));

                let num_actors = node.children.len();
                for (j, actor_ref) in node.children.iter().enumerate() {
                    let actor_ref_str = actor_ref.to_string();
                    let actor_connector = if j == num_actors - 1 {
                        "└── "
                    } else {
                        "├── "
                    };
                    let actor_label = derive_actor_label(actor_ref);
                    let actor_url =
                        format!("{}/v1/{}", base_url, urlencoding::encode(&actor_ref_str));
                    output.push_str(&format!(
                        "{}{}  ->  {}\n",
                        actor_connector, actor_label, actor_url
                    ));
                }
                output.push('\n');
            }
            Some(_node) => {
                let label = derive_actor_label(child_ref);
                let url = format!("{}/v1/{}", base_url, urlencoding::encode(&child_ref_str));
                output.push_str(&format!("{}  ->  {}\n\n", label, url));
            }
            _ => {
                output.push_str(&format!("{} (unreachable)\n\n", child_ref));
            }
        }
    }
    Ok(output)
}

/// Derive a short display label from a reference string for the ASCII
/// tree.
///
/// Extracts the proc name — the meaningful identifier for tree
/// display — from the various reference formats emitted by
/// `HostAgent`'s children list:
///
/// - System proc ref `"[system] unix:@hash,service"` → `"service"`
/// - ProcAgent ActorAddr `"unix:@hash,my_proc,agent[0]"` →
///   `"my_proc"`
/// - Bare ProcAddr `"unix:@hash,my_proc"` → `"my_proc"`
///
/// Note: `ActorAddr::Display` for `ProcAddr` uses commas as
/// separators (`proc_id,actor_name[idx]`), not slashes.
fn derive_tree_label(node_ref: &crate::introspect::NodeRef) -> String {
    match node_ref {
        crate::introspect::NodeRef::Root => "root".to_string(),
        crate::introspect::NodeRef::Host(id) => id.proc_addr().id().to_string(),
        crate::introspect::NodeRef::Proc(id) => id.id().to_string(),
        crate::introspect::NodeRef::Actor(id) => {
            format!("{}[{}]", id.log_name(), id.uid())
        }
    }
}

fn derive_actor_label(node_ref: &crate::introspect::NodeRef) -> String {
    match node_ref {
        crate::introspect::NodeRef::Root => "root".to_string(),
        crate::introspect::NodeRef::Host(id) => id.log_name().to_string(),
        crate::introspect::NodeRef::Proc(id) => id.id().to_string(),
        crate::introspect::NodeRef::Actor(id) => {
            format!("{}[{}]", id.log_name(), id.uid())
        }
    }
}

// -- Admin handle type discrimination --

/// A handle scheme that requires a publication-based lookup to resolve
/// to a concrete admin URL.
///
/// Only `Mast` is defined today. The nested-enum shape allows future
/// scheduler-specific variants (Slurm, K8s, etc.) to be added without
/// changing `AdminHandle`.
#[non_exhaustive]
pub enum PublishedHandle {
    /// `mast_conda:///<job-name>` — requires publication-based discovery.
    Mast(String),
}

impl PublishedHandle {
    /// Resolve a published handle to a concrete admin URL.
    ///
    /// All published-handle schemes return an explicit error today.
    /// When real publication lookup is implemented, dispatch by variant here.
    pub async fn resolve(self, _port_override: Option<u16>) -> anyhow::Result<String> {
        anyhow::bail!(
            "publication-based admin handle resolution is not yet implemented: \
             mesh admin placement has moved to the caller's local proc. \
             Discover the admin URL from startup output or another \
             launch-time publication instead."
        )
    }
}

/// A handle for locating the mesh admin server.
///
/// Parse a user-supplied address string with [`AdminHandle::parse`]
/// and resolve it to a concrete URL with [`AdminHandle::resolve`].
#[non_exhaustive]
pub enum AdminHandle {
    /// Already-resolved URL (e.g. `https://host:1729`).
    Url(String),
    /// Handle that requires a publication lookup. Currently unresolvable.
    Published(PublishedHandle),
    /// Scheme or format that is not recognized.
    Unsupported(String),
}

impl AdminHandle {
    /// Parse an address string into an `AdminHandle`.
    ///
    /// Uses `url` crate parsing. Known publication-handle prefixes
    /// (`mast_conda:///`) are classified as `Published`. `http`/`https`
    /// scheme URLs are `Url`. Bare `host:port` inputs (no scheme) are
    /// inferred as `https://host:port` and classified as `Url` — this
    /// preserves existing TUI behavior where `--addr myhost:1729` is a
    /// valid input. Everything else is `Unsupported`.
    pub fn parse(addr: &str) -> Self {
        // Check known publication handle prefixes first.
        if addr.starts_with("mast_conda:///") {
            return AdminHandle::Published(PublishedHandle::Mast(addr.to_string()));
        }
        // Strict URL parse — only http/https accepted.
        if let Ok(parsed) = url::Url::parse(addr)
            && matches!(parsed.scheme(), "http" | "https")
        {
            return AdminHandle::Url(addr.to_string());
        }
        // Infer https:// for bare host:port inputs (e.g. "myhost:1729").
        // This preserves the TUI's documented --addr behavior.
        let with_scheme = format!("https://{}", addr);
        if let Ok(parsed) = url::Url::parse(&with_scheme)
            && parsed.host_str().is_some()
            && parsed.port().is_some()
        {
            return AdminHandle::Url(with_scheme);
        }
        AdminHandle::Unsupported(addr.to_string())
    }

    /// Resolve to a concrete admin base URL.
    ///
    /// `port_override` is retained to preserve existing call surfaces
    /// but is intentionally unused until real publication lookup is
    /// implemented.
    pub async fn resolve(self, port_override: Option<u16>) -> anyhow::Result<String> {
        match self {
            AdminHandle::Url(url) => Ok(url),
            AdminHandle::Published(h) => h.resolve(port_override).await,
            AdminHandle::Unsupported(s) => anyhow::bail!(
                "unrecognized admin handle '{}': expected https://host:port or mast_conda:///job",
                s
            ),
        }
    }
}

/// Resolve a `mast_conda:///<job-name>` handle into an admin base URL.
///
/// **Disabled.** Mesh admin placement has moved to the caller's local
/// proc. Delegates to [`AdminHandle::Published`] + [`PublishedHandle::resolve`].
/// Kept as a stable API shim; do not remove.
pub async fn resolve_mast_handle(
    handle: &str,
    port_override: Option<u16>,
) -> anyhow::Result<String> {
    AdminHandle::Published(PublishedHandle::Mast(handle.to_string()))
        .resolve(port_override)
        .await
}

/// Cert-aware advertised host selection for wildcard binds.
///
/// The server advertises one URL. For wildcard binds, this module
/// generates candidate hosts from environment sources and picks
/// the first candidate covered by the loaded server cert's SAN
/// set. This ensures the advertised URL is always consistent with
/// the certificate the server presents.
mod advertised_host {
    use std::net::IpAddr;

    /// An identity that can appear as a cert SAN entry.
    #[derive(Debug, PartialEq, Eq)]
    pub(super) enum SanIdentity {
        Ip(IpAddr),
        Dns(String),
    }

    /// Choose the advertised host for a wildcard-bind admin URL.
    ///
    /// Candidates (in preference order):
    /// 1. `hostname::get()` (preferred — human-readable, no
    ///    brackets in URLs)
    /// 2. `host_ipv6_address()` (Meta: TW metadata → fbwhoami →
    ///    local_ipv6)
    ///
    /// The first candidate whose identity is covered by the loaded
    /// server cert's SANs wins. If no cert is available or no
    /// candidate matches, falls back to hostname.
    pub(super) fn from_cert_sans() -> String {
        let hostname = hostname::get()
            .unwrap_or_else(|_| "localhost".into())
            .into_string()
            .unwrap_or_else(|_| "localhost".to_string());

        // (url_display_form, identity_to_match_against_cert)
        // Prefer DNS names over IPs — more readable, no brackets
        // in URLs, more stable across container restarts.
        let mut candidates: Vec<(String, SanIdentity)> = Vec::new();

        // Candidate 1: hostname (preferred if cert covers it).
        candidates.push((hostname.clone(), SanIdentity::Dns(hostname.clone())));

        // Candidate 2: host IPv6 address (Meta environments).
        #[cfg(fbcode_build)]
        if let Ok(ip_str) = hyperactor::meta::host_ip::host_ipv6_address()
            && let Ok(ip) = ip_str.parse::<IpAddr>()
        {
            candidates.push((format!("[{}]", ip), SanIdentity::Ip(ip)));
        }

        let cert_sans = load_cert_sans();
        let chosen = pick_candidate(&candidates, &cert_sans, &hostname);

        if chosen != hostname && !cert_sans.is_empty() {
            tracing::info!("admin URL host '{}' matches cert SAN", chosen);
        } else if !cert_sans.is_empty() && !candidates.iter().any(|(_, id)| cert_sans.contains(id))
        {
            tracing::warn!(
                "no admin URL candidate matched cert SANs; falling back to hostname '{}'",
                hostname,
            );
        }

        chosen
    }

    /// Extract SAN entries from the server cert PEM bundle.
    ///
    /// Probes cert bundles in the same source order as
    /// `try_tls_acceptor_with_pem_bundle`, parses the leaf cert with
    /// `x509_parser`, and returns SAN DNS names and IP addresses.
    /// Returns empty if no cert is available or parsing fails.
    fn load_cert_sans() -> Vec<SanIdentity> {
        use std::io::BufReader;

        use x509_parser::prelude::*;

        let bundle = match hyperactor::channel::try_tls_pem_bundle() {
            Some(b) => b,
            None => return Vec::new(),
        };

        let cert_pem = match bundle.cert.reader() {
            Ok(r) => {
                let mut buf = Vec::new();
                if std::io::Read::read_to_end(&mut BufReader::new(r), &mut buf).is_err() {
                    return Vec::new();
                }
                buf
            }
            Err(_) => return Vec::new(),
        };

        let mut cursor = &cert_pem[..];
        let certs: Vec<_> = rustls_pemfile::certs(&mut cursor)
            .filter_map(|r| r.ok())
            .collect();

        let leaf_der = match certs.first() {
            Some(c) => c,
            None => return Vec::new(),
        };

        let (_, cert) = match X509Certificate::from_der(leaf_der.as_ref()) {
            Ok(parsed) => parsed,
            Err(e) => {
                tracing::warn!("failed to parse leaf cert for SAN extraction: {}", e);
                return Vec::new();
            }
        };

        let mut sans = Vec::new();
        if let Ok(Some(san_ext)) = cert.subject_alternative_name() {
            for name in &san_ext.value.general_names {
                match name {
                    GeneralName::DNSName(dns) => {
                        sans.push(SanIdentity::Dns(dns.to_string()));
                    }
                    GeneralName::IPAddress(bytes) => {
                        let ip = match bytes.len() {
                            4 => IpAddr::from(<[u8; 4]>::try_from(*bytes).unwrap()),
                            16 => IpAddr::from(<[u8; 16]>::try_from(*bytes).unwrap()),
                            _ => continue,
                        };
                        sans.push(SanIdentity::Ip(ip));
                    }
                    _ => {}
                }
            }
        }

        sans
    }

    /// Pick the first candidate covered by the given SAN set.
    /// Extracted from `from_cert_sans` for direct unit testing.
    fn pick_candidate(
        candidates: &[(String, SanIdentity)],
        cert_sans: &[SanIdentity],
        fallback: &str,
    ) -> String {
        if cert_sans.is_empty() {
            return fallback.to_string();
        }
        for (url_host, identity) in candidates {
            if cert_sans.iter().any(|san| san == identity) {
                return url_host.clone();
            }
        }
        fallback.to_string()
    }

    #[cfg(test)]
    mod tests {
        use std::net::IpAddr;
        use std::net::Ipv4Addr;
        use std::net::Ipv6Addr;

        use super::*;

        #[test]
        fn cert_covers_hostname_only_picks_hostname() {
            let candidates = vec![
                ("myhost".to_string(), SanIdentity::Dns("myhost".to_string())),
                (
                    "[::1]".to_string(),
                    SanIdentity::Ip(IpAddr::V6(Ipv6Addr::LOCALHOST)),
                ),
            ];
            let sans = vec![SanIdentity::Dns("myhost".to_string())];
            assert_eq!(pick_candidate(&candidates, &sans, "fallback"), "myhost");
        }

        #[test]
        fn cert_covers_ip_only_picks_ip() {
            let ip = IpAddr::V6("2803:6084:3894:2b36:b5d3:11ef:400:0".parse().unwrap());
            let candidates = vec![
                ("myhost".to_string(), SanIdentity::Dns("myhost".to_string())),
                (format!("[{}]", ip), SanIdentity::Ip(ip)),
            ];
            let sans = vec![SanIdentity::Ip(ip)];
            assert_eq!(
                pick_candidate(&candidates, &sans, "fallback"),
                format!("[{}]", ip)
            );
        }

        #[test]
        fn cert_covers_both_prefers_hostname() {
            let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
            let candidates = vec![
                ("myhost".to_string(), SanIdentity::Dns("myhost".to_string())),
                ("10.0.0.1".to_string(), SanIdentity::Ip(ip)),
            ];
            let sans = vec![SanIdentity::Dns("myhost".to_string()), SanIdentity::Ip(ip)];
            assert_eq!(pick_candidate(&candidates, &sans, "fallback"), "myhost");
        }

        #[test]
        fn no_sans_returns_fallback() {
            let candidates = vec![("myhost".to_string(), SanIdentity::Dns("myhost".to_string()))];
            assert_eq!(pick_candidate(&candidates, &[], "fallback"), "fallback");
        }

        #[test]
        fn no_candidate_matches_returns_fallback() {
            let candidates = vec![("myhost".to_string(), SanIdentity::Dns("myhost".to_string()))];
            let sans = vec![SanIdentity::Dns("otherhost".to_string())];
            assert_eq!(pick_candidate(&candidates, &sans, "fallback"), "fallback");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use hyperactor::ProcId;
    use hyperactor::channel::ChannelAddr;
    use hyperactor::id::Label;
    use hyperactor::testing::ids::test_proc_id_with_addr;

    use super::*;
    use crate::host::SERVICE_PROC_NAME;
    use crate::mesh_id::ResourceId;
    use crate::pyspy::PySpyCaptureMode;

    // Tests that construct MeshAdminAgent pass `ephemeral_listener()`.
    // The default MESH_ADMIN_ADDR config, `[::]:1729`, is a fixed port
    // that causes bind conflicts when tests run concurrently.
    fn ephemeral_listener() -> std::net::TcpListener {
        let listener = std::net::TcpListener::bind("[::]:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    }

    #[test]
    fn failed_pyspy_dump_is_rejected_before_storage() {
        let error = serialize_storable_pyspy_result(&PySpyResult::Failed {
            pid: 1234,
            binary: "py-spy".to_string(),
            exit_code: Some(1),
            stderr: "capture failed".to_string(),
        })
        .expect_err("a failed capture must not be sent to storage");

        assert_eq!(error.code, "pyspy_failed");
        assert_eq!(
            error.message,
            "py-spy dump failed for pid 1234 using py-spy (exit code 1): capture failed"
        );
        assert_eq!(
            error.into_response().status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn missing_pyspy_binary_is_rejected_before_storage() {
        let error = serialize_storable_pyspy_result(&PySpyResult::BinaryNotFound {
            searched: vec!["configured-py-spy".to_string(), "py-spy".to_string()],
        })
        .expect_err("a missing binary must not be sent to storage");

        assert_eq!(error.code, "service_unavailable");
        assert_eq!(
            error.message,
            "py-spy not available on target host; searched: configured-py-spy, py-spy"
        );
        assert_eq!(
            error.into_response().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[test]
    fn successful_pyspy_dump_is_serialized_for_storage() {
        let result = PySpyResult::Ok {
            pid: 1234,
            binary: "py-spy".to_string(),
            capture_mode: PySpyCaptureMode::PythonOnly,
            stack_traces: vec![],
            warnings: vec![],
        };

        let serialized = serialize_storable_pyspy_result(&result)
            .expect("a successful capture should be sent to storage");

        assert_eq!(
            serde_json::from_str::<PySpyResult>(&serialized).unwrap(),
            result
        );
    }

    #[test]
    fn mesh_admin_access_instructions_print_file_tls_paths() {
        let bundle = PemBundle {
            ca: Pem::File("/tmp/custom-ca.pem".into()),
            cert: Pem::File("/tmp/custom-cert.pem".into()),
            key: Pem::File("/tmp/custom-key.pem".into()),
        };

        let instructions =
            mesh_admin_access_instructions("https://admin.example.com", Some(&bundle));

        assert!(instructions.contains(
            "Root node:     curl --cacert /tmp/custom-ca.pem --cert /tmp/custom-cert.pem --key /tmp/custom-key.pem https://admin.example.com/v1/root"
        ));
    }

    #[test]
    fn mesh_admin_access_instructions_print_static_tls_paths() {
        let bundle = PemBundle {
            ca: Pem::StaticPath("/etc/hyperactor/tls/ca.crt"),
            cert: Pem::StaticPath("/etc/hyperactor/tls/tls.crt"),
            key: Pem::StaticPath("/etc/hyperactor/tls/tls.key"),
        };

        let instructions =
            mesh_admin_access_instructions("https://admin.example.com", Some(&bundle));

        assert!(instructions.contains(
            "Root node:     curl --cacert /etc/hyperactor/tls/ca.crt --cert /etc/hyperactor/tls/tls.crt --key /etc/hyperactor/tls/tls.key https://admin.example.com/v1/root"
        ));
    }

    #[test]
    fn mesh_admin_access_instructions_do_not_render_pem_values_as_curl() {
        let bundle = PemBundle {
            ca: Pem::Value(b"ca".to_vec()),
            cert: Pem::File("/tmp/custom-cert.pem".into()),
            key: Pem::File("/tmp/custom-key.pem".into()),
        };

        let instructions =
            mesh_admin_access_instructions("https://admin.example.com", Some(&bundle));

        assert!(instructions.contains("Root node:     https://admin.example.com/v1/root"));
        assert!(!instructions.contains("Root node:     curl"));
    }

    #[test]
    fn mesh_admin_access_instructions_print_plain_http_curl() {
        let instructions = mesh_admin_access_instructions("http://localhost:1729", None);

        assert!(instructions.contains("Root node:     curl http://localhost:1729/v1/root"));
    }

    /// Minimal introspectable actor for tests. The `#[export]`
    /// attribute generates `Named + Referable + Binds` so that
    /// `handle.bind()` registers the `IntrospectMessage` port for
    /// remote delivery.
    #[derive(Debug)]
    #[hyperactor::export(handlers = [])]
    struct TestIntrospectableActor;
    impl Actor for TestIntrospectableActor {}

    // Verifies that MeshAdminAgent::build_root_payload constructs the
    // expected root node: identity/root metadata, correct Root
    // properties (num_hosts), and child links populated with the
    // stringified IDs of the configured host mesh-agent ActorRefs.
    #[test]
    fn test_build_root_payload() {
        let addr1: SocketAddr = "127.0.0.1:9001".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:9002".parse().unwrap();

        let proc1 = test_proc_id_with_addr(ChannelAddr::Tcp(addr1), "host1");
        let proc2 = test_proc_id_with_addr(ChannelAddr::Tcp(addr2), "host2");

        let actor_id1 = proc1.actor_addr("mesh_agent");
        let actor_id2 = proc2.actor_addr("mesh_agent");

        let ref1: ActorRef<HostAgent> = ActorRef::attest(actor_id1.clone());
        let ref2: ActorRef<HostAgent> = ActorRef::attest(actor_id2.clone());

        let agent = MeshAdminAgent::new(
            vec![("host_a".to_string(), ref1), ("host_b".to_string(), ref2)],
            None,
            ephemeral_listener(),
            None,
        );

        let payload = agent.build_root_payload();
        assert_eq!(payload.identity, crate::introspect::NodeRef::Root);
        assert_eq!(payload.parent, None);
        assert!(matches!(
            payload.properties,
            NodeProperties::Root { num_hosts: 2, .. }
        ));
        assert_eq!(payload.children.len(), 2);
        assert!(
            payload
                .children
                .contains(&crate::introspect::NodeRef::Host(actor_id1.clone()))
        );
        assert!(
            payload
                .children
                .contains(&crate::introspect::NodeRef::Host(actor_id2.clone()))
        );

        // Verify root properties derived from attrs.
        match &payload.properties {
            NodeProperties::Root {
                num_hosts,
                started_by,
                system_children,
                ..
            } => {
                assert_eq!(*num_hosts, 2);
                assert!(!started_by.is_empty());
                // LC-1: root system_children is always empty.
                assert!(
                    system_children.is_empty(),
                    "LC-1: root system_children must be empty"
                );
            }
            other => panic!("expected Root, got {:?}", other),
        }
    }

    // Two host refs with distinct identities at one channel address.
    fn hosts_at_one_address() -> (ChannelAddr, ActorRef<HostAgent>, ActorRef<HostAgent>) {
        let addr = ChannelAddr::Tcp("10.0.0.1:26600".parse().unwrap());
        let a =
            ActorRef::attest(test_proc_id_with_addr(addr.clone(), "a").actor_addr("host_agent"));
        let b =
            ActorRef::attest(test_proc_id_with_addr(addr.clone(), "b").actor_addr("host_agent"));
        (addr, a, b)
    }

    fn host_key(host: &ActorRef<HostAgent>) -> ActorId {
        host.actor_addr().id().clone()
    }

    fn procs_at(addr: &ChannelAddr, names: &[&str]) -> HashSet<ProcAddr> {
        names
            .iter()
            .map(|name| test_proc_id_with_addr(addr.clone(), name))
            .collect()
    }

    fn admin_for(addr: &ChannelAddr, hosts: &[&ActorRef<HostAgent>]) -> MeshAdminAgent {
        MeshAdminAgent::new(
            hosts
                .iter()
                .map(|host| (addr.to_string(), (*host).clone()))
                .collect(),
            None,
            ephemeral_listener(),
            None,
        )
    }

    // A client attached through a gateway shares the gateway host's
    // channel address. Both hosts are still listed at the root.
    #[test]
    fn test_root_lists_hosts_sharing_an_address() {
        let (addr, a, b) = hosts_at_one_address();
        let agent = admin_for(&addr, &[&a, &b]);

        let payload = agent.build_root_payload();
        assert!(matches!(
            payload.properties,
            NodeProperties::Root { num_hosts: 2, .. }
        ));
        assert_eq!(
            payload.children,
            vec![
                crate::introspect::NodeRef::Host(a.actor_addr().clone()),
                crate::introspect::NodeRef::Host(b.actor_addr().clone()),
            ]
        );
    }

    // A zombie (exited, not yet reaped) and a reaped process are both
    // dead, and a reused pid with another start time is not the same
    // process.
    #[cfg(target_os = "linux")]
    #[test]
    fn test_process_identity_liveness() {
        let me = ProcessIdentity::of(std::process::id());
        assert!(me.is_alive());
        assert!(
            !ProcessIdentity {
                start_time: me.start_time.map(|t| t + 1),
                ..me
            }
            .is_alive()
        );

        let mut child = std::process::Command::new("true").spawn().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while proc_stat(child.id()).map(|(state, _)| state) != Some('Z') {
            assert!(
                std::time::Instant::now() < deadline,
                "child never became a zombie"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let zombie = ProcessIdentity::of(child.id());
        assert!(zombie.start_time.is_some());
        assert!(!zombie.is_alive());
        child.wait().unwrap();
        assert!(!zombie.is_alive());
    }

    // An added host is listed after the configured hosts and routed by
    // the HTTP bridge; removing it forgets the procs it owned.
    #[test]
    fn test_added_host_is_listed_and_routed() {
        let (addr, a, b) = hosts_at_one_address();
        let mut agent = admin_for(&addr, &[&a]);
        agent.add_host(b.clone(), std::process::id());
        agent.add_host(a.clone(), std::process::id());

        assert_eq!(
            agent.build_root_payload().children,
            vec![
                crate::introspect::NodeRef::Host(a.actor_addr().clone()),
                crate::introspect::NodeRef::Host(b.actor_addr().clone()),
            ]
        );
        assert!(
            agent
                .bridge_host_agents
                .read()
                .unwrap()
                .contains(&host_key(&b))
        );
        assert!(agent.hosts_by_identity[&host_key(&a)].owner.is_none());
        agent
            .apply_host_snapshots(vec![(host_key(&b), procs_at(&addr, &["p"]))])
            .unwrap();

        agent.remove_added_host(&host_key(&b));
        assert_eq!(agent.hosts, vec![a.clone()]);
        assert!(agent.proc_owners.is_empty());
        assert_eq!(agent.host_candidates_by_addr[&addr], vec![host_key(&a)]);
        assert!(
            !agent
                .bridge_host_agents
                .read()
                .unwrap()
                .contains(&host_key(&b))
        );
    }

    #[test]
    fn test_host_snapshot_replaces_only_that_hosts_procs() {
        let (addr, a, b) = hosts_at_one_address();
        let mut agent = admin_for(&addr, &[&a, &b]);
        agent
            .apply_host_snapshots(vec![
                (host_key(&a), procs_at(&addr, &["stale", "kept"])),
                (host_key(&b), procs_at(&addr, &["other"])),
            ])
            .unwrap();

        agent
            .apply_host_snapshots(vec![(host_key(&a), procs_at(&addr, &["kept", "new"]))])
            .unwrap();

        let owner = |name| {
            agent
                .proc_owners
                .get(&test_proc_id_with_addr(addr.clone(), name))
        };
        assert_eq!(owner("stale"), None);
        assert_eq!(owner("kept"), Some(&host_key(&a)));
        assert_eq!(owner("new"), Some(&host_key(&a)));
        assert_eq!(owner("other"), Some(&host_key(&b)));
    }

    #[test]
    fn test_host_snapshot_claiming_another_hosts_proc_changes_nothing() {
        let (addr, a, b) = hosts_at_one_address();
        let mut agent = admin_for(&addr, &[&a, &b]);
        agent
            .apply_host_snapshots(vec![(host_key(&a), procs_at(&addr, &["p"]))])
            .unwrap();
        let before = agent.proc_owners.clone();

        let err = agent
            .apply_host_snapshots(vec![(host_key(&b), procs_at(&addr, &["p", "q"]))])
            .unwrap_err();

        assert!(err.to_string().contains("claimed by"), "{err}");
        assert_eq!(agent.proc_owners, before);
    }

    #[test]
    fn test_host_snapshots_claiming_one_proc_change_nothing() {
        let (addr, a, b) = hosts_at_one_address();
        let mut agent = admin_for(&addr, &[&a, &b]);

        let err = agent
            .apply_host_snapshots(vec![
                (host_key(&a), procs_at(&addr, &["p"])),
                (host_key(&b), procs_at(&addr, &["p"])),
            ])
            .unwrap_err();

        assert!(err.to_string().contains("claimed by"), "{err}");
        assert!(agent.proc_owners.is_empty());
    }

    #[test]
    fn test_snapshot_from_unconfigured_host_changes_nothing() {
        let (addr, a, b) = hosts_at_one_address();
        let mut agent = admin_for(&addr, &[&a]);
        agent
            .apply_host_snapshots(vec![(host_key(&a), procs_at(&addr, &["p"]))])
            .unwrap();
        let before = agent.proc_owners.clone();

        let err = agent
            .apply_host_snapshots(vec![(host_key(&b), procs_at(&addr, &["q"]))])
            .unwrap_err();

        assert!(err.to_string().contains("not configured"), "{err}");
        assert_eq!(agent.proc_owners, before);
    }

    #[test]
    fn test_registration_order_does_not_change_owner() {
        let (addr, a, b) = hosts_at_one_address();
        for order in [[&a, &b], [&b, &a]] {
            let mut agent = admin_for(&addr, &order);
            agent
                .apply_host_snapshots(vec![
                    (host_key(&b), HashSet::new()),
                    (host_key(&a), procs_at(&addr, &["p"])),
                ])
                .unwrap();
            assert_eq!(
                agent
                    .proc_owners
                    .get(&test_proc_id_with_addr(addr.clone(), "p")),
                Some(&host_key(&a))
            );
        }
    }

    /// A stand-in `HostAgent` for ownership tests. It publishes the
    /// attrs that `HostAgent::publish_introspect_properties` publishes,
    /// with a child list the test sets.
    #[derive(Debug)]
    #[hyperactor::export(handlers = [PublishProcs])]
    struct StandInHost;
    impl Actor for StandInHost {}

    /// Replace a stand-in host's published child list, then acknowledge.
    #[derive(Debug, Serialize, Deserialize, Named)]
    struct PublishProcs(Vec<ProcAddr>, OncePortRef<()>);
    wirevalue::register_type!(PublishProcs);

    #[async_trait]
    impl Handler<PublishProcs> for StandInHost {
        async fn handle(
            &mut self,
            cx: &Context<Self>,
            PublishProcs(procs, ack): PublishProcs,
        ) -> Result<(), anyhow::Error> {
            let mut attrs = hyperactor_config::Attrs::new();
            attrs.set(crate::introspect::NODE_TYPE, "host".to_string());
            attrs.set(crate::introspect::ADDR, cx.self_addr().addr().to_string());
            attrs.set(crate::introspect::HOSTNAME, "stand-in".to_string());
            attrs.set(crate::introspect::NUM_PROCS, procs.len());
            attrs.set(
                hyperactor::introspect::CHILDREN,
                procs
                    .into_iter()
                    .map(hyperactor::introspect::IntrospectRef::Proc)
                    .collect(),
            );
            attrs.set(crate::introspect::SYSTEM_CHILDREN, Vec::new());
            cx.publish_attrs(attrs);
            ack.post(cx, ());
            Ok(())
        }
    }

    /// Stand-in hosts `a` and `b` on a real proc that runs a
    /// `ProcAgent`, so the stand-ins and the proc share one channel
    /// address. The stand-ins have no `QueryChild` handler, so
    /// resolving the proc falls back to its `ProcAgent` and succeeds,
    /// and the returned `parent` shows which host the admin chose.
    struct SharedAddress {
        proc: hyperactor::Proc,
        client: hyperactor::Client,
        a: ActorRef<HostAgent>,
        b: ActorRef<HostAgent>,
    }

    impl SharedAddress {
        async fn new() -> Self {
            use hyperactor::actor::ActorStatus;
            use hyperactor::channel::ChannelTransport;

            let proc = hyperactor::Proc::direct(ChannelTransport::Unix.any(), "shared".to_string())
                .unwrap();
            let agent = crate::proc_agent::ProcAgent::boot_v1(proc.clone(), None).unwrap();
            tokio::time::timeout(
                Duration::from_secs(10),
                agent.status().wait_for(|s| matches!(s, ActorStatus::Idle)),
            )
            .await
            .expect("proc agent did not become idle")
            .unwrap();
            let client = proc.client("client");
            let a = Self::stand_in(&proc, "host_a");
            let b = Self::stand_in(&proc, "host_b");
            Self { proc, client, a, b }
        }

        fn stand_in(proc: &hyperactor::Proc, label: &str) -> ActorRef<HostAgent> {
            ActorRef::attest(
                proc.spawn_with_label(label, StandInHost)
                    .bind::<StandInHost>()
                    .actor_addr()
                    .clone(),
            )
        }

        // A configured candidate that never answers.
        fn silent(&self) -> ActorRef<HostAgent> {
            ActorRef::attest(self.proc.proc_addr().actor_addr("silent_host"))
        }

        async fn publish(&self, host: &ActorRef<HostAgent>, procs: &[&hyperactor::Proc]) {
            let (ack, done) = open_once_port::<()>(&self.client);
            ActorRef::<StandInHost>::attest(host.actor_addr().clone()).post(
                &self.client,
                PublishProcs(
                    procs.iter().map(|proc| proc.proc_addr()).collect(),
                    ack.bind(),
                ),
            );
            tokio::time::timeout(Duration::from_secs(10), done.recv())
                .await
                .expect("stand-in host did not acknowledge its republish")
                .unwrap();
        }

        async fn admin(&self, hosts: &[&ActorRef<HostAgent>]) -> Admin {
            use hyperactor::channel::ChannelTransport;

            let addr = self.proc.proc_addr().addr().to_string();
            let proc = hyperactor::Proc::direct(ChannelTransport::Unix.any(), "admin".to_string())
                .unwrap();
            let supervision =
                hyperactor::testing::proc_supervison::ProcSupervisionCoordinator::set(&proc)
                    .await
                    .unwrap();
            let admin_ref = proc
                .spawn_with_label(
                    MESH_ADMIN_ACTOR_NAME,
                    MeshAdminAgent::new(
                        hosts
                            .iter()
                            .map(|host| (addr.clone(), (*host).clone()))
                            .collect(),
                        None,
                        ephemeral_listener(),
                        None,
                    ),
                )
                .bind();
            Admin {
                admin_ref,
                _proc: proc,
                _supervision: supervision,
            }
        }

        async fn resolve(
            &self,
            admin: &Admin,
            node: crate::introspect::NodeRef,
        ) -> Result<NodePayload, String> {
            tokio::time::timeout(
                Duration::from_secs(10),
                admin.admin_ref.resolve(&self.client, node.to_string()),
            )
            .await
            .expect("admin did not answer the resolve")
            .unwrap()
            .0
        }

        async fn resolve_proc(&self, admin: &Admin) -> Result<NodePayload, String> {
            self.resolve(
                admin,
                crate::introspect::NodeRef::Proc(self.proc.proc_addr()),
            )
            .await
        }
    }

    struct Admin {
        admin_ref: ActorRef<MeshAdminAgent>,
        _proc: hyperactor::Proc,
        _supervision: (
            hyperactor::testing::proc_supervison::ReportedEvent,
            ActorHandle<hyperactor::testing::proc_supervison::ProcSupervisionCoordinator>,
        ),
    }

    fn host_ref(host: &ActorRef<HostAgent>) -> Option<crate::introspect::NodeRef> {
        Some(crate::introspect::NodeRef::Host(host.actor_addr().clone()))
    }

    // Resolving a host records the procs it lists, so a later proc
    // resolve keeps that owner even after the snapshots change.
    #[tokio::test]
    async fn test_host_resolve_records_proc_owner() {
        let shared = SharedAddress::new().await;
        let admin = shared.admin(&[&shared.a, &shared.b]).await;
        shared.publish(&shared.a, &[&shared.proc]).await;
        shared.publish(&shared.b, &[]).await;

        shared
            .resolve(
                &admin,
                crate::introspect::NodeRef::Host(shared.a.actor_addr().clone()),
            )
            .await
            .unwrap();
        shared.publish(&shared.a, &[]).await;
        shared.publish(&shared.b, &[&shared.proc]).await;

        let proc = shared.resolve_proc(&admin).await.unwrap();
        assert_eq!(proc.parent, host_ref(&shared.a));
    }

    // A proc at an address shared by two hosts belongs to the host that
    // lists it, in either registration order, and the answer is kept.
    #[tokio::test]
    async fn test_shared_address_proc_resolve_asks_the_candidates() {
        let shared = SharedAddress::new().await;
        for order in [[&shared.a, &shared.b], [&shared.b, &shared.a]] {
            let admin = shared.admin(&order).await;
            shared.publish(&shared.a, &[&shared.proc]).await;
            shared.publish(&shared.b, &[]).await;

            let proc = shared.resolve_proc(&admin).await.unwrap();
            assert_eq!(proc.parent, host_ref(&shared.a));

            shared.publish(&shared.a, &[]).await;
            shared.publish(&shared.b, &[&shared.proc]).await;
            let proc = shared.resolve_proc(&admin).await.unwrap();
            assert_eq!(proc.parent, host_ref(&shared.a));
        }
    }

    // Resolving a host the admin was not configured with does not
    // record or contest ownership.
    #[tokio::test]
    async fn test_unconfigured_host_resolve_is_read_only() {
        let shared = SharedAddress::new().await;
        let other = SharedAddress::stand_in(&shared.proc, "host_c");
        let admin = shared.admin(&[&shared.a, &shared.b]).await;
        shared.publish(&shared.a, &[&shared.proc]).await;
        shared.publish(&shared.b, &[]).await;
        shared.publish(&other, &[&shared.proc]).await;

        let proc = shared.resolve_proc(&admin).await.unwrap();
        assert_eq!(proc.parent, host_ref(&shared.a));
        shared
            .resolve(
                &admin,
                crate::introspect::NodeRef::Host(other.actor_addr().clone()),
            )
            .await
            .unwrap();
        let proc = shared.resolve_proc(&admin).await.unwrap();
        assert_eq!(proc.parent, host_ref(&shared.a));
    }

    // A silent added host stays listed while its owner process runs,
    // and answers again once it recovers, without being re-added.
    #[tokio::test]
    async fn test_silent_added_host_of_live_process_is_kept() {
        let shared = SharedAddress::new().await;
        let admin = shared.admin(&[&shared.a]).await;
        shared.publish(&shared.a, &[]).await;
        let slow = shared.silent();
        admin
            .admin_ref
            .add_hosts(&shared.client, vec![slow.clone()], std::process::id())
            .await
            .unwrap();
        let slow_node = crate::introspect::NodeRef::Host(slow.actor_addr().clone());
        assert!(shared.resolve(&admin, slow_node.clone()).await.is_err());

        let recovered: ActorRef<HostAgent> = ActorRef::attest(
            shared
                .proc
                .spawn_bound_with_uid(
                    hyperactor::id::Uid::singleton(
                        hyperactor::id::Label::new("silent_host").unwrap(),
                    ),
                    StandInHost,
                )
                .unwrap()
                .bind::<StandInHost>()
                .actor_addr()
                .clone(),
        );
        assert_eq!(recovered, slow);
        shared.publish(&recovered, &[&shared.proc]).await;
        shared.resolve(&admin, slow_node).await.unwrap();
        let root = shared
            .resolve(&admin, crate::introspect::NodeRef::Root)
            .await;
        assert_eq!(
            root.unwrap().children,
            vec![host_ref(&shared.a).unwrap(), host_ref(&slow).unwrap()]
        );
        let proc = shared.resolve_proc(&admin).await.unwrap();
        assert_eq!(proc.parent, host_ref(&slow));
    }

    // An added host whose owner process has exited is dropped before
    // the next walk, without waiting on a query. A silent configured
    // host is kept.
    #[tokio::test]
    async fn test_added_host_of_exited_process_is_dropped() {
        let mut exited = std::process::Command::new("true").spawn().unwrap();
        exited.wait().unwrap();
        let shared = SharedAddress::new().await;
        let configured_silent = shared.silent();
        let admin = shared.admin(&[&shared.a, &configured_silent]).await;
        admin
            .admin_ref
            .add_hosts(&shared.client, vec![shared.b.clone()], exited.id())
            .await
            .unwrap();
        // An exited owner that has not been reaped (a zombie) counts too.
        #[cfg(target_os = "linux")]
        let mut zombie = {
            let zombie = std::process::Command::new("true").spawn().unwrap();
            while proc_stat(zombie.id()).map(|(state, _)| state) != Some('Z') {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let host_c = SharedAddress::stand_in(&shared.proc, "host_c");
            admin
                .admin_ref
                .add_hosts(&shared.client, vec![host_c], zombie.id())
                .await
                .unwrap();
            zombie
        };
        let configured = crate::introspect::NodeRef::Host(configured_silent.actor_addr().clone());
        assert!(shared.resolve(&admin, configured).await.is_err());

        let started = std::time::Instant::now();
        let root = shared
            .resolve(&admin, crate::introspect::NodeRef::Root)
            .await;
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(
            root.unwrap().children,
            vec![
                host_ref(&shared.a).unwrap(),
                host_ref(&configured_silent).unwrap(),
            ]
        );
        #[cfg(target_os = "linux")]
        zombie.wait().unwrap();
    }

    // A sole host at an address owns the procs there without being
    // asked.
    #[tokio::test]
    async fn test_sole_host_owns_procs_at_its_address() {
        let shared = SharedAddress::new().await;
        let admin = shared.admin(&[&shared.a]).await;
        shared.publish(&shared.a, &[]).await;

        let proc = shared.resolve_proc(&admin).await.unwrap();
        assert_eq!(proc.parent, host_ref(&shared.a));
    }

    #[tokio::test]
    async fn test_listing_host_wins_over_silent_candidate() {
        let config = hyperactor_config::global::lock();
        let _timeout = config.override_key(
            crate::config::MESH_ADMIN_SINGLE_HOST_TIMEOUT,
            Duration::from_secs(1),
        );
        let shared = SharedAddress::new().await;
        let silent = shared.silent();
        let admin = shared.admin(&[&silent, &shared.a]).await;
        shared.publish(&shared.a, &[&shared.proc]).await;

        let proc = shared.resolve_proc(&admin).await.unwrap();
        assert_eq!(proc.parent, host_ref(&shared.a));
    }

    #[tokio::test]
    async fn test_proc_no_candidate_lists_has_no_host() {
        let shared = SharedAddress::new().await;
        let admin = shared.admin(&[&shared.a, &shared.b]).await;
        shared.publish(&shared.a, &[]).await;
        shared.publish(&shared.b, &[]).await;

        let err = shared.resolve_proc(&admin).await.unwrap_err();
        assert!(err.contains("no host found"), "{err}");
    }

    // If a candidate does not answer and no answering host lists the
    // proc, its owner is unknown; the admin does not guess.
    #[tokio::test]
    async fn test_silent_candidate_leaves_owner_unknown() {
        let config = hyperactor_config::global::lock();
        let _timeout = config.override_key(
            crate::config::MESH_ADMIN_SINGLE_HOST_TIMEOUT,
            Duration::from_secs(1),
        );
        let shared = SharedAddress::new().await;
        let silent = shared.silent();
        let admin = shared.admin(&[&silent, &shared.a]).await;
        shared.publish(&shared.a, &[]).await;

        let err = shared.resolve_proc(&admin).await.unwrap_err();
        assert!(err.contains("cannot tell which host"), "{err}");
    }

    #[tokio::test]
    async fn test_two_hosts_listing_a_proc_is_an_error() {
        let shared = SharedAddress::new().await;
        let admin = shared.admin(&[&shared.a, &shared.b]).await;
        shared.publish(&shared.a, &[&shared.proc]).await;
        shared.publish(&shared.b, &[&shared.proc]).await;

        let err = shared.resolve_proc(&admin).await.unwrap_err();
        assert!(err.contains("claimed by"), "{err}");
    }

    // End-to-end smoke test for MeshAdminAgent::resolve that walks
    // the reference tree: root → host → system proc → host-agent
    // cross-reference. Verifies the reverse index routes the
    // HostAgent ActorAddr to NodeProperties::Host (not Actor),
    // preventing the TUI's cycle detection from dropping that node.
    #[tokio::test]
    async fn test_resolve_reference_tree_walk() {
        use hyperactor::Proc;
        use hyperactor::channel::ChannelTransport;

        use crate::host::Host;
        use crate::host::LocalProcManager;
        use crate::host_mesh::host_agent::ProcManagerSpawnFn;
        use crate::proc_agent::ProcAgent;

        // -- 1. Stand up a local in-process Host with a HostAgent --
        // Use Unix transport for all procs — Local transport does not
        // support cross-proc message routing.
        let spawn: ProcManagerSpawnFn =
            Box::new(|proc| Box::pin(std::future::ready(ProcAgent::boot_v1(proc, None))));
        let manager: LocalProcManager<ProcManagerSpawnFn> = LocalProcManager::new(spawn);
        let host: Host<LocalProcManager<ProcManagerSpawnFn>> =
            Host::new(manager, ChannelTransport::Unix.any())
                .await
                .unwrap();
        let host_addr = host.addr().clone();
        let system_proc = host.system_proc().clone();
        let host_agent_handle = system_proc.spawn_with_label(
            crate::host_mesh::host_agent::HOST_MESH_AGENT_ACTOR_NAME,
            HostAgent::new_local(host),
        );
        HostAgent::wait_initialized(&host_agent_handle)
            .await
            .unwrap();
        let host_agent_ref: ActorRef<HostAgent> = host_agent_handle.bind();
        let host_addr_str = host_addr.to_string();

        // -- 2. Spawn MeshAdminAgent on a dedicated test proc --
        // NOTE: This does not conform to SA-5 (caller-local placement).
        // Production uses host_mesh::spawn_admin(). This is a white-box
        // test of admin behavior, not placement.
        let admin_proc = Proc::direct(ChannelTransport::Unix.any(), "admin".to_string()).unwrap();
        // The admin proc has no supervision coordinator by default.
        // Without one, actor teardown triggers std::process::exit(1).
        use hyperactor::testing::proc_supervison::ProcSupervisionCoordinator;
        let _supervision = ProcSupervisionCoordinator::set(&admin_proc).await.unwrap();
        let admin_handle = admin_proc.spawn_with_label(
            MESH_ADMIN_ACTOR_NAME,
            MeshAdminAgent::new(
                vec![(host_addr_str.clone(), host_agent_ref.clone())],
                None,
                ephemeral_listener(),
                None,
            ),
        );
        let admin_ref: ActorRef<MeshAdminAgent> = admin_handle.bind();

        // -- 3. Create a bare client instance for sending messages --
        // Only a mailbox is needed for reply ports — no actor message
        // loop required.
        let client_proc = Proc::direct(ChannelTransport::Unix.any(), "client".to_string()).unwrap();
        let client = client_proc.client("client");

        // -- 4. Resolve "root" --
        let root_resp = admin_ref
            .resolve(&client, "root".to_string())
            .await
            .unwrap();
        let root = root_resp.0.unwrap();
        assert_eq!(root.identity, crate::introspect::NodeRef::Root);
        assert!(matches!(
            root.properties,
            NodeProperties::Root { num_hosts: 1, .. }
        ));
        assert_eq!(root.parent, None);
        assert_eq!(root.children.len(), 1); // host only (admin proc no longer standalone)

        // -- 5. Resolve the host child --
        let expected_host_ref =
            crate::introspect::NodeRef::Host(host_agent_ref.actor_addr().clone());
        let host_child_ref = root
            .children
            .iter()
            .find(|c| **c == expected_host_ref)
            .expect("root children should contain the host agent (as Host ref)");
        let host_ref_string = host_child_ref.to_string();
        let host_resp = admin_ref.resolve(&client, host_ref_string).await.unwrap();
        let host_node = host_resp.0.unwrap();
        assert_eq!(host_node.identity, expected_host_ref);
        assert!(
            matches!(host_node.properties, NodeProperties::Host { .. }),
            "expected Host properties, got {:?}",
            host_node.properties
        );
        assert_eq!(host_node.parent, Some(crate::introspect::NodeRef::Root));
        assert!(
            !host_node.children.is_empty(),
            "host should have at least one proc child"
        );
        // LC-2: host system_children is always empty.
        match &host_node.properties {
            NodeProperties::Host {
                system_children,
                hostname,
                ..
            } => {
                assert!(
                    system_children.is_empty(),
                    "LC-2: host system_children must be empty"
                );
                let expected_hostname = hostname::get().unwrap().into_string().unwrap();
                assert_eq!(hostname, &expected_hostname);
            }
            other => panic!("expected Host, got {:?}", other),
        }

        // -- 6. Resolve a system proc child --
        let proc_ref = &host_node.children[0];
        let proc_ref_str = proc_ref.to_string();
        let proc_resp = admin_ref.resolve(&client, proc_ref_str).await.unwrap();
        let proc_node = proc_resp.0.unwrap();
        assert!(
            matches!(proc_node.properties, NodeProperties::Proc { .. }),
            "expected Proc properties, got {:?}",
            proc_node.properties
        );
        assert_eq!(proc_node.parent, Some(expected_host_ref.clone()));
        // The system proc should have at least the "host_agent" actor.
        assert!(
            !proc_node.children.is_empty(),
            "proc should have at least one actor child"
        );

        // -- 7. Cross-reference: system proc child is the host agent --
        //
        // The service proc's actor (agent[0]) IS the HostAgent, so
        // it appears both as a host node (from root, via NodeRef::Host)
        // and as an actor (from a proc's children list, via NodeRef::Actor).
        // NodeRef::Host in root children makes resolution unambiguous:
        // host refs get Entity view, plain actor refs get Actor view.

        // The system proc must list the host agent among its children.
        let host_agent_node_ref =
            crate::introspect::NodeRef::Actor(host_agent_ref.actor_addr().clone());
        assert!(
            proc_node.children.contains(&host_agent_node_ref),
            "system proc children {:?} should contain the host agent {:?}",
            proc_node.children,
            host_agent_node_ref
        );

        // Resolve that child reference as a plain actor (no host: prefix).
        let xref_resp = admin_ref
            .resolve(&client, host_agent_ref.actor_addr().to_string())
            .await
            .unwrap();
        let xref_node = xref_resp.0.unwrap();

        // When resolved as a plain actor reference, it must return
        // Actor properties (not Host), because it has no host: prefix.
        assert!(
            matches!(xref_node.properties, NodeProperties::Actor { .. }),
            "host agent child resolved as plain actor should be Actor, got {:?}",
            xref_node.properties
        );
    }

    // Verifies MeshAdminAgent::resolve returns NodeProperties::Proc
    // for all proc children. Spawns a user proc via
    // CreateOrUpdate<ProcSpec>, resolves all host proc-children, and
    // asserts every proc returns Proc properties.
    #[tokio::test]
    async fn test_proc_properties_for_all_procs() {
        use std::time::Duration;

        use hyperactor::Proc;
        use hyperactor::channel::ChannelTransport;
        use hyperactor::id::Label;

        use crate::host::Host;
        use crate::host::LocalProcManager;
        use crate::host_mesh::host_agent::ProcManagerSpawnFn;
        use crate::proc_agent::ProcAgent;
        use crate::resource;
        use crate::resource::ProcSpec;
        use crate::resource::Rank;

        // Stand up a local in-process Host with a HostAgent.
        let spawn: ProcManagerSpawnFn =
            Box::new(|proc| Box::pin(std::future::ready(ProcAgent::boot_v1(proc, None))));
        let manager: LocalProcManager<ProcManagerSpawnFn> = LocalProcManager::new(spawn);
        let host: Host<LocalProcManager<ProcManagerSpawnFn>> =
            Host::new(manager, ChannelTransport::Unix.any())
                .await
                .unwrap();
        let host_addr = host.addr().clone();
        let system_proc_id: ProcAddr = host.system_proc().proc_addr().clone();
        let local_proc_id: ProcAddr = host.local_proc().proc_addr().clone();
        let system_proc = host.system_proc().clone();
        let host_agent_handle = system_proc.spawn_with_label(
            crate::host_mesh::host_agent::HOST_MESH_AGENT_ACTOR_NAME,
            HostAgent::new_local(host),
        );
        HostAgent::wait_initialized(&host_agent_handle)
            .await
            .unwrap();
        let host_agent_ref: ActorRef<HostAgent> = host_agent_handle.bind();
        let host_addr_str = host_addr.to_string();

        // Spawn MeshAdminAgent on a dedicated test proc.
        // NOTE: Does not conform to SA-5 (caller-local placement).
        // Production uses host_mesh::spawn_admin(). White-box test setup.
        let admin_proc = Proc::direct(ChannelTransport::Unix.any(), "admin".to_string()).unwrap();
        use hyperactor::testing::proc_supervison::ProcSupervisionCoordinator;
        let _supervision = ProcSupervisionCoordinator::set(&admin_proc).await.unwrap();
        let admin_handle = admin_proc.spawn_with_label(
            MESH_ADMIN_ACTOR_NAME,
            MeshAdminAgent::new(
                vec![(host_addr_str.clone(), host_agent_ref.clone())],
                None,
                ephemeral_listener(),
                None,
            ),
        );
        let admin_ref: ActorRef<MeshAdminAgent> = admin_handle.bind();

        // Create a bare client instance for sending messages.
        let client_proc = Proc::direct(ChannelTransport::Unix.any(), "client".to_string()).unwrap();
        let client = client_proc.client("client");

        // Spawn a user proc via CreateOrUpdate<ProcSpec>.
        let user_proc_name = ResourceId::instance(Label::new("user-proc").unwrap());
        host_agent_ref.post(
            &client,
            resource::CreateOrUpdate {
                id: user_proc_name.clone(),
                rank: Rank::new(0),
                spec: ProcSpec::default(),
            },
        );

        // Wait for the user proc to boot.
        tokio::time::sleep(Duration::from_secs(2)).await;

        // Resolve the host to get its children (system + user procs).
        let host_ref_string =
            crate::introspect::NodeRef::Host(host_agent_ref.actor_addr().clone()).to_string();
        let host_resp = admin_ref.resolve(&client, host_ref_string).await.unwrap();
        let host_node = host_resp.0.unwrap();

        // The host should have at least 3 children: system proc,
        // local proc, and our user proc.
        assert!(
            host_node.children.len() >= 3,
            "expected at least 3 proc children (2 system + 1 user), got {}",
            host_node.children.len()
        );

        // Resolve each proc child and verify it has Proc properties.
        let mut found_system = false;
        let mut found_user = false;
        for child_ref in &host_node.children {
            let resp = admin_ref
                .resolve(&client, child_ref.to_string())
                .await
                .unwrap();
            let node = resp.0.unwrap();
            if let NodeProperties::Proc { .. } = &node.properties {
                if matches!(
                    child_ref,
                    crate::introspect::NodeRef::Proc(proc_id)
                        if *proc_id != system_proc_id && *proc_id != local_proc_id
                ) {
                    found_user = true;
                } else {
                    found_system = true;
                }
                // Properties derived from attrs — verified by derive_properties tests.
            } else {
                // Host agent cross-reference — skip.
            }
        }
        assert!(
            found_system,
            "should have resolved at least one system proc"
        );
        assert!(found_user, "should have resolved the user proc");
    }

    // Verifies that build_root_payload lists only the host as a
    // child. The root client is visible under its host's local proc,
    // not at root level.
    #[test]
    fn test_build_root_payload_with_root_client() {
        let addr1: SocketAddr = "127.0.0.1:9001".parse().unwrap();
        let proc1 = ResourceId::proc_addr_from_name(ChannelAddr::Tcp(addr1), "host1");
        let actor_id1 = hyperactor::ActorAddr::root(proc1, Label::new("mesh_agent").unwrap());
        let ref1: ActorRef<HostAgent> = ActorRef::attest(actor_id1.clone());

        let client_proc_id = ResourceId::proc_addr_from_name(ChannelAddr::Tcp(addr1), "local");
        let client_actor_id = client_proc_id.actor_addr("client");

        let agent = MeshAdminAgent::new(
            vec![("host_a".to_string(), ref1)],
            Some(client_actor_id.clone()),
            ephemeral_listener(),
            None,
        );

        let payload = agent.build_root_payload();
        assert!(matches!(
            payload.properties,
            NodeProperties::Root { num_hosts: 1, .. }
        ));
        // Only the host; root client is under host → local proc.
        assert_eq!(payload.children.len(), 1);
        assert!(
            payload
                .children
                .contains(&crate::introspect::NodeRef::Host(actor_id1.clone()))
        );
    }

    // Verifies that the root client actor is visible through the
    // host → local proc → actor path, not as a standalone child of
    // root.
    #[tokio::test]
    async fn test_resolve_root_client_actor() {
        use hyperactor::channel::ChannelTransport;

        use crate::host::Host;
        use crate::host::LocalProcManager;
        use crate::host_mesh::host_agent::ProcManagerSpawnFn;
        use crate::proc_agent::ProcAgent;

        // Stand up a local in-process Host with a HostAgent.
        let spawn: ProcManagerSpawnFn =
            Box::new(|proc| Box::pin(std::future::ready(ProcAgent::boot_v1(proc, None))));
        let manager: LocalProcManager<ProcManagerSpawnFn> = LocalProcManager::new(spawn);
        let host: Host<LocalProcManager<ProcManagerSpawnFn>> =
            Host::new(manager, ChannelTransport::Unix.any())
                .await
                .unwrap();
        let host_addr = host.addr().clone();
        let system_proc = host.system_proc().clone();

        // Spawn the root client on the host's local proc (before
        // moving the host into HostAgent).
        let local_proc = host.local_proc();
        let local_proc_id = local_proc.proc_addr().clone();
        let root_client_handle = local_proc.spawn_with_label("client", TestIntrospectableActor);
        let root_client_ref: ActorRef<TestIntrospectableActor> = root_client_handle.bind();
        let root_client_actor_id = root_client_ref.actor_addr().clone();

        let host_agent_handle = system_proc.spawn_with_label(
            crate::host_mesh::host_agent::HOST_MESH_AGENT_ACTOR_NAME,
            HostAgent::new_local(host),
        );
        HostAgent::wait_initialized(&host_agent_handle)
            .await
            .unwrap();
        let host_agent_ref: ActorRef<HostAgent> = host_agent_handle.bind();
        let host_addr_str = host_addr.to_string();

        // Spawn MeshAdminAgent on a dedicated test proc with the root
        // client ActorAddr. NOTE: Does not conform to SA-5 (caller-local
        // placement). Production uses host_mesh::spawn_admin().
        // White-box test of root-client visibility, not placement.
        let admin_proc =
            hyperactor::Proc::direct(ChannelTransport::Unix.any(), "admin".to_string()).unwrap();
        use hyperactor::testing::proc_supervison::ProcSupervisionCoordinator;
        let _supervision = ProcSupervisionCoordinator::set(&admin_proc).await.unwrap();
        let admin_handle = admin_proc.spawn_with_label(
            MESH_ADMIN_ACTOR_NAME,
            MeshAdminAgent::new(
                vec![(host_addr_str.clone(), host_agent_ref.clone())],
                Some(root_client_actor_id.clone()),
                ephemeral_listener(),
                None,
            ),
        );
        let admin_ref: ActorRef<MeshAdminAgent> = admin_handle.bind();

        // Client for sending messages.
        let client_proc =
            hyperactor::Proc::direct(ChannelTransport::Unix.any(), "client".to_string()).unwrap();
        let client = client_proc.client("client");

        // Resolve "root" — should contain only the host.
        let root_resp = admin_ref
            .resolve(&client, "root".to_string())
            .await
            .unwrap();
        let root = root_resp.0.unwrap();
        let host_node_ref = crate::introspect::NodeRef::Host(host_agent_ref.actor_addr().clone());
        assert!(
            root.children.contains(&host_node_ref),
            "root children {:?} should contain host {:?}",
            root.children,
            host_node_ref
        );

        // Resolve the host — should list the local proc in children.
        let host_resp = admin_ref
            .resolve(&client, host_node_ref.to_string())
            .await
            .unwrap();
        let host_node = host_resp.0.unwrap();
        let local_proc_node_ref = crate::introspect::NodeRef::Proc(local_proc_id.clone());
        assert!(
            host_node.children.contains(&local_proc_node_ref),
            "host children {:?} should contain local proc {:?}",
            host_node.children,
            local_proc_node_ref
        );

        // Resolve the local proc — should contain the root client actor.
        let proc_resp = admin_ref
            .resolve(&client, local_proc_id.to_string())
            .await
            .unwrap();
        let proc_node = proc_resp.0.unwrap();
        assert!(
            matches!(proc_node.properties, NodeProperties::Proc { .. }),
            "expected Proc properties, got {:?}",
            proc_node.properties
        );
        let root_client_node_ref = crate::introspect::NodeRef::Actor(root_client_actor_id.clone());
        assert!(
            proc_node.children.contains(&root_client_node_ref),
            "local proc children {:?} should contain root client actor {:?}",
            proc_node.children,
            root_client_node_ref
        );

        // Resolve the root client actor — parent should be the local proc.
        let client_resp = admin_ref
            .resolve(&client, root_client_actor_id.to_string())
            .await
            .unwrap();
        let client_node = client_resp.0.unwrap();
        assert!(
            matches!(client_node.properties, NodeProperties::Actor { .. }),
            "expected Actor properties, got {:?}",
            client_node.properties
        );
        assert_eq!(
            client_node.parent,
            Some(local_proc_node_ref),
            "root client parent should be the local proc"
        );
    }

    // Verifies that the SKILL.md template contains the canonical
    // strings that agents and tests rely on. Prevents silent drift or
    // accidental removal.
    #[test]
    fn test_skill_md_contains_canonical_strings() {
        let template = SKILL_MD_TEMPLATE;
        assert!(
            template.contains("GET {base}/v1/root"),
            "SKILL.md must document the root endpoint"
        );
        assert!(
            template.contains("GET {base}/v1/{reference}"),
            "SKILL.md must document the reference endpoint"
        );
        assert!(
            template.contains("NodePayload"),
            "SKILL.md must mention the NodePayload response type"
        );
        assert!(
            template.contains("GET {base}/SKILL.md"),
            "SKILL.md must document itself"
        );
        assert!(
            template.contains("{base}"),
            "SKILL.md must use {{base}} placeholder for interpolation"
        );
    }

    // Verifies the navigation identity invariant (see module docs):
    //
    // 1. payload.identity == reference_string used to resolve it.
    // 2. For each child reference C of a resolved node P,
    //    resolve(C).parent == P.identity.
    //
    // Walks the entire tree starting from root, checking both
    // properties at every reachable node.
    #[tokio::test]
    async fn test_navigation_identity_invariant() {
        use hyperactor::Proc;
        use hyperactor::channel::ChannelTransport;

        use crate::host::Host;
        use crate::host::LocalProcManager;
        use crate::host_mesh::host_agent::ProcManagerSpawnFn;
        use crate::proc_agent::ProcAgent;

        // Stand up a local host with a HostAgent.
        let spawn: ProcManagerSpawnFn =
            Box::new(|proc| Box::pin(std::future::ready(ProcAgent::boot_v1(proc, None))));
        let manager: LocalProcManager<ProcManagerSpawnFn> = LocalProcManager::new(spawn);
        let host: Host<LocalProcManager<ProcManagerSpawnFn>> =
            Host::new(manager, ChannelTransport::Unix.any())
                .await
                .unwrap();
        let host_addr = host.addr().clone();
        let system_proc = host.system_proc().clone();
        let host_agent_handle = system_proc.spawn_with_label(
            crate::host_mesh::host_agent::HOST_MESH_AGENT_ACTOR_NAME,
            HostAgent::new_local(host),
        );
        HostAgent::wait_initialized(&host_agent_handle)
            .await
            .unwrap();
        let host_agent_ref: ActorRef<HostAgent> = host_agent_handle.bind();
        let host_addr_str = host_addr.to_string();

        // Spawn MeshAdminAgent on a dedicated test proc.
        // NOTE: Does not conform to SA-5 (caller-local placement).
        // Production uses host_mesh::spawn_admin(). White-box test setup.
        let admin_proc = Proc::direct(ChannelTransport::Unix.any(), "admin".to_string()).unwrap();
        use hyperactor::testing::proc_supervison::ProcSupervisionCoordinator;
        let _supervision = ProcSupervisionCoordinator::set(&admin_proc).await.unwrap();
        let admin_handle = admin_proc.spawn_with_label(
            MESH_ADMIN_ACTOR_NAME,
            MeshAdminAgent::new(
                vec![(host_addr_str, host_agent_ref)],
                None,
                ephemeral_listener(),
                None,
            ),
        );
        let admin_ref: ActorRef<MeshAdminAgent> = admin_handle.bind();

        let client_proc = Proc::direct(ChannelTransport::Unix.any(), "client".to_string()).unwrap();
        let client = client_proc.client("client");

        // Walk the tree breadth-first, checking the invariant at every node.
        // Each entry is (reference_string, expected_parent_identity).
        let mut queue: std::collections::VecDeque<(String, Option<crate::introspect::NodeRef>)> =
            std::collections::VecDeque::new();
        queue.push_back(("root".to_string(), None));

        let mut visited = std::collections::HashSet::new();
        while let Some((ref_str, expected_parent)) = queue.pop_front() {
            if !visited.insert(ref_str.clone()) {
                continue;
            }

            let resp = admin_ref.resolve(&client, ref_str.clone()).await.unwrap();
            let node = resp.0.unwrap();

            // NI-1: identity display matches the reference used.
            assert_eq!(
                node.identity.to_string(),
                ref_str,
                "identity mismatch: resolved '{}' but payload.identity = '{}'",
                ref_str,
                node.identity
            );

            // NI-2: parent matches the parent node's identity.
            assert_eq!(
                node.parent, expected_parent,
                "parent mismatch for '{}': expected {:?}, got {:?}",
                ref_str, expected_parent, node.parent
            );

            // Enqueue children with this node's identity as their
            // expected parent.
            for child_ref in &node.children {
                let child_str = child_ref.to_string();
                if !visited.contains(&child_str) {
                    queue.push_back((child_str, Some(node.identity.clone())));
                }
            }
        }

        // Sanity: we should have visited at least root, host, a
        // proc, and an actor.
        assert!(
            visited.len() >= 4,
            "expected at least 4 nodes in the tree, visited {}",
            visited.len()
        );
    }

    // Exercises SP-1..SP-4 for host/proc payloads.
    #[tokio::test]
    async fn test_system_proc_identity() {
        use hyperactor::Proc;
        use hyperactor::channel::ChannelTransport;

        use crate::host::Host;
        use crate::host::LocalProcManager;
        use crate::host_mesh::host_agent::ProcManagerSpawnFn;
        use crate::proc_agent::ProcAgent;

        // -- 1. Stand up a local in-process Host with a HostAgent --
        let spawn: ProcManagerSpawnFn =
            Box::new(|proc| Box::pin(std::future::ready(ProcAgent::boot_v1(proc, None))));
        let manager: LocalProcManager<ProcManagerSpawnFn> = LocalProcManager::new(spawn);
        let host: Host<LocalProcManager<ProcManagerSpawnFn>> =
            Host::new(manager, ChannelTransport::Unix.any())
                .await
                .unwrap();
        let host_addr = host.addr().clone();
        let system_proc = host.system_proc().clone();
        let system_proc_id = system_proc.proc_addr().clone();
        let host_agent_handle = system_proc.spawn_with_label(
            crate::host_mesh::host_agent::HOST_MESH_AGENT_ACTOR_NAME,
            HostAgent::new_local(host),
        );
        HostAgent::wait_initialized(&host_agent_handle)
            .await
            .unwrap();
        let host_agent_ref: ActorRef<HostAgent> = host_agent_handle.bind();
        let host_addr_str = host_addr.to_string();

        // -- 2. Spawn MeshAdminAgent on a dedicated test proc --
        // NOTE: This does not conform to SA-5 (caller-local placement).
        // Production uses host_mesh::spawn_admin(). This is a white-box
        // test of admin behavior, not placement.
        let admin_proc = Proc::direct(ChannelTransport::Unix.any(), "admin".to_string()).unwrap();
        use hyperactor::testing::proc_supervison::ProcSupervisionCoordinator;
        let _supervision = ProcSupervisionCoordinator::set(&admin_proc).await.unwrap();
        let admin_handle = admin_proc.spawn_with_label(
            MESH_ADMIN_ACTOR_NAME,
            MeshAdminAgent::new(
                vec![(host_addr_str.clone(), host_agent_ref.clone())],
                None,
                ephemeral_listener(),
                None,
            ),
        );
        let admin_ref: ActorRef<MeshAdminAgent> = admin_handle.bind();

        // -- 3. Create a bare client instance for sending messages --
        let client_proc = Proc::direct(ChannelTransport::Unix.any(), "client".to_string()).unwrap();
        let client = client_proc.client("client");

        // -- 4. Resolve the host to get its children --
        let host_ref_str =
            crate::introspect::NodeRef::Host(host_agent_ref.actor_addr().clone()).to_string();
        let host_resp = admin_ref
            .resolve(&client, host_ref_str.clone())
            .await
            .unwrap();
        let host_node = host_resp.0.unwrap();
        assert!(
            !host_node.children.is_empty(),
            "host should have at least one proc child"
        );

        // -- 5. Find a system proc child via system_children --
        let system_children = match &host_node.properties {
            NodeProperties::Host {
                system_children, ..
            } => system_children.clone(),
            other => panic!("expected Host properties, got {:?}", other),
        };
        // Procs are never system — host system_children should be empty.
        assert!(
            system_children.is_empty(),
            "host system_children should be empty (procs are never system), got {:?}",
            system_children
        );
        // Verify host properties derived from attrs.
        assert!(
            matches!(&host_node.properties, NodeProperties::Host { .. }),
            "expected Host properties"
        );

        // -- 6. Verify host children contain the system proc --
        let expected_system_ref = crate::introspect::NodeRef::Proc(system_proc_id.clone());
        assert!(
            host_node.children.contains(&expected_system_ref),
            "host children {:?} should contain the system proc ref {:?}",
            host_node.children,
            expected_system_ref
        );

        // -- 7. Resolve a proc child --
        let proc_child_ref = &host_node.children[0];
        let proc_resp = admin_ref
            .resolve(&client, proc_child_ref.to_string())
            .await
            .unwrap();
        let proc_node = proc_resp.0.unwrap();

        assert_eq!(
            proc_node.identity, *proc_child_ref,
            "identity must match the proc ref from the host's children list"
        );

        assert!(
            matches!(proc_node.properties, NodeProperties::Proc { .. }),
            "expected NodeProperties::Proc, got {:?}",
            proc_node.properties
        );

        let host_node_ref = crate::introspect::NodeRef::Host(host_agent_ref.actor_addr().clone());
        assert_eq!(
            proc_node.parent,
            Some(host_node_ref),
            "proc parent should be the host reference"
        );

        // as_of is a SystemTime — just verify it's not the epoch.
        assert!(
            proc_node.as_of > std::time::UNIX_EPOCH,
            "as_of should be after the epoch"
        );

        // Verify proc properties derived from attrs.
        assert!(
            matches!(&proc_node.properties, NodeProperties::Proc { .. }),
            "expected Proc properties"
        );
    }

    // -- AdminHandle / PublishedHandle tests --

    // AdminHandle::parse — all four cases.
    #[test]
    fn test_admin_handle_parse_https_url() {
        let h = super::AdminHandle::parse("https://myhost:1729");
        assert!(matches!(h, super::AdminHandle::Url(u) if u == "https://myhost:1729"));
    }

    #[test]
    fn test_admin_handle_parse_bare_host_port() {
        // Bare host:port → inferred as https://host:port.
        let h = super::AdminHandle::parse("myhost:1729");
        assert!(
            matches!(h, super::AdminHandle::Url(ref u) if u == "https://myhost:1729"),
            "bare host:port should become https://host:port, got: {:?}",
            matches!(h, super::AdminHandle::Url(_))
        );
    }

    #[test]
    fn test_admin_handle_parse_mast() {
        let h = super::AdminHandle::parse("mast_conda:///my-job");
        assert!(matches!(
            h,
            super::AdminHandle::Published(super::PublishedHandle::Mast(_))
        ));
    }

    #[test]
    fn test_admin_handle_parse_unsupported() {
        // Bare hostname with no port → Unsupported (no port, scheme inference fails).
        let h = super::AdminHandle::parse("junk_hostname_no_port");
        assert!(matches!(h, super::AdminHandle::Unsupported(_)));
    }

    #[tokio::test]
    async fn test_admin_handle_resolve_url_returns_url() {
        let h = super::AdminHandle::parse("https://myhost:1729");
        let result = h.resolve(None).await.unwrap();
        assert_eq!(result, "https://myhost:1729");
    }

    #[tokio::test]
    async fn test_admin_handle_resolve_published_returns_error() {
        let h = super::AdminHandle::parse("mast_conda:///test-job");
        let err = format!("{:#}", h.resolve(Some(1729)).await.unwrap_err());
        assert!(
            err.contains("not yet implemented"),
            "expected 'not yet implemented' in error, got: {}",
            err
        );
    }

    #[tokio::test]
    async fn test_admin_handle_resolve_unsupported_returns_error() {
        let h = super::AdminHandle::parse("junk_hostname_no_port");
        let err = format!("{:#}", h.resolve(None).await.unwrap_err());
        assert!(
            err.contains("unrecognized admin handle"),
            "expected 'unrecognized admin handle' in error, got: {}",
            err
        );
    }

    // resolve_mast_handle delegates to PublishedHandle::resolve.
    // Error text changed from "disabled" to "not yet implemented".
    #[tokio::test]
    async fn test_resolve_mast_handle_returns_not_yet_implemented_error() {
        let result = super::resolve_mast_handle("mast_conda:///test-job", Some(1729)).await;
        let err = format!("{:#}", result.unwrap_err());
        assert!(
            err.contains("not yet implemented"),
            "expected 'not yet implemented' in error, got: {}",
            err
        );
    }

    // -- AdminInfo::new() constructor tests --

    // Constructor guarantee: valid https URL produces correct host.
    #[test]
    fn test_admin_info_new_derives_host_from_url() {
        let info = super::AdminInfo::new(
            "actor".to_string(),
            "proc".to_string(),
            "https://myhost.example.com:1729".to_string(),
        )
        .unwrap();
        assert_eq!(info.host, "myhost.example.com");
        assert_eq!(info.url, "https://myhost.example.com:1729");
    }

    // Constructor guarantee: invalid URL is rejected.
    #[test]
    fn test_admin_info_new_rejects_invalid_url() {
        let result = super::AdminInfo::new(
            "actor".to_string(),
            "proc".to_string(),
            "not a url".to_string(),
        );
        assert!(result.is_err(), "invalid URL must be rejected");
    }

    // Constructor guarantee: URL with no host is rejected.
    #[test]
    fn test_admin_info_new_rejects_url_without_host() {
        // data: URLs have no host component.
        let result = super::AdminInfo::new(
            "actor".to_string(),
            "proc".to_string(),
            "data:text/plain,hello".to_string(),
        );
        assert!(result.is_err(), "URL without host must be rejected");
    }

    // -- Placement test (SA-5) --

    // Exercises the real public entrypoint and checks SA-5 via
    // ActorRef reachability on the caller proc.
    #[tokio::test]
    async fn test_spawn_admin_places_on_caller_proc() {
        use hyperactor::Proc;
        use hyperactor::channel::ChannelTransport;
        use hyperactor::testing::proc_supervison::ProcSupervisionCoordinator;

        use crate::host_mesh::HostMesh;

        // 1. Stand up a local in-process host mesh.
        let host_mesh = HostMesh::local().await.unwrap();

        // 2. Create a separate caller proc with an actor instance.
        let caller_proc = Proc::direct(ChannelTransport::Unix.any(), "caller".to_string()).unwrap();
        let _supervision = ProcSupervisionCoordinator::set(&caller_proc).await.unwrap();
        let caller_cx = caller_proc.client("caller");

        // 3. Call the real public entrypoint.
        let admin_ref = crate::host_mesh::spawn_admin(
            [&host_mesh],
            &caller_cx,
            Some("[::]:0".parse().unwrap()),
            None,
        )
        .await
        .unwrap();

        // 4. Prove the returned ActorRef is usable: fetch the URL
        //    via get_admin_addr. This also proves the admin is on
        //    caller_proc (undeliverable if not).
        let admin_url = admin_ref
            .get_admin_addr(&caller_cx)
            .await
            .unwrap()
            .addr
            .expect("SA-5: admin must report an address");
        assert!(
            !admin_url.is_empty(),
            "spawn_admin ref must yield a non-empty URL"
        );
    }

    // AI-1..AI-3: GET /v1/admin HTTP route test requires TLS certs
    // (fbcode_build enforces mTLS). Covered by integration tests in
    // fbcode//monarch/hyperactor_mesh/test/mesh_admin_integration.
    // AI-4 is a constructor guarantee tested via AdminInfo::new() above.

    // Verifies that GET /v1/{proc_id} reflects actors spawned directly
    // on a proc — bypassing ProcAgent's gspawn message and therefore
    // never triggering publish_introspect_properties — so that the
    // resolved children list is always derived from live proc state.
    //
    // Regression guard for the bug introduced in 9a08d559: the switch
    // from a live handle_introspect to a cached publish model made
    // supervision-spawned actors (e.g. every sieve actor after
    // sieve[0]) invisible to the TUI.
    //
    // Exercises PA-1 (see module doc). See also
    // proc_agent::tests::test_query_child_proc_returns_live_children.
    #[tokio::test]
    async fn test_proc_children_reflect_directly_spawned_actors() {
        use hyperactor::Proc;
        use hyperactor::actor::ActorStatus;
        use hyperactor::channel::ChannelTransport;
        use hyperactor::testing::proc_supervison::ProcSupervisionCoordinator;

        use crate::host_mesh::host_agent::HostAgent;
        use crate::proc_agent::PROC_AGENT_ACTOR_NAME;
        use crate::proc_agent::ProcAgent;

        // User proc: own ephemeral Unix socket, own ProcAgent.
        let user_proc =
            Proc::direct(ChannelTransport::Unix.any(), "user_proc".to_string()).unwrap();
        let agent_handle = ProcAgent::boot_v1(user_proc.clone(), None).unwrap();
        agent_handle
            .status()
            .wait_for(|s| matches!(s, ActorStatus::Idle))
            .await
            .unwrap();

        // MeshAdminAgent: register a stand-in "host" on the user proc,
        // so it is the sole host at the user proc's address. It has no
        // QueryChild handler, so QueryChild → not_found → fallback to
        // proc_agent, the path being tested.
        // NOTE: Does not conform to SA-5 (caller-local placement).
        // White-box test of proc-agent fallback, not placement.
        let stand_in: ActorRef<HostAgent> = ActorRef::attest(
            user_proc
                .spawn_with_label("stand_in_host", TestIntrospectableActor)
                .bind::<TestIntrospectableActor>()
                .actor_addr()
                .clone(),
        );
        let admin_proc = Proc::direct(ChannelTransport::Unix.any(), "admin".to_string()).unwrap();
        let _supervision = ProcSupervisionCoordinator::set(&admin_proc).await.unwrap();
        let admin_handle = admin_proc.spawn_with_label(
            MESH_ADMIN_ACTOR_NAME,
            MeshAdminAgent::new(
                vec![(String::new(), stand_in)],
                None,
                ephemeral_listener(),
                None,
            ),
        );
        let admin_ref: ActorRef<MeshAdminAgent> = admin_handle.bind();

        let client_proc = Proc::direct(ChannelTransport::Unix.any(), "client".to_string()).unwrap();
        let client = client_proc.client("client");

        // Resolve the user proc via MeshAdminAgent. The stand-in
        // returns not_found for QueryChild → fallback to proc_agent[0]
        // QueryChild(Addr::Proc) → live NodeProperties::Proc.
        let user_proc_ref = user_proc.proc_addr().to_string();
        let resp = admin_ref
            .resolve(&client, user_proc_ref.clone())
            .await
            .unwrap();
        let node = resp.0.unwrap();
        assert!(
            matches!(node.properties, NodeProperties::Proc { .. }),
            "expected Proc, got {:?}",
            node.properties
        );
        let initial_count = node.children.len();
        assert!(
            node.children
                .iter()
                .any(|c| c.to_string().contains(PROC_AGENT_ACTOR_NAME)),
            "initial children {:?} should contain proc_agent",
            node.children
        );

        // Spawn an actor directly on the user proc, bypassing gspawn.
        // This simulates how sieve[0] spawns sieve[1], sieve[2], etc.
        user_proc.spawn_with_label("extra_actor", TestIntrospectableActor);

        // Resolve again — the new actor must appear immediately
        // without any republish, proving PA-1 is satisfied.
        let resp2 = admin_ref
            .resolve(&client, user_proc_ref.clone())
            .await
            .unwrap();
        let node2 = resp2.0.unwrap();
        assert!(
            matches!(node2.properties, NodeProperties::Proc { .. }),
            "expected Proc, got {:?}",
            node2.properties
        );
        assert!(
            node2
                .children
                .iter()
                .any(|c| c.to_string().contains("extra_actor")),
            "after direct spawn, children {:?} should contain extra_actor",
            node2.children
        );
        assert!(
            node2.children.len() > initial_count,
            "expected at least {} children after direct spawn, got {:?}",
            initial_count + 1,
            node2.children
        );
    }

    // -- pyspy bridge input validation tests --
    //
    // Tests for the v1 proc-reference strictness contract (see
    // introspect module doc): the py-spy bridge accepts only
    // ProcAddr-form references and rejects other forms as bad_request.

    #[test]
    fn pyspy_parse_empty_reference() {
        // v1 contract: empty input → bad_request.
        let err = parse_proc_reference("").unwrap_err();
        assert_eq!(err.code, "bad_request");
        assert!(err.message.contains("empty"));
    }

    #[test]
    fn pyspy_parse_slash_only() {
        // v1 contract: slash-only (axum wildcard artifact) → bad_request.
        let err = parse_proc_reference("/").unwrap_err();
        assert_eq!(err.code, "bad_request");
        assert!(err.message.contains("empty"));
    }

    #[test]
    fn pyspy_parse_malformed_percent_encoding() {
        // v1 contract: malformed encoding → bad_request.
        // %FF%FE is not valid UTF-8.
        let err = parse_proc_reference("%FF%FE").unwrap_err();
        assert_eq!(err.code, "bad_request");
        assert!(err.message.contains("percent-encoding"));
    }

    #[test]
    fn pyspy_parse_invalid_proc_id() {
        // v1 contract: non-ProcAddr reference → bad_request.
        let err = parse_proc_reference("not-a-valid-proc-id").unwrap_err();
        assert_eq!(err.code, "bad_request");
        assert!(err.message.contains("invalid proc reference"));
    }

    #[test]
    fn pyspy_parse_valid_proc_reference() {
        // v1 contract: valid ProcAddr → accepted.
        let addr: SocketAddr = "127.0.0.1:9000".parse().unwrap();
        let proc_id = test_proc_id_with_addr(ChannelAddr::Tcp(addr), "myproc");
        let proc_id_str = proc_id.to_string();

        let (decoded, parsed) = parse_proc_reference(&proc_id_str).unwrap();
        assert_eq!(decoded, proc_id_str);
        assert_eq!(parsed, proc_id);
    }

    #[test]
    fn pyspy_parse_strips_leading_slash() {
        // v1 contract: leading slash from axum wildcard is stripped.
        let addr: SocketAddr = "127.0.0.1:9000".parse().unwrap();
        let proc_id = test_proc_id_with_addr(ChannelAddr::Tcp(addr), "myproc");
        let with_slash = format!("/{}", proc_id);

        let (_, parsed) = parse_proc_reference(&with_slash).unwrap();
        assert_eq!(parsed, proc_id);
    }

    /// PS-12: a registered service proc routes to HostAgent.
    #[test]
    fn route_proc_handler_service_proc_yields_host() {
        let addr: SocketAddr = "127.0.0.1:9000".parse().unwrap();
        let proc_id = ProcAddr::instance(ChannelAddr::Tcp(addr), SERVICE_PROC_NAME);
        let host_agents =
            HashSet::from([proc_id.actor_addr(HOST_MESH_AGENT_ACTOR_NAME).id().clone()]);
        for addr in ["tcp:127.0.0.1:9000", "tcp:[::1]:9000"] {
            let proc_addr = ProcAddr::new(
                proc_id.id().clone(),
                addr.parse::<ChannelAddr>().unwrap().into(),
            );
            let handler = route_proc_handler(&host_agents, &proc_addr.to_string()).unwrap();
            match handler {
                ResolvedProcHandler::Host(host) => {
                    assert_eq!(host.actor_addr().proc_addr(), proc_addr);
                }
                ResolvedProcHandler::Proc(_) => panic!("registered service proc resolved to Proc"),
            }
        }
    }

    /// PS-12: an unregistered worker proc routes to ProcAgent.
    #[test]
    fn route_proc_handler_worker_proc_yields_proc() {
        let addr: SocketAddr = "127.0.0.1:9000".parse().unwrap();
        let proc_id = test_proc_id_with_addr(ChannelAddr::Tcp(addr), "worker_0");
        let handler = route_proc_handler(&HashSet::new(), &proc_id.to_string()).unwrap();
        assert!(
            matches!(handler, ResolvedProcHandler::Proc(_)),
            "an unregistered worker proc should resolve to Proc"
        );
    }

    /// PS-12: a registered instance proc routes to HostAgent regardless of label.
    #[test]
    fn route_proc_handler_registered_instance_yields_host() {
        let addr: SocketAddr = "127.0.0.1:9000".parse().unwrap();
        let proc_id = ProcAddr::new(
            ProcId::instance(Label::strip("host-control")),
            ChannelAddr::Tcp(addr).into(),
        );
        let host_agents =
            HashSet::from([proc_id.actor_addr(HOST_MESH_AGENT_ACTOR_NAME).id().clone()]);
        let handler = route_proc_handler(&host_agents, &proc_id.to_string()).unwrap();
        assert!(
            matches!(handler, ResolvedProcHandler::Host(_)),
            "a registered proc should resolve to Host regardless of its label"
        );
    }

    #[test]
    fn route_proc_handler_service_label_without_host_registration_yields_proc() {
        let addr: SocketAddr = "127.0.0.1:9000".parse().unwrap();
        let proc_id = ProcAddr::new(
            ProcId::instance(Label::strip(SERVICE_PROC_NAME)),
            ChannelAddr::Tcp(addr).into(),
        );
        let handler = route_proc_handler(&HashSet::new(), &proc_id.to_string()).unwrap();
        assert!(
            matches!(handler, ResolvedProcHandler::Proc(_)),
            "an unregistered proc must not become a host service based on its label"
        );
    }
}

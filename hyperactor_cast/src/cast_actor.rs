/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The CastActor: a system actor that bootstraps and manages casting domains.
//!
//! ## Cast actor invariants (CA-*)
//!
//! - **CA-1 (direct-delivery equivalence):** The cast overlay is a transport
//!   optimization. It preserves the logical behavior of sending directly to
//!   every destination. It does not provide atomic fanout; each destination
//!   can fail independently.
//! - **CA-2 (domain coverage):** A domain's routing branches are nonempty,
//!   disjoint, and together cover the complete domain region. In the absence
//!   of delivery failures, each destination receives the message exactly once.
//! - **CA-3 (setup ordering):** Domain materialization sends setup before any
//!   cast from the returned handle. Correctness relies on Hyperactor preserving
//!   message order between each sender and relay entry point.
//! - **CA-4 (destination ordering):** The originating sender allocates one
//!   sequence number for each destination before fanout. Routing partitions
//!   these sequences but does not replace or reorder them.
//! - **CA-5 (route independence):** Route topology must not change message
//!   headers, port behavior, or the logical result of a valid reducer.
//! - **CA-6 (domain isolation):** A `CastActor` can serve many domains, including
//!   domains with overlapping destination actors. Creating or destroying one
//!   domain must not change another domain.
//! - **CA-7 (domain lifecycle):** `CastDomainRef::destroy` is idempotent,
//!   best-effort routing-state cleanup, not destination revocation. A domain
//!   outlives its destination actors, callers do not cast after destruction,
//!   and CastActors retain no tombstones for destroyed domains.
//! - **CA-8 (failure containment):** Cast-message processing and delivery
//!   failures must not fail the shared `CastActor`. Failures are returned to
//!   the originating sender when the origin can be recovered.
//! - **CA-9 (domain identity):** A domain id names one routing tree. Ids from
//!   [`CastDomainId::for_destinations`] are shared by every domain over the
//!   same region, ordered actor IDs, and tiling policy. Those domains share
//!   relay state, including its destruction. An actor may acquire additional
//!   addresses, but each published address must remain valid for the actor's
//!   lifetime. Relays keep the addresses installed first.

use std::collections::HashMap;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::OnceLock;

use anyhow::Result;
use async_trait::async_trait;
use hyperactor::Actor;
use hyperactor::ActorAddr;
use hyperactor::ActorRef;
use hyperactor::Context;
use hyperactor::Endpoint as _;
use hyperactor::EndpointLocation;
use hyperactor::Handler;
use hyperactor::IdleFlushPortRefRepr;
use hyperactor::Instance;
use hyperactor::OncePortRefRepr;
use hyperactor::PortRef;
use hyperactor::PortRefRepr;
use hyperactor::ProcAddr;
use hyperactor::RemoteEndpoint as _;
use hyperactor::Uid;
use hyperactor::accum::ReducerMode;
use hyperactor::context;
use hyperactor::id::Label;
use hyperactor::mailbox::DeliveryFailure;
use hyperactor::mailbox::DeliveryFailureReport;
use hyperactor::mailbox::MailboxSender;
use hyperactor::mailbox::MessageEnvelope;
use hyperactor::mailbox::TransportFailure;
use hyperactor::mailbox::TransportFailureReason;
use hyperactor::mailbox::Undeliverable;
use hyperactor::mailbox::UndeliverableMailboxSender;
use hyperactor::mailbox::UndeliverableReason;
use hyperactor::mailbox::monitored_return_handle;
use hyperactor::ordering::SEQ_INFO;
use hyperactor::ordering::SeqInfo;
use hyperactor::ordering::SeqKey;
use hyperactor::port::ControlPort;
use hyperactor::port::Port;
use hyperactor::value_mesh::ValueMesh;
use hyperactor_config::Flattrs;
use hyperactor_config::NonZeroUsize as ConfigNonZeroUsize;
use ndslice::Point;
use ndslice::Region;
use ndslice::Slice;
use ndslice::view::Ranked;
use ndslice::view::ViewExt;
use serde::Deserialize;
use serde::Serialize;
use typeuri::Named;
use uuid::Uuid;

use crate::tile::MaterializedTile;
use crate::tile::Tile;
pub use crate::tile::TilingPolicy;

const DESTINATION_DIM: &str = "destination";

hyperactor_config::declare_attrs! {
    /// Point associated with a cast delivery or actor construction.
    ///
    /// Message headers carry the recipient's point in the current casting
    /// domain. An `ActorEnvironment` may carry an inherited construction point;
    /// it does not establish actor-mesh membership.
    pub attr CAST_POINT: Point;

    /// Header stamped on each locally delivered message with the
    /// original sender that initiated the cast.
    pub attr CAST_ORIGINATING_SENDER: ActorAddr;

    /// The multicast phase that attached context to a delivery failure.
    pub attr CAST_FAILURE_PHASE: String;

    /// The cast actor that attached multicast context to a delivery failure.
    pub attr CAST_FAILURE_CAST_ACTOR: ActorAddr;

    /// The originating cast sender.
    pub attr CAST_FAILURE_ORIGIN: ActorAddr;

    /// The return port used to send the undeliverable message to the origin.
    pub attr CAST_FAILURE_RETURN_PORT: String;
}

#[cfg(test)]
hyperactor_config::declare_attrs! {
    /// Header stamped in tests with the cast tree path used to reach this
    /// recipient.
    pub attr CAST_LINEAGE: Vec<ActorAddr>;
}

/// Wire-compatible mirror of `hyperactor_mesh::resource::RankRepr`.
///
/// `hyperactor_cast` cannot depend on `hyperactor_mesh` without creating a
/// crate cycle, but cast delivery still needs to stamp the rank multipart part
/// for messages whose handlers read rank from the payload. The part is tagged
/// with `RankRepr`'s typename, so this mirror must match it exactly.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResourceRankRepr(Option<usize>);

impl Named for ResourceRankRepr {
    fn typename() -> &'static str {
        "hyperactor_mesh::resource::RankRepr"
    }
}

/// Pure, data-only identifier for a cast domain.
///
/// This type contains no runtime references (e.g. `ActorRef`) and can
/// be freely serialized, cloned, and shared.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CastDomainId {
    /// Unique identifier for this domain's installed communication plan.
    domain_id: Uid,
}

impl CastDomainId {
    /// Create a new domain id.
    pub fn new() -> Self {
        Self {
            domain_id: Uid::anonymous(),
        }
    }

    /// The id of the domain over `destinations` routed by `tiling_policy`.
    ///
    /// The id is a digest of the region, ordered actor IDs, and tiling policy.
    /// Another address for the same actor preserves the domain ID (CA-9).
    /// Equal inputs get equal ids within one build; ids derived by different
    /// builds may differ, which loses only the shared routing state.
    pub fn for_destinations(
        destinations: &ValueMesh<CastDestination>,
        tiling_policy: TilingPolicy,
    ) -> Self {
        let mut hasher = DefaultHasher::new();
        destinations.region().hash(&mut hasher);
        tiling_policy.hash(&mut hasher);
        for destination in destinations.values() {
            destination.actor.id().hash(&mut hasher);
        }
        Self {
            domain_id: Uid::instance_from_value(hasher.finish(), None),
        }
    }

    /// The domain's unique identifier.
    pub fn domain_id(&self) -> &Uid {
        &self.domain_id
    }

    /// Materialize this domain id over concrete routing nodes and return an
    /// addressable domain handle.
    ///
    /// Each present node identifies the `CastActor` that relays its subtree and
    /// the destinations delivered locally by that actor. An absent node is
    /// bypassed during setup. A tree that bypasses a failed relay needs a new
    /// domain id. If the destinations and tiling policy are unchanged, use
    /// [`CastDomainId::new`] to distinguish the new tree (CA-9).
    pub fn materialize(
        self,
        cx: &impl context::Actor,
        nodes: Arc<ValueMesh<Option<CastNode>>>,
        tiling_policy: TilingPolicy,
        headers: Flattrs,
    ) -> anyhow::Result<CastDomainRef> {
        let root_tile = MaterializedTile::from_value_mesh_with_tile(
            Tile::from_view(nodes.region()),
            Arc::clone(&nodes),
        );

        let destination_count = nodes
            .values()
            .flatten()
            .map(|node| node.destinations.len())
            .sum();

        anyhow::ensure!(
            destination_count > 0,
            "cast domain must contain at least one destination"
        );

        let destination_region = Region::new(
            vec![DESTINATION_DIM.to_string()],
            Slice::new_row_major(vec![destination_count]),
        );

        let root_node = root_tile
            .root_item()
            .and_then(Option::as_ref)
            .ok_or_else(|| anyhow::anyhow!("cast routing mesh must contain a root node"))?
            .clone();

        let child_tiles = next_tiles(tiling_policy, &root_tile);

        let children = CastTree::try_from_tiles(&root_tile, &destination_region, &child_tiles)?;

        for (child, tile) in children.iter().zip(child_tiles) {
            child.root_node.cast_actor.port().post_with_headers(
                cx,
                headers.clone(),
                CreateCastDomain {
                    cast_domain_id: self.clone(),
                    remaining_region: child.remaining_region.clone(),
                    tiling_policy,
                    tile,
                },
            );
        }

        Ok(CastDomainRef {
            id: self,
            tree: CastTree {
                root_node,
                remaining_region: destination_region.clone(),
                children,
            },
            sequencing: CastSequencing {
                nodes,
                region: destination_region,
                seq_keys: Arc::new(OnceLock::new()),
            },
        })
    }
}

impl std::fmt::Display for CastDomainId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.domain_id)
    }
}

/// Opaque local handle for initiating work against a materialized cast domain.
///
/// Unlike [`CastDomainId`], this includes the root deliveries and relay
/// branches used to address the domain. Callers obtain this only by
/// materializing a [`CastDomainId`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CastDomainRef {
    id: CastDomainId,
    /// The cast tree, routed directly by the sender.
    tree: CastTree,
    /// State used to assign one sequence number to each destination.
    sequencing: CastSequencing,
}

/// State used to assign destination sequence numbers for each cast.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CastSequencing {
    /// Routing nodes in routing-mesh order.
    nodes: Arc<ValueMesh<Option<CastNode>>>,
    /// One sequence slot for each destination, in routing-node order.
    region: Region,
    /// Per-destination sequence keys in routing-node order.
    #[serde(skip)]
    seq_keys: Arc<OnceLock<Arc<Vec<SeqKey>>>>,
}

impl CastDomainRef {
    /// The pure identifier for this domain.
    pub fn id(&self) -> CastDomainId {
        self.id.clone()
    }

    /// The domain's unique identifier.
    pub fn domain_id(&self) -> &Uid {
        self.id.domain_id()
    }

    /// Cast a message to all members of this domain with caller-supplied headers.
    ///
    /// `headers` are the destination envelope headers supplied by the caller.
    /// The cast layer stamps cast-owned fields on top before delivering through
    /// the cast tree.
    pub fn cast<M: Serialize + Named>(
        &self,
        cx: &impl context::Actor,
        headers: Flattrs,
        message: M,
    ) -> anyhow::Result<()> {
        self.cast_with_return_undeliverable(cx, headers, message, true)
    }

    /// Cast a message with explicit undeliverable-return behavior.
    pub fn cast_with_return_undeliverable<M: Serialize + Named>(
        &self,
        cx: &impl context::Actor,
        headers: Flattrs,
        message: M,
        return_undeliverable: bool,
    ) -> anyhow::Result<()> {
        // Serialize before assigning sequence numbers: a failure after
        // assignment would leave a gap that stalls this sender's later casts.
        let data = wirevalue::Any::<wirevalue::encoding::Multipart>::serialize(&message)?;
        let (session_id, seqs) = self.sequencing.seqs_for_cast(cx)?;
        self.send(
            cx,
            headers,
            CastTarget::Handler {
                port: M::port(),
                session_id,
                seqs,
            },
            data,
            return_undeliverable,
        )
    }

    /// Cast `message` to the control port `port` of every member of this
    /// domain, such as [`ControlPort::Status`] with a
    /// [`hyperactor::StatusMessage`].
    ///
    /// Each destination receives the message directly, as a message posted to
    /// its control port does: outside the sender's order for that destination
    /// and outside the destination's work queue, so a busy destination's
    /// runtime still handles it.
    ///
    /// Reply ports in `message` are not split: each destination replies
    /// directly to the port's owner. A [`hyperactor::PortRef`] therefore
    /// receives one reply per destination. A [`hyperactor::OncePortRef`] made
    /// by opening a one-shot port receives only the first reply; to receive
    /// one from every destination, attest it over a port that accepts many,
    /// with [`hyperactor::OncePortRef::attest_reducible`] and no reducer.
    pub fn cast_control<M: Serialize + Named>(
        &self,
        cx: &impl context::Actor,
        headers: Flattrs,
        port: ControlPort,
        message: M,
    ) -> anyhow::Result<()> {
        self.send(
            cx,
            headers,
            CastTarget::Control {
                port,
                region: self.sequencing.region.clone(),
            },
            wirevalue::Any::<wirevalue::encoding::Multipart>::serialize(&message)?,
            true,
        )
    }

    fn send(
        &self,
        cx: &impl context::Actor,
        headers: Flattrs,
        target: CastTarget,
        data: wirevalue::Any<wirevalue::encoding::Multipart>,
        return_undeliverable: bool,
    ) -> anyhow::Result<()> {
        let cast_message = CastMessage {
            cast_domain_id: self.id.clone(),
            sender: cx.mailbox().actor_addr().clone(),
            target,
            #[cfg(test)]
            lineage: Vec::new(),
            headers,
            data,
            return_undeliverable,
        };

        self.tree
            .forward(cx, &cast_message, &ForwardLineage::default())
    }

    /// Release this cast domain after all destination actors have shut down.
    ///
    /// Before calling this method, the caller must ensure that every destination
    /// actor has reached a terminal state and cannot process further messages.
    /// Do not use `destroy` to prevent message delivery; shut down the destination
    /// actors first. Later casts may be rejected by the cast routing layer or by
    /// the stopped destination actors.
    ///
    /// This operation is best-effort and does not acknowledge completion.
    pub fn destroy(&self, cx: &impl context::Actor) {
        let origin = cx.mailbox().actor_addr().clone();
        for child in &self.tree.children {
            child.root_node.cast_actor.post(
                cx,
                DestroyCastDomain {
                    domain_id: self.id.clone(),
                    origin: origin.clone(),
                },
            );
        }
    }
}

impl CastSequencing {
    /// Allocate one normal sender-side sequence number per destination rank.
    ///
    /// This is the same model used by v1 `CommActor`: a complete `rank -> seq`
    /// snapshot is allocated once, then partitioned among region roots, so
    /// forwarding hops do not need route-local metadata to derive receiver
    /// ordering. `ValueMesh` preserves the domain rank space while allowing
    /// compact representations when seqs happen to be compressible.
    fn seqs_for_cast(&self, cx: &impl context::Actor) -> Result<(Uuid, ValueMesh<u64>)> {
        let sequencer = cx.instance().sequencer();

        Ok((
            sequencer.session_id(),
            ValueMesh::from_ranges_with_default(
                self.region.clone(),
                0,
                sequencer.assign_seqs(self.seq_keys.get_or_init(|| {
                    Arc::new(
                        (0..self.nodes.region().num_ranks())
                            .filter_map(|ordinal| self.nodes.get(ordinal).and_then(Option::as_ref))
                            .flat_map(|node| node.destinations.iter())
                            .map(|destination| SeqKey::for_handler(destination.actor()))
                            .collect(),
                    )
                })),
            )?,
        ))
    }
}

/// Return the next present routing tiles, promoting descendants through absent
/// tile roots.
///
/// Input:
///
/// ```text
/// A
/// |-- None
/// |   |-- C
/// |   `-- D
/// `-- E
/// ```
///
/// Output:
///
/// ```text
/// [
///   C,
///   D,
///   E,
/// ]
/// ```
fn next_tiles<T: 'static>(
    tiling_policy: TilingPolicy,
    tile: &MaterializedTile<Option<T>>,
) -> Vec<MaterializedTile<Option<T>>> {
    tiling_policy
        .children(tile.tile())
        .into_iter()
        .flat_map(|child| {
            let child = tile.subtile(child);

            if child.root_item().and_then(Option::as_ref).is_some() {
                vec![child]
            } else {
                next_tiles(tiling_policy, &child)
            }
        })
        .collect()
}

/// Well-known actor name for the [`CastActor`] system actor.
///
/// One `CastActor` is expected to run on every proc under this name. Internal
/// setup uses this known address to route setup commands to child tile roots.
pub const CAST_ACTOR_NAME: &str = "cast";

/// System actor that establishes casting domains.
///
/// One CastActor lives on every proc (well-known name [`CAST_ACTOR_NAME`]).
/// It installs and propagates [`CreateCastDomain`]. After a domain is set up,
/// the CastActor stores tile-local execution state in [`CastTree`] for
/// subsequent multicast routing.
#[derive(Debug, Default)]
#[hyperactor::export(
    handlers = [
        CreateCastDomain,
        DestroyCastDomain,
        CastMessage
    ],
)]
#[hyperactor::spawnable]
pub struct CastActor {
    /// Per-subtree routing state installed on this actor.
    installed_subtrees: HashMap<CastDomainId, CastTree>,
}

impl CastActor {
    /// Return the typed CastActor reference for a system proc.
    ///
    /// Input: host proc `host_0`. Output: `host_0::cast`.
    pub fn ref_for_proc(proc: ProcAddr) -> ActorRef<Self> {
        ActorRef::attest(ActorAddr::root(proc, Label::strip(CAST_ACTOR_NAME)))
    }
}

/// One materialized cast tree.
///
/// A stored tree contains its root and immediate children. Those child values
/// have empty `children`; their CastActors construct their own stored trees
/// when they handle [`CreateCastDomain`].
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CastTree {
    /// The root routing node of this subtree.
    root_node: CastNode,
    /// Destination region covered by this subtree.
    remaining_region: Region,
    /// Immediate child subtrees.
    children: Vec<CastTree>,
}

impl CastTree {
    /// Build shallow subtrees from child routing tiles and their destination regions.
    ///
    /// Input:
    ///
    /// ```text
    /// parent tile:             [cast_0{a0,a1}, None, cast_2{a2}, cast_3{a3,a4}, cast_4{a5}]
    /// parent remaining region: [a0, a1, a2, a3, a4, a5]
    /// child tiles:            [[cast_2{a2}, cast_3{a3,a4}], [cast_4{a5}]]
    /// ```
    ///
    /// Output:
    ///
    /// ```text
    /// [
    ///   CastTree { root_node: cast_2{a2}, remaining_region: [a2, a3, a4] },
    ///   CastTree { root_node: cast_4{a5}, remaining_region: [a5] },
    /// ]
    /// ```
    fn try_from_tiles(
        parent_tile: &MaterializedTile<Option<CastNode>>,
        parent_remaining_region: &Region,
        tiles: &[MaterializedTile<Option<CastNode>>],
    ) -> anyhow::Result<Vec<Self>> {
        let child_indices = tiles
            .iter()
            .enumerate()
            .map(|(index, tile)| (tile.root_rank(), index))
            .collect::<HashMap<_, _>>();

        let destination_offsets = {
            let mut destination_offsets = vec![None; tiles.len()];
            let mut destination_offset = 0;

            for rank in parent_tile.tile().ranks() {
                if let Some(child_index) = child_indices.get(&rank) {
                    destination_offsets[*child_index] = Some(destination_offset);
                }

                destination_offset += parent_tile
                    .item_at(rank)
                    .expect("parent tile must contain each of its ranks")
                    .as_ref()
                    .map_or(0, |node| node.destinations.len());
            }

            destination_offsets
        };

        tiles
            .iter()
            .zip(destination_offsets)
            .map(|(tile, destination_offset)| {
                let root_node = tile
                    .root_item()
                    .and_then(Option::as_ref)
                    .ok_or_else(|| anyhow::anyhow!("cast routing tile must contain a root node"))?
                    .clone();

                let destination_offset = destination_offset.ok_or_else(|| {
                    anyhow::anyhow!("child routing tile root must belong to its parent tile")
                })?;

                let destination_count = tile
                    .items()
                    .filter_map(Option::as_ref)
                    .map(|node| node.destinations.len())
                    .sum::<usize>();

                anyhow::ensure!(
                    destination_count > 0,
                    "cast subtree must contain at least one destination"
                );

                let destination_end = destination_offset
                    .checked_add(destination_count)
                    .ok_or_else(|| anyhow::anyhow!("child destination range overflowed"))?;

                anyhow::ensure!(
                    destination_end <= parent_remaining_region.num_ranks(),
                    "child destination range must belong to its parent"
                );

                let remaining_region = Region::new(
                    parent_remaining_region.labels().to_vec(),
                    parent_remaining_region.slice().select(
                        0,
                        destination_offset,
                        destination_end,
                        1,
                    )?,
                );

                Ok(Self {
                    root_node,
                    remaining_region,
                    children: Vec::new(),
                })
            })
            .collect()
    }
}

/// One destination actor and its position in the cast domain.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CastDestination {
    point_in_domain: Point,
    base_rank_in_domain: usize,
    actor: ActorAddr,
}

impl CastDestination {
    /// Build one logical destination for each actor.
    ///
    /// Input:
    ///
    /// ```text
    /// region ranks: [0 1]
    /// actors: [actor_0, actor_1]
    /// ```
    ///
    /// Output:
    ///
    /// ```text
    /// [
    ///   Destination(point=0, base_rank=0, actor=actor_0),
    ///   Destination(point=1, base_rank=1, actor=actor_1),
    /// ]
    /// ```
    pub fn mesh(region: Region, actors: Vec<ActorAddr>) -> anyhow::Result<ValueMesh<Self>> {
        anyhow::ensure!(
            actors.len() == region.num_ranks(),
            "cast domain member count must match the logical region"
        );

        let extent = region.extent();
        let destinations = region
            .slice()
            .iter()
            .zip(actors)
            .map(|(base_rank_in_domain, actor)| {
                let coordinates = region.slice().coordinates(base_rank_in_domain)?;

                Ok(Self {
                    point_in_domain: extent.point(coordinates)?,
                    base_rank_in_domain,
                    actor,
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;

        ValueMesh::new(region, destinations).map_err(Into::into)
    }

    /// Select destinations and rebuild their points for the sliced region.
    ///
    /// Input:
    ///
    /// ```text
    /// destinations: [actor_0, actor_1, actor_2, actor_3]
    /// region: select base ranks [1 3]
    /// ```
    ///
    /// Output:
    ///
    /// ```text
    /// [actor_1, actor_3]
    /// ```
    ///
    /// Each output node keeps its base rank and gets a point in the selected
    /// region.
    pub fn subset(
        destinations: &ValueMesh<Self>,
        region: Region,
    ) -> anyhow::Result<ValueMesh<Self>> {
        anyhow::ensure!(
            region.is_subset(destinations.region()),
            "cast domain slice must be a subset of the logical region"
        );

        let actors = region
            .slice()
            .iter()
            .map(|base_rank| {
                destinations
                    .get_by_base_rank(base_rank)
                    .map(|destination| destination.actor.clone())
                    .ok_or_else(|| anyhow::anyhow!("missing cast destination for rank {base_rank}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;

        Self::mesh(region, actors)
    }

    /// Return this destination's actor address.
    ///
    /// Input: `Destination(actor=host_0_actor_0)`.
    /// Output: `host_0_actor_0`.
    pub fn actor(&self) -> &ActorAddr {
        &self.actor
    }

    /// Cast to this destination with the port and rank bindings of a one-rank domain.
    pub fn cast<M: Serialize + Named>(
        &self,
        cx: &impl context::Actor,
        headers: Flattrs,
        message: M,
        return_undeliverable: bool,
    ) -> Result<()> {
        let mut data = wirevalue::Any::<wirevalue::encoding::Multipart>::serialize(&message)?;
        split_ports(
            cx,
            &mut data,
            SplitFanout {
                peer_count: 1,
                num_destinations: 1,
            },
        )?;
        deliver_to_destination(
            cx,
            CastDelivery {
                sender: cx.mailbox().actor_addr(),
                port: DeliveryPort::Handler {
                    port: M::port(),
                    sequence: None,
                },
                headers,
                return_undeliverable,
            },
            self,
            data,
            &ForwardLineage::default().through(&self.actor),
        )
    }
}

/// One relay in a cast routing tree and the destinations it delivers locally.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CastNode {
    cast_actor: ActorRef<CastActor>,
    destinations: Vec<CastDestination>,
}

impl CastNode {
    /// Create one routing node for a relay and its local destinations.
    ///
    /// Input: `proc_0::cast` and `[actor_0, actor_1]`.
    /// Output: `proc_0::cast {actor_0, actor_1}`.
    pub fn new(cast_actor: ActorRef<CastActor>, destinations: Vec<CastDestination>) -> Self {
        Self {
            cast_actor,
            destinations,
        }
    }

    /// Split this routing node into its relay and local destinations.
    ///
    /// Input: `proc_0::cast {actor_0, actor_1}`.
    /// Output: `(proc_0::cast, [actor_0, actor_1])`.
    pub fn into_parts(self) -> (ActorRef<CastActor>, Vec<CastDestination>) {
        (self.cast_actor, self.destinations)
    }
}

fn annotate_cast_failure(
    envelope: &mut MessageEnvelope,
    cast_actor: &ActorAddr,
    phase: &str,
    origin: &ActorAddr,
    return_port: &hyperactor::PortAddr,
) {
    if let Some(failure) = envelope.root_delivery_failure_mut() {
        annotate_cast_delivery_failure(failure, cast_actor, phase, origin, return_port);
    }
}

fn annotate_cast_delivery_failure(
    failure: &mut DeliveryFailure,
    cast_actor: &ActorAddr,
    phase: &str,
    origin: &ActorAddr,
    return_port: &hyperactor::PortAddr,
) {
    failure.attrs.set(CAST_FAILURE_PHASE, phase.to_string());
    failure
        .attrs
        .set(CAST_FAILURE_CAST_ACTOR, cast_actor.clone());
    failure.attrs.set(CAST_FAILURE_ORIGIN, origin.clone());
    failure
        .attrs
        .set(CAST_FAILURE_RETURN_PORT, return_port.to_string());
}

#[async_trait]
impl Actor for CastActor {
    async fn init(&mut self, this: &Instance<Self>) -> Result<(), anyhow::Error> {
        this.set_system();
        Ok(())
    }

    async fn handle_undeliverable_message(
        &mut self,
        cx: &Instance<Self>,
        _reason: hyperactor::mailbox::UndeliverableReason,
        undelivered: Undeliverable<MessageEnvelope>,
    ) -> Result<(), anyhow::Error> {
        self.return_delivery_failure_to_origin(cx, undelivered)
            .await
    }

    async fn handle_invalid_reference(
        &mut self,
        cx: &Instance<Self>,
        _invalid: hyperactor::mailbox::InvalidReference,
        undelivered: Undeliverable<MessageEnvelope>,
    ) -> Result<(), anyhow::Error> {
        self.return_delivery_failure_to_origin(cx, undelivered)
            .await
    }
}

impl CastActor {
    fn return_cast_error_to_origin(
        cx: &Context<Self>,
        message: &CastMessage,
        phase: &str,
        reason: TransportFailureReason,
    ) {
        let destination = cx.self_addr().port_addr(Port::handler::<CastMessage>());
        let mut failure = DeliveryFailure::new(UndeliverableReason::Transport(
            TransportFailure::new(destination.clone(), reason),
        ));
        let return_port: PortRef<Undeliverable<MessageEnvelope>> =
            PortRef::attest_handler_port(&message.sender);

        match wirevalue::Any::serialize(message) {
            Ok(data) => {
                let mut message_envelope = MessageEnvelope::new(
                    message.sender.clone(),
                    destination,
                    data,
                    cx.headers().clone(),
                );
                message_envelope.push_delivery_failure(failure);
                Self::return_cast_failure_to_origin(cx, message_envelope, message, phase);
            }
            Err(error) => {
                tracing::error!(%error, "failed to serialize returned cast message");
                annotate_cast_delivery_failure(
                    &mut failure,
                    cx.self_addr(),
                    phase,
                    &message.sender,
                    return_port.port_addr(),
                );
                return_port.post(
                    cx,
                    Undeliverable::Report(DeliveryFailureReport::new(
                        cx.self_addr().clone(),
                        EndpointLocation::Port(destination),
                        Some(CastMessage::typename().to_string()),
                        failure,
                    )),
                );
            }
        }
    }

    fn return_cast_failure_to_origin(
        cx: &Instance<Self>,
        mut message_envelope: MessageEnvelope,
        message: &CastMessage,
        phase: &str,
    ) {
        let return_port = PortRef::attest_handler_port(&message.sender);
        annotate_cast_failure(
            &mut message_envelope,
            cx.self_addr(),
            phase,
            &message.sender,
            return_port.port_addr(),
        );
        message_envelope.set_header(CAST_ORIGINATING_SENDER, message.sender.clone());
        return_port.post(cx, Undeliverable::Returned(message_envelope));
    }

    async fn return_delivery_failure_to_origin(
        &mut self,
        cx: &Instance<Self>,
        undelivered: Undeliverable<MessageEnvelope>,
    ) -> Result<(), anyhow::Error> {
        let mut message_envelope = match undelivered {
            Undeliverable::Returned(message_envelope) => message_envelope,
            Undeliverable::Report(report) => {
                tracing::error!(?report, "cast delivery failed without a returned message");
                return Ok(());
            }
        };

        // 1. Case delivery failure at a "forwarding" step.
        if let Ok(message) = message_envelope.deserialized::<CastMessage>() {
            Self::return_cast_failure_to_origin(cx, message_envelope, &message, "forward");
            return Ok(());
        }

        // 2. Failure while forwarding a destroy request.
        if let Ok(message) = message_envelope.deserialized::<DestroyCastDomain>() {
            let return_port = PortRef::attest_handler_port(&message.origin);
            annotate_cast_failure(
                &mut message_envelope,
                cx.self_addr(),
                "destroy",
                &message.origin,
                return_port.port_addr(),
            );
            message_envelope.set_header(CAST_ORIGINATING_SENDER, message.origin.clone());
            return_port.post(cx, Undeliverable::Returned(message_envelope.clone()));
            return Ok(());
        }

        // 3. Failure while delivering from this CastActor to the local
        // destination actor.
        if let Some(sender) = message_envelope.headers().get(CAST_ORIGINATING_SENDER) {
            let return_port = PortRef::attest_handler_port(&sender);
            annotate_cast_failure(
                &mut message_envelope,
                cx.self_addr(),
                "deliver_here",
                &sender,
                return_port.port_addr(),
            );
            return_port.post(cx, Undeliverable::Returned(message_envelope.clone()));
            return Ok(());
        }

        // 4. A return of an undeliverable message was itself returned.
        UndeliverableMailboxSender
            .post(message_envelope, /*unused */ monitored_return_handle());
        Ok(())
    }
}

/// Install one subtree of a cast domain and propagate setup to its children.
///
/// Materialization sends this to each child subtree's [`CastActor`]. Each
/// receiving [`CastActor`] stores its [`CastTree`], computes its immediate
/// children from the materialized tile, and forwards this same message with the
/// corresponding communication-child tile.
#[derive(Debug, Serialize, Deserialize, typeuri::Named)]
struct CreateCastDomain {
    cast_domain_id: CastDomainId,
    remaining_region: Region,
    tiling_policy: TilingPolicy,
    tile: MaterializedTile<Option<CastNode>>,
}
wirevalue::register_type!(CreateCastDomain);

#[async_trait]
impl Handler<CreateCastDomain> for CastActor {
    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(
            domain_id = %message.cast_domain_id,
            rank = message.tile.root_rank(),
            num_routing_slots = message.tile.rank_count(),
        )
    )]
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        message: CreateCastDomain,
    ) -> Result<(), anyhow::Error> {
        let CreateCastDomain {
            cast_domain_id,
            remaining_region,
            tiling_policy,
            tile,
        } = message;
        if self.installed_subtrees.contains_key(&cast_domain_id) {
            return Ok(());
        }

        let root_node = tile
            .root_item()
            .and_then(Option::as_ref)
            .ok_or_else(|| anyhow::anyhow!("cast routing tile must contain a root node"))?
            .clone();

        anyhow::ensure!(
            root_node.cast_actor.actor_addr().id() == cx.self_addr().id(),
            "CastActor received a routing tile for a different relay"
        );

        let child_tiles = next_tiles(tiling_policy, &tile);
        let children = CastTree::try_from_tiles(&tile, &remaining_region, &child_tiles)?;

        for (child, next_tile) in children.iter().zip(child_tiles) {
            child.root_node.cast_actor.post(
                cx,
                CreateCastDomain {
                    cast_domain_id: cast_domain_id.clone(),
                    remaining_region: child.remaining_region.clone(),
                    tiling_policy,
                    tile: next_tile,
                },
            );
        }

        let subtree = CastTree {
            root_node,
            remaining_region,
            children,
        };

        #[cfg(test)]
        {
            tests::capture_installed_domain(cx, cast_domain_id.domain_id(), &subtree);
        }

        self.installed_subtrees.insert(cast_domain_id, subtree);

        Ok(())
    }
}

/// Fanout counts used to configure reducers for one cast subtree.
#[derive(Debug, Clone, Copy)]
struct SplitFanout {
    /// Number of immediate reply sources: children and root deliveries.
    peer_count: usize,
    /// Total number of destinations covered by this subtree.
    num_destinations: usize,
}

/// Rewrite reply port parts in the serialized message so that downstream
/// actors reply through local proxy ports on the current sender or CastActor
/// instead of directly to the original sender. Each proxy port reduces replies
/// from child subtrees plus root deliveries, forming a reduction tree
/// that mirrors the cast tree.
fn split_ports(
    cx: &impl context::Actor,
    data: &mut wirevalue::Any<wirevalue::encoding::Multipart>,
    fanout: SplitFanout,
) -> Result<()> {
    data.visit_multipart_parts_mut::<PortRefRepr, anyhow::Error>(|port| {
        if port.unsplit() {
            return Ok(());
        }

        let split = port.port_addr().split(
            cx,
            port.reducer_spec().clone(),
            ReducerMode::Streaming(port.streaming_opts().clone()),
            port.get_return_undeliverable(),
        )?;

        #[cfg(test)]
        {
            tests::collect_split_port(port.port_addr(), &split);
        }

        port.update_port_addr(split);
        Ok(())
    })?;

    data.visit_multipart_parts_mut::<IdleFlushPortRefRepr, anyhow::Error>(|port| {
        if port.unsplit() || port.reducer_spec().is_none() {
            return Ok(());
        }

        let opts = port.reducer_opts();

        let expected = fanout
            .num_destinations
            .checked_mul(opts.expected_updates_per_destination.get())
            .and_then(ConfigNonZeroUsize::new)
            .ok_or_else(|| {
                anyhow::anyhow!("expected reducer update count must be nonzero and cannot overflow")
            })?;

        let split = port.port_addr().split(
            cx,
            port.reducer_spec().cloned(),
            ReducerMode::IdleFlush {
                expected,
                idle_timeout: opts.idle_timeout,
                abandon_timeout: opts.abandon_timeout,
            },
            port.get_return_undeliverable(),
        )?;

        #[cfg(test)]
        {
            tests::collect_split_port(port.port_addr(), &split);
        }

        port.update_port_addr(split);
        Ok(())
    })?;

    data.visit_multipart_parts_mut::<OncePortRefRepr, anyhow::Error>(|port| {
        if port.unsplit() || port.reducer_spec().is_none() {
            // OncePorts without reducers cannot be split. Pass through as-is.
            // Using the port more than once will cause a delivery error downstream.
            return Ok(());
        }

        let split = port.split(cx, fanout.peer_count)?;

        #[cfg(test)]
        {
            tests::collect_split_port(port.port_addr(), &split);
        }

        port.update_port_addr(split);
        Ok(())
    })?;

    Ok(())
}

/// Test-only forwarding path metadata.
///
/// In production this is zero-sized and optimized away. In tests, each
/// forwarded message carries the actor addresses already traversed, and local
/// delivery appends the destination actor.
#[derive(Debug, Clone, Default)]
struct ForwardLineage {
    #[cfg(test)]
    actors: Vec<ActorAddr>,
}

impl ForwardLineage {
    #[cfg(test)]
    fn from_message(message: &CastMessage) -> Self {
        Self {
            actors: message.lineage.clone(),
        }
    }

    #[cfg(not(test))]
    fn from_message(_message: &CastMessage) -> Self {
        Self {}
    }

    fn through(&self, actor: &ActorAddr) -> Self {
        #[cfg(test)]
        {
            let mut actors = self.actors.clone();
            actors.push(actor.clone());
            Self { actors }
        }
        #[cfg(not(test))]
        {
            let _ = actor;
            Self {}
        }
    }

    #[cfg(test)]
    fn actors(&self) -> Vec<ActorAddr> {
        self.actors.clone()
    }
}

/// Multicast payload routed through a cast domain.
///
/// Senders and CastActors use this envelope while routing through the cast
/// tree. Internal forwards differ only in test-only lineage.
#[derive(Debug, Serialize, Deserialize, typeuri::Named)]
struct CastMessage {
    /// The domain to cast into.
    cast_domain_id: CastDomainId,
    /// Actor that initiated the cast.
    sender: ActorAddr,
    /// The port on each destination in the current routing subtree.
    target: CastTarget,
    /// Test-only path of actor addresses traversed so far.
    #[cfg(test)]
    lineage: Vec<ActorAddr>,
    /// Message headers.
    headers: Flattrs,
    /// The serialized message data.
    data: wirevalue::Any<wirevalue::encoding::Multipart>,
    /// Whether failed delivery should be returned to the originating sender.
    return_undeliverable: bool,
}

wirevalue::register_type!(CastMessage);

/// The port that a cast reaches on each destination in a routing subtree, and
/// the order in which it does.
#[derive(Debug, Clone, Serialize, Deserialize)]
enum CastTarget {
    /// The handler port with index `port`, in the sender's order for each
    /// destination.
    Handler {
        port: u64,
        /// Sender-side sequencer session for this cast.
        session_id: Uuid,
        /// One sequence number per destination.
        seqs: ValueMesh<u64>,
    },
    /// A control port, reached directly, outside the sender's order and the
    /// destination's work queue.
    Control {
        port: ControlPort,
        /// The destinations' region.
        region: Region,
    },
}

impl CastTarget {
    /// The destinations' region.
    fn region(&self) -> &Region {
        match self {
            Self::Handler { seqs, .. } => seqs.region(),
            Self::Control { region, .. } => region,
        }
    }

    /// The target for the destinations in `region`, a subregion of this one.
    fn sliced(&self, region: Region) -> Self {
        match self {
            Self::Handler {
                port,
                session_id,
                seqs,
            } => Self::Handler {
                port: *port,
                session_id: *session_id,
                seqs: seqs.sliced_unchecked(region),
            },
            Self::Control { port, .. } => Self::Control {
                port: *port,
                region,
            },
        }
    }
}

#[async_trait]
impl Handler<CastMessage> for CastActor {
    // HOT PATH: Be mindful of performance when making changes here.
    // To test how performance is affected by a change, run the RPC benchmarks in
    // `monarch/python/benches/`.
    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(
            domain_id = %message.cast_domain_id.domain_id(),
        )
    )]
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        message: CastMessage,
    ) -> Result<(), anyhow::Error> {
        let Some(subtree) = self.installed_subtrees.get(&message.cast_domain_id) else {
            Self::return_cast_error_to_origin(
                cx,
                &message,
                "unknown_domain",
                TransportFailureReason::NoRoute,
            );
            return Ok(());
        };

        let lineage = ForwardLineage::from_message(&message).through(cx.self_addr());
        if let Err(error) = subtree.forward(cx, &message, &lineage) {
            tracing::error!(
                %error,
                domain_id = %message.cast_domain_id,
                "failed to route cast message",
            );
            Self::return_cast_error_to_origin(
                cx,
                &message,
                "route",
                TransportFailureReason::LinkUnavailable(error.to_string()),
            );
        }

        Ok(())
    }
}

struct CastDelivery<'a> {
    sender: &'a ActorAddr,
    port: DeliveryPort,
    headers: Flattrs,
    return_undeliverable: bool,
}

/// The port that one destination receives a cast on.
enum DeliveryPort {
    /// A handler port, with a sequence assigned in advance for a routed cast.
    Handler {
        port: u64,
        sequence: Option<(Uuid, u64)>,
    },
    /// A control port, reached directly.
    Control(ControlPort),
}

// HOT PATH: Be mindful of performance when making changes here.
// To test how performance is affected by a change, run the RPC benchmarks in
// `monarch/python/benches/`.
fn deliver_to_destination(
    cx: &impl context::Actor,
    delivery: CastDelivery<'_>,
    destination: &CastDestination,
    mut data: wirevalue::Any<wirevalue::encoding::Multipart>,
    lineage: &ForwardLineage,
) -> Result<()> {
    let rank = destination.point_in_domain.rank();

    data.visit_multipart_parts_mut::<ResourceRankRepr, anyhow::Error>(
        |ResourceRankRepr(resource_rank)| {
            *resource_rank = Some(rank);
            Ok(())
        },
    )?;

    let mut headers = delivery.headers;
    headers.set(CAST_POINT, destination.point_in_domain.clone());
    headers.set(CAST_ORIGINATING_SENDER, delivery.sender.clone());
    let (dest, seq_info) = match delivery.port {
        DeliveryPort::Handler { port, sequence } => {
            let dest = destination.actor.port_addr(Port::handler_id(port, None));
            let seq_info = sequence.map_or_else(
                || cx.instance().sequencer().assign_seq(&dest),
                |(session_id, seq)| SeqInfo::Session { session_id, seq },
            );
            (dest, seq_info)
        }
        DeliveryPort::Control(port) => (
            destination.actor.port_addr(Port::control(port)),
            SeqInfo::Direct,
        ),
    };
    headers.set(SEQ_INFO, seq_info.clone());

    #[cfg(not(test))]
    let _ = lineage;

    #[cfg(test)]
    headers.set(CAST_LINEAGE, lineage.actors());

    hyperactor::mailbox::headers::stamp_sender_actor_id_hash(&mut headers, delivery.sender);
    hyperactor::mailbox::headers::stamp_sender_actor_id(
        &mut headers,
        &seq_info,
        &dest,
        delivery.sender,
    );
    cx.instance().post_with_external_seq_info_and_return(
        dest,
        headers,
        data.erase_encoding(),
        delivery.return_undeliverable,
    );
    Ok(())
}

impl CastTree {
    /// Deliver to the subtree root and forward to each child subtree.
    ///
    /// Input:
    ///
    /// ```text
    /// cast_2 {actor_2} receives seqs [s2 s3 s4 s5]
    /// |-- cast_3 {actor_3}
    /// `-- cast_4 {actor_4, actor_5}
    /// ```
    ///
    /// Output:
    ///
    /// ```text
    /// actor_2 <- s2
    /// cast_3  <- [s3]
    /// cast_4  <- [s4 s5]
    /// ```
    fn forward(
        &self,
        cx: &impl context::Actor,
        message: &CastMessage,
        lineage: &ForwardLineage,
    ) -> Result<(), anyhow::Error> {
        anyhow::ensure!(
            message.target.region().num_ranks() >= self.root_node.destinations.len(),
            "cast subtree must cover every local destination"
        );

        // Split reply ports so that child subtrees reply through this subtree's
        // local proxy ports instead of directly to the original sender. A
        // control message's replies go directly to the original sender.
        let mut data = message.data.clone();
        if let CastTarget::Handler { .. } = message.target {
            split_ports(
                cx,
                &mut data,
                SplitFanout {
                    peer_count: self.root_node.destinations.len() + self.children.len(),
                    num_destinations: message.target.region().num_ranks(),
                },
            )?;
        }

        for child in &self.children {
            let mut port = child.root_node.cast_actor.port();
            port.return_undeliverable(message.return_undeliverable);
            port.post_with_headers(
                cx,
                message.headers.clone(),
                CastMessage {
                    cast_domain_id: message.cast_domain_id.clone(),
                    sender: message.sender.clone(),
                    target: message.target.sliced(child.remaining_region.clone()),
                    #[cfg(test)]
                    lineage: lineage.actors(),
                    headers: message.headers.clone(),
                    data: data.clone(),
                    return_undeliverable: message.return_undeliverable,
                },
            );
        }

        for (ordinal, destination) in self.root_node.destinations.iter().enumerate() {
            let direct_lineage = lineage.through(&destination.actor);
            let port = match &message.target {
                CastTarget::Handler {
                    port,
                    session_id,
                    seqs,
                } => DeliveryPort::Handler {
                    port: *port,
                    sequence: Some((
                        *session_id,
                        *seqs
                            .get(ordinal)
                            .expect("checked: the subtree covers every local destination"),
                    )),
                },
                CastTarget::Control { port, .. } => DeliveryPort::Control(*port),
            };

            deliver_to_destination(
                cx,
                CastDelivery {
                    sender: &message.sender,
                    port,
                    headers: message.headers.clone(),
                    return_undeliverable: message.return_undeliverable,
                },
                destination,
                data.clone(),
                &direct_lineage,
            )?;
        }

        Ok(())
    }
}

/// Internal command to destroy a casting domain and release its local routing state.
///
/// Sent to the entry-point [`CastActor`] by [`CastDomainRef::destroy`]. The
/// teardown propagates through the tree: each node removes its [`CastTree`] and
/// forwards [`DestroyCastDomain`] to its children. This is intentionally
/// idempotent and best-effort; unknown domains are ignored, and mailbox-level
/// undeliverable failures are returned to [`DestroyCastDomain::origin`].
#[derive(Debug, Serialize, Deserialize, typeuri::Named)]
struct DestroyCastDomain {
    /// The domain to tear down.
    domain_id: CastDomainId,
    /// Actor that initiated teardown and should receive undeliverable returns.
    origin: ActorAddr,
}
wirevalue::register_type!(DestroyCastDomain);

#[async_trait]
impl Handler<DestroyCastDomain> for CastActor {
    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(domain_id = %message.domain_id)
    )]
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        message: DestroyCastDomain,
    ) -> Result<(), anyhow::Error> {
        let Some(subtree) = self.installed_subtrees.remove(&message.domain_id) else {
            return Ok(());
        };

        #[cfg(test)]
        {
            tests::capture_destroyed_domain(cx, message.domain_id.domain_id());
        }

        for child in &subtree.children {
            child.root_node.cast_actor.post(
                cx,
                DestroyCastDomain {
                    domain_id: message.domain_id.clone(),
                    origin: message.origin.clone(),
                },
            );
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    // Cast actor invariant coverage:
    //
    // CA-1: Partial - exact delivery is covered; independent destination
    //       failure is not covered.
    // CA-2: Direct - materialization properties and delivery tests cover it.
    // CA-3: Indirect - delivery tests cast immediately after materialization.
    // CA-4: Direct - the projection ordering test covers it.
    // CA-5: Mostly direct - headers, reducers, ports, and routed delivery are
    //       covered; equivalent route topologies are not compared.
    // CA-6: Partial - overlapping casts are covered; isolated destruction of
    //       one live overlapping domain is not covered.
    // CA-7: Direct - stopped destinations, repeated teardown, and post-destroy
    //       rejection are covered.
    // CA-8: Direct - unknown domains, routing errors, and report-only failures
    //       are covered.
    // CA-9: Direct - domain identity and relay reuse across locations are covered.

    use std::collections::BTreeMap;
    use std::collections::BTreeSet;
    use std::collections::HashMap;
    use std::collections::HashSet;
    use std::num::NonZeroUsize;
    use std::sync::Mutex;
    use std::sync::OnceLock;
    use std::time::Duration;

    use hyperactor::Client;
    use hyperactor::IdleFlushPortRef;
    use hyperactor::Label;
    use hyperactor::PortAddr;
    use hyperactor::ProcAddr;
    use hyperactor::RemoteMessage;
    use hyperactor::accum::IdleFlushReducerOpts;
    use hyperactor::channel::ChannelTransport;
    use hyperactor::proc::Proc;
    use ndslice::Shape;
    use ndslice::Slice;
    use ndslice::ViewExt;
    use ndslice::shape;
    use ndslice::strategy::gen_region_strided;
    use ndslice::view::BuildFromRegionIndexed;
    use ndslice::view::Ranked;
    use ndslice::view::View;
    use proptest::prelude::*;
    use timed_test::async_timed_test;
    use typeuri::Named;

    use super::*;

    fn small_shape_sizes() -> impl Strategy<Value = Vec<usize>> {
        prop::collection::vec(1usize..=4, 1..=4).prop_filter("shape must stay small", |sizes| {
            sizes.iter().product::<usize>() <= 64
        })
    }

    fn shape_from_sizes(sizes: &[usize]) -> Shape {
        Shape::new(
            (0..sizes.len()).map(|dim| format!("d{dim}")).collect(),
            Slice::new_row_major(sizes.to_vec()),
        )
        .unwrap()
    }

    fn member(rank: usize) -> ActorAddr {
        ActorAddr::root(
            format!("proc{rank}@inproc://{rank}")
                .parse::<ProcAddr>()
                .unwrap(),
            Label::strip("member"),
        )
    }

    fn validate_domain_tree(
        members: &HashMap<usize, ActorAddr>,
        tile: &MaterializedTile<ActorAddr>,
        seen_roots: &mut BTreeSet<usize>,
    ) -> Result<(), TestCaseError> {
        let expected_members = tile
            .tile()
            .space()
            .iter()
            .map(|rank| members[&rank].clone())
            .collect::<Vec<_>>();
        prop_assert_eq!(tile.items().cloned().collect::<Vec<_>>(), expected_members);
        prop_assert!(seen_roots.insert(tile.root_rank()));

        for child in TilingPolicy::BlockPartitioning
            .children(tile.tile())
            .into_iter()
            .map(|child| tile.subtile(child))
        {
            validate_domain_tree(members, &child, seen_roots)?;
        }

        Ok(())
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub(crate) struct CastSubtreeSnapshot {
        next_hop_procs: BTreeSet<String>,
        delivery_procs: BTreeSet<String>,
    }

    static INSTALLED_DOMAINS: OnceLock<Mutex<HashMap<Uid, BTreeMap<String, CastSubtreeSnapshot>>>> =
        OnceLock::new();
    static DESTROYED_DOMAINS: OnceLock<Mutex<HashMap<Uid, BTreeSet<String>>>> = OnceLock::new();

    fn installed_domains() -> &'static Mutex<HashMap<Uid, BTreeMap<String, CastSubtreeSnapshot>>> {
        INSTALLED_DOMAINS.get_or_init(|| Mutex::new(HashMap::new()))
    }

    fn destroyed_domains() -> &'static Mutex<HashMap<Uid, BTreeSet<String>>> {
        DESTROYED_DOMAINS.get_or_init(|| Mutex::new(HashMap::new()))
    }

    pub(crate) fn capture_installed_domain(
        cx: &Context<'_, CastActor>,
        domain_id: &Uid,
        subtree: &CastTree,
    ) {
        let proc_name = cx.self_addr().proc_addr().log_name().to_string();
        let snapshot =
            CastSubtreeSnapshot {
                next_hop_procs: subtree
                    .children
                    .iter()
                    .map(|child| {
                        child
                            .root_node
                            .cast_actor
                            .actor_addr()
                            .proc_addr()
                            .log_name()
                            .to_string()
                    })
                    .chain(
                        subtree.root_node.destinations.iter().map(|destination| {
                            destination.actor.proc_addr().log_name().to_string()
                        }),
                    )
                    .collect(),
                delivery_procs: subtree
                    .root_node
                    .destinations
                    .iter()
                    .map(|destination| destination.actor.proc_addr().log_name().to_string())
                    .collect(),
            };
        installed_domains()
            .lock()
            .unwrap()
            .entry(domain_id.clone())
            .or_default()
            .insert(proc_name, snapshot);
    }

    pub(crate) fn capture_destroyed_domain(cx: &Context<'_, CastActor>, domain_id: &Uid) {
        let proc_name = cx.self_addr().proc_addr().log_name().to_string();
        destroyed_domains()
            .lock()
            .unwrap()
            .entry(domain_id.clone())
            .or_default()
            .insert(proc_name);
    }

    fn clear_captured_domains() {
        installed_domains().lock().unwrap().clear();
        destroyed_domains().lock().unwrap().clear();
    }

    fn captured_domain_snapshots(domain_id: &Uid) -> BTreeMap<String, CastSubtreeSnapshot> {
        installed_domains()
            .lock()
            .unwrap()
            .get(domain_id)
            .cloned()
            .unwrap_or_default()
    }

    fn destroyed_domain_snapshots(domain_id: &Uid) -> BTreeSet<String> {
        destroyed_domains()
            .lock()
            .unwrap()
            .get(domain_id)
            .cloned()
            .unwrap_or_default()
    }

    fn members(count: usize) -> Vec<ActorAddr> {
        (0..count)
            .map(|i| {
                ActorAddr::root(
                    format!("proc{i}@inproc://{i}").parse::<ProcAddr>().unwrap(),
                    Label::strip("member"),
                )
            })
            .collect()
    }

    /// Build a proc-local routing node for each test destination.
    ///
    /// Input:
    ///
    /// ```text
    /// region ranks: [0 1]
    /// members: {0: proc0::member, 1: proc1::member}
    /// ```
    ///
    /// Output:
    ///
    /// ```text
    /// [Some(proc0::cast {proc0::member}), Some(proc1::cast {proc1::member})]
    /// ```
    fn proc_cast_node_mesh(
        region: Region,
        members: &HashMap<usize, ActorAddr>,
    ) -> anyhow::Result<Arc<ValueMesh<Option<CastNode>>>> {
        let actors = region
            .slice()
            .iter()
            .map(|rank| {
                members
                    .get(&rank)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("missing test member for rank {rank}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        proc_cast_nodes(&CastDestination::mesh(region, actors)?)
    }

    fn proc_cast_nodes(
        destinations: &ValueMesh<CastDestination>,
    ) -> anyhow::Result<Arc<ValueMesh<Option<CastNode>>>> {
        let nodes = destinations
            .values()
            .map(|destination| {
                Some(CastNode::new(
                    CastActor::ref_for_proc(destination.actor().proc_addr()),
                    vec![destination.clone()],
                ))
            })
            .collect::<Vec<_>>();

        Ok(Arc::new(ValueMesh::new(
            Ranked::region(destinations).clone(),
            nodes,
        )?))
    }

    #[test]
    fn test_domain_id_ignores_location_but_distinguishes_procs() {
        let domain_id = |actor| {
            let destinations =
                CastDestination::mesh(Region::from(shape!(actors = 1)), vec![actor]).unwrap();
            CastDomainId::for_destinations(&destinations, TilingPolicy::BlockPartitioning)
        };
        let first = member(0);
        let second = member(1);
        let alias = ActorAddr::new(first.id().clone(), second.location().clone());

        assert_eq!(domain_id(first), domain_id(alias.clone()));
        assert_ne!(domain_id(alias), domain_id(second));
    }

    #[test]
    fn test_domain_id_for_destinations_depends_only_on_routing_inputs() {
        let proc_addr =
            ProcAddr::instance(hyperactor::channel::ChannelAddr::Local(9000), "domain_ids");
        let actors: Vec<_> = (0..4)
            .map(|rank| proc_addr.actor_addr(format!("actor_{rank}")))
            .collect();
        let region = Region::from(shape!(hosts = 2, actors = 2));
        let destinations = CastDestination::mesh(region.clone(), actors.clone()).unwrap();
        let id = |destinations: &ValueMesh<CastDestination>, policy| {
            CastDomainId::for_destinations(destinations, policy)
        };
        let block = TilingPolicy::BlockPartitioning;

        assert_eq!(
            id(&destinations, block),
            id(
                &CastDestination::mesh(region.clone(), actors.clone()).unwrap(),
                block
            ),
            "equal destinations and policy should share an id"
        );
        let subset_region = region.range("hosts", 1..2).unwrap();
        let subset = CastDestination::subset(&destinations, subset_region.clone()).unwrap();
        assert_eq!(
            id(&subset, block),
            id(
                &CastDestination::mesh(subset_region, actors[2..].to_vec()).unwrap(),
                block
            ),
            "a subset should share an id with the equal mesh"
        );

        let mut reordered = actors.clone();
        reordered.swap(0, 1);
        let flat = Region::from(shape!(actors = 4));
        for (other, reason) in [
            (id(&subset, block), "a proper subset of destinations"),
            (
                id(
                    &CastDestination::mesh(region.clone(), reordered).unwrap(),
                    block,
                ),
                "reordered actors",
            ),
            (
                id(&CastDestination::mesh(flat, actors).unwrap(), block),
                "a different shape",
            ),
            (
                id(&destinations, TilingPolicy::Bisection),
                "a different tiling policy",
            ),
        ] {
            assert_ne!(
                id(&destinations, block),
                other,
                "{reason} should change the id"
            );
        }
    }

    #[test]
    fn test_cast_destination_mesh_and_subset_preserve_strided_base_ranks() {
        // Full region base ranks:
        //
        // row=0:  0  1  2  3
        // row=1:  4  5  6  7
        // row=2:  8  9 10 11
        // row=3: 12 13 14 15
        let full_region = Region::from(shape!(row = 4, col = 4));

        let mesh_region = full_region
            .range("row", ndslice::Range(1, Some(4), 2))
            .unwrap();

        let all_members = members(16);

        let mesh_members = vec![
            all_members[4].clone(),
            all_members[5].clone(),
            all_members[6].clone(),
            all_members[7].clone(),
            all_members[12].clone(),
            all_members[13].clone(),
            all_members[14].clone(),
            all_members[15].clone(),
        ];

        let destinations = CastDestination::mesh(mesh_region.clone(), mesh_members).unwrap();

        let mesh_values = destinations
            .values()
            .map(|destination| {
                (
                    destination.actor.clone(),
                    destination.base_rank_in_domain,
                    destination.point_in_domain.coords(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            mesh_values,
            vec![
                (all_members[4].clone(), 4, vec![0, 0]),
                (all_members[5].clone(), 5, vec![0, 1]),
                (all_members[6].clone(), 6, vec![0, 2]),
                (all_members[7].clone(), 7, vec![0, 3]),
                (all_members[12].clone(), 12, vec![1, 0]),
                (all_members[13].clone(), 13, vec![1, 1]),
                (all_members[14].clone(), 14, vec![1, 2]),
                (all_members[15].clone(), 15, vec![1, 3]),
            ]
        );

        // Select columns 1 and 3 from the already strided mesh:
        //
        // selected base ranks:  5  7
        //                     13 15
        // selected points:    0,0 0,1
        //                     1,0 1,1
        let subset_region = mesh_region
            .range("col", ndslice::Range(1, Some(4), 2))
            .unwrap();

        let subset = CastDestination::subset(&destinations, subset_region).unwrap();

        let subset_values = subset
            .values()
            .map(|destination| {
                (
                    destination.actor.clone(),
                    destination.base_rank_in_domain,
                    destination.point_in_domain.coords(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            subset_values,
            vec![
                (all_members[5].clone(), 5, vec![0, 0]),
                (all_members[7].clone(), 7, vec![0, 1]),
                (all_members[13].clone(), 13, vec![1, 0]),
                (all_members[15].clone(), 15, vec![1, 1]),
            ]
        );
    }

    #[test]
    fn test_subset_members_preserves_selected_member_order() {
        // parent local ranks / members:
        //
        // row=0: 0  1      members[0] members[1]
        // row=1: 2  3      members[2] members[3]
        // row=2: 4  5      members[4] members[5]
        // row=3: 6  7      members[6] members[7]
        let parent_view = Region::from(shape!(row = 4, col = 2));

        // selected region = row 1..3
        let child_view = parent_view
            .range("row", ndslice::Range(1, Some(3), 1))
            .unwrap();
        let members = members(8);
        let parent_members = ValueMesh::new(parent_view.clone(), members.clone()).unwrap();

        let child_members = parent_members.subset(child_view.clone()).unwrap();
        let child_members = (0..Ranked::region(&child_members).num_ranks())
            .map(|rank| Ranked::get(&child_members, rank).unwrap().clone())
            .collect::<Vec<_>>();

        // child local ranks -> parent/base ranks:
        // row=0: 0->2  1->3
        // row=1: 2->4  3->5
        assert_eq!(child_members, &members[2..6]);
    }

    // -- Integration test infrastructure --

    /// A simple message type for testing cast delivery.
    #[derive(Debug, Clone, Serialize, Deserialize, typeuri::Named)]
    struct TestDelivery {
        payload: String,
    }
    wirevalue::register_type!(TestDelivery);

    #[derive(Debug, Serialize, Deserialize, typeuri::Named)]
    enum CastStoppedDomain {
        Cast,
        CastWithoutReturn,
        DestroyAndCast,
    }
    wirevalue::register_type!(CastStoppedDomain);

    #[hyperactor::export(handlers = [CastStoppedDomain])]
    struct CastFailureProbe {
        members: HashMap<usize, ActorAddr>,
        region: Region,
        failures: PortRef<Undeliverable<MessageEnvelope>>,
        domain: Option<CastDomainRef>,
    }

    #[async_trait]
    impl Actor for CastFailureProbe {
        async fn handle_delivery_failure_event(
            &mut self,
            cx: &Instance<Self>,
            undeliverable: Undeliverable<MessageEnvelope>,
        ) -> Result<(), anyhow::Error> {
            self.failures.post(cx, undeliverable);
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<CastStoppedDomain> for CastFailureProbe {
        async fn handle(
            &mut self,
            cx: &Context<Self>,
            message: CastStoppedDomain,
        ) -> Result<(), anyhow::Error> {
            if self.domain.is_none() {
                self.domain = Some(CastDomainId::new().materialize(
                    cx,
                    proc_cast_node_mesh(self.region.clone(), &self.members)?,
                    TilingPolicy::BlockPartitioning,
                    Flattrs::new(),
                )?);
            }
            let domain = self
                .domain
                .as_ref()
                .expect("cast domain was initialized above");
            let (payload, return_undeliverable) = match message {
                CastStoppedDomain::Cast => ("before-destroy", true),
                CastStoppedDomain::CastWithoutReturn => ("without-return", false),
                CastStoppedDomain::DestroyAndCast => {
                    domain.destroy(cx);
                    domain.destroy(cx);
                    ("after-destroy", true)
                }
            };
            domain.cast_with_return_undeliverable(
                cx,
                Flattrs::new(),
                TestDelivery {
                    payload: payload.to_string(),
                },
                return_undeliverable,
            )
        }
    }

    /// Delivery record kept by test receivers in handler execution order.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, typeuri::Named)]
    struct TestDeliveryRecord {
        payload: String,
        lineage: Vec<ActorAddr>,
        operation_endpoint: Option<String>,
    }
    wirevalue::register_type!(TestDeliveryRecord);

    #[derive(
        Debug,
        Clone,
        Default,
        PartialEq,
        Eq,
        Serialize,
        Deserialize,
        typeuri::Named
    )]
    struct TestDeliveryHistories {
        by_proc: BTreeMap<String, Vec<TestDeliveryRecord>>,
    }
    wirevalue::register_type!(TestDeliveryHistories);

    impl TestDeliveryHistories {
        fn single(proc_name: String, deliveries: Vec<TestDeliveryRecord>) -> Self {
            Self {
                by_proc: [(proc_name, deliveries)].into_iter().collect(),
            }
        }

        fn merge(&mut self, other: Self) -> anyhow::Result<()> {
            for (proc_name, history) in other.by_proc {
                anyhow::ensure!(
                    self.by_proc.insert(proc_name.clone(), history).is_none(),
                    "duplicate history reply from {proc_name}",
                );
            }
            Ok(())
        }
    }

    #[derive(Debug, Serialize, Deserialize, typeuri::Named)]
    struct GetHistory {
        reply_to: hyperactor::OncePortRef<TestDeliveryHistories>,
    }
    wirevalue::register_type!(GetHistory);

    /// An actor that records delivered messages in local handler order.
    #[derive(Debug, Default)]
    #[hyperactor::export(
        handlers = [
            TestDelivery,
            GetHistory,
        ],
    )]
    struct TestReceiver {
        deliveries: Vec<TestDeliveryRecord>,
    }

    #[async_trait]
    impl Actor for TestReceiver {
        async fn init(&mut self, _this: &Instance<Self>) -> Result<(), anyhow::Error> {
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<TestDelivery> for TestReceiver {
        async fn handle(
            &mut self,
            cx: &Context<Self>,
            msg: TestDelivery,
        ) -> Result<(), anyhow::Error> {
            let _seq_info = cx
                .headers()
                .get(SEQ_INFO)
                .expect("cast delivery should stamp SEQ_INFO");
            let lineage = cx.headers().get(CAST_LINEAGE).unwrap_or_default();
            let operation_endpoint = cx
                .headers()
                .get(hyperactor::mailbox::headers::OPERATION_ENDPOINT);
            self.deliveries.push(TestDeliveryRecord {
                payload: msg.payload,
                lineage,
                operation_endpoint,
            });
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<GetHistory> for TestReceiver {
        async fn handle(
            &mut self,
            cx: &Context<Self>,
            msg: GetHistory,
        ) -> Result<(), anyhow::Error> {
            msg.reply_to.post(
                cx,
                TestDeliveryHistories::single(
                    cx.self_addr().proc_addr().log_name().to_string(),
                    self.deliveries.clone(),
                ),
            );
            Ok(())
        }
    }

    #[derive(typeuri::Named)]
    struct TestDeliveryHistoriesReducer;

    impl hyperactor::accum::CommReducer for TestDeliveryHistoriesReducer {
        type Update = TestDeliveryHistories;

        fn reduce(
            &self,
            mut left: Self::Update,
            right: Self::Update,
        ) -> anyhow::Result<Self::Update> {
            left.merge(right)?;
            Ok(left)
        }
    }

    inventory::submit! {
        hyperactor::accum::ReducerFactory {
            typehash_f: <TestDeliveryHistoriesReducer as Named>::typehash,
            builder_f: |_| Ok(Box::new(TestDeliveryHistoriesReducer)),
        }
    }

    struct TestDeliveryHistoriesAccumulator;

    impl hyperactor::accum::Accumulator for TestDeliveryHistoriesAccumulator {
        type State = TestDeliveryHistories;
        type Update = TestDeliveryHistories;

        fn accumulate(&self, state: &mut Self::State, update: Self::Update) -> anyhow::Result<()> {
            state.merge(update)
        }

        fn reducer_spec(&self) -> Option<hyperactor::accum::ReducerSpec> {
            Some(hyperactor::accum::ReducerSpec {
                typehash: <TestDeliveryHistoriesReducer as Named>::typehash(),
                builder_params: None,
            })
        }
    }

    struct CastTestMesh {
        _client_proc: Arc<Proc>,
        client: Client,
        _procs: Arc<Vec<Proc>>,
        member_ids: HashMap<usize, ActorAddr>,
        receiver_ids: Vec<ActorAddr>,
    }

    impl CastTestMesh {
        fn new(n: usize) -> Self {
            let client_proc =
                Proc::direct(ChannelTransport::Unix.any(), "client_proc".into()).unwrap();
            let client = client_proc.client("client");

            let procs: Vec<Proc> = (0..n)
                .map(|i| {
                    let proc =
                        Proc::direct(ChannelTransport::Unix.any(), format!("proc_{i}")).unwrap();
                    let cast_handle = proc
                        .spawn_with_uid(
                            Uid::singleton(Label::strip(CAST_ACTOR_NAME)),
                            CastActor::default(),
                        )
                        .unwrap();
                    let _: ActorRef<CastActor> = cast_handle.bind::<CastActor>();
                    proc
                })
                .collect();
            let member_ids = procs
                .iter()
                .enumerate()
                .map(|(rank, proc)| {
                    (
                        rank,
                        ActorAddr::root(proc.proc_addr().clone(), Label::strip("member")),
                    )
                })
                .collect();

            Self {
                _client_proc: Arc::new(client_proc),
                client,
                _procs: Arc::new(procs),
                member_ids,
                receiver_ids: Vec::new(),
            }
        }

        fn spawn_delivery_receivers(&mut self) {
            self.receiver_ids = self
                ._procs
                .iter()
                .map(|proc| {
                    let recv_handle = proc
                        .spawn_with_uid(
                            Uid::singleton(Label::strip("receiver")),
                            TestReceiver::default(),
                        )
                        .unwrap();
                    let _: ActorRef<TestReceiver> = recv_handle.bind::<TestReceiver>();
                    ActorAddr::root(proc.proc_addr().clone(), Label::strip("receiver"))
                })
                .collect();
        }

        fn spawn_split_port_receivers(&mut self) {
            self.receiver_ids = self
                ._procs
                .iter()
                .map(|proc| {
                    let recv_handle = proc
                        .spawn_with_uid(Uid::singleton(Label::strip("receiver")), SplitPortReceiver)
                        .unwrap();
                    let _: ActorRef<SplitPortReceiver> = recv_handle.bind::<SplitPortReceiver>();
                    ActorAddr::root(proc.proc_addr().clone(), Label::strip("receiver"))
                })
                .collect();
        }

        fn domain_members(&self) -> HashMap<usize, ActorAddr> {
            if self.receiver_ids.is_empty() {
                self.member_ids.clone()
            } else {
                self.member_ids
                    .keys()
                    .map(|rank| (*rank, self.receiver_ids[*rank].clone()))
                    .collect::<HashMap<_, _>>()
            }
        }

        /// Returns a test mesh containing only the members selected by `region`.
        ///
        /// For a mesh with ranks `0..8`, a region containing ranks `4..8`
        /// produces a mesh with member ranks `4`, `5`, `6`, and `7` that shares
        /// the original live procs.
        fn sliced(&self, region: Region) -> Self {
            let all_members = self.domain_members();
            let member_ids = region
                .slice()
                .iter()
                .map(|rank| {
                    (
                        rank,
                        all_members
                            .get(&rank)
                            .expect("test mesh must contain every selected rank")
                            .clone(),
                    )
                })
                .collect();

            Self {
                _client_proc: Arc::clone(&self._client_proc),
                client: self.client.clone(),
                _procs: Arc::clone(&self._procs),
                member_ids,
                receiver_ids: self.receiver_ids.clone(),
            }
        }

        fn root_domain(&self, region: Region) -> CastDomainRef {
            let members = self.domain_members();

            CastDomainId::new()
                .materialize(
                    &self.client,
                    proc_cast_node_mesh(region, &members).unwrap(),
                    TilingPolicy::BlockPartitioning,
                    Flattrs::new(),
                )
                .unwrap()
        }

        fn receiver_domain(&self, region: Region) -> CastDomainRef {
            let policy = TilingPolicy::BlockPartitioning;
            let destinations = CastDestination::mesh(region, self.receiver_ids.clone()).unwrap();
            CastDomainId::for_destinations(&destinations, policy)
                .materialize(
                    &self.client,
                    proc_cast_nodes(&destinations).unwrap(),
                    policy,
                    Flattrs::new(),
                )
                .unwrap()
        }

        fn proc_names(&self) -> Vec<String> {
            let mut ranks = self.domain_members().into_keys().collect::<Vec<_>>();
            ranks.sort_unstable();

            ranks
                .into_iter()
                .map(|rank| format!("proc_{rank}"))
                .collect()
        }

        fn root_domain_with_policy(&self, region: Region, policy: TilingPolicy) -> CastDomainRef {
            let all_members = self.domain_members();

            CastDomainId::new()
                .materialize(
                    &self.client,
                    proc_cast_node_mesh(region, &all_members).unwrap(),
                    policy,
                    Flattrs::new(),
                )
                .unwrap()
        }

        async fn wait_for_domain_snapshots(
            &self,
            domain_id: &Uid,
            expected_count: usize,
        ) -> BTreeMap<String, CastSubtreeSnapshot> {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let snapshots = captured_domain_snapshots(domain_id);
                    if snapshots.len() == expected_count {
                        return snapshots;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "timed out waiting for {expected_count} installed domain snapshots; saw {:?}",
                    captured_domain_snapshots(domain_id).keys()
                )
            })
        }

        async fn wait_for_any_domain_snapshot(&self, domain_id: &Uid) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while captured_domain_snapshots(domain_id).is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!("timed out waiting for an installed domain snapshot for {domain_id}")
            });
        }

        async fn wait_for_destroyed_domain_snapshots(
            &self,
            domain_id: &Uid,
            expected_count: usize,
        ) -> BTreeSet<String> {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let snapshots = destroyed_domain_snapshots(domain_id);
                    if snapshots.len() == expected_count {
                        return snapshots;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "timed out waiting for {expected_count} destroyed domain snapshots; saw {:?}",
                    destroyed_domain_snapshots(domain_id)
                )
            })
        }
    }

    proptest! {
        #[test]
        fn prop_domain_tree_materialization_covers_each_rank_once(sizes in small_shape_sizes()) {
            let shape = shape_from_sizes(&sizes);
            let region = Region::from(shape);
            let members = region
                .slice()
                .iter()
                .map(|rank| (rank, member(rank)))
                .collect::<HashMap<_, _>>();
            let root_tile = MaterializedTile::from_value_mesh_with_tile(
                Tile::from_view(&region),
                Arc::new(ValueMesh::build_indexed(region.clone(), members.clone()).unwrap()),
            );

            let mut seen_roots = BTreeSet::new();
            validate_domain_tree(&members, &root_tile, &mut seen_roots)?;

            let expected_roots = region.slice().iter().collect::<BTreeSet<_>>();
            prop_assert_eq!(seen_roots, expected_roots);
        }

        #[test]
        fn prop_domain_destinations_preserve_member_mapping(sizes in small_shape_sizes()) {
            let shape = shape_from_sizes(&sizes);
            let region = Region::from(shape);
            let members = region
                .slice()
                .iter()
                .map(|rank| (rank, member(rank)))
                .collect::<HashMap<_, _>>();
            let root = MaterializedTile::from_value_mesh_with_tile(
                Tile::from_view(&region),
                Arc::new(ValueMesh::build_indexed(region.clone(), members.clone()).unwrap()),
            );
            let mut seen_roots = BTreeSet::new();

            validate_domain_tree(&members, &root, &mut seen_roots)?;

            prop_assert_eq!(
                seen_roots.into_iter().collect::<Vec<_>>(),
                region.slice().iter().collect::<Vec<_>>(),
            );
        }
    }

    fn materialization_regions() -> impl Strategy<Value = Region> {
        prop_oneof![
            small_shape_sizes().prop_map(|sizes| Region::from(shape_from_sizes(sizes.as_slice()))),
            gen_region_strided(1..=4, 4, 3, 0),
        ]
    }

    fn tiling_policies() -> impl Strategy<Value = TilingPolicy> {
        prop_oneof![
            Just(TilingPolicy::BlockPartitioning),
            (1usize..=4).prop_map(|fanout| TilingPolicy::BoundedFanout {
                fanout: NonZeroUsize::new(fanout).expect("generated fanout is nonzero"),
            }),
            Just(TilingPolicy::Bisection),
        ]
    }

    /// Validate that root-heaved routing tiles cover one region exactly once.
    ///
    /// Input:
    ///
    /// ```text
    /// nodes:  [Some(cast_0{a0}), Some(cast_1{a1}),
    ///          Some(cast_2{a2}), Some(cast_3{a3})]
    /// policy: BoundedFanout(2)
    /// ```
    ///
    /// Output: `Ok(())` when the root deliveries plus child entry tiles contain
    /// every `cast_n` and `aN` exactly once and each child tile produces a
    /// valid [`CastTree`].
    fn validate_root_heaved_routing_tiles(
        region: Region,
        policy: TilingPolicy,
    ) -> Result<(), TestCaseError> {
        // GIVEN: member actors covering a generated dense or affine region.
        let members = region
            .slice()
            .iter()
            .map(|rank| (rank, member(rank)))
            .collect::<HashMap<_, _>>();
        let nodes = proc_cast_node_mesh(region.clone(), &members)
            .map_err(|error| TestCaseError::fail(error.to_string()))?;
        let root = MaterializedTile::from_value_mesh_with_tile(
            Tile::from_view(Ranked::region(nodes.as_ref())),
            nodes.clone(),
        );
        let root_node = root
            .root_item()
            .and_then(Option::as_ref)
            .ok_or_else(|| TestCaseError::fail("routing mesh must contain a root node"))?;
        let entry_tiles = next_tiles(policy, &root);
        let remaining_region = Region::new(
            vec![DESTINATION_DIM.to_string()],
            Slice::new_row_major(vec![region.num_ranks()]),
        );

        let expected_relays = nodes
            .values()
            .flatten()
            .filter_map(|node| {
                (node.cast_actor.actor_addr() != root_node.cast_actor.actor_addr())
                    .then(|| node.cast_actor.actor_addr().clone())
            })
            .collect::<BTreeSet<_>>();
        let observed_relays = entry_tiles
            .iter()
            .flat_map(MaterializedTile::items)
            .filter_map(Option::as_ref)
            .map(|node| node.cast_actor.actor_addr().clone())
            .collect::<BTreeSet<_>>();
        let expected_ranks = region.slice().iter().collect::<BTreeSet<_>>();
        let observed_ranks = root_node
            .destinations
            .iter()
            .chain(
                entry_tiles
                    .iter()
                    .flat_map(MaterializedTile::items)
                    .filter_map(Option::as_ref)
                    .flat_map(|node| node.destinations.iter()),
            )
            .map(|destination| destination.base_rank_in_domain)
            .collect::<BTreeSet<_>>();

        prop_assert_eq!(observed_relays, expected_relays);
        prop_assert_eq!(observed_ranks, expected_ranks);
        let all_layers_valid =
            CastTree::try_from_tiles(&root, &remaining_region, &entry_tiles).is_ok();
        prop_assert!(all_layers_valid);
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 64,
            ..ProptestConfig::default()
        })]

        // CA-2 (domain coverage).
        #[test]
        fn prop_root_heaved_routing_tiles_cover_the_domain(
            region in materialization_regions(),
            policy in tiling_policies(),
        ) {
            validate_root_heaved_routing_tiles(region, policy)?;
        }
    }

    #[test]
    fn test_next_cast_tiles_promotes_children_of_an_absent_node() {
        // Initial communication tree:
        //
        // 0
        // |-- 2
        // |   `-- 3
        // `-- 1
        //
        // Removing node 2 promotes node 3 into node 0's next tiles.
        let region = Region::from(shape!(row = 2, col = 2));
        let members = region
            .slice()
            .iter()
            .map(|rank| (rank, member(rank)))
            .collect::<HashMap<_, _>>();
        let nodes = proc_cast_node_mesh(region.clone(), &members).unwrap();
        let mut nodes = nodes.values().collect::<Vec<_>>();
        nodes[2] = None;
        let root = MaterializedTile::from_value_mesh_with_tile(
            Tile::from_view(&region),
            Arc::new(ValueMesh::new(region, nodes).unwrap()),
        );

        let child_root_ranks = next_tiles(TilingPolicy::BlockPartitioning, &root)
            .iter()
            .map(MaterializedTile::root_rank)
            .collect::<Vec<_>>();

        assert_eq!(child_root_ranks, vec![3, 1]);
    }

    async fn cast_and_collect_histories(
        client: &Client,
        cast_domain: &CastDomainRef,
    ) -> BTreeMap<String, Vec<TestDeliveryRecord>> {
        let (reply_handle, reply_rx) =
            context::Mailbox::mailbox(client).open_reduce_port(TestDeliveryHistoriesAccumulator);
        let reply_ref = reply_handle.bind();

        cast_domain
            .cast(
                client,
                Flattrs::new(),
                GetHistory {
                    reply_to: reply_ref,
                },
            )
            .unwrap();

        match tokio::time::timeout(Duration::from_secs(5), reply_rx.recv()).await {
            Ok(Ok(histories)) => histories.by_proc,
            Ok(Err(e)) => panic!("history recv error: {e}"),
            Err(_) => panic!("timed out waiting for reduced histories"),
        }
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_reuse_cast_domain_across_locations() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(
            hyperactor::config::ENABLE_DEST_ACTOR_REORDERING_BUFFER,
            true,
        );
        let mut mesh = CastTestMesh::new(2);
        mesh.spawn_delivery_receivers();
        let region = Region::from(shape!(rank = 2));
        let first = mesh.receiver_domain(region.clone());
        assert_eq!(
            cast_and_collect_histories(&mesh.client, &first).await.len(),
            2
        );

        let gateway = mesh._procs[1].gateway();
        let mut listener = gateway.serve(ChannelTransport::Unix.any()).unwrap();
        let original = mesh.receiver_ids[1].clone();
        let alias = ActorAddr::new(original.id().clone(), gateway.default_location());
        assert_ne!(alias.location(), original.location());
        mesh.receiver_ids[1] = alias;
        let second = mesh.receiver_domain(region);
        assert_eq!(first.id(), second.id());

        for (domain, payload) in [(&second, "via alias"), (&first, "via original")] {
            domain
                .cast(
                    &mesh.client,
                    Flattrs::new(),
                    TestDelivery {
                        payload: payload.into(),
                    },
                )
                .unwrap();
        }
        let histories = cast_and_collect_histories(&mesh.client, &first).await;
        for name in ["proc_0", "proc_1"] {
            assert_eq!(
                histories[name]
                    .iter()
                    .map(|record| record.payload.as_str())
                    .collect::<Vec<_>>(),
                ["via alias", "via original"],
                "both addresses should share one delivery order at {name}"
            );
        }
        assert_eq!(
            histories["proc_1"][0].lineage.last(),
            Some(&original),
            "the relay should reuse the first installed destination"
        );
        listener.stop("test complete");
        listener.join().await.unwrap();
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_create_cast_domain_installs_expected_hops() {
        clear_captured_domains();

        let test_mesh = CastTestMesh::new(8);
        let root_domain = test_mesh.root_domain(shape!(a = 2, b = 2, c = 2).into());
        let snapshots = test_mesh
            .wait_for_domain_snapshots(root_domain.domain_id(), 7)
            .await;

        let expected_next_hops: BTreeMap<String, BTreeSet<String>> = [
            ("proc_1", vec!["proc_1"]),
            ("proc_2", vec!["proc_2", "proc_3"]),
            ("proc_3", vec!["proc_3"]),
            ("proc_4", vec!["proc_4", "proc_5", "proc_6"]),
            ("proc_5", vec!["proc_5"]),
            ("proc_6", vec!["proc_6", "proc_7"]),
            ("proc_7", vec!["proc_7"]),
        ]
        .into_iter()
        .map(|(proc_name, next_hops)| {
            (
                proc_name.to_string(),
                next_hops.into_iter().map(str::to_string).collect(),
            )
        })
        .collect();

        assert_eq!(
            snapshots.keys().cloned().collect::<BTreeSet<_>>(),
            [1, 2, 3, 4, 5, 6, 7]
                .into_iter()
                .map(|rank| format!("proc_{rank}"))
                .collect()
        );

        let expected_deliveries: BTreeMap<String, BTreeSet<String>> = [
            ("proc_1", vec!["proc_1"]),
            ("proc_2", vec!["proc_2"]),
            ("proc_3", vec!["proc_3"]),
            ("proc_4", vec!["proc_4"]),
            ("proc_5", vec!["proc_5"]),
            ("proc_6", vec!["proc_6"]),
            ("proc_7", vec!["proc_7"]),
        ]
        .into_iter()
        .map(|(proc_name, deliveries)| {
            (
                proc_name.to_string(),
                deliveries.into_iter().map(str::to_string).collect(),
            )
        })
        .collect();

        for rank in 1..8 {
            let proc_name = format!("proc_{rank}");
            let snapshot = snapshots
                .get(&proc_name)
                .unwrap_or_else(|| panic!("missing snapshot for {proc_name}"));

            assert_eq!(snapshot.next_hop_procs, expected_next_hops[&proc_name]);
            assert_eq!(snapshot.delivery_procs, expected_deliveries[&proc_name]);
        }
    }

    fn expected_reply_counts(proc_names: &[&str]) -> BTreeMap<String, u64> {
        proc_names
            .iter()
            .map(|proc_name| (proc_name.to_string(), 1))
            .collect()
    }

    async fn cast_and_collect_reply_counts(
        test_mesh: &CastTestMesh,
        cast_domain: &CastDomainRef,
        payload: &str,
    ) -> BTreeMap<String, u64> {
        let (reply_handle, reply_rx) = context::Mailbox::mailbox(&test_mesh.client)
            .open_reduce_port(TestReplyCountsAccumulator);
        let reply_ref = reply_handle.bind();

        cast_domain
            .cast(
                &test_mesh.client,
                Flattrs::new(),
                TestRequestWithReply {
                    payload: payload.to_string(),
                    reply_to: reply_ref,
                },
            )
            .unwrap();

        match tokio::time::timeout(Duration::from_secs(5), reply_rx.recv()).await {
            Ok(Ok(reply_counts)) => reply_counts.counts_by_proc,
            Ok(Err(e)) => panic!("reply recv error: {e}"),
            Err(_) => panic!("timed out waiting for reduced replies"),
        }
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_absent_cast_node_promotes_its_children() {
        let mut test_mesh = CastTestMesh::new(4);
        test_mesh.spawn_delivery_receivers();
        let region = Region::from(shape!(row = 2, col = 2));
        let members = test_mesh.domain_members();
        let nodes = proc_cast_node_mesh(region.clone(), &members).unwrap();
        let mut nodes = nodes.values().collect::<Vec<_>>();
        nodes[2] = None;
        let cast_domain = CastDomainId::new()
            .materialize(
                &test_mesh.client,
                Arc::new(ValueMesh::new(region, nodes).unwrap()),
                TilingPolicy::BlockPartitioning,
                Flattrs::new(),
            )
            .unwrap();

        cast_domain
            .cast(
                &test_mesh.client,
                Flattrs::new(),
                TestDelivery {
                    payload: "hello".to_string(),
                },
            )
            .unwrap();

        let histories = cast_and_collect_histories(&test_mesh.client, &cast_domain).await;
        let delivered_procs = histories.keys().cloned().collect::<BTreeSet<_>>();

        assert_eq!(
            delivered_procs,
            ["proc_0", "proc_1", "proc_3"]
                .into_iter()
                .map(str::to_string)
                .collect()
        );
    }

    // CA-1 (direct-delivery equivalence), CA-3 (setup ordering), and CA-5
    // (route independence).
    #[async_timed_test(timeout_secs = 30)]
    async fn test_cast_message_delivery_8_procs() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(
            hyperactor::config::ENABLE_DEST_ACTOR_REORDERING_BUFFER,
            true,
        );

        let n = 8;
        let mut test_mesh = CastTestMesh::new(n);
        test_mesh.spawn_delivery_receivers();
        let root_domain = test_mesh.root_domain(shape!(a = 2, b = 2, c = 2).into());

        let expected_payloads = vec![
            "hello-0".to_string(),
            "hello-1".to_string(),
            "hello-2".to_string(),
        ];
        for payload in &expected_payloads {
            root_domain
                .cast(
                    &test_mesh.client,
                    Flattrs::new(),
                    TestDelivery {
                        payload: payload.clone(),
                    },
                )
                .unwrap();
        }

        let expected_histories: BTreeMap<String, Vec<String>> = test_mesh
            .proc_names()
            .into_iter()
            .map(|proc_name| (proc_name, expected_payloads.clone()))
            .collect();
        let histories = cast_and_collect_histories(&test_mesh.client, &root_domain).await;

        let observed_payloads: BTreeMap<String, Vec<String>> = histories
            .iter()
            .map(|(proc_name, history)| {
                (
                    proc_name.clone(),
                    history
                        .iter()
                        .map(|delivery| delivery.payload.clone())
                        .collect(),
                )
            })
            .collect();
        assert_eq!(observed_payloads, expected_histories);

        let mut lineage_by_proc = BTreeMap::new();
        for (proc_name, history) in histories {
            assert_eq!(
                history.len(),
                expected_payloads.len(),
                "proc {proc_name} received the wrong number of deliveries"
            );
            let first_lineage = history[0].lineage.clone();
            for delivery in &history {
                assert_eq!(
                    delivery.lineage, first_lineage,
                    "proc {proc_name} changed lineage across root casts"
                );
            }
            lineage_by_proc.insert(proc_name, first_lineage);
        }

        let relays = test_mesh
            .member_ids
            .values()
            .map(|member| CastActor::ref_for_proc(member.proc_addr()).into_actor_addr())
            .collect::<BTreeSet<_>>();

        let destinations = test_mesh
            .receiver_ids
            .iter()
            .enumerate()
            .map(|(rank, actor)| (format!("proc_{rank}"), actor))
            .collect::<BTreeMap<_, _>>();

        for (proc_name, lineage) in lineage_by_proc {
            let (destination, relay_lineage) = lineage
                .split_last()
                .expect("every delivery lineage must include its destination");

            assert_eq!(destination, destinations[&proc_name]);
            assert!(
                relay_lineage.iter().all(|actor| relays.contains(actor)),
                "lineage before {proc_name} must contain only CastActors"
            );
        }
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_host_relay_lineage() {
        let client_proc = Proc::direct(ChannelTransport::Unix.any(), "client_proc".into()).unwrap();
        let client = client_proc.client("client");

        let hosts = (0..8)
            .map(|host_rank| {
                let proc = Proc::direct(ChannelTransport::Unix.any(), format!("host_{host_rank}"))
                    .unwrap();
                let cast_handle = proc
                    .spawn_with_uid(
                        Uid::singleton(Label::strip(CAST_ACTOR_NAME)),
                        CastActor::default(),
                    )
                    .unwrap();
                let cast_actor: ActorRef<CastActor> = cast_handle.bind();

                (proc, cast_actor)
            })
            .collect::<Vec<_>>();

        let mut worker_procs = Vec::new();
        let destination_addrs = hosts
            .iter()
            .enumerate()
            .map(|(host_rank, _)| {
                (0..2)
                    .map(|actor_rank| {
                        let proc_name = format!("host_{host_rank}_actor_{actor_rank}");
                        let proc = Proc::direct(ChannelTransport::Unix.any(), proc_name).unwrap();
                        let receiver_handle = proc
                            .spawn_with_uid(
                                Uid::singleton(Label::strip("receiver")),
                                TestReceiver::default(),
                            )
                            .unwrap();
                        let _: ActorRef<TestReceiver> = receiver_handle.bind();
                        let destination =
                            ActorAddr::root(proc.proc_addr().clone(), Label::strip("receiver"));

                        worker_procs.push(proc);
                        destination
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let members = destination_addrs.iter().flatten().cloned().collect();

        let region = Region::from(shape!(hosts = 8, actors = 2));
        let destinations = Arc::new(CastDestination::mesh(region.clone(), members).unwrap());
        let destination_values = destinations.values().collect::<Vec<_>>();
        let nodes = Arc::new(
            ValueMesh::new(
                Region::from(shape!(cast_actor = 8)),
                vec![
                    Some(CastNode::new(
                        hosts[0].1.clone(),
                        vec![destination_values[0].clone(), destination_values[1].clone()],
                    )),
                    Some(CastNode::new(
                        hosts[1].1.clone(),
                        vec![destination_values[2].clone(), destination_values[3].clone()],
                    )),
                    Some(CastNode::new(
                        hosts[2].1.clone(),
                        vec![destination_values[4].clone(), destination_values[5].clone()],
                    )),
                    Some(CastNode::new(
                        hosts[3].1.clone(),
                        vec![destination_values[6].clone(), destination_values[7].clone()],
                    )),
                    Some(CastNode::new(
                        hosts[4].1.clone(),
                        vec![destination_values[8].clone(), destination_values[9].clone()],
                    )),
                    Some(CastNode::new(
                        hosts[5].1.clone(),
                        vec![
                            destination_values[10].clone(),
                            destination_values[11].clone(),
                        ],
                    )),
                    Some(CastNode::new(
                        hosts[6].1.clone(),
                        vec![
                            destination_values[12].clone(),
                            destination_values[13].clone(),
                        ],
                    )),
                    Some(CastNode::new(
                        hosts[7].1.clone(),
                        vec![
                            destination_values[14].clone(),
                            destination_values[15].clone(),
                        ],
                    )),
                ],
            )
            .unwrap(),
        );

        let domain = CastDomainId::new()
            .materialize(
                &client,
                nodes,
                TilingPolicy::BoundedFanout {
                    fanout: NonZeroUsize::new(2).unwrap(),
                },
                Flattrs::new(),
            )
            .unwrap();

        domain
            .cast(
                &client,
                Flattrs::new(),
                TestDelivery {
                    payload: "hello".to_string(),
                },
            )
            .unwrap();

        let lineage_by_proc = cast_and_collect_histories(&client, &domain)
            .await
            .into_iter()
            .map(|(proc_name, history)| {
                assert_eq!(history.len(), 1, "{proc_name} must receive one delivery");
                assert_eq!(history[0].payload, "hello");

                (proc_name, history[0].lineage.clone())
            })
            .collect::<BTreeMap<_, _>>();

        // client
        // |-- proc_0::receiver_0
        // |-- proc_0::receiver_1
        // |-- proc_1::cast
        // |   |-- proc_1::receiver_0
        // |   |-- proc_1::receiver_1
        // |   |-- proc_2::cast
        // |   |   |-- proc_2::receiver_0
        // |   |   |-- proc_2::receiver_1
        // |   |   `-- proc_3::cast
        // |   |       |-- proc_3::receiver_0
        // |   |       `-- proc_3::receiver_1
        // |   `-- proc_4::cast
        // |       |-- proc_4::receiver_0
        // |       `-- proc_4::receiver_1
        // `-- proc_5::cast
        //     |-- proc_5::receiver_0
        //     |-- proc_5::receiver_1
        //     |-- proc_6::cast
        //     |   |-- proc_6::receiver_0
        //     |   `-- proc_6::receiver_1
        //     `-- proc_7::cast
        //         |-- proc_7::receiver_0
        //         `-- proc_7::receiver_1
        let expected_lineage: BTreeMap<String, Vec<ActorAddr>> = [
            (
                "host_0_actor_0".to_string(),
                vec![destination_addrs[0][0].clone()],
            ),
            (
                "host_0_actor_1".to_string(),
                vec![destination_addrs[0][1].clone()],
            ),
            (
                "host_1_actor_0".to_string(),
                vec![
                    hosts[1].1.actor_addr().clone(),
                    destination_addrs[1][0].clone(),
                ],
            ),
            (
                "host_1_actor_1".to_string(),
                vec![
                    hosts[1].1.actor_addr().clone(),
                    destination_addrs[1][1].clone(),
                ],
            ),
            (
                "host_2_actor_0".to_string(),
                vec![
                    hosts[1].1.actor_addr().clone(),
                    hosts[2].1.actor_addr().clone(),
                    destination_addrs[2][0].clone(),
                ],
            ),
            (
                "host_2_actor_1".to_string(),
                vec![
                    hosts[1].1.actor_addr().clone(),
                    hosts[2].1.actor_addr().clone(),
                    destination_addrs[2][1].clone(),
                ],
            ),
            (
                "host_3_actor_0".to_string(),
                vec![
                    hosts[1].1.actor_addr().clone(),
                    hosts[2].1.actor_addr().clone(),
                    hosts[3].1.actor_addr().clone(),
                    destination_addrs[3][0].clone(),
                ],
            ),
            (
                "host_3_actor_1".to_string(),
                vec![
                    hosts[1].1.actor_addr().clone(),
                    hosts[2].1.actor_addr().clone(),
                    hosts[3].1.actor_addr().clone(),
                    destination_addrs[3][1].clone(),
                ],
            ),
            (
                "host_4_actor_0".to_string(),
                vec![
                    hosts[1].1.actor_addr().clone(),
                    hosts[4].1.actor_addr().clone(),
                    destination_addrs[4][0].clone(),
                ],
            ),
            (
                "host_4_actor_1".to_string(),
                vec![
                    hosts[1].1.actor_addr().clone(),
                    hosts[4].1.actor_addr().clone(),
                    destination_addrs[4][1].clone(),
                ],
            ),
            (
                "host_5_actor_0".to_string(),
                vec![
                    hosts[5].1.actor_addr().clone(),
                    destination_addrs[5][0].clone(),
                ],
            ),
            (
                "host_5_actor_1".to_string(),
                vec![
                    hosts[5].1.actor_addr().clone(),
                    destination_addrs[5][1].clone(),
                ],
            ),
            (
                "host_6_actor_0".to_string(),
                vec![
                    hosts[5].1.actor_addr().clone(),
                    hosts[6].1.actor_addr().clone(),
                    destination_addrs[6][0].clone(),
                ],
            ),
            (
                "host_6_actor_1".to_string(),
                vec![
                    hosts[5].1.actor_addr().clone(),
                    hosts[6].1.actor_addr().clone(),
                    destination_addrs[6][1].clone(),
                ],
            ),
            (
                "host_7_actor_0".to_string(),
                vec![
                    hosts[5].1.actor_addr().clone(),
                    hosts[7].1.actor_addr().clone(),
                    destination_addrs[7][0].clone(),
                ],
            ),
            (
                "host_7_actor_1".to_string(),
                vec![
                    hosts[5].1.actor_addr().clone(),
                    hosts[7].1.actor_addr().clone(),
                    destination_addrs[7][1].clone(),
                ],
            ),
        ]
        .into_iter()
        .collect();
        assert_eq!(lineage_by_proc, expected_lineage);

        // A flattened rank slice leaves two destinations on the first relay and
        // one on the second.
        let uneven_region = Region::from(shape!(rank = 16))
            .range("rank", ndslice::Range(0, Some(3), 1))
            .unwrap();
        let uneven_destinations =
            CastDestination::subset(&destinations, uneven_region.clone()).unwrap();
        let uneven_destination_values = uneven_destinations.values().collect::<Vec<_>>();
        let uneven_nodes = Arc::new(
            ValueMesh::new(
                Region::from(shape!(cast_actor = 2)),
                vec![
                    Some(CastNode::new(
                        hosts[0].1.clone(),
                        vec![
                            uneven_destination_values[0].clone(),
                            uneven_destination_values[1].clone(),
                        ],
                    )),
                    Some(CastNode::new(
                        hosts[1].1.clone(),
                        vec![uneven_destination_values[2].clone()],
                    )),
                ],
            )
            .unwrap(),
        );
        let uneven_domain = CastDomainId::new()
            .materialize(
                &client,
                uneven_nodes,
                TilingPolicy::BoundedFanout {
                    fanout: NonZeroUsize::new(2).unwrap(),
                },
                Flattrs::new(),
            )
            .unwrap();

        uneven_domain
            .cast(
                &client,
                Flattrs::new(),
                TestDelivery {
                    payload: "uneven".to_string(),
                },
            )
            .unwrap();

        let histories = cast_and_collect_histories(&client, &domain).await;
        for (proc_name, history) in histories {
            let expected_payloads = if ["host_0_actor_0", "host_0_actor_1", "host_1_actor_0"]
                .contains(&proc_name.as_str())
            {
                vec!["hello", "uneven"]
            } else {
                vec!["hello"]
            };

            assert_eq!(
                history
                    .iter()
                    .map(|delivery| delivery.payload.as_str())
                    .collect::<Vec<_>>(),
                expected_payloads,
                "unexpected payloads for {proc_name}"
            );
        }
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_root_absorption_block_partitioning_delivers_once() {
        // GIVEN: a 4-by-4 domain.
        let mut test_mesh = CastTestMesh::new(16);
        test_mesh.spawn_split_port_receivers();

        // WHEN: block partitioning is applied to every dimension at the root.
        let root_domain = test_mesh.root_domain(shape!(hosts = 4, procs = 4).into());

        // THEN: every proc receives exactly one reply-producing delivery.
        let proc_names = test_mesh.proc_names();
        assert_eq!(
            cast_and_collect_reply_counts(&test_mesh, &root_domain, "root-heaved").await,
            expected_reply_counts(&proc_names.iter().map(String::as_str).collect::<Vec<_>>())
        );
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_cast_delivers_to_multiple_actors_per_proc() {
        let client_proc = Proc::direct(ChannelTransport::Unix.any(), "client_proc".into()).unwrap();
        let client = client_proc.client("client");

        let hosts = (0..2)
            .map(|host_rank| {
                let proc = Proc::direct(ChannelTransport::Unix.any(), format!("host_{host_rank}"))
                    .unwrap();
                let cast_handle = proc
                    .spawn_with_uid(
                        Uid::singleton(Label::strip(CAST_ACTOR_NAME)),
                        CastActor::default(),
                    )
                    .unwrap();
                let cast_actor: ActorRef<CastActor> = cast_handle.bind();

                (proc, cast_actor)
            })
            .collect::<Vec<_>>();
        let worker_procs = (0..2)
            .map(|host_rank| {
                Proc::direct(
                    ChannelTransport::Unix.any(),
                    format!("host_{host_rank}_proc_0"),
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let members = worker_procs
            .iter()
            .flat_map(|proc| {
                (0..2).map(move |actor_rank| {
                    let actor_name = format!("receiver_{actor_rank}");
                    let receiver_handle = proc
                        .spawn_with_uid(
                            Uid::singleton(Label::strip(&actor_name)),
                            SplitPortReceiver,
                        )
                        .unwrap();
                    let _: ActorRef<SplitPortReceiver> = receiver_handle.bind();

                    ActorAddr::root(proc.proc_addr().clone(), Label::strip(&actor_name))
                })
            })
            .collect();
        let region = Region::from(shape!(hosts = 2, actors = 2));
        let destinations = CastDestination::mesh(region, members).unwrap();
        let destination_values = destinations.values().collect::<Vec<_>>();
        let nodes = Arc::new(
            ValueMesh::new(
                Region::from(shape!(cast_actor = 2)),
                vec![
                    Some(CastNode::new(
                        hosts[0].1.clone(),
                        vec![destination_values[0].clone(), destination_values[1].clone()],
                    )),
                    Some(CastNode::new(
                        hosts[1].1.clone(),
                        vec![destination_values[2].clone(), destination_values[3].clone()],
                    )),
                ],
            )
            .unwrap(),
        );

        let domain = CastDomainId::new()
            .materialize(
                &client,
                nodes,
                TilingPolicy::BlockPartitioning,
                Flattrs::new(),
            )
            .unwrap();

        // client
        // |-- proc_0::receiver_0
        // |-- proc_0::receiver_1
        // `-- proc_1::cast
        //     |-- proc_1::receiver_0
        //     `-- proc_1::receiver_1
        let (reply_handle, reply_rx) =
            context::Mailbox::mailbox(&client).open_reduce_port(TestReplyCountsAccumulator);
        let reply_ref = reply_handle.bind();

        domain
            .cast(
                &client,
                Flattrs::new(),
                TestRequestWithReply {
                    payload: "multiple-actors-per-proc".to_string(),
                    reply_to: reply_ref,
                },
            )
            .unwrap();

        let reply_counts = tokio::time::timeout(Duration::from_secs(5), reply_rx.recv())
            .await
            .expect("timed out waiting for reduced replies")
            .expect("reply receive must succeed");

        assert_eq!(
            reply_counts.counts_by_proc,
            [
                ("host_0_proc_0".to_string(), 2),
                ("host_1_proc_0".to_string(), 2),
            ]
            .into_iter()
            .collect()
        );
    }

    /// Two CastActors, each relaying a proc with two receivers, in a cast
    /// domain of shape `hosts = 2, actors = 2`.
    struct ControlCastFixture {
        _procs: Vec<Proc>,
        client: Client,
        receivers: Vec<hyperactor::ActorHandle<SplitPortReceiver>>,
        domain: CastDomainRef,
    }

    impl ControlCastFixture {
        fn new() -> Self {
            let client_proc =
                Proc::direct(ChannelTransport::Unix.any(), "client_proc".into()).unwrap();
            let client = client_proc.client("client");
            let mut procs = vec![client_proc];
            let mut nodes = Vec::new();
            let mut receivers = Vec::new();
            let mut members = Vec::new();
            for host_rank in 0..2 {
                let host = Proc::direct(ChannelTransport::Unix.any(), format!("host_{host_rank}"))
                    .unwrap();
                let cast_actor: ActorRef<CastActor> = host
                    .spawn_with_uid(
                        Uid::singleton(Label::strip(CAST_ACTOR_NAME)),
                        CastActor::default(),
                    )
                    .unwrap()
                    .bind();
                let worker = Proc::direct(
                    ChannelTransport::Unix.any(),
                    format!("host_{host_rank}_proc_0"),
                )
                .unwrap();
                for actor_rank in 0..2 {
                    let receiver = worker
                        .spawn_with_uid(
                            Uid::singleton(Label::strip(&format!("receiver_{actor_rank}"))),
                            SplitPortReceiver,
                        )
                        .unwrap();
                    members.push(receiver.actor_addr().clone());
                    receivers.push(receiver);
                }
                nodes.push(cast_actor);
                procs.extend([host, worker]);
            }
            let destinations =
                CastDestination::mesh(Region::from(shape!(hosts = 2, actors = 2)), members)
                    .unwrap();
            let destinations = destinations.values().collect::<Vec<_>>();
            let nodes = nodes
                .into_iter()
                .zip(destinations.chunks(2))
                .map(|(cast_actor, local)| Some(CastNode::new(cast_actor, local.to_vec())))
                .collect();
            let domain = CastDomainId::new()
                .materialize(
                    &client,
                    Arc::new(ValueMesh::new(Region::from(shape!(cast_actor = 2)), nodes).unwrap()),
                    TilingPolicy::BlockPartitioning,
                    Flattrs::new(),
                )
                .unwrap();
            Self {
                _procs: procs,
                client,
                receivers,
                domain,
            }
        }

        fn cast_control<M: Serialize + Named>(&self, port: ControlPort, message: M) {
            self.domain
                .cast_control(&self.client, Flattrs::new(), port, message)
                .unwrap();
        }

        async fn stop_receiver(&self, rank: usize) {
            let receiver = &self.receivers[rank];
            receiver.drain_and_stop("done").unwrap();
            receiver
                .status()
                .wait_for(hyperactor::actor::ActorStatus::is_terminal)
                .await
                .unwrap();
        }

        /// A one-shot reply capability over a port that accepts a reply from
        /// every destination.
        fn open_replies<M: RemoteMessage>(
            &self,
        ) -> (
            hyperactor::OncePortRef<M>,
            hyperactor::mailbox::PortReceiver<M>,
        ) {
            let (port, replies) = context::Mailbox::mailbox(&self.client).open_port::<M>();
            (
                hyperactor::OncePortRef::attest_reducible(port.bind().into_port_addr(), None),
                replies,
            )
        }
    }

    async fn recv_each<M: RemoteMessage>(
        receiver: &mut hyperactor::mailbox::PortReceiver<M>,
        count: usize,
    ) -> Vec<M> {
        let mut messages = Vec::new();
        for _ in 0..count {
            messages.push(
                tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                    .await
                    .expect("every destination should reply")
                    .unwrap(),
            );
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), receiver.recv())
                .await
                .is_err(),
            "each destination replies once"
        );
        messages
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_control_cast_subscribes_every_actor_terminal() {
        let fixture = ControlCastFixture::new();
        let (subscriber, mut notifications) =
            context::Mailbox::mailbox(&fixture.client).open_port::<hyperactor::TerminalStatus>();
        let subscriber = subscriber.bind();
        let recording = record_split_port_tree(subscriber.port_addr().clone());
        fixture.cast_control(
            ControlPort::Status,
            hyperactor::StatusMessage::SubscribeTerminal {
                subscription_id: Uuid::new_v4(),
                tag: None,
                subscriber,
            },
        );
        // A subscription that arrives after its receiver stopped is answered
        // at once from the tombstone, so the stops need not wait for it.
        for rank in 0..fixture.receivers.len() {
            fixture.stop_receiver(rank).await;
        }
        for notification in recv_each(&mut notifications, fixture.receivers.len()).await {
            assert!(matches!(
                notification.status,
                Some(hyperactor::actor::ActorStatus::Stopped(_))
            ));
        }
        assert!(
            recording.edges().is_empty(),
            "control cast replies are not split"
        );
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_control_cast_unsubscribes_every_actor_terminal() {
        let fixture = ControlCastFixture::new();
        let (subscriber, mut notifications) =
            context::Mailbox::mailbox(&fixture.client).open_port::<hyperactor::TerminalStatus>();
        let subscription_id = Uuid::new_v4();
        fixture.cast_control(
            ControlPort::Status,
            hyperactor::StatusMessage::SubscribeTerminal {
                subscription_id,
                tag: None,
                subscriber: subscriber.bind(),
            },
        );
        fixture.cast_control(
            ControlPort::Status,
            hyperactor::StatusMessage::UnsubscribeTerminal { subscription_id },
        );
        // A subscription that reaches a stopped actor before its cancellation
        // is answered at once, so stop the actors only after each has answered
        // a later status request along the same route.
        let (probe, mut statuses) =
            fixture.open_replies::<Option<hyperactor::actor::ActorStatus>>();
        fixture.cast_control(
            ControlPort::Status,
            hyperactor::StatusMessage::GetStatus {
                reply: probe,
                delivery: None,
            },
        );
        recv_each(&mut statuses, fixture.receivers.len()).await;
        for rank in 0..fixture.receivers.len() {
            fixture.stop_receiver(rank).await;
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(200), notifications.recv())
                .await
                .is_err(),
            "a cancelled subscription is never notified"
        );
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_control_cast_gets_every_actor_status() {
        let fixture = ControlCastFixture::new();
        fixture.stop_receiver(1).await;
        let (reply, mut statuses) =
            fixture.open_replies::<Option<hyperactor::actor::ActorStatus>>();
        fixture.cast_control(
            ControlPort::Status,
            hyperactor::StatusMessage::GetStatus {
                reply,
                delivery: None,
            },
        );
        let statuses = recv_each(&mut statuses, fixture.receivers.len()).await;
        let terminal = statuses
            .iter()
            .map(|status| status.as_ref().expect("every receiver is known"))
            .filter(|status| status.is_terminal())
            .count();
        assert_eq!(terminal, 1, "statuses: {statuses:?}");
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_control_cast_introspects_every_actor() {
        let fixture = ControlCastFixture::new();
        let (reply, mut results) =
            fixture.open_replies::<hyperactor::introspect::IntrospectResult>();
        fixture.cast_control(
            ControlPort::Introspect,
            hyperactor::introspect::IntrospectMessage::Query {
                view: hyperactor::introspect::IntrospectView::Actor,
                reply,
            },
        );
        let identities = recv_each(&mut results, fixture.receivers.len())
            .await
            .into_iter()
            .map(|result| result.identity)
            .collect::<HashSet<_>>();
        let expected = fixture
            .receivers
            .iter()
            .map(|receiver| {
                hyperactor::introspect::IntrospectRef::Actor(receiver.actor_addr().clone())
            })
            .collect::<HashSet<_>>();
        assert_eq!(identities, expected);
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_control_cast_stamps_rank_in_tagged_status() {
        let fixture = ControlCastFixture::new();
        fixture.stop_receiver(1).await;
        let (reply, mut replies) = fixture.open_replies::<hyperactor::TaggedStatus>();
        fixture.cast_control(
            ControlPort::Status,
            hyperactor::StatusMessage::GetTaggedStatus {
                tag: serde_multipart::Part::serialize(&ResourceRankRepr(None)).unwrap(),
                reply,
            },
        );
        let statuses = recv_each(&mut replies, fixture.receivers.len())
            .await
            .into_iter()
            .map(|hyperactor::TaggedStatus { tag, status }| {
                let ResourceRankRepr(rank) = tag.deserialized().unwrap();
                (
                    rank.expect("delivery should stamp the destination rank"),
                    status.expect("every receiver is known"),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            statuses.keys().copied().collect::<Vec<_>>(),
            vec![0, 1, 2, 3],
            "each destination's reply should carry its own rank"
        );
        for (rank, status) in statuses {
            assert_eq!(
                status.is_terminal(),
                rank == 1,
                "only the stopped receiver at rank 1 should be terminal, but rank {rank} has status {status}"
            );
        }
    }

    // CA-5 (route independence).
    #[async_timed_test(timeout_secs = 30)]
    async fn test_cast_preserves_supplied_operation_context_headers() {
        let n = 2;
        let mut test_mesh = CastTestMesh::new(n);
        test_mesh.spawn_delivery_receivers();
        let root_domain = test_mesh.root_domain(shape!(rank = 2).into());

        let mut headers = Flattrs::new();
        headers.set(
            hyperactor::mailbox::headers::OPERATION_ENDPOINT,
            "endpoint.call()".to_string(),
        );
        root_domain
            .cast(
                &test_mesh.client,
                headers,
                TestDelivery {
                    payload: "with-operation-context".to_string(),
                },
            )
            .unwrap();

        let histories = cast_and_collect_histories(&test_mesh.client, &root_domain).await;
        for history in histories.values() {
            assert_eq!(
                history[0].operation_endpoint.as_deref(),
                Some("endpoint.call()")
            );
        }
    }

    // CA-6 (domain isolation), CA-7 (domain lifecycle), and CA-8 (failure
    // containment).
    #[async_timed_test(timeout_secs = 30)]
    async fn test_stopped_actors_return_casts_before_and_after_domain_destroy() {
        clear_captured_domains();

        // GIVEN: all destination actors are stopped before one actor creates
        // and destroys their cast domain.
        let mut test_mesh = CastTestMesh::new(8);
        test_mesh.spawn_delivery_receivers();
        for (proc, receiver) in test_mesh._procs.iter().zip(&test_mesh.receiver_ids) {
            let mut status = proc
                .stop_actor(receiver.id(), "cast domain test shutdown".to_string())
                .expect("delivery receiver should be running");
            status
                .wait_for(|status| status.is_terminal())
                .await
                .expect("delivery receiver status should remain observable");
        }
        let region = Region::from(shape!(a = 2, b = 2, c = 2));
        let (failure_handle, mut failure_receiver) =
            context::Mailbox::mailbox(&test_mesh.client).open_port();
        let probe_handle = test_mesh
            ._client_proc
            .spawn_with_uid(
                Uid::singleton(Label::strip("cast_failure_probe")),
                CastFailureProbe {
                    members: test_mesh.domain_members(),
                    region: region.clone(),
                    failures: failure_handle.bind(),
                    domain: None,
                },
            )
            .unwrap();
        let probe_ref: ActorRef<CastFailureProbe> = probe_handle.bind::<CastFailureProbe>();

        // WHEN: the probe casts through the live domain to the stopped actors.
        probe_ref
            .port::<CastStoppedDomain>()
            .post(&test_mesh.client, CastStoppedDomain::Cast);

        // THEN: delivery to a stopped actor returns to the original sender.
        let returned = tokio::time::timeout(Duration::from_secs(5), failure_receiver.recv())
            .await
            .expect("stopped actor should return the cast to the sender")
            .expect("cast failure receiver should remain open");
        let Undeliverable::Returned(envelope) = returned else {
            panic!("stopped actor should return the original message envelope");
        };
        assert_eq!(
            envelope.headers().get(CAST_ORIGINATING_SENDER),
            Some(probe_ref.actor_addr().clone()),
        );

        // WHEN: the probe destroys the same domain and casts again.
        probe_ref
            .port::<CastStoppedDomain>()
            .post(&test_mesh.client, CastStoppedDomain::DestroyAndCast);

        // THEN: the unavailable route also returns the cast to the sender.
        // Direct destinations can also return failures, so wait for a return
        // from a destroyed CastActor route without assuming arrival order.
        let envelope = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let returned = failure_receiver
                    .recv()
                    .await
                    .expect("cast failure receiver should remain open");
                if let Undeliverable::Returned(envelope) = returned
                    && envelope
                        .root_delivery_failure()
                        .and_then(|failure| failure.attrs.get(CAST_FAILURE_PHASE))
                        == Some("unknown_domain".to_string())
                {
                    break envelope;
                }
            }
        })
        .await
        .expect("destroyed CastActor route should return to the sender");
        assert_eq!(
            envelope
                .root_delivery_failure()
                .and_then(|failure| failure.attrs.get(CAST_FAILURE_PHASE)),
            Some("unknown_domain".to_string()),
        );
        assert_eq!(
            envelope.headers().get(CAST_ORIGINATING_SENDER),
            Some(probe_ref.actor_addr().clone()),
        );

        // The failed domain must not prevent the shared CastActor from serving
        // another domain.
        let live_domain = test_mesh.root_domain(region);
        test_mesh
            .wait_for_any_domain_snapshot(live_domain.domain_id())
            .await;
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_stopped_actors_drop_casts_when_returns_are_disabled() {
        let mut test_mesh = CastTestMesh::new(8);
        test_mesh.spawn_delivery_receivers();
        for (proc, receiver) in test_mesh._procs.iter().zip(&test_mesh.receiver_ids) {
            let mut status = proc
                .stop_actor(receiver.id(), "cast domain test shutdown".to_string())
                .expect("delivery receiver should be running");
            status
                .wait_for(|status| status.is_terminal())
                .await
                .expect("delivery receiver status should remain observable");
        }

        let region = Region::from(shape!(a = 2, b = 2, c = 2));
        let (failure_handle, mut failure_receiver) =
            context::Mailbox::mailbox(&test_mesh.client).open_port();
        let probe_handle = test_mesh
            ._client_proc
            .spawn_with_uid(
                Uid::singleton(Label::strip("cast_failure_probe")),
                CastFailureProbe {
                    members: test_mesh.domain_members(),
                    region,
                    failures: failure_handle.bind(),
                    domain: None,
                },
            )
            .unwrap();
        let probe_ref: ActorRef<CastFailureProbe> = probe_handle.bind::<CastFailureProbe>();

        probe_ref
            .port::<CastStoppedDomain>()
            .post(&test_mesh.client, CastStoppedDomain::CastWithoutReturn);

        assert!(
            tokio::time::timeout(Duration::from_millis(500), failure_receiver.recv())
                .await
                .is_err(),
            "stopped actors should not return casts when returns are disabled"
        );
    }

    // CA-8 (failure containment).
    #[async_timed_test(timeout_secs = 30)]
    async fn test_cast_routing_error_returns_undeliverable() {
        // GIVEN: an installed subtree receives a cast without a delivery sequence.
        let client_proc = Proc::direct(ChannelTransport::Unix.any(), "client_proc".into()).unwrap();
        let client = client_proc.client("client");
        let (failure_handle, mut failure_receiver) = context::Mailbox::mailbox(&client).open_port();
        let probe_handle = client_proc
            .spawn_with_uid(
                Uid::singleton(Label::strip("cast_failure_probe")),
                CastFailureProbe {
                    members: HashMap::new(),
                    region: Region::from(Shape::unity()),
                    failures: failure_handle.bind(),
                    domain: None,
                },
            )
            .unwrap();
        let probe_ref: ActorRef<CastFailureProbe> = probe_handle.bind::<CastFailureProbe>();
        let cast_proc = Proc::direct(ChannelTransport::Unix.any(), "cast_proc".into()).unwrap();
        let actor_instance = cast_proc.actor_instance::<CastActor>("cast").unwrap();
        let cx = Context::new(&actor_instance.instance, Flattrs::new());
        let mut cast_actor = CastActor::default();
        let domain_id = CastDomainId::new();
        let domain_region = Region::from(shape!(x = 2));
        let remaining_region = Region::new(
            vec![DESTINATION_DIM.to_string()],
            Slice::new_row_major(vec![1]),
        );
        cast_actor.installed_subtrees.insert(
            domain_id.clone(),
            CastTree {
                root_node: CastNode::new(
                    CastActor::ref_for_proc(cast_proc.proc_addr().clone()),
                    vec![CastDestination {
                        point_in_domain: domain_region.point_of_base_rank(1).unwrap(),
                        base_rank_in_domain: 1,
                        actor: ActorAddr::root(
                            cast_proc.proc_addr().clone(),
                            Label::strip("receiver"),
                        ),
                    }],
                ),
                remaining_region,
                children: Vec::new(),
            },
        );
        let empty_sequence_region = Region::new(
            vec![DESTINATION_DIM.to_string()],
            Slice::new_row_major(vec![0]),
        );

        // WHEN: the malformed cast is handled.
        Handler::<CastMessage>::handle(
            &mut cast_actor,
            &cx,
            CastMessage {
                cast_domain_id: domain_id,
                sender: probe_ref.actor_addr().clone(),
                target: CastTarget::Handler {
                    port: TestDelivery::port(),
                    session_id: client.sequencer().session_id(),
                    seqs: ValueMesh::new(empty_sequence_region, Vec::new()).unwrap(),
                },
                lineage: Vec::new(),
                headers: Flattrs::new(),
                data: wirevalue::Any::<wirevalue::encoding::Multipart>::serialize(&TestDelivery {
                    payload: "malformed".to_string(),
                })
                .unwrap(),
                return_undeliverable: true,
            },
        )
        .await
        .expect("routing errors must not escape the CastActor handler");

        // THEN: the routing failure is returned to the original sender.
        let returned = tokio::time::timeout(Duration::from_secs(5), failure_receiver.recv())
            .await
            .expect("routing failure should return to the sender")
            .expect("routing failure receiver should remain open");
        let Undeliverable::Returned(envelope) = returned else {
            panic!("routing failure should return the original message envelope");
        };
        assert_eq!(
            envelope
                .root_delivery_failure()
                .and_then(|failure| failure.attrs.get(CAST_FAILURE_PHASE)),
            Some("route".to_string()),
        );
    }

    // CA-8 (failure containment).
    #[async_timed_test(timeout_secs = 30)]
    async fn test_delivery_failure_report_does_not_fail_cast_actor() {
        // GIVEN: a delivery failure report without the original message.
        let proc = Proc::direct(ChannelTransport::Unix.any(), "cast_proc".into()).unwrap();
        let actor_instance = proc.actor_instance::<CastActor>("cast").unwrap();
        let mut cast_actor = CastActor::default();
        let destination = actor_instance
            .instance
            .self_addr()
            .port_addr(Port::handler::<CastMessage>());
        let report = DeliveryFailureReport::new(
            actor_instance.instance.self_addr().clone(),
            EndpointLocation::Port(destination.clone()),
            Some(CastMessage::typename().to_string()),
            DeliveryFailure::new(UndeliverableReason::Transport(TransportFailure::new(
                destination,
                TransportFailureReason::NoRoute,
            ))),
        );

        // WHEN: the report is handled.
        let result = cast_actor
            .return_delivery_failure_to_origin(
                &actor_instance.instance,
                Undeliverable::Report(report),
            )
            .await;

        // THEN: report-only failures do not fail the shared CastActor.
        result.expect("delivery failure reports must not fail the CastActor");
    }

    // CA-7 (domain lifecycle).
    #[async_timed_test(timeout_secs = 30)]
    async fn test_destroy_domain_propagates_to_all_hops() {
        clear_captured_domains();

        let test_mesh = CastTestMesh::new(8);
        let root_domain = test_mesh.root_domain(shape!(a = 2, b = 2, c = 2).into());
        let domain_id = root_domain.domain_id().clone();
        test_mesh.wait_for_domain_snapshots(&domain_id, 7).await;

        root_domain.destroy(&test_mesh.client);

        let destroyed = test_mesh
            .wait_for_destroyed_domain_snapshots(&domain_id, 7)
            .await;
        assert_eq!(
            destroyed,
            [1, 2, 3, 4, 5, 6, 7]
                .into_iter()
                .map(|rank| format!("proc_{rank}"))
                .collect()
        );
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_cast_message_delivery_slice() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(
            hyperactor::config::ENABLE_DEST_ACTOR_REORDERING_BUFFER,
            true,
        );

        let n = 8;
        let mut test_mesh = CastTestMesh::new(n);
        test_mesh.spawn_delivery_receivers();

        let slice_region = Region::from(shape!(a = 2, b = 2, c = 2))
            .range("a", ndslice::Range(1, Some(2), 1))
            .unwrap();
        let slice_mesh = test_mesh.sliced(slice_region.clone());
        let slice_domain =
            slice_mesh.root_domain_with_policy(slice_region, TilingPolicy::BlockPartitioning);

        let expected_payloads = vec![
            "hello-0".to_string(),
            "hello-1".to_string(),
            "hello-2".to_string(),
        ];
        for payload in &expected_payloads {
            slice_domain
                .cast(
                    &test_mesh.client,
                    Flattrs::new(),
                    TestDelivery {
                        payload: payload.clone(),
                    },
                )
                .unwrap();
        }

        let expected_histories: BTreeMap<String, Vec<String>> = [
            "proc_4".to_string(),
            "proc_5".to_string(),
            "proc_6".to_string(),
            "proc_7".to_string(),
        ]
        .into_iter()
        .map(|proc_name| (proc_name, expected_payloads.clone()))
        .collect();
        let histories = cast_and_collect_histories(&slice_mesh.client, &slice_domain).await;

        let observed_payloads: BTreeMap<String, Vec<String>> = histories
            .iter()
            .map(|(proc_name, history)| {
                (
                    proc_name.clone(),
                    history
                        .iter()
                        .map(|delivery| delivery.payload.clone())
                        .collect(),
                )
            })
            .collect();
        assert_eq!(observed_payloads, expected_histories);

        let mut lineage_by_proc = BTreeMap::new();
        for (proc_name, history) in histories {
            assert_eq!(
                history.len(),
                expected_payloads.len(),
                "proc {proc_name} received the wrong number of deliveries"
            );
            let first_lineage = history[0].lineage.clone();
            for delivery in &history {
                assert_eq!(
                    delivery.lineage, first_lineage,
                    "proc {proc_name} changed lineage across slice casts"
                );
            }
            lineage_by_proc.insert(proc_name, first_lineage);
        }

        let relays = test_mesh
            .member_ids
            .values()
            .map(|member| CastActor::ref_for_proc(member.proc_addr()).into_actor_addr())
            .collect::<BTreeSet<_>>();

        let destinations = test_mesh
            .receiver_ids
            .iter()
            .enumerate()
            .map(|(rank, actor)| (format!("proc_{rank}"), actor))
            .collect::<BTreeMap<_, _>>();

        for (proc_name, lineage) in lineage_by_proc {
            let (destination, relay_lineage) = lineage
                .split_last()
                .expect("every delivery lineage must include its destination");

            assert_eq!(destination, destinations[&proc_name]);
            assert!(
                relay_lineage.iter().all(|actor| relays.contains(actor)),
                "lineage before {proc_name} must contain only CastActors"
            );
        }
    }

    // CA-4 (destination ordering) and CA-6 (domain isolation).
    #[async_timed_test(timeout_secs = 30)]
    async fn test_sender_sequenced_casts_are_observed_in_projection_order() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(
            hyperactor::config::ENABLE_DEST_ACTOR_REORDERING_BUFFER,
            true,
        );

        let n = 4;
        let mut test_mesh = CastTestMesh::new(n);
        test_mesh.spawn_delivery_receivers();
        let root = test_mesh.root_domain(shape!(rank = 4).into());

        let rank_0_to_2_region = Region::from(shape!(rank = 4))
            .range("rank", ndslice::Range(0, Some(2), 1))
            .unwrap();
        let rank_0_to_2 = test_mesh
            .sliced(rank_0_to_2_region.clone())
            .root_domain_with_policy(rank_0_to_2_region, TilingPolicy::BlockPartitioning);

        let rank_1_to_3_region = Region::from(shape!(rank = 4))
            .range("rank", ndslice::Range(1, Some(3), 1))
            .unwrap();
        let rank_1_to_3 = test_mesh
            .sliced(rank_1_to_3_region.clone())
            .root_domain_with_policy(rank_1_to_3_region, TilingPolicy::BlockPartitioning);

        let rank_2_to_4_region = Region::from(shape!(rank = 4))
            .range("rank", ndslice::Range(2, Some(4), 1))
            .unwrap();
        let rank_2_to_4 = test_mesh
            .sliced(rank_2_to_4_region.clone())
            .root_domain_with_policy(rank_2_to_4_region, TilingPolicy::BlockPartitioning);

        let casts = [
            (
                &root,
                "root-0",
                vec!["proc_0", "proc_1", "proc_2", "proc_3"],
            ),
            (&rank_0_to_2, "rank_0_to_2-1", vec!["proc_0", "proc_1"]),
            (&rank_1_to_3, "rank_1_to_3-2", vec!["proc_1", "proc_2"]),
            (&rank_2_to_4, "rank_2_to_4-3", vec!["proc_2", "proc_3"]),
            (
                &root,
                "root-4",
                vec!["proc_0", "proc_1", "proc_2", "proc_3"],
            ),
        ];

        let mut expected_histories: BTreeMap<String, Vec<String>> = test_mesh
            .proc_names()
            .into_iter()
            .map(|proc_name| (proc_name, Vec::new()))
            .collect();

        for (domain, payload, expected_receivers) in &casts {
            domain
                .cast(
                    &test_mesh.client,
                    Flattrs::new(),
                    TestDelivery {
                        payload: payload.to_string(),
                    },
                )
                .unwrap();

            for proc_name in expected_receivers {
                expected_histories
                    .get_mut(*proc_name)
                    .unwrap()
                    .push(payload.to_string());
            }
        }

        let observed_histories: BTreeMap<String, Vec<String>> =
            cast_and_collect_histories(&test_mesh.client, &root)
                .await
                .into_iter()
                .map(|(proc_name, history)| {
                    (
                        proc_name,
                        history
                            .into_iter()
                            .map(|delivery| delivery.payload)
                            .collect(),
                    )
                })
                .collect();

        assert_eq!(observed_histories, expected_histories);
    }

    // -- Port splitting test infrastructure --
    //
    // The `split_ports` function records (original, split, deliver_here) edges into a
    // global vec under `#[cfg(test)]`. After a cast we reconstruct
    // the split-port tree and verify it mirrors the cast tree.

    #[derive(Debug, Clone)]
    struct SplitEdge {
        from: PortAddr,
        to: PortAddr,
        is_leaf: bool,
    }

    struct SplitPortRecording {
        root: PortAddr,
        edges: Vec<SplitEdge>,
    }

    struct SplitPortRecordingGuard;

    static SPLIT_PORT_TREE: OnceLock<Mutex<Option<SplitPortRecording>>> = OnceLock::new();

    fn split_port_tree() -> &'static Mutex<Option<SplitPortRecording>> {
        SPLIT_PORT_TREE.get_or_init(|| Mutex::new(None))
    }

    pub(crate) fn collect_split_port(original: &PortAddr, split: &PortAddr) {
        let mut guard = split_port_tree().lock().unwrap();
        let Some(recording) = guard.as_mut() else {
            return;
        };
        if original != &recording.root && !recording.edges.iter().any(|edge| &edge.to == original) {
            return;
        }
        let is_leaf = original != &recording.root;

        recording.edges.push(SplitEdge {
            from: original.clone(),
            to: split.clone(),
            is_leaf,
        });
    }

    fn record_split_port_tree(root: PortAddr) -> SplitPortRecordingGuard {
        *split_port_tree().lock().unwrap() = Some(SplitPortRecording {
            root,
            edges: Vec::new(),
        });
        SplitPortRecordingGuard
    }

    impl SplitPortRecordingGuard {
        fn edges(&self) -> Vec<SplitEdge> {
            split_port_tree()
                .lock()
                .unwrap()
                .as_ref()
                .map(|recording| recording.edges.clone())
                .unwrap_or_default()
        }
    }

    impl Drop for SplitPortRecordingGuard {
        fn drop(&mut self) {
            *split_port_tree().lock().unwrap() = None;
        }
    }

    /// Reconstruct split-port paths from leaf to root.
    /// Returns a map from leaf `PortAddr` to the root-first split path.
    fn build_split_paths(edges: &[SplitEdge]) -> BTreeMap<PortAddr, Vec<PortAddr>> {
        let child_to_parent = edges
            .iter()
            .map(|edge| (edge.to.clone(), edge.from.clone()))
            .collect::<HashMap<_, _>>();

        edges
            .iter()
            .filter(|edge| edge.is_leaf)
            .map(|edge| {
                let mut path = vec![edge.to.clone()];
                let mut current = edge.to.clone();
                while let Some(parent) = child_to_parent.get(&current) {
                    path.push(parent.clone());
                    current = parent.clone();
                }
                path.reverse();

                (edge.to.clone(), path)
            })
            .collect()
    }

    /// Extract the proc name (rank) from each `PortAddr` in a split-port path,
    /// stripping leading sender entries before the path enters the domain.
    fn split_path_ranks(
        paths: &BTreeMap<PortAddr, Vec<PortAddr>>,
        rank_lookup: &HashMap<String, usize>,
    ) -> BTreeMap<usize, Vec<usize>> {
        paths
            .iter()
            .map(|(leaf, path)| {
                let ranks = path
                    .iter()
                    .map(|port| port.actor_addr().proc_addr().log_name().to_string())
                    .skip_while(|proc_name| !rank_lookup.contains_key(proc_name))
                    .map(|proc_name| {
                        *rank_lookup
                            .get(&proc_name)
                            .unwrap_or_else(|| panic!("unknown proc {proc_name} in split path"))
                    })
                    .collect();
                let leaf_proc = leaf.actor_addr().proc_addr().log_name().to_string();

                (rank_lookup[&leaf_proc], ranks)
            })
            .collect()
    }

    /// A reply type for the port splitting test.
    #[derive(
        Debug,
        Clone,
        Default,
        PartialEq,
        Eq,
        Serialize,
        Deserialize,
        typeuri::Named
    )]
    struct TestReplyCounts {
        counts_by_proc: BTreeMap<String, u64>,
    }
    wirevalue::register_type!(TestReplyCounts);

    impl TestReplyCounts {
        fn single(proc_name: String) -> Self {
            Self {
                counts_by_proc: [(proc_name, 1)].into_iter().collect(),
            }
        }

        fn merge(&mut self, other: Self) {
            for (proc_name, count) in other.counts_by_proc {
                *self.counts_by_proc.entry(proc_name).or_default() += count;
            }
        }
    }

    #[derive(typeuri::Named)]
    struct TestReplyCountsReducer;

    impl hyperactor::accum::CommReducer for TestReplyCountsReducer {
        type Update = TestReplyCounts;

        fn reduce(
            &self,
            mut left: Self::Update,
            right: Self::Update,
        ) -> anyhow::Result<Self::Update> {
            left.merge(right);
            Ok(left)
        }
    }

    inventory::submit! {
        hyperactor::accum::ReducerFactory {
            typehash_f: <TestReplyCountsReducer as Named>::typehash,
            builder_f: |_| Ok(Box::new(TestReplyCountsReducer)),
        }
    }

    struct TestReplyCountsAccumulator;

    impl hyperactor::accum::Accumulator for TestReplyCountsAccumulator {
        type State = TestReplyCounts;
        type Update = TestReplyCounts;

        fn accumulate(&self, state: &mut Self::State, update: Self::Update) -> anyhow::Result<()> {
            state.merge(update);
            Ok(())
        }

        fn reducer_spec(&self) -> Option<hyperactor::accum::ReducerSpec> {
            Some(hyperactor::accum::ReducerSpec {
                typehash: <TestReplyCountsReducer as Named>::typehash(),
                builder_params: None,
            })
        }
    }

    /// A message with a reply port for testing port splitting.
    #[derive(Debug, Clone, Serialize, Deserialize, typeuri::Named)]
    struct TestRequestWithReply {
        payload: String,
        reply_to: hyperactor::OncePortRef<TestReplyCounts>,
    }
    wirevalue::register_type!(TestRequestWithReply);

    #[derive(Debug, Clone, Serialize, Deserialize, typeuri::Named)]
    struct TestIdleFlushRequestWithReply {
        delayed_proc: String,
        delay: Duration,
        replies_per_destination: usize,
        reply_to: IdleFlushPortRef<TestReplyCounts>,
    }
    wirevalue::register_type!(TestIdleFlushRequestWithReply);

    /// An actor that receives a cast message and sends a reply back
    /// through the (potentially split) reply port.
    #[derive(Debug, Default)]
    #[hyperactor::export(
        handlers = [TestRequestWithReply, TestIdleFlushRequestWithReply],
    )]
    struct SplitPortReceiver;

    #[async_trait]
    impl Actor for SplitPortReceiver {
        async fn init(&mut self, _this: &Instance<Self>) -> Result<(), anyhow::Error> {
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<TestRequestWithReply> for SplitPortReceiver {
        async fn handle(
            &mut self,
            cx: &Context<Self>,
            msg: TestRequestWithReply,
        ) -> Result<(), anyhow::Error> {
            msg.reply_to.post(
                cx,
                TestReplyCounts::single(cx.self_addr().proc_addr().log_name().to_string()),
            );
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<TestIdleFlushRequestWithReply> for SplitPortReceiver {
        async fn handle(
            &mut self,
            cx: &Context<Self>,
            msg: TestIdleFlushRequestWithReply,
        ) -> Result<(), anyhow::Error> {
            let proc_name = cx.self_addr().proc_addr().log_name().to_string();

            if proc_name == msg.delayed_proc {
                tokio::time::sleep(msg.delay).await;
            }

            for _ in 0..msg.replies_per_destination {
                msg.reply_to
                    .post(cx, TestReplyCounts::single(proc_name.clone()));
            }

            Ok(())
        }
    }

    /// CA-5 (route independence): verify that port splitting rewrites reply
    /// ports to mirror the cast tree and returns replies to the original sender.
    #[async_timed_test(timeout_secs = 30)]
    async fn test_port_splitting_replies_and_tree() {
        let n = 8;
        let mut test_mesh = CastTestMesh::new(n);
        test_mesh.spawn_split_port_receivers();
        let root_domain = test_mesh.root_domain(shape!(a = 2, b = 2, c = 2).into());

        let (reply_handle, reply_rx) = context::Mailbox::mailbox(&test_mesh.client)
            .open_reduce_port(TestReplyCountsAccumulator);
        let reply_ref = reply_handle.bind().with_one_reply_per_sender();
        let reply_addr = reply_ref.port_addr().clone();
        let split_port_recording = record_split_port_tree(reply_addr.clone());

        // Cast a message with the reply port.
        root_domain
            .cast(
                &test_mesh.client,
                Flattrs::new(),
                TestRequestWithReply {
                    payload: "split_test".to_string(),
                    reply_to: reply_ref,
                },
            )
            .unwrap();

        let reply_counts = match tokio::time::timeout(Duration::from_secs(5), reply_rx.recv()).await
        {
            Ok(Ok(reply_counts)) => reply_counts.counts_by_proc,
            Ok(Err(e)) => panic!("reply recv error: {e}"),
            Err(_) => panic!("timed out waiting for reduced replies"),
        };

        // Every proc should have sent exactly one reply. Since counts are
        // preserved, duplicate deliveries show up as counts greater than one.
        let expected_counts: BTreeMap<String, u64> =
            (0..n).map(|i| (format!("proc_{i}"), 1)).collect();
        assert_eq!(reply_counts, expected_counts);
        assert_eq!(test_mesh.client.sequencer().last_sent(&reply_addr), None);

        // Verify the split-port tree mirrors the CastActor forwarding tree.
        let rank_lookup = (0..n)
            .map(|rank| (format!("proc_{rank}"), rank))
            .collect::<HashMap<_, _>>();

        let rank_paths = split_path_ranks(
            &build_split_paths(&split_port_recording.edges()),
            &rank_lookup,
        );

        let expected_paths = [
            (1, vec![1]),
            (2, vec![2]),
            (3, vec![2, 3]),
            (4, vec![4]),
            (5, vec![4, 5]),
            (6, vec![4, 6]),
            (7, vec![4, 6, 7]),
        ]
        .into_iter()
        .collect::<BTreeMap<_, _>>();

        assert_eq!(
            rank_paths, expected_paths,
            "split-port tree does not mirror the cast tree"
        );
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_idle_flush_split_reducer_preserves_late_reply() {
        let n = 8;

        let mut test_mesh = CastTestMesh::new(n);

        test_mesh.spawn_split_port_receivers();
        let root_domain = test_mesh.root_domain(shape!(a = 2, b = 2, c = 2).into());

        let (reply_handle, mut reply_rx) = context::Mailbox::mailbox(&test_mesh.client)
            .open_accum_port(TestReplyCountsAccumulator);

        let reply_to = reply_handle.bind().into_idle_flush(IdleFlushReducerOpts {
            idle_timeout: Duration::from_millis(50),
            abandon_timeout: Duration::from_secs(30),
            expected_updates_per_destination: NonZeroUsize::new(2).expect("2 is non-zero").into(),
        });
        let split_port_recording = record_split_port_tree(reply_to.port_addr().clone());

        root_domain
            .cast(
                &test_mesh.client,
                Flattrs::new(),
                TestIdleFlushRequestWithReply {
                    delayed_proc: "proc_7".to_string(),
                    delay: Duration::from_millis(1500),
                    replies_per_destination: 2,
                    reply_to,
                },
            )
            .unwrap();

        let partial = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let reply = reply_rx.recv().await.unwrap();
                if reply.counts_by_proc.len() == n - 1 {
                    break reply;
                }
            }
        })
        .await
        .expect("responsive subtrees should flush before the delayed reply");

        assert_eq!(
            partial.counts_by_proc,
            [
                "proc_0", "proc_1", "proc_2", "proc_3", "proc_4", "proc_5", "proc_6"
            ]
            .into_iter()
            .map(|proc_name| (proc_name.to_string(), 2))
            .collect()
        );

        let complete = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let reply = reply_rx.recv().await.unwrap();
                if reply.counts_by_proc.len() == n {
                    break reply;
                }
            }
        })
        .await
        .expect("the late reply should complete the idle-flush reduction");

        assert_eq!(
            complete.counts_by_proc,
            (0..n).map(|rank| (format!("proc_{rank}"), 2)).collect()
        );

        let rank_lookup = (0..n)
            .map(|rank| (format!("proc_{rank}"), rank))
            .collect::<HashMap<_, _>>();

        let rank_paths = split_path_ranks(
            &build_split_paths(&split_port_recording.edges()),
            &rank_lookup,
        );

        let expected_paths = [
            (1, vec![1]),
            (2, vec![2]),
            (3, vec![2, 3]),
            (4, vec![4]),
            (5, vec![4, 5]),
            (6, vec![4, 6]),
            (7, vec![4, 6, 7]),
        ]
        .into_iter()
        .collect::<BTreeMap<_, _>>();

        assert_eq!(
            rank_paths, expected_paths,
            "idle-flush split-port tree does not mirror the cast tree"
        );
    }

    // Tests that a serialized BoundedFanout policy drives root-heaved
    // cast-domain setup end to end.
    #[async_timed_test(timeout_secs = 30)]
    async fn test_root_heaved_bounded_fanout_installs_expected_hops() {
        clear_captured_domains();

        // GIVEN: an 8-rank domain with fanout 2.
        let test_mesh = CastTestMesh::new(8);

        // WHEN: the domain is materialized.
        let root_domain = test_mesh.root_domain_with_policy(
            shape!(a = 8).into(),
            TilingPolicy::BoundedFanout {
                fanout: NonZeroUsize::new(2).unwrap(),
            },
        );
        let snapshots = test_mesh
            .wait_for_domain_snapshots(root_domain.domain_id(), 7)
            .await;

        // THEN: the sender owns the root destination and the two immediate
        // policy children are subtrees.
        assert_eq!(
            root_domain
                .tree
                .root_node
                .destinations
                .iter()
                .map(|destination| destination.actor.proc_addr().log_name().to_string())
                .collect::<BTreeSet<_>>(),
            ["proc_0"].into_iter().map(str::to_string).collect()
        );
        assert_eq!(
            root_domain
                .tree
                .children
                .iter()
                .map(|child| child.remaining_region.slice().offset())
                .collect::<BTreeSet<_>>(),
            [1, 5].into_iter().collect()
        );

        // Forwarded subtree roots own their recursive subtrees. The sender
        // delivers proc_0 directly.
        let expected_next_hops: BTreeMap<String, BTreeSet<String>> = [
            ("proc_1", vec!["proc_1", "proc_2", "proc_4"]),
            ("proc_2", vec!["proc_2", "proc_3"]),
            ("proc_3", vec!["proc_3"]),
            ("proc_4", vec!["proc_4"]),
            ("proc_5", vec!["proc_5", "proc_6", "proc_7"]),
            ("proc_6", vec!["proc_6"]),
            ("proc_7", vec!["proc_7"]),
        ]
        .into_iter()
        .map(|(proc_name, next_hops)| {
            (
                proc_name.to_string(),
                next_hops.into_iter().map(str::to_string).collect(),
            )
        })
        .collect();

        assert_eq!(
            snapshots.keys().cloned().collect::<BTreeSet<_>>(),
            [1, 2, 3, 4, 5, 6, 7]
                .into_iter()
                .map(|rank| format!("proc_{rank}"))
                .collect()
        );

        let expected_deliveries: BTreeMap<String, BTreeSet<String>> = [
            ("proc_1", vec!["proc_1"]),
            ("proc_2", vec!["proc_2"]),
            ("proc_3", vec!["proc_3"]),
            ("proc_4", vec!["proc_4"]),
            ("proc_5", vec!["proc_5"]),
            ("proc_6", vec!["proc_6"]),
            ("proc_7", vec!["proc_7"]),
        ]
        .into_iter()
        .map(|(proc_name, deliveries)| {
            (
                proc_name.to_string(),
                deliveries.into_iter().map(str::to_string).collect(),
            )
        })
        .collect();

        for rank in 1..8 {
            let proc_name = format!("proc_{rank}");
            let snapshot = snapshots
                .get(&proc_name)
                .unwrap_or_else(|| panic!("missing snapshot for {proc_name}"));

            assert_eq!(snapshot.next_hop_procs, expected_next_hops[&proc_name]);
            assert_eq!(snapshot.delivery_procs, expected_deliveries[&proc_name]);
        }
    }

    // Tests that a serialized Bisection policy drives root-heaved cast-domain
    // setup end to end.
    #[async_timed_test(timeout_secs = 30)]
    async fn test_root_heaved_bisection_installs_expected_hops() {
        clear_captured_domains();

        // GIVEN: an 8-rank domain with bisection tiling.
        let test_mesh = CastTestMesh::new(8);

        // WHEN: the domain is materialized.
        let root_domain =
            test_mesh.root_domain_with_policy(shape!(a = 8).into(), TilingPolicy::Bisection);
        let snapshots = test_mesh
            .wait_for_domain_snapshots(root_domain.domain_id(), 7)
            .await;

        // THEN: the sender owns the root destination and the three immediate
        // policy children are subtrees.
        assert_eq!(
            root_domain
                .tree
                .root_node
                .destinations
                .iter()
                .map(|destination| destination.actor.proc_addr().log_name().to_string())
                .collect::<BTreeSet<_>>(),
            ["proc_0"].into_iter().map(str::to_string).collect()
        );
        assert_eq!(
            root_domain
                .tree
                .children
                .iter()
                .map(|child| child.remaining_region.slice().offset())
                .collect::<BTreeSet<_>>(),
            [1, 2, 4].into_iter().collect()
        );

        // Forwarded subtree roots own their recursive subtrees. The sender
        // delivers proc_0 directly, and proc_1 remains a direct child.
        let expected_next_hops: BTreeMap<String, BTreeSet<String>> = [
            ("proc_1", vec!["proc_1"]),
            ("proc_2", vec!["proc_2", "proc_3"]),
            ("proc_3", vec!["proc_3"]),
            ("proc_4", vec!["proc_4", "proc_5", "proc_6"]),
            ("proc_5", vec!["proc_5"]),
            ("proc_6", vec!["proc_6", "proc_7"]),
            ("proc_7", vec!["proc_7"]),
        ]
        .into_iter()
        .map(|(proc_name, next_hops)| {
            (
                proc_name.to_string(),
                next_hops.into_iter().map(str::to_string).collect(),
            )
        })
        .collect();

        assert_eq!(
            snapshots.keys().cloned().collect::<BTreeSet<_>>(),
            [1, 2, 3, 4, 5, 6, 7]
                .into_iter()
                .map(|rank| format!("proc_{rank}"))
                .collect()
        );

        let expected_deliveries: BTreeMap<String, BTreeSet<String>> = [
            ("proc_1", vec!["proc_1"]),
            ("proc_2", vec!["proc_2"]),
            ("proc_3", vec!["proc_3"]),
            ("proc_4", vec!["proc_4"]),
            ("proc_5", vec!["proc_5"]),
            ("proc_6", vec!["proc_6"]),
            ("proc_7", vec!["proc_7"]),
        ]
        .into_iter()
        .map(|(proc_name, deliveries)| {
            (
                proc_name.to_string(),
                deliveries.into_iter().map(str::to_string).collect(),
            )
        })
        .collect();

        for rank in 1..8 {
            let proc_name = format!("proc_{rank}");
            let snapshot = snapshots
                .get(&proc_name)
                .unwrap_or_else(|| panic!("missing snapshot for {proc_name}"));

            assert_eq!(snapshot.next_hop_procs, expected_next_hops[&proc_name]);
            assert_eq!(snapshot.delivery_procs, expected_deliveries[&proc_name]);
        }
    }
}

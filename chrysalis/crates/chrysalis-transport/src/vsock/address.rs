/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Vsock carrier addresses, one type per role.
//!
//! A vsock socket listens at [`VsockListenAddr`]s, opens connections to
//! [`VsockDialAddr`]s, and sends to [`VsockDatagramAddr`]s: a live
//! connection's peer name, or an address to dial. Each is built from
//! validated components, so its text and binary forms always exist.
//!
//! ```text
//! ├─ Listen   VsockListenAddr
//! │  ├─ vsock:native:<cid>:<port>   Bind an AF_VSOCK port. CID may be
//! │  │                              the wildcard (4294967295).
//! │  └─ vsock:unix:<path>           Bind a Unix stream listener.
//! │
//! ├─ Dial     VsockDialAddr
//! │  ├─ vsock:native:<cid>:<port>   Connect to a specific CID and port.
//! │  ├─ vsock:hybrid:<port>:<uds>   Reach a guest port through Firecracker's
//! │  │                              host-side Unix socket.
//! │  └─ vsock:unix:<path>           Connect to a Unix stream listener.
//! │
//! └─ Send     VsockDatagramAddr
//!    ├─ Dial(VsockDialAddr)         Reuse a connection or open one.
//!    └─ vsock:node:<name>           Reuse the connection whose HELLO
//!                                   announced that peer name.
//! ```
//!
//! ## Text grammar
//!
//! ```text
//! listen = "vsock:", (native-listen | unix) ;
//! dial   = "vsock:", (native-dial | hybrid | unix) ;
//! send   = dial | "vsock:node:", name ;
//!
//! native-listen = "native:", listen-cid, ":", port ;
//! native-dial   = "native:", dial-cid, ":", port ;
//! hybrid        = "hybrid:", port, ":", path ;
//! unix          = "unix:", path ;
//! decimal       = ["+"], digit, {digit} ;
//! ```
//!
//! The `listen-cid`, `dial-cid`, and `port` fields follow `decimal` and
//! must fit in a `u32`. A `digit` is an ASCII digit from `0` through `9`.
//! The wildcard value `4294967295` is accepted only for `listen-cid`.
//!
//! A `path` is an absolute [`UnixSocketPath`]. A `name` is a nonempty
//! [`VsockNodeName`] of at most 65,530 bytes, so it fits in a HELLO frame.
//! Each takes the rest of the string and can contain colons. For example,
//! `vsock:hybrid:5000:/tmp/a:b/v.sock` names the socket `/tmp/a:b/v.sock`.
//!
//! # Vsock address invariants (VSA-*)
//!
//! - **VSA-1 (role-forms).** Each role type's parser admits exactly the forms
//!   shown for its role above, and rejects the other forms with its own error.
//! - **VSA-2 (valid-components).** Names, CIDs, ports and paths are validated
//!   when an address is built, so encoding one to a [`DatagramAddr`] cannot
//!   fail.
//! - **VSA-3 (one-spelling).** [`VsockDatagramAddr::PREFIX`] is the only
//!   spelling of `vsock:`; every role type's `Display` and `FromStr` use it.
//! - **VSA-4 (text-round-trip).** Parsing a displayed address gives the same
//!   value.
//! - **VSA-5 (wire-bytes).** A `vsock` [`DatagramAddr`]'s bytes are the form
//!   without `vsock:`, as before the role types: `node:<name>`,
//!   `native:<cid>:<port>`, `hybrid:<port>:<path>` or `unix:<path>`. The scheme
//!   already names the carrier.

use std::str::FromStr;

use super::frame::MAX_PAYLOAD;
use super::native::VMADDR_CID_ANY;
use super::native::VMADDR_PORT_ANY;
use crate::DatagramAddr;
use crate::UnixSocketPath;
use crate::UnixSocketPathError;

/// The [`DatagramAddr`] scheme routed through [`VsockDatagramSocket`].
///
/// [`VsockDatagramSocket`]: super::VsockDatagramSocket
pub const VSOCK_SCHEME: &str = "vsock";

/// The form of a peer name announced over an established connection.
const NODE_PREFIX: &str = "node:";

/// The form of a direct kernel AF_VSOCK address.
const NATIVE_PREFIX: &str = "native:";

/// The form of a guest port reached through a VMM's host-side Unix socket.
const HYBRID_PREFIX: &str = "hybrid:";

/// The form of a direct Unix stream-socket address.
const UNIX_PREFIX: &str = "unix:";

/// The longest name whose `node:` wire address fits in one HELLO payload.
pub(super) const MAX_NAME: usize = MAX_PAYLOAD - NODE_PREFIX.len();

/// A vsock socket's name, which its HELLO announces to the peers it dials.
///
/// It is nonempty and at most 65,530 bytes, so its `node:` wire address fits
/// in one HELLO frame (VSA-2). It is a carrier routing label, not an
/// authenticated identity.
#[derive(Clone, Debug, Eq, PartialEq, Hash, derive_more::Display)]
pub struct VsockNodeName(String);

impl VsockNodeName {
    /// Returns the name.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for VsockNodeName {
    /// The rejected name.
    type Error = VsockNodeNameError;

    /// Accepts a nonempty name that fits in a HELLO frame (VSA-2).
    ///
    /// # Errors
    ///
    /// Returns [`VsockNodeNameError::Empty`] or [`VsockNodeNameError::TooLong`].
    fn try_from(name: String) -> Result<Self, Self::Error> {
        if name.is_empty() {
            return Err(VsockNodeNameError::Empty);
        }
        if name.len() > MAX_NAME {
            return Err(VsockNodeNameError::TooLong(name));
        }
        Ok(Self(name))
    }
}

impl FromStr for VsockNodeName {
    /// The rejected name.
    type Err = VsockNodeNameError;

    /// Accepts the same names as `TryFrom<String>` (VSA-2).
    ///
    /// # Errors
    ///
    /// As `TryFrom<String>`.
    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::try_from(name.to_owned())
    }
}

/// Why a name is not a [`VsockNodeName`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VsockNodeNameError {
    /// The name is empty.
    #[error("a vsock node name is empty")]
    Empty,
    /// The name's `node:` wire address does not fit in one HELLO frame.
    #[error("a vsock node name of {} bytes is longer than {max}", .0.len(), max = MAX_NAME)]
    TooLong(String),
}

/// A specific AF_VSOCK context ID, one a peer can be dialed at.
///
/// The wildcard [`VMADDR_CID_ANY`] names no peer, so it is rejected (VSA-2);
/// only a listener may use it, through [`VsockListenCid::Any`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, derive_more::Display)]
pub struct VsockCid(u32);

impl VsockCid {
    /// Returns the context ID.
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl TryFrom<u32> for VsockCid {
    /// Why the context ID is not specific.
    type Error = VsockCidError;

    /// Accepts any context ID but the wildcard (VSA-2).
    ///
    /// # Errors
    ///
    /// Returns [`VsockCidError::Wildcard`] for [`VMADDR_CID_ANY`].
    fn try_from(cid: u32) -> Result<Self, Self::Error> {
        if cid == VMADDR_CID_ANY {
            return Err(VsockCidError::Wildcard);
        }
        Ok(Self(cid))
    }
}

/// Why a context ID is not a [`VsockCid`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VsockCidError {
    /// The context ID is the wildcard, which names no peer.
    #[error("vsock CID {cid} is the wildcard, which names no peer", cid = VMADDR_CID_ANY)]
    Wildcard,
}

/// An AF_VSOCK port a peer can connect to.
///
/// The wildcard [`VMADDR_PORT_ANY`] asks the kernel to choose a port, which
/// nothing reads back to advertise, so neither role admits it (VSA-2).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, derive_more::Display)]
pub struct VsockPort(u32);

impl VsockPort {
    /// Returns the port.
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl TryFrom<u32> for VsockPort {
    /// Why the port is not specific.
    type Error = VsockPortError;

    /// Accepts any port but the wildcard (VSA-2).
    ///
    /// # Errors
    ///
    /// Returns [`VsockPortError::Wildcard`] for [`VMADDR_PORT_ANY`].
    fn try_from(port: u32) -> Result<Self, Self::Error> {
        if port == VMADDR_PORT_ANY {
            return Err(VsockPortError::Wildcard);
        }
        Ok(Self(port))
    }
}

/// Why a port is not a [`VsockPort`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VsockPortError {
    /// The port is the wildcard, which no peer can connect to.
    #[error("vsock port {port} is the wildcard, which no peer can connect to", port = VMADDR_PORT_ANY)]
    Wildcard,
}

/// The context ID a native listener binds: the wildcard or a specific CID.
///
/// A guest listens on the wildcard because it does not know the CID its VMM
/// assigned it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, derive_more::Display)]
pub enum VsockListenCid {
    /// The wildcard, [`VMADDR_CID_ANY`].
    #[display("{}", VMADDR_CID_ANY)]
    Any,
    /// A specific context ID.
    #[display("{_0}")]
    Cid(VsockCid),
}

impl VsockListenCid {
    /// Returns the context ID to bind.
    pub const fn get(self) -> u32 {
        match self {
            Self::Any => VMADDR_CID_ANY,
            Self::Cid(cid) => cid.get(),
        }
    }
}

impl From<u32> for VsockListenCid {
    fn from(cid: u32) -> Self {
        VsockCid::try_from(cid).map_or(Self::Any, Self::Cid)
    }
}

/// Where a vsock socket accepts connections (VSA-1).
///
/// Text: `vsock:native:<cid>:<port>`, where the CID may be the wildcard, or
/// `vsock:unix:<path>`.
#[derive(Clone, Debug, Eq, PartialEq, Hash, derive_more::Display)]
pub enum VsockListenAddr {
    /// A kernel AF_VSOCK listener.
    #[display("{}{}{cid}:{port}", VsockDatagramAddr::PREFIX, NATIVE_PREFIX)]
    Native {
        /// The context ID to bind.
        cid: VsockListenCid,
        /// The port to bind.
        port: VsockPort,
    },
    /// A Unix stream-socket listener at a path.
    #[display("{}{}{_0}", VsockDatagramAddr::PREFIX, UNIX_PREFIX)]
    UnixStream(UnixSocketPath),
}

impl VsockListenAddr {
    fn from_form(form: VsockForm, text: &str) -> Result<Self, VsockListenAddrError> {
        match form {
            VsockForm::Native { cid, port } => Ok(Self::Native {
                cid: VsockListenCid::from(cid),
                port,
            }),
            VsockForm::UnixStream(path) => Ok(Self::UnixStream(path)),
            VsockForm::Node(_) | VsockForm::Hybrid { .. } => {
                Err(VsockListenAddrError::NotListenable {
                    text: text.to_owned(),
                })
            }
        }
    }
}

impl FromStr for VsockListenAddr {
    /// The rejected text and why it is not a listen address.
    type Err = VsockListenAddrError;

    /// Parses `vsock:native:<cid>:<port>` or `vsock:unix:<path>` (VSA-1,
    /// VSA-3).
    ///
    /// # Errors
    ///
    /// Returns [`VsockListenAddrError::MissingPrefix`] without `vsock:`,
    /// [`VsockListenAddrError::Form`] if the text is no valid vsock address,
    /// and [`VsockListenAddrError::NotListenable`] for a `node:` or `hybrid:`
    /// address.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let form = text
            .strip_prefix(VsockDatagramAddr::PREFIX)
            .ok_or_else(|| VsockListenAddrError::MissingPrefix {
                text: text.to_owned(),
            })?;
        Self::from_form(parse_form(form, text)?, text)
    }
}

/// Why text is not a [`VsockListenAddr`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VsockListenAddrError {
    /// The text does not start with [`VsockDatagramAddr::PREFIX`].
    #[error("vsock listen address {text:?} does not start with {prefix}", prefix = VsockDatagramAddr::PREFIX)]
    MissingPrefix {
        /// The rejected text.
        text: String,
    },
    /// The text is not a valid vsock address of any form.
    #[error(transparent)]
    Form(#[from] VsockFormError),
    /// The address is valid but names no listener: a `node:` peer name or a
    /// `hybrid:` guest port.
    #[error(
        "vsock address {text:?} cannot be listened on; a socket listens on {prefix}native or {prefix}unix",
        prefix = VsockDatagramAddr::PREFIX
    )]
    NotListenable {
        /// The rejected text.
        text: String,
    },
}

/// How to open a connection to a vsock peer (VSA-1).
///
/// Text: `vsock:native:<cid>:<port>` with a specific CID,
/// `vsock:hybrid:<port>:<uds>` or `vsock:unix:<path>`.
#[derive(Clone, Debug, Eq, PartialEq, Hash, derive_more::Display)]
pub enum VsockDialAddr {
    /// A kernel AF_VSOCK peer.
    #[display("{}{}{cid}:{port}", VsockDatagramAddr::PREFIX, NATIVE_PREFIX)]
    Native {
        /// The peer's context ID.
        cid: VsockCid,
        /// The peer's port.
        port: VsockPort,
    },
    /// A guest port reached through a VMM's host-side Unix socket.
    #[display("{}{}{port}:{uds}", VsockDatagramAddr::PREFIX, HYBRID_PREFIX)]
    Hybrid {
        /// The guest port.
        port: VsockPort,
        /// The VMM's host-side socket.
        uds: UnixSocketPath,
    },
    /// A Unix stream socket at a path.
    #[display("{}{}{_0}", VsockDatagramAddr::PREFIX, UNIX_PREFIX)]
    UnixStream(UnixSocketPath),
}

impl VsockDialAddr {
    fn from_form(form: VsockForm, text: &str) -> Result<Self, VsockDialAddrError> {
        match form {
            VsockForm::Native { cid, port } => Ok(Self::Native {
                cid: VsockCid::try_from(cid).map_err(|_| VsockDialAddrError::CidWildcard {
                    text: text.to_owned(),
                })?,
                port,
            }),
            VsockForm::Hybrid { port, uds } => Ok(Self::Hybrid { port, uds }),
            VsockForm::UnixStream(path) => Ok(Self::UnixStream(path)),
            VsockForm::Node(_) => Err(VsockDialAddrError::NotDialable {
                text: text.to_owned(),
            }),
        }
    }

    /// The form's text without `vsock:`, which is also its wire bytes (VSA-5).
    fn wire_text(&self) -> String {
        match self {
            Self::Native { cid, port } => format!("{NATIVE_PREFIX}{cid}:{port}"),
            Self::Hybrid { port, uds } => format!("{HYBRID_PREFIX}{port}:{uds}"),
            Self::UnixStream(path) => format!("{UNIX_PREFIX}{path}"),
        }
    }
}

impl FromStr for VsockDialAddr {
    /// The rejected text and why it is not a dial address.
    type Err = VsockDialAddrError;

    /// Parses `vsock:native:<cid>:<port>`, `vsock:hybrid:<port>:<uds>` or
    /// `vsock:unix:<path>` (VSA-1, VSA-3).
    ///
    /// # Errors
    ///
    /// Returns [`VsockDialAddrError::MissingPrefix`] without `vsock:`,
    /// [`VsockDialAddrError::Form`] if the text is no valid vsock address,
    /// [`VsockDialAddrError::NotDialable`] for a `node:` peer name, and
    /// [`VsockDialAddrError::CidWildcard`] for a native address with the
    /// wildcard CID.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let form = text
            .strip_prefix(VsockDatagramAddr::PREFIX)
            .ok_or_else(|| VsockDialAddrError::MissingPrefix {
                text: text.to_owned(),
            })?;
        Self::from_form(parse_form(form, text)?, text)
    }
}

/// Why text is not a [`VsockDialAddr`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VsockDialAddrError {
    /// The text does not start with [`VsockDatagramAddr::PREFIX`].
    #[error("vsock dial address {text:?} does not start with {prefix}", prefix = VsockDatagramAddr::PREFIX)]
    MissingPrefix {
        /// The rejected text.
        text: String,
    },
    /// The text is not a valid vsock address of any form.
    #[error(transparent)]
    Form(#[from] VsockFormError),
    /// The address is a peer's name, which only a live connection can reach.
    #[error(
        "vsock address {text:?} is a peer's name, which cannot be dialed; dial {prefix}native, {prefix}hybrid or {prefix}unix",
        prefix = VsockDatagramAddr::PREFIX
    )]
    NotDialable {
        /// The rejected text.
        text: String,
    },
    /// The native address uses the wildcard CID, which names no peer.
    #[error("vsock address {text:?} dials the wildcard CID {cid}", cid = VMADDR_CID_ANY)]
    CidWildcard {
        /// The rejected text.
        text: String,
    },
}

/// Where a vsock socket sends a datagram: a live connection's peer name, or
/// an address to dial (VSA-1).
///
/// Chrysalis passes addresses between carrier-independent components as
/// [`DatagramAddr`]s. When the scheme is `vsock`, [`VsockDatagramSocket`]
/// decodes the bytes into this type:
///
/// ```text
/// VsockDatagramAddr::Dial(VsockDialAddr::Native { cid: 2, port: 5001 })
///   text:  vsock:native:2:5001
///   wire:  DatagramAddr { scheme: "vsock", bytes: "native:2:5001" }
/// ```
///
/// [`VsockDatagramSocket`]: super::VsockDatagramSocket
#[derive(
    Clone,
    Debug,
    Eq,
    PartialEq,
    Hash,
    derive_more::Display,
    derive_more::From
)]
pub enum VsockDatagramAddr {
    /// A peer name learned from the HELLO frame on an accepted connection.
    ///
    /// Sending to it reuses that live connection; the name alone cannot open
    /// a new one.
    #[display("{}{}{_0}", Self::PREFIX, NODE_PREFIX)]
    Node(VsockNodeName),
    /// An address to dial, or the connection already open to it.
    #[display("{_0}")]
    Dial(VsockDialAddr),
}

impl VsockDatagramAddr {
    /// The prefix of every vsock address's text form (VSA-3).
    pub const PREFIX: &str = "vsock:";

    fn from_form(form: VsockForm, text: &str) -> Result<Self, VsockDatagramAddrError> {
        match form {
            VsockForm::Node(name) => Ok(Self::Node(name)),
            VsockForm::Native { cid, port } => Ok(Self::Dial(VsockDialAddr::Native {
                cid: VsockCid::try_from(cid).map_err(|_| VsockDatagramAddrError::CidWildcard {
                    text: text.to_owned(),
                })?,
                port,
            })),
            VsockForm::Hybrid { port, uds } => Ok(Self::Dial(VsockDialAddr::Hybrid { port, uds })),
            VsockForm::UnixStream(path) => Ok(Self::Dial(VsockDialAddr::UnixStream(path))),
        }
    }

    /// The form's text without `vsock:`, which is also its wire bytes (VSA-5).
    fn wire_text(&self) -> String {
        match self {
            Self::Node(name) => format!("{NODE_PREFIX}{name}"),
            Self::Dial(address) => address.wire_text(),
        }
    }
}

impl FromStr for VsockDatagramAddr {
    /// The rejected text and why it is not a send destination.
    type Err = VsockDatagramAddrError;

    /// Parses any vsock address with a specific CID (VSA-1, VSA-3).
    ///
    /// # Errors
    ///
    /// Returns [`VsockDatagramAddrError::MissingPrefix`] without `vsock:`,
    /// [`VsockDatagramAddrError::Form`] if the text is no valid vsock address,
    /// and [`VsockDatagramAddrError::CidWildcard`] for a native address with
    /// the wildcard CID.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let form = text.strip_prefix(Self::PREFIX).ok_or_else(|| {
            VsockDatagramAddrError::MissingPrefix {
                text: text.to_owned(),
            }
        })?;
        Self::from_form(parse_form(form, text)?, text)
    }
}

/// Encodes a send destination as a `vsock` [`DatagramAddr`] (VSA-2, VSA-5).
impl From<&VsockDatagramAddr> for DatagramAddr {
    fn from(address: &VsockDatagramAddr) -> Self {
        Self::new(VSOCK_SCHEME, address.wire_text().into_bytes())
    }
}

/// Decodes a send destination from a `vsock` [`DatagramAddr`] (VSA-5).
impl TryFrom<&DatagramAddr> for VsockDatagramAddr {
    /// Why the address is not a vsock send destination.
    type Error = VsockDatagramAddrError;

    /// # Errors
    ///
    /// Returns [`VsockDatagramAddrError::NotVsock`] for another scheme,
    /// [`VsockDatagramAddrError::NotUtf8`] for bytes that are not UTF-8, and
    /// otherwise the errors of `FromStr` for the form.
    fn try_from(address: &DatagramAddr) -> Result<Self, Self::Error> {
        if address.scheme() != VSOCK_SCHEME {
            return Err(VsockDatagramAddrError::NotVsock {
                scheme: address.scheme().to_owned(),
            });
        }
        let text =
            std::str::from_utf8(address.opaque()).map_err(|_| VsockDatagramAddrError::NotUtf8 {
                bytes: address.opaque().to_vec(),
            })?;
        Self::from_form(parse_form(text, text)?, text)
    }
}

/// Why text or bytes are not a [`VsockDatagramAddr`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VsockDatagramAddrError {
    /// The text does not start with [`VsockDatagramAddr::PREFIX`].
    #[error("vsock address {text:?} does not start with {prefix}", prefix = VsockDatagramAddr::PREFIX)]
    MissingPrefix {
        /// The rejected text.
        text: String,
    },
    /// The [`DatagramAddr`] belongs to another carrier.
    #[error("{scheme} address is not a vsock address")]
    NotVsock {
        /// The address's scheme.
        scheme: String,
    },
    /// The [`DatagramAddr`]'s bytes are not UTF-8, so they are no vsock form.
    #[error("vsock address bytes {bytes:02x?} are not UTF-8")]
    NotUtf8 {
        /// The rejected bytes.
        bytes: Vec<u8>,
    },
    /// The text is not a valid vsock address of any form.
    #[error(transparent)]
    Form(#[from] VsockFormError),
    /// The native address uses the wildcard CID, which names no peer.
    #[error("vsock address {text:?} sends to the wildcard CID {cid}", cid = VMADDR_CID_ANY)]
    CidWildcard {
        /// The rejected text.
        text: String,
    },
}

/// Why text is not a valid vsock address of any form.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VsockFormError {
    /// The form is none of `node:`, `native:`, `hybrid:` and `unix:`.
    #[error(
        "vsock address {text:?} has no known form; after {prefix} comes node:, native:, hybrid: or unix:",
        prefix = VsockDatagramAddr::PREFIX
    )]
    UnknownForm {
        /// The rejected text.
        text: String,
    },
    /// The form is missing a field.
    #[error("vsock address {text:?} does not have the form {expected}")]
    Malformed {
        /// The rejected text.
        text: String,
        /// The form the text should have.
        expected: &'static str,
    },
    /// A CID or port is not a decimal `u32`.
    #[error("vsock address {text:?} has a CID or port that is not a decimal u32")]
    Number {
        /// The rejected text.
        text: String,
    },
    /// The port is the wildcard.
    #[error("vsock address {text:?} has an invalid port")]
    Port {
        /// The rejected text.
        text: String,
        /// Why the port was rejected.
        #[source]
        source: VsockPortError,
    },
    /// The node name is invalid.
    #[error("vsock address {text:?} has an invalid node name")]
    Name {
        /// The rejected text.
        text: String,
        /// Why the name was rejected.
        #[source]
        source: VsockNodeNameError,
    },
    /// The path is not a [`UnixSocketPath`].
    #[error("vsock address {text:?} has an invalid path")]
    Path {
        /// The rejected text.
        text: String,
        /// Why the path was rejected.
        #[source]
        source: UnixSocketPathError,
    },
}

/// A vsock address of any form with validated components, before a role
/// chooses which forms it admits. The CID stays raw because the listen role
/// admits the wildcard and the others do not.
enum VsockForm {
    Node(VsockNodeName),
    Native {
        cid: u32,
        port: VsockPort,
    },
    Hybrid {
        port: VsockPort,
        uds: UnixSocketPath,
    },
    UnixStream(UnixSocketPath),
}

/// Parses `form`, a vsock address without `vsock:`, reporting `text` in
/// errors.
fn parse_form(form: &str, text: &str) -> Result<VsockForm, VsockFormError> {
    let number = |field: &str| {
        field.parse::<u32>().map_err(|_| VsockFormError::Number {
            text: text.to_owned(),
        })
    };
    let port = |field: &str| {
        VsockPort::try_from(number(field)?).map_err(|source| VsockFormError::Port {
            text: text.to_owned(),
            source,
        })
    };
    let path = |field: &str| {
        field
            .parse::<UnixSocketPath>()
            .map_err(|source| VsockFormError::Path {
                text: text.to_owned(),
                source,
            })
    };
    let malformed = |expected| VsockFormError::Malformed {
        text: text.to_owned(),
        expected,
    };
    if let Some(name) = form.strip_prefix(NODE_PREFIX) {
        return name
            .parse()
            .map(VsockForm::Node)
            .map_err(|source| VsockFormError::Name {
                text: text.to_owned(),
                source,
            });
    }
    if let Some(rest) = form.strip_prefix(NATIVE_PREFIX) {
        let (cid, port_text) = rest
            .split_once(':')
            .ok_or_else(|| malformed("native:<cid>:<port>"))?;
        return Ok(VsockForm::Native {
            cid: number(cid)?,
            port: port(port_text)?,
        });
    }
    if let Some(rest) = form.strip_prefix(HYBRID_PREFIX) {
        let (port_text, uds) = rest
            .split_once(':')
            .ok_or_else(|| malformed("hybrid:<port>:<uds>"))?;
        return Ok(VsockForm::Hybrid {
            port: port(port_text)?,
            uds: path(uds)?,
        });
    }
    if let Some(rest) = form.strip_prefix(UNIX_PREFIX) {
        return Ok(VsockForm::UnixStream(path(rest)?));
    }
    Err(VsockFormError::UnknownForm {
        text: text.to_owned(),
    })
}

/// A caller-supplied [`DatagramAddr`] and its decoded [`VsockDatagramAddr`].
///
/// For example, these two fields represent the same destination:
///
/// ```text
/// datagram_addr = DatagramAddr { scheme: "vsock", bytes: "native:2:5001" }
/// stream_addr   = VsockDatagramAddr::Dial(VsockDialAddr::Native { cid: 2, port: 5001 })
/// ```
pub(super) struct ParsedDestination<'a> {
    /// The original address supplied by the caller and used as a connection
    /// map key.
    pub(super) datagram_addr: &'a DatagramAddr,

    /// The decoded address, which says how to connect.
    pub(super) stream_addr: VsockDatagramAddr,
}

impl<'a> TryFrom<&'a DatagramAddr> for ParsedDestination<'a> {
    type Error = VsockDatagramAddrError;

    /// Decodes `datagram_addr` once and keeps both representations together.
    fn try_from(datagram_addr: &'a DatagramAddr) -> Result<Self, Self::Error> {
        Ok(Self {
            datagram_addr,
            stream_addr: VsockDatagramAddr::try_from(datagram_addr)?,
        })
    }
}

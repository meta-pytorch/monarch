/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::future::poll_fn;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::io::AsyncBufReadExt as _;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::io::BufReader;
use tokio::net::UnixListener;
use tokio::net::UnixStream;
use tokio::time::timeout;

use super::engine::QUEUE_CAPACITY;
use super::engine::TaskCancellation;
use super::native::native_connect;
use super::*;
use crate::DatagramAddr;
use crate::DatagramSocket;
use crate::DatagramSocketSet;
use crate::UdpSocket;
use crate::UnixSocketPath;
use crate::UnixSocketPathError;

const WAIT: Duration = Duration::from_secs(5);
/// The CID of the local host's vsock loopback transport.
const VMADDR_CID_LOCAL: u32 = 1;

static NEXT_PATH: AtomicU64 = AtomicU64::new(1);

/// A socket path under a fixed absolute base, so it is a [`UnixSocketPath`]
/// whatever `TMPDIR` or the working directory is.
fn socket_path(label: &str) -> PathBuf {
    let id = NEXT_PATH.fetch_add(1, Ordering::Relaxed);
    PathBuf::from(format!(
        "/tmp/chrysalis-vsock-{label}-{}-{id}.sock",
        std::process::id()
    ))
}

fn name(name: &str) -> VsockNodeName {
    name.parse().expect("node name")
}

fn socket_unix_path(path: &Path) -> UnixSocketPath {
    UnixSocketPath::try_from(path).expect("socket path")
}

fn port(port: u32) -> VsockPort {
    VsockPort::try_from(port).expect("specific port")
}

fn listen_unix(path: &Path) -> VsockListenAddr {
    VsockListenAddr::UnixStream(socket_unix_path(path))
}

fn node(name: &str) -> DatagramAddr {
    DatagramAddr::from(&VsockDatagramAddr::Node(self::name(name)))
}

fn unix(path: &Path) -> DatagramAddr {
    DatagramAddr::from(&VsockDatagramAddr::Dial(VsockDialAddr::UnixStream(
        socket_unix_path(path),
    )))
}

fn hybrid(guest_port: u32, uds: &Path) -> DatagramAddr {
    DatagramAddr::from(&VsockDatagramAddr::Dial(VsockDialAddr::Hybrid {
        port: port(guest_port),
        uds: socket_unix_path(uds),
    }))
}

async fn recv(socket: &VsockDatagramSocket) -> (Vec<u8>, DatagramAddr) {
    let mut buffer = vec![0; 70_000];
    let (len, source) = timeout(WAIT, socket.recv_from(&mut buffer))
        .await
        .expect("receive timed out")
        .expect("receive failed");
    buffer.truncate(len);
    (buffer, source)
}

/// Sends once the socket reports send readiness, as a UDP socket requires.
async fn send_when_ready<S>(socket: &S, bytes: &[u8], destination: &DatagramAddr)
where
    S: DatagramSocket + ?Sized,
{
    let transmit = DatagramTransmit {
        destination,
        contents: bytes,
        segment_size: None,
        ecn: None,
        source_ip: None,
    };
    poll_fn(|cx| socket.poll_send_ready(cx, &transmit))
        .await
        .expect("wait for send readiness");
    socket.try_send_to(bytes, destination).expect("send");
}

async fn write_frame(stream: &mut UnixStream, kind: u8, payload: &[u8]) {
    stream.write_u8(kind).await.expect("write frame kind");
    stream
        .write_u32(payload.len() as u32)
        .await
        .expect("write frame length");
    stream
        .write_all(payload)
        .await
        .expect("write frame payload");
}

/// Sends `probe` to `name` from `socket` until a frame reaches `client`,
/// and returns that frame.
async fn probe_until_delivered(
    socket: &VsockDatagramSocket,
    name: &str,
    client: &mut UnixStream,
) -> (u8, Vec<u8>) {
    timeout(WAIT, async {
        loop {
            let _ = socket.try_send_to(b"probe", &node(name));
            if let Ok(Ok(kind)) = timeout(Duration::from_millis(50), client.read_u8()).await {
                let len = client.read_u32().await.expect("read frame length");
                let mut payload = vec![0; len as usize];
                client
                    .read_exact(&mut payload)
                    .await
                    .expect("read frame payload");
                return (kind, payload);
            }
        }
    })
    .await
    .expect("a send should reach the client")
}

async fn read_frame(stream: &mut UnixStream) -> (u8, Vec<u8>) {
    timeout(WAIT, async {
        let kind = stream.read_u8().await.expect("read frame kind");
        let len = stream.read_u32().await.expect("read frame length");
        let mut payload = vec![0; len as usize];
        stream
            .read_exact(&mut payload)
            .await
            .expect("read frame payload");
        (kind, payload)
    })
    .await
    .expect("frame read timed out")
}

/// Waits until the peer closes `stream`: a read returns end of file, or
/// the connection is reset because unread bytes were discarded.
async fn assert_closed(stream: &mut UnixStream) {
    let mut byte = [0; 1];
    loop {
        match timeout(WAIT, stream.read(&mut byte))
            .await
            .expect("waiting for the connection to close timed out")
        {
            Ok(0) => return,
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => return,
            Ok(_) => continue,
            Err(error) => panic!("unexpected read error: {error}"),
        }
    }
}

/// A fake Firecracker hybrid-vsock socket. Each connection reads one line,
/// reports it, and replies with the next scripted answer; after an `OK`
/// reply it relays the connection to `target`. With no `target`, it holds
/// the connection open without relaying.
struct FakeVmm {
    path: PathBuf,
    lines: tokio::sync::mpsc::UnboundedReceiver<String>,
}

fn fake_vmm(replies: Vec<Option<&'static str>>, target: Option<PathBuf>) -> FakeVmm {
    let path = socket_path("vmm");
    let listener = UnixListener::bind(&path).expect("bind fake VMM");
    let (lines_tx, lines) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut replies = replies.into_iter();
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let reply = replies.next().flatten();
            let target = target.clone();
            let lines_tx = lines_tx.clone();
            tokio::spawn(async move {
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                if stream.read_line(&mut line).await.is_err() {
                    return;
                }
                let _ = lines_tx.send(line);
                let Some(reply) = reply else {
                    // Hold the connection open, never replying.
                    let mut rest = Vec::new();
                    let _ = stream.read_to_end(&mut rest).await;
                    return;
                };
                let mut stream = stream.into_inner();
                if stream.write_all(reply.as_bytes()).await.is_err() {
                    return;
                }
                if !reply.starts_with("OK") {
                    return;
                }
                let Some(target) = target else {
                    return;
                };
                let Ok(mut upstream) = UnixStream::connect(&target).await else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut stream, &mut upstream).await;
            });
        }
    });
    FakeVmm { path, lines }
}

// ── Vsock address invariant coverage ──
// VSA-1: role_types_admit_exactly_their_forms
// VSA-2: components_reject_invalid_values, wire_rejects_values_no_role_admits;
//        encoding is total by construction (`From<&VsockDatagramAddr>`)
// VSA-3: every_form_requires_the_prefix; outside tests, `"vsock:"` appears
//        in this crate only in `VsockDatagramAddr::PREFIX`
// VSA-4: every_form_round_trips_through_text
// VSA-5: wire_bytes_are_unchanged_literals, malformed_wire_is_rejected

// VSA-5: the wire bytes are the literal forms the encoder wrote before the
// role types, written out here rather than produced by the new codec, and the
// prefixed text is a different spelling of the same value.
#[test]
fn wire_bytes_are_unchanged_literals() {
    let cases: [(&str, &[u8]); 4] = [
        ("vsock:native:2:5001", b"native:2:5001"),
        (
            "vsock:hybrid:5000:/tmp/a:b/v.sock",
            b"hybrid:5000:/tmp/a:b/v.sock",
        ),
        ("vsock:unix:/tmp/v.sock_5001", b"unix:/tmp/v.sock_5001"),
        ("vsock:node:a", b"node:a"),
    ];
    for (text, wire) in cases {
        let address = text.parse::<VsockDatagramAddr>().expect("parse address");
        let encoded = DatagramAddr::from(&address);
        assert_eq!(encoded.scheme(), VSOCK_SCHEME);
        assert_eq!(encoded.opaque(), wire, "{text}");
        assert_eq!(
            VsockDatagramAddr::try_from(&DatagramAddr::new(VSOCK_SCHEME, wire))
                .expect("decode literal wire bytes"),
            address
        );
        assert!(!wire.starts_with(VsockDatagramAddr::PREFIX.as_bytes()));
    }
}

// VSA-5: malformed wire bytes stay rejected.
#[test]
fn malformed_wire_is_rejected() {
    for opaque in [
        &b"native:x:1"[..],
        b"native:1",
        b"hybrid:1:",
        b"unix:",
        b"node:",
        b"bogus:1",
    ] {
        assert!(
            matches!(
                VsockDatagramAddr::try_from(&DatagramAddr::new(VSOCK_SCHEME, opaque)),
                Err(VsockDatagramAddrError::Form(_))
            ),
            "{opaque:?}"
        );
    }
    assert!(matches!(
        VsockDatagramAddr::try_from(&DatagramAddr::new(VSOCK_SCHEME, &b"\xff"[..])),
        Err(VsockDatagramAddrError::NotUtf8 { .. })
    ));
    assert!(matches!(
        VsockDatagramAddr::try_from(&DatagramAddr::new("udp", &b"node:a"[..])),
        Err(VsockDatagramAddrError::NotVsock { scheme }) if scheme == "udp"
    ));
}

// VSA-2: wire bytes that no valid value encodes no longer decode.
#[test]
fn wire_rejects_values_no_role_admits() {
    let decode = |wire: &[u8]| VsockDatagramAddr::try_from(&DatagramAddr::new(VSOCK_SCHEME, wire));
    assert!(matches!(
        decode(b"native:4294967295:5000"),
        Err(VsockDatagramAddrError::CidWildcard { .. })
    ));
    assert!(matches!(
        decode(b"native:2:4294967295"),
        Err(VsockDatagramAddrError::Form(VsockFormError::Port {
            source: VsockPortError::Wildcard,
            ..
        }))
    ));
    let too_long = format!("unix:/{}", "a".repeat(200));
    let too_long_hybrid = format!("hybrid:5000:/{}", "a".repeat(200));
    for (wire, expected) in [
        ("unix:relative.sock", "relative"),
        ("hybrid:5000:relative.sock", "relative"),
        ("unix:/tmp/a\0b.sock", "nul"),
        ("hybrid:5000:/tmp/a\0b.sock", "nul"),
        (too_long.as_str(), "long"),
        (too_long_hybrid.as_str(), "long"),
    ] {
        let source = match decode(wire.as_bytes()) {
            Err(VsockDatagramAddrError::Form(VsockFormError::Path { source, .. })) => source,
            other => panic!("{wire:?} decoded to {other:?}"),
        };
        let matched = match expected {
            "relative" => matches!(source, UnixSocketPathError::Relative(_)),
            "nul" => matches!(source, UnixSocketPathError::ContainsNul(_)),
            _ => matches!(source, UnixSocketPathError::TooLong(_)),
        };
        assert!(matched, "{wire:?}: {source:?}");
    }
}

// VSA-4: every form each role admits parses back to the same value.
#[test]
fn every_form_round_trips_through_text() {
    for text in [
        "vsock:native:2:5001",
        "vsock:native:4294967295:5000",
        "vsock:unix:/tmp/v.sock",
    ] {
        let address = text
            .parse::<VsockListenAddr>()
            .expect("parse listen address");
        assert_eq!(address.to_string(), text);
    }
    assert!(matches!(
        "vsock:native:4294967295:5000".parse::<VsockListenAddr>(),
        Ok(VsockListenAddr::Native {
            cid: VsockListenCid::Any,
            ..
        })
    ));
    for text in [
        "vsock:native:2:5001",
        "vsock:hybrid:5000:/tmp/a.sock",
        "vsock:unix:/tmp/v.sock",
    ] {
        let address = text.parse::<VsockDialAddr>().expect("parse dial address");
        assert_eq!(address.to_string(), text);
        assert_eq!(
            text.parse::<VsockDatagramAddr>()
                .expect("parse send destination"),
            VsockDatagramAddr::Dial(address)
        );
    }
    let node = "vsock:node:a"
        .parse::<VsockDatagramAddr>()
        .expect("parse node destination");
    assert_eq!(node, VsockDatagramAddr::Node(name("a")));
    assert_eq!(node.to_string(), "vsock:node:a");
}

// VSA-1: each role rejects the forms it does not admit, with its own error.
#[test]
fn role_types_admit_exactly_their_forms() {
    for text in ["vsock:node:a", "vsock:hybrid:5000:/tmp/v.sock"] {
        assert!(
            matches!(
                text.parse::<VsockListenAddr>(),
                Err(VsockListenAddrError::NotListenable { .. })
            ),
            "{text}"
        );
    }
    assert!(matches!(
        "vsock:node:a".parse::<VsockDialAddr>(),
        Err(VsockDialAddrError::NotDialable { .. })
    ));
    assert!(matches!(
        "vsock:native:4294967295:5000".parse::<VsockDialAddr>(),
        Err(VsockDialAddrError::CidWildcard { .. })
    ));
    assert!(matches!(
        "vsock:native:4294967295:5000".parse::<VsockDatagramAddr>(),
        Err(VsockDatagramAddrError::CidWildcard { .. })
    ));
    for text in [
        "vsock:native:2:4294967295",
        "vsock:native:4294967295:4294967295",
    ] {
        assert!(
            matches!(
                text.parse::<VsockListenAddr>(),
                Err(VsockListenAddrError::Form(VsockFormError::Port {
                    source: VsockPortError::Wildcard,
                    ..
                }))
            ),
            "{text}"
        );
    }
    for text in [
        "vsock:native:2:4294967295",
        "vsock:hybrid:4294967295:/tmp/a.sock",
    ] {
        assert!(
            matches!(
                text.parse::<VsockDialAddr>(),
                Err(VsockDialAddrError::Form(VsockFormError::Port {
                    source: VsockPortError::Wildcard,
                    ..
                }))
            ),
            "{text}"
        );
        assert!(
            matches!(
                text.parse::<VsockDatagramAddr>(),
                Err(VsockDatagramAddrError::Form(VsockFormError::Port {
                    source: VsockPortError::Wildcard,
                    ..
                }))
            ),
            "{text}"
        );
    }
}

// VSA-3: no role parses a form without `vsock:`.
#[test]
fn every_form_requires_the_prefix() {
    for text in [
        "native:2:5001",
        "hybrid:5000:/tmp/a.sock",
        "unix:/tmp/v.sock",
        "node:a",
    ] {
        assert!(
            matches!(
                text.parse::<VsockListenAddr>(),
                Err(VsockListenAddrError::MissingPrefix { .. })
            ),
            "{text}"
        );
        assert!(
            matches!(
                text.parse::<VsockDialAddr>(),
                Err(VsockDialAddrError::MissingPrefix { .. })
            ),
            "{text}"
        );
        assert!(
            matches!(
                text.parse::<VsockDatagramAddr>(),
                Err(VsockDatagramAddrError::MissingPrefix { .. })
            ),
            "{text}"
        );
    }
}

// VSA-2: each component rejects its invalid values.
#[tokio::test]
async fn components_reject_invalid_values() {
    assert_eq!("".parse::<VsockNodeName>(), Err(VsockNodeNameError::Empty));
    let longest = "n".repeat(65_530);
    VsockDatagramSocket::bind(name(&longest), &[]).expect("a 65,530-byte name fits in a HELLO");
    assert!(matches!(
        format!("{longest}n").parse::<VsockNodeName>(),
        Err(VsockNodeNameError::TooLong(_))
    ));
    assert_eq!(
        VsockCid::try_from(VMADDR_CID_ANY),
        Err(VsockCidError::Wildcard)
    );
    assert_eq!(
        VsockPort::try_from(VMADDR_PORT_ANY),
        Err(VsockPortError::Wildcard)
    );
    for (text, expected) in [
        ("vsock:unix:", "empty"),
        ("vsock:unix:relative.sock", "relative"),
        ("vsock:hybrid:5000:/tmp/a\0b.sock", "nul"),
    ] {
        let source = match text.parse::<VsockDialAddr>() {
            Err(VsockDialAddrError::Form(VsockFormError::Path { source, .. })) => source,
            other => panic!("{text:?} parsed to {other:?}"),
        };
        let matched = match expected {
            "empty" => source == UnixSocketPathError::Empty,
            "relative" => matches!(source, UnixSocketPathError::Relative(_)),
            _ => matches!(source, UnixSocketPathError::ContainsNul(_)),
        };
        assert!(matched, "{text:?}: {source:?}");
    }
    assert!(matches!(
        format!("vsock:unix:/{}", "a".repeat(200)).parse::<VsockListenAddr>(),
        Err(VsockListenAddrError::Form(VsockFormError::Path {
            source: UnixSocketPathError::TooLong(_),
            ..
        }))
    ));
    assert!(matches!(
        "vsock:node:".parse::<VsockDatagramAddr>(),
        Err(VsockDatagramAddrError::Form(VsockFormError::Name {
            source: VsockNodeNameError::Empty,
            ..
        }))
    ));
}

#[tokio::test]
async fn unix_dial_reply_uses_symmetric_labels() {
    let path = socket_path("a");
    let a = VsockDatagramSocket::bind(name("a"), &[listen_unix(&path)]).expect("bind a");
    let b = VsockDatagramSocket::bind(name("b"), &[]).expect("bind b");

    for round in 0..2 {
        b.try_send_to(b"ping", &unix(&path)).expect("b sends ping");
        assert_eq!(
            recv(&a).await,
            (b"ping".to_vec(), node("b")),
            "round {round}"
        );
        a.try_send_to(b"pong", &node("b")).expect("a replies");
        assert_eq!(
            recv(&b).await,
            (b"pong".to_vec(), unix(&path)),
            "round {round}"
        );
    }
    assert_eq!(a.inner.accepted.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn sends_from_a_thread_without_a_runtime() {
    let path = socket_path("a");
    let a = Arc::new(VsockDatagramSocket::bind(name("a"), &[listen_unix(&path)]).expect("bind a"));
    let b = Arc::new(VsockDatagramSocket::bind(name("b"), &[]).expect("bind b"));
    let destination = unix(&path);

    let sender = b.clone();
    std::thread::spawn(move || sender.try_send_to(b"ping", &destination))
        .join()
        .expect("sending thread must not panic")
        .expect("send ping");
    assert_eq!(recv(&a).await, (b"ping".to_vec(), node("b")));

    a.try_send_to(b"pong", &node("b")).expect("reply to b");
    assert_eq!(recv(&b).await, (b"pong".to_vec(), unix(&path)));
}

#[tokio::test]
async fn hybrid_dial_speaks_connect_handshake() {
    let path = socket_path("a");
    let a = VsockDatagramSocket::bind(name("a"), &[listen_unix(&path)]).expect("bind a");
    let mut vmm = fake_vmm(vec![Some("OK 1\n")], Some(path.clone()));
    let b = VsockDatagramSocket::bind(name("b"), &[]).expect("bind b");

    b.try_send_to(b"ping", &hybrid(5000, &vmm.path))
        .expect("b sends ping");
    assert_eq!(recv(&a).await, (b"ping".to_vec(), node("b")));
    assert_eq!(vmm.lines.recv().await.as_deref(), Some("CONNECT 5000\n"));
    a.try_send_to(b"pong", &node("b")).expect("a replies");
    assert_eq!(recv(&b).await, (b"pong".to_vec(), hybrid(5000, &vmm.path)));
}

#[tokio::test]
async fn refused_hybrid_dial_redials_on_next_send() {
    let path = socket_path("a");
    let a = VsockDatagramSocket::bind(name("a"), &[listen_unix(&path)]).expect("bind a");
    let mut vmm = fake_vmm(vec![Some("NO\n"), Some("OK 1\n")], Some(path.clone()));
    let b = VsockDatagramSocket::bind(name("b"), &[]).expect("bind b");
    let destination = hybrid(5000, &vmm.path);

    b.try_send_to(b"dropped", &destination)
        .expect("the first send is queued");
    assert_eq!(vmm.lines.recv().await.as_deref(), Some("CONNECT 5000\n"));
    // The refused dial removes its entry; a later send dials again.
    timeout(WAIT, async {
        while b
            .inner
            .connections
            .lock()
            .unwrap()
            .contains_key(&destination)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the refused dial should remove its entry");
    b.try_send_to(b"delivered", &destination)
        .expect("the second send is queued");
    assert_eq!(recv(&a).await, (b"delivered".to_vec(), node("b")));
}

#[tokio::test]
async fn send_to_unconnected_node_is_host_unreachable() {
    let b = VsockDatagramSocket::bind(name("b"), &[]).expect("bind b");
    assert_eq!(
        b.try_send_to(b"x", &node("nobody"))
            .expect_err("no connection announced that name")
            .kind(),
        io::ErrorKind::HostUnreachable
    );
    for destination in [
        DatagramAddr::new("udp", &[4, 127, 0, 0, 1, 0, 1][..]),
        DatagramAddr::new(VSOCK_SCHEME, &b"native:x:1"[..]),
    ] {
        assert_eq!(
            b.try_send_to(b"x", &destination)
                .expect_err("not a vsock address")
                .kind(),
            io::ErrorKind::AddrNotAvailable
        );
    }
    assert_eq!(
        b.try_send_to(&vec![0; 65_536], &node("nobody"))
            .expect_err("oversized datagram")
            .kind(),
        io::ErrorKind::InvalidInput
    );
}

#[tokio::test]
async fn malformed_frames_close_only_that_connection() {
    let path = socket_path("a");
    let a = VsockDatagramSocket::bind(name("a"), &[listen_unix(&path)]).expect("bind a");

    let mut datagram_first = UnixStream::connect(&path).await.expect("connect");
    write_frame(&mut datagram_first, 1, b"no hello").await;
    assert_closed(&mut datagram_first).await;

    let mut oversized = UnixStream::connect(&path).await.expect("connect");
    write_frame(&mut oversized, 0, b"node:oversized").await;
    oversized.write_u8(1).await.expect("write kind");
    oversized.write_u32(65_536).await.expect("write length");
    assert_closed(&mut oversized).await;

    let mut unknown = UnixStream::connect(&path).await.expect("connect");
    write_frame(&mut unknown, 0, b"node:unknown").await;
    write_frame(&mut unknown, 7, b"?").await;
    assert_closed(&mut unknown).await;

    let b = VsockDatagramSocket::bind(name("b"), &[]).expect("bind b");
    b.try_send_to(b"ping", &unix(&path)).expect("b sends ping");
    assert_eq!(recv(&a).await, (b"ping".to_vec(), node("b")));
}

#[tokio::test]
async fn newer_connection_with_same_name_replaces_older() {
    let path = socket_path("a");
    let a = VsockDatagramSocket::bind(name("a"), &[listen_unix(&path)]).expect("bind a");
    let mut first = UnixStream::connect(&path).await.expect("connect first");
    write_frame(&mut first, 0, b"node:x").await;
    // The first incarnation holds node:x before the second connects.
    assert_eq!(probe_until_delivered(&a, "x", &mut first).await.0, 1);
    let mut second = UnixStream::connect(&path).await.expect("connect second");
    write_frame(&mut second, 0, b"node:x").await;

    // 1. The second incarnation holds the entry once a send reaches it.
    let (kind, payload) = probe_until_delivered(&a, "x", &mut second).await;
    assert_eq!((kind, payload.as_slice()), (1, &b"probe"[..]));
    // 2. The first connection was closed when it was replaced.
    assert_closed(&mut first).await;
    // 3. Anything the first client writes now is never delivered.
    let _ = first.write_all(&[1, 0, 0, 0, 3, b'o', b'l', b'd']).await;
    // 4. The next datagram `a` receives is the second client's marker.
    write_frame(&mut second, 1, b"marker").await;
    loop {
        let (bytes, source) = recv(&a).await;
        assert_eq!(source, node("x"));
        assert_ne!(
            bytes, b"old",
            "the replaced connection delivered a datagram"
        );
        if bytes == b"marker" {
            break;
        }
    }
    // 5. Dropping the first client leaves node:x routed to the second.
    drop(first);
    a.try_send_to(b"still", &node("x")).expect("send to node:x");
    loop {
        let (kind, payload) = read_frame(&mut second).await;
        assert_eq!(kind, 1);
        if payload == b"still" {
            break;
        }
    }
}

#[tokio::test]
async fn shutdown_releases_every_task() {
    let path = socket_path("a");
    let a = VsockDatagramSocket::bind(name("a"), &[listen_unix(&path)]).expect("bind a");
    let b = VsockDatagramSocket::bind(name("b"), &[]).expect("bind b");

    // Fill a's receive queue until one of its readers is blocked on it.
    let backpressure = a.inner.backpressure.clone();
    let blocked = backpressure.notified();
    tokio::pin!(blocked);
    timeout(WAIT, async {
        loop {
            tokio::select! {
                () = &mut blocked => return,
                () = tokio::task::yield_now() => {
                    let _ = b.try_send_to(b"fill", &unix(&path));
                }
            }
        }
    })
    .await
    .expect("a's receive queue should fill");

    // Leave a hybrid dial waiting on a VMM that never replies.
    let mut vmm = fake_vmm(vec![None], None);
    a.try_send_to(b"pending", &hybrid(5000, &vmm.path))
        .expect("the dial is queued");
    assert_eq!(
        timeout(WAIT, vmm.lines.recv())
            .await
            .expect("VMM read")
            .as_deref(),
        Some("CONNECT 5000\n")
    );

    a.shutdown();
    timeout(WAIT, a.join())
        .await
        .expect("shutdown should release every task");
    assert_eq!(
        a.try_send_to(b"after", &node("b"))
            .expect_err("send after shutdown")
            .kind(),
        io::ErrorKind::BrokenPipe
    );
    let mut buffer = vec![0; 16];
    for _ in 0..=QUEUE_CAPACITY {
        match timeout(WAIT, a.recv_from(&mut buffer))
            .await
            .expect("receive after shutdown must not block")
        {
            Ok(_) => continue,
            Err(error) => {
                assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
                return;
            }
        }
    }
    panic!("receives should fail once the queued datagrams are drained");
}

/// Records how many tasks were still counted when it was dropped.
struct CountOnDrop {
    engine: Arc<VsockDatagramEngine>,
    seen: Arc<AtomicUsize>,
}

impl Drop for CountOnDrop {
    fn drop(&mut self) {
        self.seen
            .store(self.engine.tasks.load(Ordering::Acquire), Ordering::Release);
    }
}

#[tokio::test]
async fn task_resources_are_released_before_join_completes() {
    // A task refused because the socket already shut down.
    let refused = VsockDatagramSocket::bind(name("refused"), &[]).expect("bind");
    refused.shutdown();
    let seen = Arc::new(AtomicUsize::new(usize::MAX));
    let witness = CountOnDrop {
        engine: refused.inner.clone(),
        seen: seen.clone(),
    };
    refused
        .inner
        .spawn(TaskCancellation::ShutdownOnly, async move {
            let _witness = witness;
        });
    timeout(WAIT, refused.join()).await.expect("join");
    assert_eq!(
        seen.load(Ordering::Acquire),
        1,
        "a refused task's future must be dropped while it is still counted"
    );

    // A running task cancelled by shutdown.
    let running = VsockDatagramSocket::bind(name("running"), &[]).expect("bind");
    let seen = Arc::new(AtomicUsize::new(usize::MAX));
    let witness = CountOnDrop {
        engine: running.inner.clone(),
        seen: seen.clone(),
    };
    running
        .inner
        .spawn(TaskCancellation::ShutdownOnly, async move {
            let _witness = witness;
            std::future::pending::<()>().await;
        });
    tokio::task::yield_now().await;
    running.shutdown();
    timeout(WAIT, running.join()).await.expect("join");
    assert_eq!(
        seen.load(Ordering::Acquire),
        1,
        "a cancelled task's future must be dropped while it is still counted"
    );
}

#[tokio::test]
async fn dropping_the_socket_releases_its_tasks() {
    let path = socket_path("a");
    let a = VsockDatagramSocket::bind(name("a"), &[listen_unix(&path)]).expect("bind a");
    let mut client = UnixStream::connect(&path).await.expect("connect");
    write_frame(&mut client, 0, b"node:client").await;
    // The client is registered once a send to its name reaches it.
    assert_eq!(probe_until_delivered(&a, "client", &mut client).await.0, 1);

    drop(a);
    assert_closed(&mut client).await;
    let error = UnixStream::connect(&path)
        .await
        .expect_err("the listener should be gone");
    assert!(
        matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
        ),
        "{error}"
    );
}

#[tokio::test]
async fn composes_with_udp_in_a_socket_set() {
    let vsock = Arc::new(VsockDatagramSocket::bind(name("set"), &[]).expect("bind vsock"));
    let udp = Arc::new(
        UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0).into())
            .await
            .expect("bind UDP"),
    );
    let set = DatagramSocketSet::new(vsock.clone(), vec![udp.clone() as Arc<dyn DatagramSocket>])
        .expect("socket set");
    let udp_peer = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0).into())
        .await
        .expect("bind UDP peer");
    let peer_path = socket_path("peer");
    let vsock_peer = VsockDatagramSocket::bind(name("peer"), &[listen_unix(&peer_path)])
        .expect("bind vsock peer");

    send_when_ready(&set, b"to udp", udp_peer.local_addr()).await;
    let mut buffer = [0; 64];
    let (len, source) = timeout(WAIT, udp_peer.recv_from(&mut buffer))
        .await
        .expect("UDP receive timed out")
        .expect("UDP receive");
    assert_eq!(
        (&buffer[..len], &source),
        (&b"to udp"[..], udp.local_addr())
    );

    set.try_send_to(b"to vsock", &unix(&peer_path))
        .expect("send to vsock peer");
    assert_eq!(recv(&vsock_peer).await, (b"to vsock".to_vec(), node("set")));

    send_when_ready(&udp_peer, b"from udp", udp.local_addr()).await;
    vsock_peer
        .try_send_to(b"from vsock", &node("set"))
        .expect("vsock reply");
    let mut seen = Vec::new();
    for _ in 0..2 {
        let (len, source) = timeout(WAIT, set.recv_from(&mut buffer))
            .await
            .expect("set receive timed out")
            .expect("set receive");
        seen.push((buffer[..len].to_vec(), source));
    }
    seen.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        seen,
        vec![
            (b"from udp".to_vec(), udp_peer.local_addr().clone()),
            (b"from vsock".to_vec(), unix(&peer_path)),
        ]
    );
}

/// Whether `error` means this host has no vsock support or no loopback
/// transport, rather than a failure of the carrier.
fn vsock_unavailable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::AddrNotAvailable | io::ErrorKind::NotFound
    ) || matches!(
        error.raw_os_error(),
        Some(libc::EAFNOSUPPORT | libc::ENODEV)
    )
}

#[tokio::test]
async fn native_loopback_round_trips() {
    // Try a few ports derived from the process ID, skipping any in use.
    let first_port = 40_000 + std::process::id() % 10_000;
    let mut bound = None;
    for port in first_port..first_port + 16 {
        match VsockDatagramSocket::bind(
            name("a"),
            &[VsockListenAddr::Native {
                cid: VsockListenCid::Any,
                port: self::port(port),
            }],
        ) {
            Ok(a) => {
                bound = Some((a, port));
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::AddrInUse => continue,
            Err(error) if vsock_unavailable(&error) => {
                eprintln!("skipping: this host has no vsock support: {error}");
                return;
            }
            Err(error) => panic!("binding a vsock listener failed: {error}"),
        }
    }
    let (a, port) = bound.expect("one of 16 vsock ports should be free");
    match timeout(WAIT, native_connect(VMADDR_CID_LOCAL, port))
        .await
        .expect("connecting over vsock loopback timed out")
    {
        Ok(_) => {}
        Err(error) if vsock_unavailable(&error) => {
            eprintln!("skipping: this host has no vsock loopback: {error}");
            return;
        }
        Err(error) => panic!("connecting over vsock loopback failed: {error}"),
    }

    let b = VsockDatagramSocket::bind(name("b"), &[]).expect("bind b");
    let destination = DatagramAddr::from(&VsockDatagramAddr::Dial(VsockDialAddr::Native {
        cid: VsockCid::try_from(VMADDR_CID_LOCAL).expect("specific CID"),
        port: self::port(port),
    }));
    b.try_send_to(b"ping", &destination).expect("b sends ping");
    assert_eq!(recv(&a).await, (b"ping".to_vec(), node("b")));
    a.try_send_to(b"pong", &node("b")).expect("a replies");
    assert_eq!(recv(&b).await, (b"pong".to_vec(), destination));
}

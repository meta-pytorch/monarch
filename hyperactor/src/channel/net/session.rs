/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Shared protocol loops for simplex and duplex channels.
//!
//! Both simplex and duplex connections use the same recv/send protocol
//! logic, parameterized on a [`FrameStream`] (read side) and a
//! [`MuxWriter`] (write side). Duplex runs two instances concurrently
//! with a demuxing reader and a shared, mutex-protected writer.

use std::any::type_name;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::io::IoSlice;
use std::marker::PhantomData;
use std::ops::Deref;
use std::ops::DerefMut;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use bytes::Buf;
use bytes::Bytes;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::ReadHalf;
use tokio::io::WriteHalf;
use tokio::sync::OwnedMutexGuard;
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::Frame;
use super::Link;
use super::NetRxResponse;
use super::Stream;
use super::deserialize_response;
use super::framed::FrameReader;
use super::framed::FrameWrite;
use super::serialize_response;
use crate::RemoteMessage;
use crate::channel::ChannelAddr;
use crate::channel::ChannelError;
use crate::channel::CloseReason;
use crate::channel::CompletionSink;
use crate::channel::SendError;
use crate::channel::SendErrorReason;
use crate::channel::SendFailure;
use crate::config;
use crate::metrics;

struct DemuxState<R> {
    reader: FrameReader<R>,
    /// Spaced to store one buffered frame. A reader for tag `t` checks if
    /// if the buffered message matches that tag. If not, it waits for some other
    /// reader to clear the slot. If the tag matches, takes the frame and clears
    /// the buffer.
    buffered: Option<(u8, Bytes)>,
    eof: bool,
}

/// Demultiplexes a single `FrameReader` into per-tag views.
/// Buffers at most one frame.
pub(super) struct DemuxFrameReader<R> {
    inner: tokio::sync::Mutex<DemuxState<R>>,
    notify: tokio::sync::Notify,
}

impl<R: AsyncRead + Unpin + Send> DemuxFrameReader<R> {
    pub fn new(reader: FrameReader<R>) -> Self {
        // Use Box to keep the large array off the stack.
        Self {
            inner: tokio::sync::Mutex::new(DemuxState {
                reader,
                buffered: None,
                eof: false,
            }),
            notify: tokio::sync::Notify::new(),
        }
    }

    async fn next_tagged(&self, tag: u8) -> io::Result<Option<Bytes>> {
        loop {
            {
                let mut state = self.inner.lock().await;
                if state.eof {
                    return Ok(None);
                }
                if let Some((t, _)) = &state.buffered {
                    if *t == tag {
                        let (_, bytes) = state.buffered.take().unwrap();
                        drop(state);
                        self.notify.notify_waiters();
                        return Ok(Some(bytes));
                    }
                    // Else the buffered tag doesn't match, wait until the right
                    // reader consumes the buffered message.
                    // We don't buffer more than one message because it is
                    // the expectation that all available tags are dequeued
                    // eagerly, and we don't want buffer bloat. There are
                    // other backpressure mechanisms from higher up.
                    // wait is handled in notified() below.
                } else {
                    match state.reader.next().await? {
                        Some((t, bytes)) if t == tag => return Ok(Some(bytes)),
                        Some((t, bytes)) => {
                            state.buffered = Some((t, bytes));
                            drop(state);
                            // notify waiters that there's a new buffered frame to
                            // be read.
                            self.notify.notify_waiters();
                        }
                        None => {
                            state.eof = true;
                            drop(state);
                            self.notify.notify_waiters();
                            return Ok(None);
                        }
                    }
                }
            }
            self.notify.notified().await;
        }
    }
}

/// Newtype that implements `AsyncWrite` by forwarding to the guarded writer.
/// Holds an `OwnedMutexGuard` so the lock persists across await points.
pub(super) struct OwnedWriter<W>(OwnedMutexGuard<W>);

impl<W: AsyncWrite + Unpin> AsyncWrite for OwnedWriter<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }
}

/// Handle for a single in-flight frame write.
///
/// Created by [`TaggedStream::write`] (sync, no I/O). Must be driven
/// via [`drive`](Completion::drive) until it returns `Ok(())`.
///
/// Cancel safety: `drive()` is cancel-safe at every await point.
/// Dropping a `Completion` before it completes releases the lock but
/// corrupts the stream (the connection should be torn down).
pub(super) enum Completion<W: AsyncWrite + Unpin + Send, B: Buf> {
    Pending {
        writer: Arc<tokio::sync::Mutex<W>>,
        body: B,
        tag: u8,
        max_len: usize,
    },
    Acquiring {
        writer: Arc<tokio::sync::Mutex<W>>,
        body: B,
        tag: u8,
        max_len: usize,
    },
    Writing(FrameWrite<OwnedWriter<W>, B>),
    Broken,
}

impl<W: AsyncWrite + Unpin + Send, B: Buf> Completion<W, B> {
    /// Drive the write to completion. Cancel-safe at every await point.
    pub async fn drive(&mut self) -> io::Result<()> {
        loop {
            match self {
                Self::Pending { .. } => {
                    // Transition to Acquiring (same state, just marks intent).
                    let Self::Pending {
                        writer,
                        body,
                        tag,
                        max_len,
                    } = std::mem::replace(self, Self::Broken)
                    else {
                        unreachable!()
                    };
                    *self = Self::Acquiring {
                        writer,
                        body,
                        tag,
                        max_len,
                    };
                }
                Self::Acquiring { writer, .. } => {
                    let writer_clone = Arc::clone(writer);
                    let guard = writer_clone.lock_owned().await;
                    let Self::Acquiring {
                        body, tag, max_len, ..
                    } = std::mem::replace(self, Self::Broken)
                    else {
                        unreachable!()
                    };
                    match FrameWrite::new(OwnedWriter(guard), body, max_len, tag) {
                        Ok(fw) => *self = Self::Writing(fw),
                        Err((_owned, e)) => {
                            *self = Self::Broken;
                            return Err(e);
                        }
                    }
                }
                Self::Writing(fw) => {
                    fw.send().await?;
                    let Self::Writing(fw) = std::mem::replace(self, Self::Broken) else {
                        unreachable!()
                    };
                    let _ = fw.complete(); // drops OwnedWriter → releases lock
                    return Ok(());
                }
                Self::Broken => panic!("Completion: illegal state"),
            }
        }
    }
}

/// Bidirectional frame channel for a single mux tag.
///
/// Reads are demuxed: only frames whose tag matches are returned.
/// Writes are muxed: the tag byte is written into the frame header.
///
/// Multiple `TaggedStream`s can coexist (sharing the underlying
/// reader and writer) as long as they use different tags.
pub(super) struct TaggedStream<R, W> {
    demux: Arc<DemuxFrameReader<R>>,
    writer: Arc<tokio::sync::Mutex<W>>,
    tag: u8,
    max_frame_len: usize,
}

impl<R: AsyncRead + Unpin + Send, W: AsyncWrite + Unpin + Send> TaggedStream<R, W> {
    /// Read the next frame body for this tag. Cancel-safe.
    pub async fn next(&self) -> io::Result<Option<Bytes>> {
        self.demux.next_tagged(self.tag).await
    }

    /// Begin a frame write. Sync (no I/O). Returns a [`Completion`]
    /// that must be driven via [`Completion::drive`].
    pub fn write<B: Buf>(&self, body: B) -> Completion<W, B> {
        Completion::Pending {
            writer: Arc::clone(&self.writer),
            body,
            tag: self.tag,
            max_len: self.max_frame_len,
        }
    }

    /// Maximum frame body length accepted by this stream's writer.
    pub fn max_frame_len(&self) -> usize {
        self.max_frame_len
    }
}

/// Tagged frame multiplexer over a split connection.
///
/// A `Mux` wraps a `DemuxFrameReader` (read side) and a shared
/// writer (write side). Call [`stream`](Mux::stream) to get a
/// [`TaggedStream`] for a specific tag byte.
///
/// For simplex, use `mux.stream(0)`.
/// For duplex, use `mux.stream(INITIATOR_TO_ACCEPTOR)` and
/// `mux.stream(ACCEPTOR_TO_INITIATOR)`.
pub(super) struct Mux<R, W> {
    demux: Arc<DemuxFrameReader<R>>,
    writer: Arc<tokio::sync::Mutex<W>>,
    max_frame_len: usize,
}

impl<R: AsyncRead + Unpin + Send, W> Mux<R, W> {
    /// Create a new Mux from a reader and writer half.
    pub fn new(reader: R, writer: W, max_frame_len: usize) -> Self {
        Self {
            demux: Arc::new(DemuxFrameReader::new(FrameReader::new(
                reader,
                max_frame_len,
            ))),
            writer: Arc::new(tokio::sync::Mutex::new(writer)),
            max_frame_len,
        }
    }

    /// Create a [`TaggedStream`] for the given tag byte.
    pub fn stream(&self, tag: u8) -> TaggedStream<R, W> {
        TaggedStream {
            demux: Arc::clone(&self.demux),
            writer: Arc::clone(&self.writer),
            tag,
            max_frame_len: self.max_frame_len,
        }
    }
}

/// A message queued for dispatch to a writer but not yet serialized.
/// Used in the multi-stream sender to shift serialization cost off the
/// single dispatcher task and onto the per-stream writer tasks, which
/// can serialize in parallel.
pub(super) struct PendingMessage<M: RemoteMessage> {
    pub(super) seq: u64,
    pub(super) message: M,
    pub(super) received_at: Instant,
    pub(super) completion: CompletionSink<M>,
}

/// Which connections of a session a queued frame has been written to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Written {
    /// The frame has not been written to any connection.
    Never,
    /// The frame has been written, possibly in part, to the current
    /// connection only.
    Current,
    /// The frame has been written to an earlier connection, whose peer may
    /// have delivered it.
    Earlier,
}

impl Written {
    /// What a session that closed for `reason` establishes about delivery
    /// of an unacknowledged frame written this far. Only a frame that was
    /// never written, or written only to a connection whose peer had no
    /// record of the session, is known to be undelivered.
    pub(super) fn failure(self, reason: &CloseReason) -> SendFailure {
        match (self, reason) {
            (Written::Never, _) | (Written::Current, CloseReason::UnknownSession(_)) => {
                SendFailure::Rejected
            }
            (Written::Current | Written::Earlier, _) => SendFailure::Indeterminate,
        }
    }
}

pub(super) struct QueuedMessage<M: RemoteMessage> {
    pub(super) seq: u64,
    pub(super) message: serde_multipart::Message,
    pub(super) received_at: Instant,
    pub(super) sent_at: Option<tokio::time::Instant>,
    pub(super) written: Written,
    pub(super) completion: CompletionSink<M>,
}

impl<M: RemoteMessage> fmt::Display for QueuedMessage<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let rcv_secs = self.received_at.elapsed().as_secs();
        match self.sent_at {
            Some(s) => {
                write!(
                    f,
                    "(seq={}, since_rcv={}sec, since_sent={}sec)",
                    self.seq,
                    rcv_secs,
                    s.elapsed().as_secs()
                )
            }
            None => {
                write!(f, "(seq={}, since_rcv={}sec)", self.seq, rcv_secs)
            }
        }
    }
}

impl<M: RemoteMessage> QueuedMessage<M> {
    /// Attempt to deserialize this queued frame as a
    /// `Frame::Message<M>` and return it to the original
    /// sender. Falls back to logging if the frame is not a
    /// message or deserialization fails.
    pub(super) fn try_return(self, failure: SendFailure, reason: Option<SendErrorReason>) {
        match serde_multipart::deserialize_bincode::<Frame<M>>(self.message) {
            Ok(Frame::Message(_, msg)) => {
                self.completion.fail(SendError {
                    error: ChannelError::Closed,
                    message: msg,
                    reason,
                    failure,
                });
            }
            Err(_e) => {
                tracing::warn!(
                    seq = self.seq,
                    "failed to deserialize queued frame for return"
                );
                self.completion.accept();
            }
        }
    }
}

pub(super) struct MessageDeque<M: RemoteMessage>(VecDeque<QueuedMessage<M>>);

impl<M: RemoteMessage> MessageDeque<M> {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn front(&self) -> Option<&QueuedMessage<M>> {
        self.0.front()
    }

    fn back(&self) -> Option<&QueuedMessage<M>> {
        self.0.back()
    }
}

impl<M: RemoteMessage> Deref for MessageDeque<M> {
    type Target = VecDeque<QueuedMessage<M>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<M: RemoteMessage> DerefMut for MessageDeque<M> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

// Only show the first and last N messages, and display how many are
// omitted in the middle.
impl<M: RemoteMessage> fmt::Display for MessageDeque<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn write_msg<M: RemoteMessage>(
            f: &mut fmt::Formatter<'_>,
            i: usize,
            msg: &QueuedMessage<M>,
        ) -> fmt::Result {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{}", msg)
        }

        let len = self.0.len();
        let n: usize = 3;

        write!(f, "[")?;

        if len <= n * 2 {
            for (i, msg) in self.0.iter().enumerate() {
                write_msg(f, i, msg)?;
            }
        } else {
            // first N
            for (i, msg) in self.0.iter().take(n).enumerate() {
                write_msg(f, i, msg)?;
            }
            // middle
            write!(f, ", ... omit {} messages ..., ", len - 2 * n)?;
            // last N
            for (i, msg) in self.0.iter().skip(len - n).enumerate() {
                write_msg(f, i, msg)?;
            }
        }

        write!(f, "]")
    }
}

pub(super) struct Outbox<M: RemoteMessage> {
    /// Seq number of the next new message. Requeued unacked messages
    /// keep their already assigned seq numbers.
    pub(super) next_seq: u64,
    pub(super) deque: MessageDeque<M>,
    pub(super) log_id: String,
    pub(super) dest_addr: ChannelAddr,
    pub(super) session_id: u64,
}

impl<M: RemoteMessage> Outbox<M> {
    pub(super) fn new(log_id: String, dest_addr: ChannelAddr, session_id: u64) -> Self {
        Self {
            next_seq: 0,
            deque: MessageDeque(VecDeque::new()),
            log_id,
            dest_addr,
            session_id,
        }
    }

    pub(super) fn is_expired(&self, timeout: tokio::time::Duration) -> bool {
        self.deque
            .front()
            .is_some_and(|msg| msg.received_at.elapsed() > timeout)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.deque.is_empty()
    }

    pub(super) fn front_size(&self) -> Option<usize> {
        self.deque.front().map(|msg| msg.message.frame_len())
    }

    pub(super) fn pop_front(&mut self) -> Option<QueuedMessage<M>> {
        self.deque.pop_front()
    }

    // HOT PATH: Be mindful of performance when making changes here.
    // To test how performance is affected by a change, run the RPC benchmarks in
    // `monarch/python/benches/`.
    pub(super) fn push_back(
        &mut self,
        (message, completion, received_at): (M, CompletionSink<M>, Instant),
    ) -> Result<(), String> {
        assert!(
            self.deque.back().is_none_or(|msg| msg.seq < self.next_seq),
            "{}: unexpected: seq should be in ascending order, but got {} vs {}",
            self.log_id,
            self.deque
                .back()
                .map_or("None".to_string(), |m| m.to_string()),
            self.next_seq
        );

        let frame = Frame::Message(self.next_seq, message);
        let message = match serde_multipart::serialize_bincode(&frame) {
            Ok(message) => message,
            Err(e) => {
                completion.accept();
                return Err(format!("serialization error: {e}"));
            }
        };
        let message_size = message.frame_len();
        metrics::REMOTE_MESSAGE_SEND_SIZE.record(message_size as f64, &[]);

        // Track throughput for this channel pair
        metrics::CHANNEL_THROUGHPUT_BYTES.add(
            message_size as u64,
            hyperactor_telemetry::kv_pairs!(
                "dest" => self.dest_addr.to_string(),
                "session_id" => self.session_id.to_string(),
            ),
        );
        metrics::CHANNEL_THROUGHPUT_MESSAGES.add(
            1,
            hyperactor_telemetry::kv_pairs!(
                "dest" => self.dest_addr.to_string(),
                "session_id" => self.session_id.to_string(),
            ),
        );

        self.deque.push_back(QueuedMessage {
            seq: self.next_seq,
            message,
            received_at,
            sent_at: None,
            written: Written::Never,
            completion,
        });
        self.next_seq += 1;
        Ok(())
    }

    pub(super) fn requeue_unacked(&mut self, unacked: MessageDeque<M>) {
        if let (Some(last), Some(first)) = (unacked.back(), self.deque.front()) {
            assert!(
                last.seq < first.seq,
                "{}: seq should be in ascending order, but got {} vs {}",
                self.log_id,
                last.seq,
                first.seq,
            );
        }

        let mut outbox = unacked;
        outbox.append(&mut self.deque);
        self.deque = outbox;
    }
}

impl<M: RemoteMessage> fmt::Display for Outbox<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(next_seq: {}, deque: {})", self.next_seq, self.deque)
    }
}

/// Acked sequence number with timestamp.
#[derive(Debug, Clone)]
pub(super) struct AckedSeq(pub(super) u64, pub(super) Instant);

impl fmt::Display for AckedSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let acked_secs = self.1.elapsed().as_secs();
        write!(f, "(seq={}, since_acked={}sec)", self.0, acked_secs)
    }
}

pub(super) struct Unacked<M: RemoteMessage> {
    pub(super) deque: MessageDeque<M>,
    pub(super) largest_acked: Option<AckedSeq>,
    pub(super) log_id: String,
}

impl<M: RemoteMessage> Unacked<M> {
    pub(super) fn new(largest_acked: Option<AckedSeq>, log_id: String) -> Self {
        Self {
            deque: MessageDeque(VecDeque::new()),
            largest_acked,
            log_id,
        }
    }

    pub(super) fn push_back(&mut self, message: QueuedMessage<M>) {
        assert!(
            self.deque.back().is_none_or(|msg| msg.seq < message.seq),
            "{}: seq should be in ascending order, but got {} vs {}",
            self.log_id,
            self.deque
                .back()
                .map_or("None".to_string(), |m| m.to_string()),
            message.seq
        );

        if let Some(AckedSeq(largest, _)) = self.largest_acked
            && message.seq <= largest
        {
            message.completion.accept();
            return;
        }

        self.deque.push_back(message);
    }

    // HOT PATH: Be mindful of performance when making changes here.
    // To test how performance is affected by a change, run the RPC benchmarks in
    // `monarch/python/benches/`.
    /// Remove acked messages from the deque.
    pub(super) fn prune(
        &mut self,
        acked: u64,
        acked_at: Instant,
        dest_addr: &ChannelAddr,
        session_id: u64,
    ) {
        assert!(
            self.largest_acked.as_ref().map_or(0, |i| i.0) <= acked,
            "{}: received out-of-order ack; received: {}; stored largest: {}",
            self.log_id,
            acked,
            self.largest_acked
                .as_ref()
                .map_or("None".to_string(), |l| l.to_string()),
        );

        self.largest_acked = Some(AckedSeq(acked, acked_at));
        let deque = &mut self.deque;
        while let Some(msg) = deque.front() {
            if msg.seq <= acked {
                let msg: QueuedMessage<M> = deque.pop_front().unwrap();
                let latency_micros = msg.received_at.elapsed().as_micros() as i64;
                metrics::CHANNEL_LATENCY_MICROS.record(
                    latency_micros as f64,
                    hyperactor_telemetry::kv_pairs!(
                        "dest" => dest_addr.to_string(),
                        "session_id" => session_id.to_string(),
                    ),
                );
                msg.completion.accept();
            } else {
                break;
            }
        }
    }

    /// Return when the oldest message has not been acked within the
    /// timeout limit.
    pub(super) async fn wait_for_timeout(&self) {
        match self.deque.front() {
            Some(msg) => {
                tokio::time::sleep_until(
                    msg.received_at
                        + hyperactor_config::global::get(config::MESSAGE_DELIVERY_TIMEOUT),
                )
                .await
            }
            None => std::future::pending::<()>().await,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.deque.is_empty()
    }
}

impl<M: RemoteMessage> fmt::Display for Unacked<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "(deque: {}, largest_acked: {})",
            self.deque,
            self.largest_acked
                .as_ref()
                .map_or("None".to_string(), |l| l.to_string())
        )
    }
}

pub(super) struct Deliveries<M: RemoteMessage> {
    pub(super) outbox: Outbox<M>,
    pub(super) unacked: Unacked<M>,
}

impl<M: RemoteMessage> Deliveries<M> {
    /// Move all unacked messages back to the outbox for retransmission,
    /// and mark every frame written so far as written to an earlier
    /// connection. Called before each connection of the session.
    /// Preserves `largest_acked`.
    pub(super) fn requeue_unacked(&mut self) {
        let old_deque = std::mem::replace(&mut self.unacked.deque, MessageDeque(VecDeque::new()));
        self.outbox.requeue_unacked(old_deque);
        for message in self.outbox.deque.iter_mut() {
            if message.written == Written::Current {
                message.written = Written::Earlier;
            }
        }
    }

    /// Return the instant at which the earliest queued message (outbox or
    /// unacked) would expire, or `None` if no messages are queued.
    pub(super) fn expiry_time(&self) -> Option<Instant> {
        let timeout = hyperactor_config::global::get(config::MESSAGE_DELIVERY_TIMEOUT);
        self.outbox
            .deque
            .front()
            .map(|m| m.received_at)
            .into_iter()
            .chain(self.unacked.deque.front().map(|m| m.received_at))
            .min()
            .map(|t| t + timeout)
    }

    /// Resolves when the oldest queued message (outbox or unacked)
    /// exceeds the delivery timeout. Pends forever if no messages.
    #[allow(dead_code)] // used in later commit
    pub(super) async fn expired(&self) {
        match self.expiry_time() {
            Some(t) => tokio::time::sleep_until(t).await,
            None => std::future::pending::<()>().await,
        }
    }
}

impl<M: RemoteMessage> fmt::Display for Deliveries<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(outbox: {}, unacked: {})", self.outbox, self.unacked)
    }
}

/// Error from the receive protocol loop. An `Ok(())` from
/// [`recv_connected`] indicates normal connection close (EOF).
pub(super) enum RecvLoopError {
    /// I/O error on the underlying connection.
    Io(anyhow::Error),
    /// Cancellation was requested.
    Cancelled,
    /// Out-of-sequence message received after earlier messages of the
    /// session were delivered.
    SequenceError(String),
    /// Out-of-sequence message received before any message of the session
    /// was delivered: the receiver has no record of the session.
    UnknownSession(String),
}

impl fmt::Display for RecvLoopError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Cancelled => write!(f, "cancelled"),
            Self::SequenceError(e) => write!(f, "sequence error: {e}"),
            Self::UnknownSession(e) => write!(f, "unknown session: {e}"),
        }
    }
}

/// Inner receive protocol loop: read message frames, validate
/// sequence numbers, deliver to the application, and periodically
/// send acks. Runs on a single physical connection.
pub(super) async fn recv_connected<
    M: RemoteMessage,
    R: AsyncRead + Unpin + Send,
    W: AsyncWrite + Unpin + Send,
>(
    stream: &TaggedStream<R, W>,
    deliver_tx: &mpsc::Sender<M>,
    next: &mut Next,
) -> Result<(), RecvLoopError> {
    let ack_time_interval = hyperactor_config::global::get(config::MESSAGE_ACK_TIME_INTERVAL);
    let ack_msg_interval: u64 =
        hyperactor_config::global::get(config::MESSAGE_ACK_EVERY_N_MESSAGES);

    let mut last_ack_time = tokio::time::Instant::now();
    let mut pending_ack: Option<(Completion<W, Bytes>, u64)> = None;

    // The ack for what an earlier connection delivered may have been
    // lost with that connection.
    if next.seq > 0 {
        let ack = serialize_response(NetRxResponse::Ack(next.seq - 1))
            .map_err(|e| RecvLoopError::Io(e.into()))?;
        pending_ack = Some((stream.write(ack), next.seq));
    }

    loop {
        let ack_behind = next.ack + ack_msg_interval <= next.seq
            || (next.ack < next.seq && last_ack_time.elapsed() > ack_time_interval);

        // Begin ack write if idle and behind.
        if pending_ack.is_none() && ack_behind {
            let ack = serialize_response(NetRxResponse::Ack(next.seq - 1))
                .map_err(|e| RecvLoopError::Io(e.into()))?;
            pending_ack = Some((stream.write(ack), next.seq));
        }

        tokio::select! {
            biased;

            // Drive ack write to completion.
            result = async { pending_ack.as_mut().unwrap().0.drive().await },
                if pending_ack.is_some() => {
                match result {
                    Ok(()) => {
                        let acked_seq = pending_ack.take().unwrap().1;
                        last_ack_time = tokio::time::Instant::now();
                        next.ack = acked_seq;
                    }
                    Err(e) => return Err(RecvLoopError::Io(e.into())),
                }
            }

            // Ack timer tick: loop back so the ack_behind check fires.
            _ = tokio::time::sleep_until(last_ack_time + ack_time_interval),
                if next.ack < next.seq => {}

            bytes_result = stream.next() => {
                let bytes = match bytes_result {
                    Ok(Some(bytes)) => bytes,
                    Ok(None) => return Ok(()),
                    Err(e) => return Err(RecvLoopError::Io(e.into())),
                };

                let message = serde_multipart::Message::from_framed(bytes)
                    .map_err(|e| RecvLoopError::Io(e.into()))?;
                match serde_multipart::deserialize_bincode::<Frame<M>>(message) {
                    Ok(Frame::Message(seq, _)) if seq < next.seq => {
                        // Retransmit — ignore.
                        tracing::debug!(seq, next_seq = next.seq, "ignoring retransmit");
                    }
                    Ok(Frame::Message(seq, msg)) => {
                        if seq > next.seq {
                            let error_msg = format!(
                                "out-of-sequence message, expected seq {}, got {}",
                                next.seq, seq
                            );
                            tracing::error!(seq, next_seq = next.seq, "{}", error_msg);
                            if next.seq == 0 {
                                return Err(RecvLoopError::UnknownSession(error_msg));
                            }
                            return Err(RecvLoopError::SequenceError(error_msg));
                        }
                        deliver_tx
                            .send(msg)
                            .await
                            .map_err(|_| RecvLoopError::Io(anyhow::anyhow!("deliver channel closed")))?;
                        next.seq = seq + 1;
                    }
                    Err(e) => {
                        return Err(RecvLoopError::Io(anyhow::Error::from(e).context(format!(
                            "deserialize message with M = {}",
                            type_name::<M>(),
                        ))));
                    }
                }
            }
        }
    }
}

/// Multi-stream receive protocol loop: read frames, deliver them
/// out-of-order to `deliver_tx`, record seqs into the shared
/// [`AckWatermark`], and emit acks when the watermark's policy says
/// so. Runs on a single physical connection; one instance per stream
/// of a multi-stream session, all sharing the same `ack_watermark`.
///
/// Cancel-safe — caller wraps in a `select!` with the cancel branch.
pub(super) async fn multi_stream_recv_connected<
    M: RemoteMessage,
    R: AsyncRead + Unpin + Send,
    W: AsyncWrite + Unpin + Send,
>(
    stream: &TaggedStream<R, W>,
    ack_watermark: &tokio::sync::Mutex<AckWatermark>,
    deliver_tx: &mpsc::Sender<M>,
) -> Result<(), RecvLoopError> {
    let mut pending_ack: Option<Completion<W, Bytes>> = None;
    // Tracked alongside `pending_ack` so we can `commit` on
    // successful write.
    let mut pending_ack_val: Option<u64> = None;

    loop {
        // Consolidated watermark access: decide whether to emit an ack
        // and how long to sleep until the next timer tick.
        let (maybe_ack, sleep_interval) = {
            let mut w = ack_watermark.lock().await;
            let ack = if pending_ack.is_none() {
                w.poll()
            } else {
                None
            };
            (ack, w.interval())
        };

        if let Some(ack_val) = maybe_ack {
            let ack = serialize_response(NetRxResponse::Ack(ack_val))
                .map_err(|e| RecvLoopError::Io(e.into()))?;
            pending_ack = Some(stream.write(ack));
            pending_ack_val = Some(ack_val);
        }

        tokio::select! {
            biased;

            // Drive ack write to completion.
            result = async { pending_ack.as_mut().unwrap().drive().await },
                if pending_ack.is_some() => {
                match result {
                    Ok(()) => {
                        if let Some(val) = pending_ack_val.take() {
                            ack_watermark.lock().await.commit(val);
                        }
                        pending_ack = None;
                    }
                    Err(e) => return Err(RecvLoopError::Io(e.into())),
                }
            }

            // Ack timer tick: loop back so we can re-poll the watermark.
            // Guarded on `pending_ack.is_none()` to avoid spinning while
            // a write is mid-drive.
            _ = tokio::time::sleep(sleep_interval), if pending_ack.is_none() => {}

            bytes_result = stream.next() => {
                let bytes = match bytes_result {
                    Ok(Some(bytes)) => bytes,
                    Ok(None) => return Ok(()),
                    Err(e) => return Err(RecvLoopError::Io(e.into())),
                };

                let message = serde_multipart::Message::from_framed(bytes)
                    .map_err(|e| RecvLoopError::Io(e.into()))?;
                match serde_multipart::deserialize_bincode::<Frame<M>>(message) {
                    Ok(Frame::Message(seq, msg)) => {
                        ack_watermark.lock().await.record(seq);
                        deliver_tx.send(msg).await.map_err(|_| {
                            RecvLoopError::Io(anyhow::anyhow!("deliver channel closed"))
                        })?;
                    }
                    Err(e) => {
                        return Err(RecvLoopError::Io(
                            anyhow::Error::from(e).context("deserialize multi-stream message"),
                        ));
                    }
                }
            }
        }
    }
}

/// Error from the send protocol loop. An `Ok(())` from
/// [`send_connected`] indicates normal connection close (EOF).
pub(super) enum SendLoopError {
    /// I/O error on the underlying connection.
    Io(anyhow::Error),
    /// Application closed the send channel.
    AppClosed,
    /// Server rejected the connection.
    Rejected(String),
    /// Server had no record of the session and delivered none of the
    /// frames written on the connection.
    UnknownSession(String),
    /// Server closed the channel.
    ServerClosed,
    /// Delivery timeout on oldest unacked message.
    DeliveryTimeout,
    /// Frame `size` exceeded `max` (= `CODEC_MAX_FRAME_LENGTH`).
    OversizedFrame { size: usize, max: usize },
}

impl fmt::Display for SendLoopError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::AppClosed => write!(f, "application closed"),
            Self::Rejected(r) => write!(f, "rejected: {r}"),
            Self::UnknownSession(r) => write!(f, "unknown session: {r}"),
            Self::ServerClosed => write!(f, "server closed"),
            Self::DeliveryTimeout => write!(f, "delivery timeout"),
            Self::OversizedFrame { size, max } => write!(
                f,
                "oversized frame: rejecting oversize frame: len={size} > max={max}. \
                 ack will not arrive before timeout; increase CODEC_MAX_FRAME_LENGTH to allow."
            ),
        }
    }
}

/// Used to bookkeep message processing states.
#[derive(Clone)]
pub(super) struct Next {
    /// The next expected inbound sequence number.
    pub(super) seq: u64,
    /// The sequence number up to which we have acked.
    pub(super) ack: u64,
}

impl fmt::Display for Next {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(seq: {}, ack: {})", self.seq, self.ack)
    }
}

/// Tracks the ack "watermark" across multiple streams — the highest
/// sequence number N such that all of 0..=N have been received — and
/// encapsulates the ack-emission policy (send every N messages, or
/// after a time interval, whichever comes first).
///
/// Multiple streams of the same session all call [`record`](Self::record)
/// as they receive frames and periodically call [`poll`](Self::poll)
/// to find out whether an ack should be sent now. `poll` advances
/// internal state so that two streams racing won't both emit the same
/// ack value.
#[derive(Debug)]
pub(super) struct AckWatermark {
    /// Sequence numbers received ahead of the contiguous frontier.
    received: BTreeSet<u64>,
    /// Highest N such that all 0..=N have been received, or `None`
    /// if no messages have been received yet.
    highest_contiguous: Option<u64>,

    // --- Ack emission policy. ---
    /// Send an ack after this many received messages since the last
    /// emission.
    ack_msg_interval: u64,
    /// Send an ack after this much wall time since the last emission,
    /// even if `ack_msg_interval` has not been hit.
    ack_time_interval: Duration,
    /// Last ack value [`poll`](Self::poll) handed out, or `None` if no
    /// ack has been emitted yet.
    last_reported: Option<u64>,
    /// Highest ack value the caller confirmed via
    /// [`commit`](Self::commit) was written to the wire. Gates
    /// [`highest_uncommitted`](Self::highest_uncommitted) so a poll
    /// whose write failed gets retried on cleanup.
    last_committed: Option<u64>,
    /// Messages recorded since the last emission.
    msgs_since_report: u64,
    /// When the last emission was claimed.
    last_report_time: Instant,
}

impl AckWatermark {
    pub fn new(ack_msg_interval: u64, ack_time_interval: Duration) -> Self {
        Self {
            received: BTreeSet::new(),
            highest_contiguous: None,
            ack_msg_interval,
            ack_time_interval,
            last_reported: None,
            last_committed: None,
            msgs_since_report: 0,
            last_report_time: Instant::now(),
        }
    }

    /// Record that `seq` has been received. Returns the current
    /// highest contiguous sequence number (the current watermark),
    /// or `None` if nothing contiguous has been received yet.
    pub fn record(&mut self, seq: u64) -> Option<u64> {
        let next_expected = self.highest_contiguous.map_or(0, |h| h + 1);
        if seq == next_expected {
            // Extends the contiguous run.
            let mut cur = seq;
            // Drain any buffered sequences that extend it further.
            while self.received.first().copied() == Some(cur + 1) {
                self.received.pop_first();
                cur += 1;
            }
            self.highest_contiguous = Some(cur);
            self.msgs_since_report += 1;
        } else if seq > next_expected {
            // Out of order — buffer it.
            if self.received.insert(seq) {
                self.msgs_since_report += 1;
            }
        }
        // seq < next_expected is a duplicate — ignore.
        self.highest_contiguous
    }

    /// If an ack is due (either `ack_msg_interval` messages have been
    /// recorded or `ack_time_interval` has elapsed) and the watermark
    /// has advanced beyond the last emitted ack, return the new ack
    /// value and commit internal bookkeeping so subsequent pollers
    /// won't re-emit the same value. Otherwise return `None`.
    ///
    /// The caller is responsible for actually writing the returned
    /// ack onto a stream.
    pub fn poll(&mut self) -> Option<u64> {
        if self.msgs_since_report == 0 {
            return None;
        }
        let msg_due = self.msgs_since_report >= self.ack_msg_interval;
        let time_due = self.last_report_time.elapsed() >= self.ack_time_interval;
        if !msg_due && !time_due {
            return None;
        }
        let watermark = self.highest_contiguous?;
        if self.last_reported.is_some_and(|r| watermark <= r) {
            return None;
        }
        self.last_reported = Some(watermark);
        self.msgs_since_report = 0;
        self.last_report_time = Instant::now();
        Some(watermark)
    }

    /// Record that an ack covering up to `seq` has been written to
    /// the wire. Monotonic; idempotent on same-value calls.
    /// Advances [`highest_uncommitted`](Self::highest_uncommitted)'s
    /// gate so cleanup paths skip work already on the wire.
    pub fn commit(&mut self, seq: u64) {
        if self.last_committed.is_none_or(|c| seq > c) {
            self.last_committed = Some(seq);
        }
    }

    /// The highest seq observed but not yet committed, or `None` if
    /// nothing observed since the last commit. Pure read: every
    /// concurrent caller sees the same value, so each multi-stream
    /// stream emits a covering ack on its own wire. Gates on
    /// `last_committed` (not `last_reported`) so a value handed out
    /// by a `poll` whose write failed is still surfaced. The value
    /// is `max(max(received), highest_contiguous)`, which can exceed
    /// the contiguous frontier when there are gaps — at terminal
    /// cleanup the session is tearing down anyway, so acking past
    /// gaps is acceptable.
    pub fn highest_uncommitted(&self) -> Option<u64> {
        let max_seen = self
            .received
            .iter()
            .next_back()
            .copied()
            .into_iter()
            .chain(self.highest_contiguous)
            .max()?;
        if self.last_committed.is_some_and(|c| max_seen <= c) {
            return None;
        }
        Some(max_seen)
    }

    /// Duration until [`poll`](Self::poll) should next be invoked to
    /// check the time-based emission condition. Callers should sleep
    /// for at most this long before calling `poll` again. When no
    /// messages have been recorded since the last emission, returns a
    /// long duration since there's no reason to wake on the timer.
    pub fn interval(&self) -> Duration {
        if self.msgs_since_report == 0 {
            // Nothing pending — only wake on incoming messages.
            return Duration::from_secs(3600);
        }
        self.ack_time_interval
            .saturating_sub(self.last_report_time.elapsed())
    }

    /// The current watermark (highest contiguous seq received), or
    /// `None` before any message has been recorded. Primarily used by
    /// tests; production emission goes through [`poll`](Self::poll).
    #[cfg(test)]
    pub fn ack_value(&self) -> Option<u64> {
        self.highest_contiguous
    }
}

#[cfg(test)]
mod ack_watermark_tests {
    use std::time::Duration;

    use super::AckWatermark;

    fn watermark() -> AckWatermark {
        AckWatermark::new(u64::MAX, Duration::from_secs(3600))
    }

    #[test]
    fn in_order() {
        let mut t = watermark();
        assert_eq!(t.ack_value(), None);
        assert_eq!(t.record(0), Some(0));
        assert_eq!(t.record(1), Some(1));
        assert_eq!(t.record(2), Some(2));
        assert_eq!(t.ack_value(), Some(2));
    }

    #[test]
    fn out_of_order() {
        let mut t = watermark();
        assert_eq!(t.record(0), Some(0));
        assert_eq!(t.record(2), Some(0)); // gap at 1
        assert_eq!(t.record(3), Some(0)); // still gap at 1
        assert_eq!(t.record(1), Some(3)); // fills gap, contiguous through 3
    }

    #[test]
    fn duplicate() {
        let mut t = watermark();
        assert_eq!(t.record(0), Some(0));
        assert_eq!(t.record(0), Some(0)); // duplicate, no change
        assert_eq!(t.record(1), Some(1));
    }

    #[test]
    fn starts_empty() {
        let t = watermark();
        assert_eq!(t.ack_value(), None);
    }

    #[test]
    fn first_record_out_of_order() {
        let mut t = watermark();
        // First message isn't seq 0 — watermark stays None until we
        // see seq 0.
        assert_eq!(t.record(5), None);
        assert_eq!(t.record(7), None);
        assert_eq!(t.record(0), Some(0));
    }

    #[test]
    fn poll_msg_threshold() {
        let mut t = AckWatermark::new(3, Duration::from_secs(3600));
        assert_eq!(t.poll(), None); // nothing recorded
        t.record(0);
        t.record(1);
        assert_eq!(t.poll(), None); // 2 < 3
        t.record(2);
        assert_eq!(t.poll(), Some(2)); // threshold hit
        assert_eq!(t.poll(), None); // already emitted, nothing new
        t.record(3);
        t.record(4);
        assert_eq!(t.poll(), None); // 2 < 3 since last emission
    }

    #[test]
    fn poll_does_not_duplicate() {
        let mut t = AckWatermark::new(1, Duration::from_secs(3600));
        t.record(0);
        assert_eq!(t.poll(), Some(0));
        // No new messages — watermark unchanged. Even though time/msg
        // could be due, poll returns None.
        assert_eq!(t.poll(), None);
        t.record(1);
        assert_eq!(t.poll(), Some(1));
    }

    #[test]
    fn highest_uncommitted_emits_below_policy_threshold() {
        // High threshold so `poll` returns None; cleanup surfaces
        // the watermark anyway since nothing was committed.
        let mut t = AckWatermark::new(1000, Duration::from_secs(3600));
        t.record(0);
        t.record(1);
        assert_eq!(t.poll(), None);
        assert_eq!(t.highest_uncommitted(), Some(1));
    }

    #[test]
    fn highest_uncommitted_returns_none_when_nothing_recorded() {
        let t = watermark();
        assert_eq!(t.highest_uncommitted(), None);
    }

    #[test]
    fn highest_uncommitted_surfaces_out_of_order_frames() {
        // No contiguous run yet, but seq 5 was received. At cleanup
        // we still surface it so the wire emits a covering ack.
        let mut t = watermark();
        t.record(5);
        assert_eq!(t.highest_uncommitted(), Some(5));
    }

    #[test]
    fn highest_uncommitted_returns_none_when_already_committed() {
        let mut t = watermark();
        t.record(0);
        t.record(1);
        t.commit(1);
        assert_eq!(t.highest_uncommitted(), None);
    }

    #[test]
    fn highest_uncommitted_surfaces_uncommitted_after_failed_poll() {
        // `poll` advances `last_reported` but not `last_committed`.
        // If the caller's write failed (no `commit`), cleanup must
        // still surface the watermark.
        let mut t = AckWatermark::new(1, Duration::from_secs(3600));
        t.record(0);
        assert_eq!(t.poll(), Some(0));
        // No commit happened.
        assert_eq!(t.highest_uncommitted(), Some(0));
    }

    #[test]
    fn highest_uncommitted_returns_value_to_every_caller() {
        // Pure read: concurrent cleanups all see the same value, so
        // every stream emits a covering ack on its own wire.
        let mut t = watermark();
        t.record(0);
        t.record(1);
        assert_eq!(t.highest_uncommitted(), Some(1));
        assert_eq!(t.highest_uncommitted(), Some(1));
    }

    #[test]
    fn highest_uncommitted_surfaces_when_received_has_uncommitted_seqs() {
        // `last_committed` covers the contiguous frontier, but a new
        // out-of-order seq has arrived since the commit. Surface its
        // value so the wire emits a covering ack on cleanup.
        let mut t = watermark();
        t.record(0);
        t.commit(0);
        t.record(5);
        assert_eq!(t.highest_uncommitted(), Some(5));
    }

    #[test]
    fn commit_is_idempotent_and_monotonic() {
        let mut t = watermark();
        t.record(0);
        t.record(1);
        t.commit(1);
        // Older values do not regress `last_committed`.
        t.commit(0);
        // Same-value commits are no-ops.
        t.commit(1);
        assert_eq!(t.highest_uncommitted(), None);
    }
}

/// Inner send protocol loop: accept messages from the application,
/// serialize, write via [`Completion`], read ack responses, and
/// manage the outbox/unacked buffers. Runs on a single physical
/// connection. Cancel-safe: the caller may wrap the returned future
/// in a `select!` branch.
pub(super) async fn send_connected<M, R, W>(
    stream: &TaggedStream<R, W>,
    deliveries: &mut Deliveries<M>,
    receiver: &mut mpsc::UnboundedReceiver<(M, CompletionSink<M>, Instant)>,
) -> Result<(), SendLoopError>
where
    M: RemoteMessage,
    R: AsyncRead + Unpin + Send,
    W: AsyncWrite + Unpin + Send,
{
    let mut pending: Option<Completion<W, serde_multipart::Frame>> = None;

    loop {
        // Begin write if idle and outbox has messages.
        if pending.is_none() && !deliveries.outbox.is_empty() {
            let len = deliveries.outbox.front_size().expect("not empty");
            let max = stream.max_frame_len();
            if len > max {
                let reason = SendErrorReason::OversizedFrame { len, max };
                let queued = deliveries.outbox.pop_front().expect("not empty");
                let failure = queued
                    .written
                    .failure(&CloseReason::OversizedFrame { size: len, max });
                queued.try_return(failure, Some(reason));
                return Err(SendLoopError::OversizedFrame { size: len, max });
            }
            let front = deliveries.outbox.deque.front_mut().expect("not empty");
            if front.written == Written::Never {
                front.written = Written::Current;
            }
            pending = Some(stream.write(front.message.clone().framed()));
        }

        tokio::select! {
            biased;

            // Read acks/responses from the peer.
            ack_result = stream.next() => {
                match ack_result {
                    Ok(Some(buffer)) => {
                        let response = match deserialize_response(buffer) {
                            Ok(r) => r,
                            Err(e) => return Err(SendLoopError::Io(e.into())),
                        };
                        match response {
                            NetRxResponse::Ack(ack) => {
                                deliveries.unacked.prune(
                                    ack,
                                    tokio::time::Instant::now(),
                                    &deliveries.outbox.dest_addr,
                                    deliveries.outbox.session_id,
                                );
                            }
                            NetRxResponse::Reject(reason) => {
                                return Err(SendLoopError::Rejected(reason));
                            }
                            NetRxResponse::UnknownSession(reason) => {
                                return Err(SendLoopError::UnknownSession(reason));
                            }
                            NetRxResponse::Closed => {
                                return Err(SendLoopError::ServerClosed);
                            }
                        }
                    }
                    Ok(None) => return Ok(()),
                    Err(e) => return Err(SendLoopError::Io(e.into())),
                }
            }

            // Delivery timeout on oldest unacked message.
            _ = deliveries.unacked.wait_for_timeout(), if !deliveries.unacked.is_empty() => {
                return Err(SendLoopError::DeliveryTimeout);
            }

            // Drive frame write to completion.
            send_result = async { pending.as_mut().unwrap().drive().await },
                if pending.is_some() => {
                match send_result {
                    Ok(()) => {
                        pending = None;
                        let mut message = deliveries.outbox.pop_front()
                            .expect("outbox should not be empty");
                        message.sent_at = Some(tokio::time::Instant::now());
                        deliveries.unacked.push_back(message);
                    }
                    Err(e) => return Err(SendLoopError::Io(e.into())),
                }
            }

            // Accept new messages from the application (only when
            // outbox is empty so queued messages are sent first).
            msg = receiver.recv(), if deliveries.outbox.is_empty() => {
                match msg {
                    Some(item) => {
                        if let Err(e) = deliveries.outbox.push_back(item) {
                            return Err(SendLoopError::Io(anyhow::anyhow!(e)));
                        }
                    }
                    None => return Err(SendLoopError::AppClosed),
                }
            }
        }
    }
}

// ── Session typestates ──────────────────────────────────────────

/// Disconnected state: the session has no active connection.
pub(super) struct Disconnected;

/// Connected state: the session holds an active mux.
pub(super) struct Connected<S: Stream> {
    mux: Mux<ReadHalf<S>, WriteHalf<S>>,
}

/// Connection-managed session with typestate-enforced lifecycle.
///
/// A session starts [`Disconnected`]. Call [`connect`](Session::connect)
/// to transition to [`Connected`]. Call [`release`](Session::release)
/// to transition back. Streams borrow the connected session,
/// preventing release while they exist.
///
/// The session owns the [`Link`] and calls `link.next()` inline
/// in `connect()` — no background driver task.
pub(super) struct Session<L: Link, State = Disconnected> {
    link: L,
    state: State,
}

impl<L: Link> Session<L, Disconnected> {
    /// Create a new disconnected session that will acquire connections
    /// from the given link.
    pub(super) fn new(link: L) -> Self {
        Self {
            link,
            state: Disconnected,
        }
    }

    /// Acquire a connection from the link. Consumes `self` and
    /// returns `Ok(Session<Connected>)` on success, or `Err(self)`
    /// if the link fails.
    ///
    /// Returns a boxed future so the self-referential borrow from
    /// `link.next()` is hidden behind the box, keeping the outer
    /// generator's Send analysis clean.
    pub(super) fn connect(
        self,
    ) -> Pin<
        Box<
            dyn std::future::Future<Output = Result<Session<L, Connected<L::Stream>>, Self>> + Send,
        >,
    > {
        Box::pin(async move {
            let Session { mut link, state: _ } = self;
            match link.next().await {
                Ok(stream) => {
                    let max = hyperactor_config::global::get(config::CODEC_MAX_FRAME_LENGTH);
                    let (reader, writer) = tokio::io::split(stream);
                    let mux = Mux::new(reader, writer, max);
                    Ok(Session {
                        link,
                        state: Connected { mux },
                    })
                }
                Err(_) => Err(Session {
                    link,
                    state: Disconnected,
                }),
            }
        })
    }

    /// Like [`connect`](Self::connect), but returns `Err(self)` if
    /// `deadline` is reached before a connection is available. Retries
    /// on transient `link.next()` failures until the deadline fires.
    pub(super) fn connect_by(
        self,
        deadline: Instant,
    ) -> Pin<
        Box<
            dyn std::future::Future<Output = Result<Session<L, Connected<L::Stream>>, Self>> + Send,
        >,
    > {
        Box::pin(async move {
            let Session { mut link, state: _ } = self;
            let sleep = tokio::time::sleep_until(deadline);
            tokio::pin!(sleep);
            let mut consecutive_failures: u32 = 0;
            loop {
                let result = tokio::select! {
                    biased;
                    _ = &mut sleep => None,
                    r = link.next() => Some(r),
                };
                match result {
                    Some(Ok(stream)) => {
                        let max = hyperactor_config::global::get(config::CODEC_MAX_FRAME_LENGTH);
                        let (reader, writer) = tokio::io::split(stream);
                        let mux = Mux::new(reader, writer, max);
                        return Ok(Session {
                            link,
                            state: Connected { mux },
                        });
                    }
                    Some(Err(err)) => {
                        consecutive_failures += 1;
                        let delay = Duration::from_millis(
                            10u64.saturating_mul(1u64 << consecutive_failures.min(9)),
                        )
                        .min(Duration::from_secs(5));
                        tracing::info!(
                            dest = %link.dest(),
                            error = %err,
                            consecutive_failures,
                            delay_ms = delay.as_millis() as u64,
                            "connect_by: link.next() failed, retrying after backoff"
                        );
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    None => {
                        return Err(Session {
                            link,
                            state: Disconnected,
                        });
                    }
                }
            }
        })
    }
}

impl<L: Link> Session<L, Connected<L::Stream>> {
    /// Obtain a [`ConnectionStream`] for the given tag, borrowing this
    /// session so it cannot be released while the stream exists.
    pub(super) fn stream(&self, tag: u8) -> ConnectionStream<'_, L::Stream> {
        ConnectionStream {
            inner: self.state.mux.stream(tag),
            _session: PhantomData,
        }
    }

    /// Release the connection and return to the disconnected state.
    pub(super) fn release(self) -> Session<L, Disconnected> {
        Session {
            link: self.link,
            state: Disconnected,
        }
    }
}

/// A tagged stream bound to a connected [`Session`]'s lifetime.
/// Prevents release while the stream exists. Derefs to
/// [`TaggedStream`] so protocol functions work unchanged.
pub(super) struct ConnectionStream<'a, S: Stream> {
    inner: TaggedStream<ReadHalf<S>, WriteHalf<S>>,
    _session: PhantomData<&'a ()>,
}

impl<S: Stream> Deref for ConnectionStream<'_, S> {
    type Target = TaggedStream<ReadHalf<S>, WriteHalf<S>>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

/// Wait for the next task in a `JoinSet` to complete. If the set is
/// empty, pend forever (so it can be used in a `select!` branch
/// without busy-spinning).
#[allow(dead_code)] // used in later commit
pub(super) async fn join_nonempty<T: 'static>(
    set: &mut tokio::task::JoinSet<T>,
) -> Result<T, tokio::task::JoinError> {
    match set.join_next().await {
        None => std::future::pending().await,
        Some(result) => result,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::io::AsyncWriteExt;

    use super::super::framed::FrameReader;
    use super::super::framed::FrameWrite;
    use super::DemuxFrameReader;
    use super::Written;
    use crate::channel::CloseReason;
    use crate::channel::SendFailure;

    #[test]
    fn test_written_failure() {
        let unknown = CloseReason::UnknownSession("test".into());
        let timeout = CloseReason::DeliveryTimeout("test".into());
        let cases = [
            (Written::Never, &unknown, SendFailure::Rejected),
            (Written::Never, &timeout, SendFailure::Rejected),
            (Written::Current, &unknown, SendFailure::Rejected),
            (Written::Current, &timeout, SendFailure::Indeterminate),
            (Written::Earlier, &unknown, SendFailure::Indeterminate),
            (Written::Earlier, &timeout, SendFailure::Indeterminate),
        ];
        for (written, reason, expected) in cases {
            assert_eq!(
                written.failure(reason),
                expected,
                "{written:?} closed for {reason:?}"
            );
        }
    }

    async fn write_frame(
        writer: tokio::io::DuplexStream,
        payload: &[u8],
        tag: u8,
    ) -> tokio::io::DuplexStream {
        let mut fw = FrameWrite::new(writer, Bytes::from(payload.to_vec()), 4096, tag).unwrap();
        fw.send().await.unwrap();
        fw.complete()
    }

    /// Regression test for a data-loss bug in DemuxFrameReader.
    ///
    /// The bug: when `next_tagged(A)` reads a frame for tag B, it buffers
    /// it and then blocks on `self.notify.notified().await` waiting for
    /// another consumer to make progress. In production, this read is
    /// used inside `select!`, so the future may be **cancelled** while
    /// parked at `notified()`. On the next call, `next_tagged(A)` finds
    /// `buffered[B]` already occupied and must wait for B to read it.
    ///
    /// This test exercises the pushback path:
    ///
    ///   Wire:  B0, A0
    ///
    ///   1. `next_tagged(A)` reads B0 → stored in `buffered`, parks → cancel
    ///   2. `next_tagged(A)` re-enters: `buffered` occupied, parks → cancel
    ///   3. Repeated cancellation: `buffered` occupied → blocks immediately
    ///   4. `next_tagged(B)` takes B0 from `buffered`
    ///   5. `next_tagged(A)` reads A0 from wire
    #[tokio::test]
    async fn test_demux_does_not_drop_buffered_frames() {
        const MAX_LEN: usize = 4096;
        let (reader, writer) = tokio::io::duplex(MAX_LEN * 16);
        let demux = Arc::new(DemuxFrameReader::new(FrameReader::new(reader, MAX_LEN)));

        let tag_a: u8 = 0;
        let tag_b: u8 = 1;

        // Wire: B0, A0. Tag-A will read B0 (stored in buffered),
        // then block because buffered is occupied.
        let w = write_frame(writer, b"B0", tag_b).await;
        let w = write_frame(w, b"A0", tag_a).await;
        let mut w = w;
        w.shutdown().await.unwrap();

        // First call: tag-A reads B0 then blocks.
        let result =
            tokio::time::timeout(Duration::from_millis(100), demux.next_tagged(tag_a)).await;
        assert!(result.is_err(), "expected timeout, got {:?}", result);

        // Repeated cancellation: tag-A re-enters, finds pushback occupied,
        // immediately blocks. No additional frames are read.
        for _ in 0..3 {
            let result =
                tokio::time::timeout(Duration::from_millis(50), demux.next_tagged(tag_a)).await;
            assert!(result.is_err(), "expected timeout, got {:?}", result);
        }

        // Tag-B takes B0 from buffered[B].
        let b0 = demux.next_tagged(tag_b).await.unwrap().unwrap();
        assert_eq!(b0, Bytes::from_static(b"B0"), "first B frame was dropped");

        // Tag-A: pushback B1 drains to buffered[B], then reads A0 from wire.
        let a0 = demux.next_tagged(tag_a).await.unwrap().unwrap();
        assert_eq!(a0, Bytes::from_static(b"A0"));

        // Both at EOF.
        assert!(demux.next_tagged(tag_a).await.unwrap().is_none());
        assert!(demux.next_tagged(tag_b).await.unwrap().is_none());
    }
}

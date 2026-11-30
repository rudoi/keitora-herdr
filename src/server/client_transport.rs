// Modified by Keitora (keitora-herdr, a fork of herdr v0.9.5): byte stream handshake, a bounded per-client stream lane and direct stream input.
//! Blocking client socket transport for the headless server.
//!
//! This module owns the thin-client handshake, read loop, and writer loop.
//! It converts socket I/O into [`ServerEvent`] values consumed by
//! `HeadlessServer`.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{SendError, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use interprocess::local_socket::traits::Stream as _;
use interprocess::TryClone as _;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::ipc::LocalStream;
use crate::pane::stream::{StreamHistoryChunk, StreamLane, StreamLaneItem, StreamPushError};
use crate::protocol::endpoint::{
    EndpointClientHello, EndpointServerWelcome, ENDPOINT_HELLO_KIND, ENDPOINT_PROTOCOL_GENERATION,
    ENDPOINT_WELCOME_KIND,
};
use crate::protocol::{
    self, AttachScrollDirection, AttachScrollSource, ClientMessage, ClientPaneInputEvent,
    RenderEncoding, ServerMessage, MAX_CLIPBOARD_IMAGE_PAYLOAD, MAX_FRAME_SIZE,
    MAX_GRAPHICS_FRAME_SIZE, PROTOCOL_VERSION,
};

/// Minimum accepted attached client size.
///
/// Narrow observers must be allowed to drive narrow renders, otherwise the
/// server wraps pane content against a wider width and the client sees the
/// right edge clipped.
const MIN_CLIENT_COLS: u16 = 1;
const MIN_CLIENT_ROWS: u16 = 1;

/// How long to wait for a client handshake before closing the connection.
/// Set to 4 seconds (rather than 5) to guarantee the connection is closed
/// within the 5-second deadline, even with OS timer slack, thread scheduling,
/// and cleanup overhead.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(4);

#[cfg(unix)]
const OBSERVER_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum input payload size (bytes) for a single `ClientMessage::Input`.
const MAX_INPUT_PAYLOAD: usize = 1024 * 1024; // 1 MB
const MAX_CLIENT_SHELL_DIMENSION: u16 = 4096;
const MAX_CLIENT_SHELL_CELLS: u32 = 1_000_000;
const MAX_CLIENT_CELL_SIZE_PX: u32 = 4096;

fn client_shell_geometry_error(
    surface_size: crate::protocol::ClientSurfaceSize,
    cell_width_px: u32,
    cell_height_px: u32,
) -> Option<&'static str> {
    if surface_size.cols == 0 || surface_size.rows == 0 {
        return Some("client shell requires a non-empty pane surface");
    }
    if surface_size.cols > MAX_CLIENT_SHELL_DIMENSION
        || surface_size.rows > MAX_CLIENT_SHELL_DIMENSION
        || u32::from(surface_size.cols) * u32::from(surface_size.rows) > MAX_CLIENT_SHELL_CELLS
    {
        return Some("client shell pane surface exceeds the safe geometry limit");
    }
    if cell_width_px > MAX_CLIENT_CELL_SIZE_PX || cell_height_px > MAX_CLIENT_CELL_SIZE_PX {
        return Some("client shell cell pixel size exceeds the safe geometry limit");
    }
    None
}

#[derive(serde::Deserialize)]
struct EndpointRequestHead {
    id: String,
    method: String,
}

enum DecodedEndpointRequest {
    Dispatch(Box<crate::api::schema::Request>),
    Error {
        request_id: String,
        code: &'static str,
        message: String,
    },
}

fn write_endpoint_rejection(stream: &mut LocalStream, code: &str, message: impl Into<String>) {
    let welcome = EndpointServerWelcome::incompatible(code, message);
    let response = ServerMessage::EndpointControl {
        kind: ENDPOINT_WELCOME_KIND.into(),
        data: serde_json::to_string(&welcome).unwrap_or_else(|_| "{}".into()),
    };
    let _ = protocol::write_message(stream, &response);
}

fn decode_endpoint_request(request: &str) -> serde_json::Result<DecodedEndpointRequest> {
    let head = serde_json::from_str::<EndpointRequestHead>(request)?;
    if !crate::server::client_commands::supports_client_shell_method_name(&head.method) {
        return Ok(DecodedEndpointRequest::Error {
            request_id: head.id,
            code: "unsupported_method",
            message: format!("method {:?} is not available on this machine", head.method),
        });
    }
    Ok(
        match serde_json::from_str::<crate::api::schema::Request>(request) {
            Ok(request) => DecodedEndpointRequest::Dispatch(Box::new(request)),
            Err(error) => DecodedEndpointRequest::Error {
                request_id: head.id,
                code: "invalid_request",
                message: format!("invalid endpoint request: {error}"),
            },
        },
    )
}
/// Maximum structured input events accepted in one client message.
const MAX_INPUT_EVENT_BATCH: usize = 4096;

/// Budget of one client's stream lane, in queued bytes. A push past it drops
/// the lane and owes the client a fresh Snapshot.
pub(crate) const STREAM_LANE_MAX_BYTES: usize = 4 * 1024 * 1024;
/// A push extends the last queued byte item while that item is smaller than
/// this, so a burst of small PTY reads does not become many queue entries.
const STREAM_COALESCE_BYTES: usize = 16 * 1024;
/// Most bytes one `StreamBytes` frame carries: the writer merges contiguous
/// queued items up to this and splits a larger item.
const STREAM_FRAME_MAX_BYTES: usize = 64 * 1024;

/// Channels owned by the server side of a client writer thread.
#[derive(Clone, Debug)]
pub(crate) struct ClientWriter {
    /// Reliable control messages such as shutdown, notifications, and clipboard writes.
    pub(crate) control: ClientControlWriter,
    /// Droppable render messages. Capacity is one so slow clients cannot build lag.
    pub(crate) render: ClientRenderWriter,
    /// Ordered, bounded byte stream items for a byte stream client.
    pub(crate) stream: ClientStreamWriter,
}

impl ClientWriter {
    fn for_queue(queue: Arc<ClientWriterQueue>) -> Self {
        Self {
            control: ClientControlWriter::queue(queue.clone()),
            render: ClientRenderWriter::queue(queue.clone()),
            stream: ClientStreamWriter::queue(queue),
        }
    }

    /// Drops render-lane work that has not yet been claimed by the writer.
    pub(crate) fn discard_pending_render(&self) {
        self.render.queue.discard_pending_render();
    }

    #[cfg(all(test, unix))]
    pub(crate) fn test_paused() -> Self {
        Self::for_queue(ClientWriterQueue::new())
    }

    /// A writer with no writer thread and a stream lane of `stream_budget`
    /// bytes; `test_pop_writes` takes what the writer thread would write.
    #[cfg(test)]
    pub(crate) fn test_queued(stream_budget: usize) -> Self {
        Self::for_queue(ClientWriterQueue::with_stream_budget(stream_budget))
    }

    /// Runs `hook` as each subscribe Snapshot is queued on this writer's
    /// stream lane (see `ClientWriterQueue::on_snapshot` for its limits).
    #[cfg(test)]
    pub(crate) fn test_on_snapshot(&self, hook: impl Fn() + Send + 'static) {
        *self.control.queue.on_snapshot.lock().unwrap() = Some(SnapshotHook(Box::new(hook)));
    }

    /// Everything the writer thread would do next, in its order, without
    /// waiting: framed messages per lane and resync nudges.
    #[cfg(test)]
    pub(crate) fn test_pop_writes(&self) -> Vec<TestWrite> {
        let queue = &self.control.queue;
        let mut writes = Vec::new();
        loop {
            let item = {
                let mut state = queue.lock_state();
                queue.next_item(&mut state)
            };
            let Some(item) = item else {
                return writes;
            };
            writes.push(match item {
                ClientWriteItem::Control(data) => TestWrite::Control(data),
                ClientWriteItem::Render(data) => TestWrite::Render(data),
                ClientWriteItem::Stream(item) => {
                    TestWrite::Stream(frame_stream_item(item).expect("frame stream item"))
                }
                ClientWriteItem::StreamResyncNeeded => TestWrite::StreamResyncNeeded,
            });
        }
    }

    #[cfg(all(test, unix))]
    pub(crate) fn test_drain(&self) -> Vec<Vec<u8>> {
        let mut state = self.render.queue.lock_state();
        let mut frames = state.control.drain(..).collect::<Vec<_>>();
        frames.extend(state.ordered.drain(..));
        frames.extend(state.render.take());
        frames
    }

    #[cfg(test)]
    pub(crate) fn test_fill_render(&self, data: Vec<u8>) {
        self.render.try_send(data).unwrap();
    }

    #[cfg(test)]
    pub(crate) fn test_close(&self) {
        self.render.queue.close_writer();
    }

    #[cfg(test)]
    pub(crate) fn test_channel(
        control: std::sync::mpsc::Sender<Vec<u8>>,
        render: std::sync::mpsc::SyncSender<Vec<u8>>,
    ) -> Self {
        let queue = ClientWriterQueue::new();
        let drain = queue.clone();
        let mut writer = Self::for_queue(queue);
        writer.render.test_render = Some(render.clone());
        std::thread::spawn(move || {
            while let Some(item) = drain.recv() {
                let sent = match item {
                    ClientWriteItem::Control(data) => control.send(data).is_ok(),
                    ClientWriteItem::Render(data) => render.send(data).is_ok(),
                    // Stream frames are reliable, so they share the control channel.
                    ClientWriteItem::Stream(item) => frame_stream_item(item)
                        .map(|data| control.send(data).is_ok())
                        .unwrap_or(false),
                    ClientWriteItem::StreamResyncNeeded => true,
                };
                if !sent {
                    break;
                }
            }
            drain.close_writer();
        });
        writer
    }
}

#[derive(Debug)]
pub(crate) struct ClientControlWriter {
    queue: Arc<ClientWriterQueue>,
    #[cfg(test)]
    test_render: Option<std::sync::mpsc::SyncSender<Vec<u8>>>,
}

#[derive(Debug)]
pub(crate) struct ClientRenderWriter {
    queue: Arc<ClientWriterQueue>,
    #[cfg(test)]
    test_render: Option<std::sync::mpsc::SyncSender<Vec<u8>>>,
}

macro_rules! writer_handle {
    ($type:ty) => {
        impl Clone for $type {
            fn clone(&self) -> Self {
                self.queue.add_sender();
                Self {
                    queue: self.queue.clone(),
                    #[cfg(test)]
                    test_render: self.test_render.clone(),
                }
            }
        }
        impl Drop for $type {
            fn drop(&mut self) {
                self.queue.remove_sender();
            }
        }
    };
}
writer_handle!(ClientControlWriter);
writer_handle!(ClientRenderWriter);
writer_handle!(ClientStreamWriter);

/// What a test writer would have written; see `ClientWriter::test_pop_writes`.
#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TestWrite {
    Control(Vec<u8>),
    Render(Vec<u8>),
    Stream(Vec<u8>),
    StreamResyncNeeded,
}

/// Handle a pane's stream tee pushes one byte stream client's items through.
/// A push only takes that client's queue mutex: it never waits on the socket,
/// and a push that does not fit is refused rather than waited on.
#[derive(Debug)]
pub(crate) struct ClientStreamWriter {
    queue: Arc<ClientWriterQueue>,
    #[cfg(test)]
    test_render: Option<std::sync::mpsc::SyncSender<Vec<u8>>>,
}

impl ClientStreamWriter {
    fn queue(queue: Arc<ClientWriterQueue>) -> Self {
        queue.add_sender();
        Self {
            queue,
            #[cfg(test)]
            test_render: None,
        }
    }

    /// A lane with no writer thread and a budget of `budget` bytes.
    #[cfg(test)]
    pub(crate) fn test_with_budget(budget: usize) -> Self {
        Self::queue(ClientWriterQueue::with_stream_budget(budget))
    }

    /// What the writer thread would take next, without waiting.
    #[cfg(test)]
    fn test_next(&self) -> Option<ClientWriteItem> {
        let mut state = self.queue.lock_state();
        self.queue.next_item(&mut state)
    }
}

impl StreamLane for ClientStreamWriter {
    fn try_push(&self, item: StreamLaneItem) -> Result<(), StreamPushError> {
        self.queue.try_push_stream(item)
    }

    fn push_snapshot(
        &self,
        snapshot: crate::protocol::StreamSnapshot,
    ) -> Result<(), StreamPushError> {
        self.queue
            .push_stream_unbounded(StreamLaneItem::Snapshot(Box::new(snapshot)))
    }

    fn push_history_chunk(&self, chunk: StreamHistoryChunk) -> Result<(), StreamPushError> {
        self.queue
            .push_stream_unbounded(StreamLaneItem::HistoryChunk(chunk))
    }

    fn reset_with_snapshot(
        &self,
        snapshot: crate::protocol::StreamSnapshot,
    ) -> Result<(), StreamPushError> {
        self.queue.reset_stream_with_snapshot(snapshot)
    }

    fn mark_overflowed(&self) {
        self.queue.mark_stream_overflowed();
    }
}

impl ClientControlWriter {
    fn queue(queue: Arc<ClientWriterQueue>) -> Self {
        queue.add_sender();
        Self {
            queue,
            #[cfg(test)]
            test_render: None,
        }
    }

    pub(crate) fn send(&self, data: Vec<u8>) -> Result<(), SendError<Vec<u8>>> {
        self.queue.send_control(data)
    }
}

impl ClientRenderWriter {
    fn queue(queue: Arc<ClientWriterQueue>) -> Self {
        queue.add_sender();
        Self {
            queue,
            #[cfg(test)]
            test_render: None,
        }
    }

    pub(crate) fn try_send(&self, data: Vec<u8>) -> Result<(), TrySendError<Vec<u8>>> {
        #[cfg(test)]
        if let Some(sender) = &self.test_render {
            return sender.try_send(data);
        }
        self.queue.try_send_render(data)
    }

    pub(crate) fn send_ordered(&self, data: Vec<u8>) -> Result<(), TrySendError<Vec<u8>>> {
        self.queue.send_ordered(data)
    }
}

#[derive(Debug)]
struct ClientWriterQueue {
    state: Mutex<ClientWriterQueueState>,
    ready: Condvar,
    /// Runs as each subscribe Snapshot is queued (not a resync's), outside the
    /// queue lock but under the pane's core lock: what a client's reader thread
    /// may do the moment its Snapshot is on the way. It must not read the
    /// pane's terminal (a bracketed paste does), or it deadlocks.
    #[cfg(test)]
    on_snapshot: Mutex<Option<SnapshotHook>>,
}

#[cfg(test)]
struct SnapshotHook(Box<dyn Fn() + Send>);

#[cfg(test)]
impl std::fmt::Debug for SnapshotHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SnapshotHook")
    }
}

#[derive(Debug, Default)]
struct ClientWriterQueueState {
    control: VecDeque<Vec<u8>>,
    ordered: VecDeque<Vec<u8>>,
    render: Option<Vec<u8>>,
    /// Byte stream items in stream order.
    stream: VecDeque<StreamLaneItem>,
    /// Budget bytes of everything in `stream`.
    stream_bytes: usize,
    stream_budget: usize,
    /// The lane dropped its queue and refuses pushes until a Snapshot resets it.
    stream_overflowed: bool,
    /// The writer already asked the main loop for that Snapshot.
    stream_resync_requested: bool,
    senders: usize,
    writer_alive: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum ClientWriteItem {
    Control(Vec<u8>),
    Render(Vec<u8>),
    Stream(StreamLaneItem),
    /// The stream lane overflowed and has drained: the client needs a Snapshot.
    StreamResyncNeeded,
}

impl ClientWriterQueue {
    fn new() -> Arc<Self> {
        Self::with_stream_budget(STREAM_LANE_MAX_BYTES)
    }

    fn with_stream_budget(stream_budget: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ClientWriterQueueState {
                writer_alive: true,
                stream_budget,
                ..ClientWriterQueueState::default()
            }),
            ready: Condvar::new(),
            #[cfg(test)]
            on_snapshot: Mutex::new(None),
        })
    }

    /// Queues a byte or event item within the lane budget. A byte item that
    /// continues a small queued byte item extends it instead.
    fn try_push_stream(&self, item: StreamLaneItem) -> Result<(), StreamPushError> {
        let mut state = self.lock_state();
        if !state.writer_alive {
            return Err(StreamPushError::Disconnected);
        }
        let size = item.budget_bytes();
        if state.stream_overflowed || state.stream_bytes + size > state.stream_budget {
            return Err(StreamPushError::Full);
        }
        state.stream_bytes += size;
        let item = match (state.stream.back_mut(), item) {
            (
                Some(StreamLaneItem::Bytes {
                    offset: last_offset,
                    bytes: last,
                }),
                StreamLaneItem::Bytes { offset, bytes },
            ) if *last_offset + last.len() as u64 == offset
                && last.len() < STREAM_COALESCE_BYTES =>
            {
                let mut merged = Vec::with_capacity(last.len() + bytes.len());
                merged.extend_from_slice(last);
                merged.extend_from_slice(&bytes);
                *last = bytes::Bytes::from(merged);
                None
            }
            (_, item) => Some(item),
        };
        if let Some(item) = item {
            state.stream.push_back(item);
        }
        self.ready.notify_one();
        Ok(())
    }

    /// Queues a Snapshot or history chunk whatever the budget.
    fn push_stream_unbounded(&self, item: StreamLaneItem) -> Result<(), StreamPushError> {
        #[cfg(test)]
        let snapshot = matches!(item, StreamLaneItem::Snapshot(_));
        let mut state = self.lock_state();
        if !state.writer_alive {
            return Err(StreamPushError::Disconnected);
        }
        state.stream_bytes += item.budget_bytes();
        state.stream.push_back(item);
        self.ready.notify_one();
        drop(state);
        #[cfg(test)]
        if snapshot {
            self.run_snapshot_hook();
        }
        Ok(())
    }

    #[cfg(test)]
    fn run_snapshot_hook(&self) {
        if let Some(SnapshotHook(hook)) = &*self.on_snapshot.lock().unwrap() {
            hook();
        }
    }

    fn mark_stream_overflowed(&self) {
        let mut state = self.lock_state();
        state.stream.clear();
        state.stream_bytes = 0;
        state.stream_overflowed = true;
        self.ready.notify_one();
    }

    fn reset_stream_with_snapshot(
        &self,
        snapshot: crate::protocol::StreamSnapshot,
    ) -> Result<(), StreamPushError> {
        let mut state = self.lock_state();
        if !state.writer_alive {
            return Err(StreamPushError::Disconnected);
        }
        let item = StreamLaneItem::Snapshot(Box::new(snapshot));
        state.stream.clear();
        state.stream_overflowed = false;
        state.stream_resync_requested = false;
        state.stream_bytes = item.budget_bytes();
        state.stream.push_back(item);
        self.ready.notify_one();
        Ok(())
    }

    /// Takes the next stream item. Contiguous byte items are merged into one
    /// of at most `STREAM_FRAME_MAX_BYTES` and a larger one is split, so a
    /// burst goes out as few frames.
    fn pop_stream(state: &mut ClientWriterQueueState) -> Option<StreamLaneItem> {
        let item = state.stream.pop_front()?;
        let StreamLaneItem::Bytes { offset, bytes } = item else {
            state.stream_bytes = state.stream_bytes.saturating_sub(item.budget_bytes());
            return Some(item);
        };
        if bytes.len() > STREAM_FRAME_MAX_BYTES {
            let head = bytes.slice(..STREAM_FRAME_MAX_BYTES);
            state.stream.push_front(StreamLaneItem::Bytes {
                offset: offset + STREAM_FRAME_MAX_BYTES as u64,
                bytes: bytes.slice(STREAM_FRAME_MAX_BYTES..),
            });
            state.stream_bytes = state.stream_bytes.saturating_sub(head.len());
            return Some(StreamLaneItem::Bytes {
                offset,
                bytes: head,
            });
        }
        let mut merged: Option<Vec<u8>> = None;
        let mut len = bytes.len();
        while let Some(StreamLaneItem::Bytes {
            offset: next_offset,
            bytes: next,
        }) = state.stream.front()
        {
            if *next_offset != offset + len as u64 || len + next.len() > STREAM_FRAME_MAX_BYTES {
                break;
            }
            let buffer = merged.get_or_insert_with(|| {
                let mut buffer = Vec::with_capacity(STREAM_FRAME_MAX_BYTES);
                buffer.extend_from_slice(&bytes);
                buffer
            });
            buffer.extend_from_slice(next);
            len += next.len();
            state.stream.pop_front();
        }
        state.stream_bytes = state.stream_bytes.saturating_sub(len);
        Some(StreamLaneItem::Bytes {
            offset,
            bytes: merged.map_or(bytes, bytes::Bytes::from),
        })
    }

    fn add_sender(&self) {
        let mut state = self.lock_state();
        state.senders = state.senders.saturating_add(1);
    }

    fn remove_sender(&self) {
        let mut state = self.lock_state();
        state.senders = state.senders.saturating_sub(1);
        self.ready.notify_one();
    }

    fn send_control(&self, data: Vec<u8>) -> Result<(), SendError<Vec<u8>>> {
        let mut state = self.lock_state();
        if !state.writer_alive {
            return Err(SendError(data));
        }
        state.control.push_back(data);
        self.ready.notify_one();
        Ok(())
    }

    fn try_send_render(&self, data: Vec<u8>) -> Result<(), TrySendError<Vec<u8>>> {
        let mut state = self.lock_state();
        if !state.writer_alive {
            return Err(TrySendError::Disconnected(data));
        }
        if state.render.is_some() {
            return Err(TrySendError::Full(data));
        }
        state.render = Some(data);
        self.ready.notify_one();
        Ok(())
    }

    fn discard_pending_render(&self) {
        let mut state = self.lock_state();
        state.render = None;
        state.ordered.clear();
        self.ready.notify_all();
    }

    fn send_ordered(&self, data: Vec<u8>) -> Result<(), TrySendError<Vec<u8>>> {
        let mut state = self.lock_state();
        if !state.writer_alive {
            return Err(TrySendError::Disconnected(data));
        }
        if !state.ordered.is_empty() {
            return Err(TrySendError::Full(data));
        }
        if let Some(older) = state.render.take() {
            state.ordered.push_back(older);
        }
        state.ordered.push_back(data);
        self.ready.notify_one();
        Ok(())
    }

    /// The next item to write, by priority: control, ordered render, stream,
    /// a resync nudge once an overflowed stream lane has drained, then the
    /// render slot.
    fn next_item(&self, state: &mut ClientWriterQueueState) -> Option<ClientWriteItem> {
        if let Some(data) = state.control.pop_front() {
            return Some(ClientWriteItem::Control(data));
        }
        if let Some(data) = state.ordered.pop_front() {
            self.ready.notify_one();
            return Some(ClientWriteItem::Render(data));
        }
        if let Some(item) = Self::pop_stream(state) {
            return Some(ClientWriteItem::Stream(item));
        }
        if state.stream_overflowed && !state.stream_resync_requested {
            state.stream_resync_requested = true;
            return Some(ClientWriteItem::StreamResyncNeeded);
        }
        if let Some(data) = state.render.take() {
            return Some(ClientWriteItem::Render(data));
        }
        None
    }

    fn recv(&self) -> Option<ClientWriteItem> {
        let mut state = self.lock_state();
        loop {
            if let Some(item) = self.next_item(&mut state) {
                return Some(item);
            }
            if state.senders == 0 {
                return None;
            }
            state = self
                .ready
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn close_writer(&self) {
        let mut state = self.lock_state();
        state.writer_alive = false;
        state.render = None;
        state.ordered.clear();
        state.stream.clear();
        state.stream_bytes = 0;
        self.ready.notify_all();
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, ClientWriterQueueState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Internal event sent from client transport threads to the main event loop.
#[derive(Debug)]
pub(crate) enum ServerEvent {
    /// A new client completed the handshake.
    ClientConnected {
        client_id: u64,
        cols: u16,
        rows: u16,
        cell_width_px: u32,
        cell_height_px: u32,
        pixel_mouse: bool,
        writer: ClientWriter,
    },
    /// A client-owned shell completed its dedicated handshake.
    ClientShellConnected {
        client_id: u64,
        surface_cols: u16,
        surface_rows: u16,
        cell_width_px: u32,
        cell_height_px: u32,
        pixel_mouse: bool,
        direct_graphics: bool,
        endpoint_keybindings: bool,
        mouse_capture: bool,
        surface_active: bool,
        surface_reuse: bool,
        surface_delta: bool,
        surface_scroll: bool,
        writer: ClientWriter,
    },
    /// A client sent an input message.
    ClientInput { client_id: u64, data: Vec<u8> },
    /// A client reported the one armed Kitty regular-file response.
    GraphicsTransmissionResult {
        client_id: u64,
        transfer_id: u64,
        image_id: u32,
        success: bool,
    },
    GraphicsTransmissionStarted {
        client_id: u64,
        transfer_id: u64,
        image_id: u32,
    },
    /// A fully decoded interactive paste exceeded the text-input limit.
    ClientPasteRejected {
        client_id: u64,
        size: usize,
        max: usize,
    },
    /// A client sent local clipboard image bytes to paste into a remote pane.
    ClientClipboardImage {
        client_id: u64,
        target: crate::protocol::ClientClipboardImageTarget,
        extension: String,
        data: Vec<u8>,
    },
    /// A client requested direct attach to one terminal.
    ClientAttachTerminal {
        client_id: u64,
        terminal_id: String,
        takeover: bool,
    },
    /// A client requested read-only observation of one terminal.
    ClientObserveTerminal { client_id: u64, target: String },
    /// A client requested writable control of one terminal.
    ClientControlTerminal {
        client_id: u64,
        target: String,
        takeover: bool,
    },
    /// A direct terminal attach client requested scrollback movement.
    ClientAttachScroll {
        client_id: u64,
        source: AttachScrollSource,
        direction: AttachScrollDirection,
        lines: u16,
        column: Option<u16>,
        row: Option<u16>,
        modifiers: u8,
    },
    /// A direct terminal attach client delivered one structured mouse event.
    ClientAttachMouse {
        client_id: u64,
        kind: crate::protocol::ClientMouseKind,
        position: crate::protocol::ClientMousePosition,
        geometry: Option<crate::protocol::ClientMouseGeometry>,
        modifiers: u8,
        lines: u16,
    },
    /// A client sent a resize message.
    ClientResize {
        client_id: u64,
        cols: u16,
        rows: u16,
        cell_width_px: u32,
        cell_height_px: u32,
        pixel_mouse: bool,
    },
    /// A client-owned shell recomputed its pane viewport.
    ClientShellResize {
        client_id: u64,
        surface_cols: u16,
        surface_rows: u16,
        cell_width_px: u32,
        cell_height_px: u32,
        pixel_mouse: bool,
    },
    /// A client-owned shell delivered semantic input to one stable pane target.
    ClientShellPaneInput {
        client_id: u64,
        pane_id: String,
        events: Vec<ClientPaneInputEvent>,
    },
    /// A client-owned shell delivered semantic input to its active popup terminal.
    ClientShellPopupInput {
        client_id: u64,
        terminal_id: String,
        events: Vec<ClientPaneInputEvent>,
    },
    /// A client-owned shell published one host terminal theme observation.
    ClientShellHostTheme {
        client_id: u64,
        update: crate::protocol::ClientHostThemeUpdate,
    },
    /// A client-owned shell reported whether its outer terminal has focus.
    ClientShellFocus { client_id: u64, focused: bool },
    /// A client-owned shell updated its local mouse-capture preference.
    ClientShellMouseCapture { client_id: u64, enabled: bool },
    /// The committed shell asks the server to replay presentation effects before input resumes.
    ClientShellPresentationSync { client_id: u64, token: String },
    /// A client-owned shell invoked one endpoint operation through this connection.
    ClientShellEndpointRequest {
        client_id: u64,
        boot_id: String,
        request: Box<crate::api::schema::Request>,
    },
    /// A well-framed endpoint request could not be dispatched by this server.
    ClientShellEndpointRequestError {
        client_id: u64,
        boot_id: String,
        request_id: String,
        code: &'static str,
        message: String,
    },
    /// One chunk of a deferred endpoint operation's final response is ready.
    ClientShellEndpointResponseChunkReady {
        client_id: u64,
        boot_id: String,
        request_id: String,
        final_chunk: bool,
        data: Vec<u8>,
    },
    /// A client detached gracefully.
    ClientDetach { client_id: u64 },
    /// A client connection was lost.
    ClientDisconnected { client_id: u64 },
    /// A client writer drained its render slot and can accept another render.
    ClientWriterDrained { client_id: u64 },
    /// Ctrl+C or external shutdown signal received.
    QuitSignal,
    /// A byte stream client completed its handshake and asks to control `target`.
    ClientStreamConnected {
        client_id: u64,
        target: String,
        takeover: bool,
        cols: u16,
        rows: u16,
        cell_width_px: u32,
        cell_height_px: u32,
        /// History window, already clamped to `STREAM_HISTORY_ROWS_MAX`.
        history_rows: u16,
        writer: ClientWriter,
        input: StreamInputSlot,
    },
    /// A byte stream client needs a fresh snapshot.
    StreamResync {
        client_id: u64,
        /// New history window, clamped; 0 keeps the current one.
        history_rows: u16,
    },
    /// A byte stream client asked for the history rows above `before_row`.
    StreamHistory {
        client_id: u64,
        before_row: u64,
        rows: u16,
    },
}

/// Receiver of a byte stream client's input once the client controls a pane.
pub(crate) trait StreamInputSink: Send {
    fn send(&self, data: Vec<u8>);
}

impl StreamInputSink for crate::pane::StreamInput {
    fn send(&self, data: Vec<u8>) {
        crate::pane::StreamInput::send(self, data);
    }
}

/// Slot through which a byte stream client's read loop hands input straight to
/// its pane, bypassing the main loop. It is empty until the client is
/// registered and again after it is removed or taken over; input that arrives
/// while it is empty is dropped.
#[derive(Clone, Default)]
pub(crate) struct StreamInputSlot {
    inner: Arc<Mutex<Option<Box<dyn StreamInputSink>>>>,
}

impl std::fmt::Debug for StreamInputSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamInputSlot")
            .field("set", &self.lock().is_some())
            .finish()
    }
}

impl StreamInputSlot {
    /// Routes later input to `sink`.
    pub(crate) fn set(&self, sink: Box<dyn StreamInputSink>) {
        *self.lock() = Some(sink);
    }

    /// Stops routing input. Once this returns, no further input reaches the
    /// pane through this slot.
    pub(crate) fn clear(&self) {
        *self.lock() = None;
    }

    #[cfg(test)]
    pub(crate) fn is_set(&self) -> bool {
        self.lock().is_some()
    }

    /// Delivers `data`; returns `false` if the slot was empty and it was dropped.
    pub(crate) fn send(&self, data: Vec<u8>) -> bool {
        match self.lock().as_ref() {
            Some(sink) => {
                sink.send(data);
                true
            }
            None => false,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Box<dyn StreamInputSink>>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// What the first message of a connection asked for.
enum HelloKind {
    Terminal {
        pixel_mouse: bool,
    },
    Shell {
        pixel_mouse: bool,
        direct_graphics: bool,
        endpoint_keybindings: bool,
        mouse_capture: bool,
        surface_active: bool,
        surface_reuse: bool,
        surface_delta: bool,
        surface_scroll: bool,
    },
    Stream {
        target: String,
        takeover: bool,
        history_rows: u16,
    },
}

/// Clamp client-reported terminal dimensions to a minimum viable size.
pub(crate) fn clamp_terminal_size(cols: u16, rows: u16) -> (u16, u16) {
    let clamped_cols = cols.max(MIN_CLIENT_COLS);
    let clamped_rows = rows.max(MIN_CLIENT_ROWS);
    (clamped_cols, clamped_rows)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InputEventLimit {
    WithinLimits,
    TooManyEvents,
    PasteTooLarge { size: usize },
    InputPayloadTooLarge { size: usize },
}

fn pane_input_event_limit(events: &[ClientPaneInputEvent]) -> InputEventLimit {
    let mut expanded_events = 0usize;
    let mut paste_bytes = 0usize;
    let mut input_bytes = 0usize;
    for event in events {
        expanded_events = expanded_events.saturating_add(match event {
            ClientPaneInputEvent::Key { repeat_count, .. } => usize::from((*repeat_count).max(1)),
            ClientPaneInputEvent::Mouse {
                kind:
                    crate::protocol::ClientMouseKind::ScrollUp
                    | crate::protocol::ClientMouseKind::ScrollDown,
                lines,
                ..
            } => usize::from((*lines).max(1)),
            ClientPaneInputEvent::TextCommit(_)
            | ClientPaneInputEvent::Mouse { .. }
            | ClientPaneInputEvent::Paste(_) => 1,
        });
        match event {
            ClientPaneInputEvent::Key {
                repeat_count,
                generated_text,
                ..
            } => {
                if let Some(text) = generated_text {
                    input_bytes = input_bytes.saturating_add(
                        text.len()
                            .saturating_mul(usize::from((*repeat_count).max(1))),
                    );
                }
            }
            ClientPaneInputEvent::TextCommit(text) => {
                input_bytes = input_bytes.saturating_add(text.len());
            }
            ClientPaneInputEvent::Mouse { .. } => {}
            ClientPaneInputEvent::Paste(text) => {
                paste_bytes = paste_bytes.saturating_add(text.len());
            }
        }
    }

    classify_input_event_size(expanded_events, paste_bytes, input_bytes)
}

fn classify_input_event_size(
    expanded_events: usize,
    paste_bytes: usize,
    input_bytes: usize,
) -> InputEventLimit {
    if expanded_events > MAX_INPUT_EVENT_BATCH {
        return InputEventLimit::TooManyEvents;
    }

    let payload_bytes = paste_bytes.saturating_add(input_bytes);
    if payload_bytes <= MAX_INPUT_PAYLOAD {
        InputEventLimit::WithinLimits
    } else if input_bytes == 0 {
        InputEventLimit::PasteTooLarge {
            size: payload_bytes,
        }
    } else {
        InputEventLimit::InputPayloadTooLarge {
            size: payload_bytes,
        }
    }
}

#[cfg(windows)]
fn set_client_recv_timeout(
    stream: &LocalStream,
    timeout: Option<Duration>,
    context: &'static str,
    client_id: u64,
) -> io::Result<()> {
    match stream.set_recv_timeout(timeout) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::Unsupported => {
            debug!(client_id, err = %err, context, "client socket receive timeout unavailable");
            Ok(())
        }
        Err(err) => Err(err),
    }
}

#[cfg(not(windows))]
fn set_client_recv_timeout(
    stream: &LocalStream,
    timeout: Option<Duration>,
    _context: &'static str,
    _client_id: u64,
) -> io::Result<()> {
    stream.set_recv_timeout(timeout)
}

/// Handles the client handshake on a blocking thread.
///
/// Reads the `TerminalHello`, `TerminalStreamHello` or endpoint hello message, validates the
/// version, sends `Welcome`, and then enters a read loop forwarding messages to the server event
/// channel.
pub(crate) fn handle_client_handshake(
    mut stream: LocalStream,
    client_id: u64,
    server_event_tx: &mpsc::Sender<ServerEvent>,
    should_quit: &Arc<AtomicBool>,
) -> io::Result<()> {
    if should_quit.load(Ordering::Acquire) {
        return Ok(());
    }

    // Reset to blocking mode — the accept loop sets nonblocking but
    // the handshake thread needs blocking I/O for read_message/write_message.
    stream.set_nonblocking(false)?;

    set_client_recv_timeout(
        &stream,
        Some(HANDSHAKE_TIMEOUT),
        "client handshake read timeout unavailable",
        client_id,
    )?;

    // Read the handshake message.
    let hello: ClientMessage = match protocol::read_message(&mut stream, MAX_FRAME_SIZE) {
        Ok(msg) => msg,
        Err(protocol::FramingError::UnexpectedEof) => {
            debug!(client_id, "client disconnected before handshake");
            return Ok(());
        }
        Err(protocol::FramingError::Oversized { claimed, max }) => {
            warn!(client_id, claimed, max, "oversized handshake from client");
            return Ok(());
        }
        Err(err) => {
            debug!(client_id, err = %err, "failed to read client hello");
            return Ok(());
        }
    };

    let (client_cols, client_rows, cell_width_px, cell_height_px, hello_kind) = match hello {
        ClientMessage::TerminalHello {
            version,
            cols,
            rows,
            cell_width_px,
            cell_height_px,
            pixel_mouse,
        } => {
            if let protocol::VersionCheck::Incompatible(reason) =
                protocol::check_client_version(version)
            {
                let welcome = ServerMessage::Welcome {
                    version: PROTOCOL_VERSION,
                    encoding: RenderEncoding::TerminalAnsi,
                    error: Some(reason),
                };
                let _ = protocol::write_message(&mut stream, &welcome);
                return Ok(());
            }
            let (cols, rows) = clamp_terminal_size(cols, rows);
            (
                cols,
                rows,
                cell_width_px,
                cell_height_px,
                HelloKind::Terminal { pixel_mouse },
            )
        }
        ClientMessage::TerminalStreamHello {
            version,
            target,
            takeover,
            cols,
            rows,
            cell_width_px,
            cell_height_px,
            history_rows,
        } => {
            if let protocol::VersionCheck::Incompatible(reason) =
                protocol::check_client_version(version)
            {
                let welcome = ServerMessage::Welcome {
                    version: PROTOCOL_VERSION,
                    encoding: RenderEncoding::ByteStream,
                    error: Some(reason),
                };
                let _ = protocol::write_message(&mut stream, &welcome);
                return Ok(());
            }
            let (cols, rows) = clamp_terminal_size(cols, rows);
            (
                cols,
                rows,
                cell_width_px,
                cell_height_px,
                HelloKind::Stream {
                    target,
                    takeover,
                    history_rows: protocol::clamp_stream_history_rows(history_rows),
                },
            )
        }
        ClientMessage::EndpointControl { kind, data } if kind == ENDPOINT_HELLO_KIND => {
            let hello: EndpointClientHello = match serde_json::from_str(&data) {
                Ok(hello) => hello,
                Err(error) => {
                    write_endpoint_rejection(
                        &mut stream,
                        "invalid_hello",
                        format!("invalid endpoint hello: {error}"),
                    );
                    return Ok(());
                }
            };
            let incompatibility = if hello.generation != ENDPOINT_PROTOCOL_GENERATION {
                Some((
                    "unsupported_generation",
                    format!(
                        "endpoint generation {} is unsupported; this server supports generation {ENDPOINT_PROTOCOL_GENERATION}",
                        hello.generation
                    ),
                ))
            } else if !hello.supports_required_codecs() {
                Some((
                    "no_common_core",
                    "client and server have no compatible endpoint core codecs".to_owned(),
                ))
            } else {
                client_shell_geometry_error(
                    hello.surface_size,
                    hello.cell_width_px,
                    hello.cell_height_px,
                )
                .map(|reason| ("invalid_surface", reason.to_owned()))
            };
            if let Some((code, reason)) = incompatibility {
                write_endpoint_rejection(&mut stream, code, reason);
                return Ok(());
            }
            (
                hello.surface_size.cols,
                hello.surface_size.rows,
                hello.cell_width_px,
                hello.cell_height_px,
                HelloKind::Shell {
                    pixel_mouse: hello.pixel_mouse,
                    direct_graphics: hello.direct_graphics,
                    endpoint_keybindings: hello.endpoint_keybindings,
                    mouse_capture: hello.mouse_capture,
                    surface_active: hello.surface_active,
                    surface_reuse: hello.surface_reuse,
                    surface_delta: hello.surface_delta,
                    surface_scroll: hello.surface_scroll,
                },
            )
        }
        ClientMessage::ClientShellHello { .. } => {
            let welcome = ServerMessage::Welcome {
                version: PROTOCOL_VERSION,
                encoding: RenderEncoding::SemanticFrame,
                error: Some(
                    "this client predates the stable endpoint protocol; upgrade the Herdr client"
                        .to_owned(),
                ),
            };
            let _ = protocol::write_message(&mut stream, &welcome);
            return Ok(());
        }
        _ => {
            debug!(client_id, "first message was not a handshake, closing");
            let welcome = ServerMessage::Welcome {
                version: PROTOCOL_VERSION,
                encoding: RenderEncoding::SemanticFrame,
                error: Some(
                    "expected TerminalHello or ClientShellHello as first message".to_owned(),
                ),
            };
            let _ = protocol::write_message(&mut stream, &welcome);
            return Ok(());
        }
    };

    if should_quit.load(Ordering::Acquire) {
        return Ok(());
    }

    // Send the negotiated welcome. Endpoint compatibility is independent from
    // the same-install protocol used by direct terminal clients.
    let render_encoding = match hello_kind {
        HelloKind::Terminal { .. } => RenderEncoding::TerminalAnsi,
        HelloKind::Shell { .. } => RenderEncoding::SemanticFrame,
        HelloKind::Stream { .. } => RenderEncoding::ByteStream,
    };
    let welcome = if matches!(hello_kind, HelloKind::Shell { .. }) {
        let welcome = EndpointServerWelcome::compatible(
            crate::server::client_commands::supported_client_shell_method_names()
                .iter()
                .map(|method| (*method).to_owned())
                .collect(),
        );
        ServerMessage::EndpointControl {
            kind: ENDPOINT_WELCOME_KIND.into(),
            data: serde_json::to_string(&welcome).map_err(io::Error::other)?,
        }
    } else {
        ServerMessage::Welcome {
            version: PROTOCOL_VERSION,
            encoding: render_encoding,
            error: None,
        }
    };
    protocol::write_message(&mut stream, &welcome).map_err(|e| io::Error::other(e.to_string()))?;

    set_client_recv_timeout(
        &stream,
        None,
        "failed to clear client handshake read timeout",
        client_id,
    )?;

    // Create separate channels for reliable control messages and droppable renders.
    let writer_queue = ClientWriterQueue::new();
    let writer = ClientWriter::for_queue(writer_queue.clone());

    // Spawn a writer thread that forwards messages from the channels to the stream.
    let write_stream = stream.try_clone()?;
    let writer_event_tx = server_event_tx.clone();
    crate::thread_spawn::spawn_named("herdr-client-writer", move || {
        client_writer_loop(write_stream, client_id, writer_queue, writer_event_tx);
    })?;

    if should_quit.load(Ordering::Acquire) {
        send_shutdown_to_unregistered_client(&writer);
        return Ok(());
    }

    // Notify the main loop about the new client.
    let endpoint_control_writer =
        matches!(hello_kind, HelloKind::Shell { .. }).then(|| writer.control.clone());
    let mut stream_input = None;
    let connected = match hello_kind {
        HelloKind::Shell {
            pixel_mouse,
            direct_graphics,
            endpoint_keybindings,
            mouse_capture,
            surface_active,
            surface_reuse,
            surface_delta,
            surface_scroll,
        } => ServerEvent::ClientShellConnected {
            client_id,
            surface_cols: client_cols,
            surface_rows: client_rows,
            cell_width_px,
            cell_height_px,
            pixel_mouse,
            direct_graphics,
            endpoint_keybindings,
            mouse_capture,
            surface_active,
            surface_reuse,
            surface_delta,
            surface_scroll,
            writer,
        },
        HelloKind::Terminal { pixel_mouse } => ServerEvent::ClientConnected {
            client_id,
            cols: client_cols,
            rows: client_rows,
            cell_width_px,
            cell_height_px,
            pixel_mouse,
            writer,
        },
        HelloKind::Stream {
            target,
            takeover,
            history_rows,
        } => {
            let input = StreamInputSlot::default();
            stream_input = Some(input.clone());
            ServerEvent::ClientStreamConnected {
                client_id,
                target,
                takeover,
                cols: client_cols,
                rows: client_rows,
                cell_width_px,
                cell_height_px,
                history_rows,
                writer,
                input,
            }
        }
    };
    if let Err(err) = server_event_tx.blocking_send(connected) {
        match err.0 {
            ServerEvent::ClientConnected { writer, .. }
            | ServerEvent::ClientShellConnected { writer, .. }
            | ServerEvent::ClientStreamConnected { writer, .. } => {
                send_shutdown_to_unregistered_client(&writer);
            }
            _ => {}
        }
    }

    // Enter read loop — read client messages and forward to main loop.
    client_read_loop_with_endpoint_controls(
        stream,
        client_id,
        server_event_tx,
        should_quit,
        endpoint_control_writer.as_ref(),
        stream_input.as_ref(),
    )
}

fn send_shutdown_to_unregistered_client(writer: &ClientWriter) {
    let mut framed = Vec::new();
    if protocol::write_message(
        &mut framed,
        &ServerMessage::ServerShutdown {
            reason: Some("server is shutting down".to_owned()),
        },
    )
    .is_ok()
    {
        let _ = writer.control.send(framed);
    }
}

/// The client writer loop — prioritizes control messages over render frames.
fn client_writer_loop(
    mut stream: LocalStream,
    client_id: u64,
    writer_queue: Arc<ClientWriterQueue>,
    server_event_tx: mpsc::Sender<ServerEvent>,
) {
    while let Some(item) = writer_queue.recv() {
        let written = match item {
            ClientWriteItem::Control(data) => write_framed_bytes(&mut stream, &data),
            ClientWriteItem::Render(data) => {
                let _ =
                    server_event_tx.blocking_send(ServerEvent::ClientWriterDrained { client_id });
                let written = write_framed_bytes(&mut stream, &data);
                crate::perf_flags::trace(
                    "frame_written",
                    crate::perf_flags::TraceId::Client(client_id),
                    data.len() as u64,
                );
                written
            }
            ClientWriteItem::Stream(item) => match frame_stream_item(item) {
                Ok(data) => {
                    let written = write_framed_bytes(&mut stream, &data);
                    crate::perf_flags::trace(
                        "stream_written",
                        crate::perf_flags::TraceId::Client(client_id),
                        data.len() as u64,
                    );
                    written
                }
                Err(err) => {
                    warn!(client_id, err = %err, "failed to frame stream item, closing");
                    false
                }
            },
            ClientWriteItem::StreamResyncNeeded => {
                // The main loop owns the pane, so it builds the Snapshot; this
                // thread may block on the event channel.
                let _ = server_event_tx.blocking_send(ServerEvent::StreamResync {
                    client_id,
                    history_rows: 0,
                });
                true
            }
        };
        if !written {
            let _ = server_event_tx.blocking_send(ServerEvent::ClientDisconnected { client_id });
            break;
        }
    }
    writer_queue.close_writer();
    debug!("client writer thread exiting");
}

/// Frames one stream lane item as its wire message.
fn frame_stream_item(item: StreamLaneItem) -> Result<Vec<u8>, protocol::FramingError> {
    let message = match item {
        StreamLaneItem::Snapshot(snapshot) => ServerMessage::StreamSnapshot(snapshot),
        StreamLaneItem::Bytes { offset, bytes } => ServerMessage::StreamBytes {
            offset,
            bytes: bytes.to_vec(),
        },
        StreamLaneItem::Event { offset, event } => ServerMessage::StreamEvent { offset, event },
        StreamLaneItem::HistoryChunk(chunk) => ServerMessage::StreamHistoryChunk {
            before_row: chunk.before_row,
            first_row: chunk.first_row,
            oldest_row: chunk.oldest_row,
            history_epoch: chunk.history_epoch,
            rows: chunk.rows,
            ansi: chunk.ansi,
        },
    };
    let mut framed = Vec::new();
    protocol::write_message(&mut framed, &message)?;
    Ok(framed)
}

fn write_framed_bytes(stream: &mut LocalStream, data: &[u8]) -> bool {
    #[cfg(unix)]
    let result = crate::platform::write_client_stream(stream, data);
    #[cfg(windows)]
    let result = stream.write_all(data);
    if let Err(err) = result {
        debug!(err = %err, "client write failed, closing writer");
        return false;
    }
    if let Err(err) = stream.flush() {
        debug!(err = %err, "client flush failed, closing writer");
        return false;
    }
    true
}

/// The client read loop — reads messages from the client and forwards to the server event channel.
#[cfg(test)]
fn client_read_loop(
    stream: LocalStream,
    client_id: u64,
    server_event_tx: &mpsc::Sender<ServerEvent>,
    should_quit: &Arc<AtomicBool>,
) -> io::Result<()> {
    client_read_loop_with_endpoint_controls(
        stream,
        client_id,
        server_event_tx,
        should_quit,
        None,
        None,
    )
}

/// `stream_input` is set for a byte stream client: its input goes to the slot
/// instead of the main loop.
fn client_read_loop_with_endpoint_controls(
    mut stream: LocalStream,
    client_id: u64,
    server_event_tx: &mpsc::Sender<ServerEvent>,
    should_quit: &Arc<AtomicBool>,
    endpoint_control_writer: Option<&ClientControlWriter>,
    stream_input: Option<&StreamInputSlot>,
) -> io::Result<()> {
    while !should_quit.load(Ordering::Acquire) {
        #[cfg(unix)]
        let message = protocol::read_message(
            &mut crate::platform::ClientStreamReader(&mut stream),
            MAX_GRAPHICS_FRAME_SIZE,
        );
        #[cfg(windows)]
        let message = protocol::read_message(&mut stream, MAX_GRAPHICS_FRAME_SIZE);
        let msg: ClientMessage = match message {
            Ok(msg) => msg,
            Err(protocol::FramingError::UnexpectedEof) => {
                // Client disconnected.
                let _ =
                    server_event_tx.blocking_send(ServerEvent::ClientDisconnected { client_id });
                break;
            }
            Err(protocol::FramingError::Oversized { claimed, max }) => {
                warn!(
                    client_id,
                    claimed, max, "oversized message from client, closing"
                );
                let _ =
                    server_event_tx.blocking_send(ServerEvent::ClientDisconnected { client_id });
                break;
            }
            Err(err) => {
                debug!(client_id, err = %err, "client read error, closing");
                let _ =
                    server_event_tx.blocking_send(ServerEvent::ClientDisconnected { client_id });
                break;
            }
        };

        let event = match msg {
            ClientMessage::Input { data } => {
                // Validate input size.
                if data.len() > MAX_INPUT_PAYLOAD {
                    if crate::raw_input::is_complete_text_bracketed_paste(&data) {
                        warn!(
                            client_id,
                            size = data.len(),
                            max = MAX_INPUT_PAYLOAD,
                            "oversized bracketed paste from client, rejecting"
                        );
                        ServerEvent::ClientPasteRejected {
                            client_id,
                            size: data.len(),
                            max: MAX_INPUT_PAYLOAD,
                        }
                    } else {
                        warn!(
                            client_id,
                            size = data.len(),
                            "oversized input from client, closing"
                        );
                        let _ = server_event_tx
                            .blocking_send(ServerEvent::ClientDisconnected { client_id });
                        break;
                    }
                } else {
                    crate::perf_flags::trace(
                        "input_read",
                        crate::perf_flags::TraceId::Client(client_id),
                        data.len() as u64,
                    );
                    if let Some(slot) = stream_input {
                        if !slot.send(data) {
                            debug!(client_id, "stream input before registration, dropping");
                        }
                        continue;
                    }
                    ServerEvent::ClientInput { client_id, data }
                }
            }
            ClientMessage::ObserveTerminal { target } => {
                #[cfg(unix)]
                {
                    // macOS Unix sockets can block even with per-send MSG_DONTWAIT.
                    // ClientStreamReader preserves blocking reads on the shared socket.
                    let configured = stream
                        .set_send_timeout(Some(OBSERVER_WRITE_TIMEOUT))
                        .and_then(|()| stream.set_nonblocking(true));
                    if let Err(err) = configured {
                        let _ = crate::platform::shutdown_client_stream(&stream);
                        let _ = server_event_tx
                            .blocking_send(ServerEvent::ClientDisconnected { client_id });
                        return Err(err);
                    }
                }
                ServerEvent::ClientObserveTerminal { client_id, target }
            }
            ClientMessage::ControlTerminal { target, takeover } => {
                ServerEvent::ClientControlTerminal {
                    client_id,
                    target,
                    takeover,
                }
            }
            ClientMessage::GraphicsTransmissionResult {
                transfer_id,
                image_id,
                success,
            } => ServerEvent::GraphicsTransmissionResult {
                client_id,
                transfer_id,
                image_id,
                success,
            },
            ClientMessage::GraphicsTransmissionStarted {
                transfer_id,
                image_id,
            } => ServerEvent::GraphicsTransmissionStarted {
                client_id,
                transfer_id,
                image_id,
            },
            ClientMessage::ClipboardImage {
                target,
                extension,
                data,
            } => {
                if data.len() > MAX_CLIPBOARD_IMAGE_PAYLOAD {
                    warn!(
                        client_id,
                        size = data.len(),
                        "oversized clipboard image from client, closing"
                    );
                    let _ = server_event_tx
                        .blocking_send(ServerEvent::ClientDisconnected { client_id });
                    break;
                } else {
                    ServerEvent::ClientClipboardImage {
                        client_id,
                        target,
                        extension,
                        data,
                    }
                }
            }
            ClientMessage::Resize {
                cols,
                rows,
                cell_width_px,
                cell_height_px,
                pixel_mouse,
            } => {
                let (clamped_cols, clamped_rows) = clamp_terminal_size(cols, rows);
                ServerEvent::ClientResize {
                    client_id,
                    cols: clamped_cols,
                    rows: clamped_rows,
                    cell_width_px,
                    cell_height_px,
                    pixel_mouse,
                }
            }
            ClientMessage::ClientShellResize {
                cell_width_px,
                cell_height_px,
                surface_size,
                pixel_mouse,
            } => {
                if let Some(reason) =
                    client_shell_geometry_error(surface_size, cell_width_px, cell_height_px)
                {
                    warn!(client_id, %reason, "invalid client shell resize, closing");
                    let _ = server_event_tx
                        .blocking_send(ServerEvent::ClientDisconnected { client_id });
                    break;
                }
                ServerEvent::ClientShellResize {
                    client_id,
                    surface_cols: surface_size.cols,
                    surface_rows: surface_size.rows,
                    cell_width_px,
                    cell_height_px,
                    pixel_mouse,
                }
            }
            ClientMessage::ClientShellHostTheme { update } => {
                if matches!(
                    &update,
                    crate::protocol::ClientHostThemeUpdate::PaletteColors(colors)
                        if colors.len() > 256
                ) {
                    warn!(client_id, "invalid client shell host theme update, closing");
                    let _ = server_event_tx
                        .blocking_send(ServerEvent::ClientDisconnected { client_id });
                    break;
                }
                ServerEvent::ClientShellHostTheme { client_id, update }
            }
            ClientMessage::ClientShellFocus { focused } => {
                ServerEvent::ClientShellFocus { client_id, focused }
            }
            ClientMessage::ClientShellMouseCapture { enabled } => {
                ServerEvent::ClientShellMouseCapture { client_id, enabled }
            }
            ClientMessage::ClientShellPaneInput { pane_id, events } => {
                match pane_input_event_limit(&events) {
                    InputEventLimit::WithinLimits => ServerEvent::ClientShellPaneInput {
                        client_id,
                        pane_id,
                        events,
                    },
                    InputEventLimit::TooManyEvents => {
                        warn!(
                            client_id,
                            count = events.len(),
                            "oversized targeted pane input batch, closing"
                        );
                        let _ = server_event_tx
                            .blocking_send(ServerEvent::ClientDisconnected { client_id });
                        break;
                    }
                    InputEventLimit::PasteTooLarge { size } => {
                        warn!(
                            client_id,
                            size,
                            max = MAX_INPUT_PAYLOAD,
                            "oversized targeted pane paste, rejecting"
                        );
                        ServerEvent::ClientPasteRejected {
                            client_id,
                            size,
                            max: MAX_INPUT_PAYLOAD,
                        }
                    }
                    InputEventLimit::InputPayloadTooLarge { size } => {
                        warn!(
                            client_id,
                            size,
                            max = MAX_INPUT_PAYLOAD,
                            "oversized targeted pane input, closing"
                        );
                        let _ = server_event_tx
                            .blocking_send(ServerEvent::ClientDisconnected { client_id });
                        break;
                    }
                }
            }
            ClientMessage::ClientShellPopupInput {
                terminal_id,
                events,
            } => match pane_input_event_limit(&events) {
                InputEventLimit::WithinLimits => ServerEvent::ClientShellPopupInput {
                    client_id,
                    terminal_id,
                    events,
                },
                InputEventLimit::TooManyEvents => {
                    warn!(
                        client_id,
                        count = events.len(),
                        "oversized popup input batch, closing"
                    );
                    let _ = server_event_tx
                        .blocking_send(ServerEvent::ClientDisconnected { client_id });
                    break;
                }
                InputEventLimit::PasteTooLarge { size } => {
                    warn!(
                        client_id,
                        size,
                        max = MAX_INPUT_PAYLOAD,
                        "oversized popup paste, rejecting"
                    );
                    ServerEvent::ClientPasteRejected {
                        client_id,
                        size,
                        max: MAX_INPUT_PAYLOAD,
                    }
                }
                InputEventLimit::InputPayloadTooLarge { size } => {
                    warn!(
                        client_id,
                        size,
                        max = MAX_INPUT_PAYLOAD,
                        "oversized popup input, closing"
                    );
                    let _ = server_event_tx
                        .blocking_send(ServerEvent::ClientDisconnected { client_id });
                    break;
                }
            },
            ClientMessage::ClientShellEndpointRequest { boot_id, request } => {
                if boot_id.len() > crate::server::client_commands::MAX_ENDPOINT_BOOT_ID_BYTES
                    || request.len() > crate::server::client_commands::MAX_ENDPOINT_COMMAND_BYTES
                {
                    warn!(
                        client_id,
                        boot_id_size = boot_id.len(),
                        request_size = request.len(),
                        "oversized client shell endpoint command, closing"
                    );
                    let _ = server_event_tx
                        .blocking_send(ServerEvent::ClientDisconnected { client_id });
                    break;
                }
                let decoded = match decode_endpoint_request(&request) {
                    Ok(decoded) => decoded,
                    Err(error) => {
                        warn!(client_id, %error, "invalid endpoint request envelope, closing");
                        let _ = server_event_tx
                            .blocking_send(ServerEvent::ClientDisconnected { client_id });
                        break;
                    }
                };
                let request_id = match &decoded {
                    DecodedEndpointRequest::Dispatch(request) => request.id.as_str(),
                    DecodedEndpointRequest::Error { request_id, .. } => request_id,
                };
                if request_id.len() > crate::server::client_commands::MAX_ENDPOINT_REQUEST_ID_BYTES
                {
                    warn!(
                        client_id,
                        "oversized client shell endpoint request id, closing"
                    );
                    let _ = server_event_tx
                        .blocking_send(ServerEvent::ClientDisconnected { client_id });
                    break;
                }
                match decoded {
                    DecodedEndpointRequest::Dispatch(request) => {
                        ServerEvent::ClientShellEndpointRequest {
                            client_id,
                            boot_id,
                            request,
                        }
                    }
                    DecodedEndpointRequest::Error {
                        request_id,
                        code,
                        message,
                    } => ServerEvent::ClientShellEndpointRequestError {
                        client_id,
                        boot_id,
                        request_id,
                        code,
                        message,
                    },
                }
            }
            ClientMessage::EndpointControl { kind, data }
                if kind == crate::protocol::endpoint::PRESENTATION_EFFECTS_SYNC_KIND =>
            {
                ServerEvent::ClientShellPresentationSync {
                    client_id,
                    token: data,
                }
            }
            ClientMessage::EndpointControl { kind, data } => {
                let Some(response) = crate::server::client_endpoint_control::response(&kind, data)
                else {
                    debug!(client_id, %kind, "ignoring unknown endpoint control message");
                    continue;
                };
                let Some(writer) = endpoint_control_writer else {
                    continue;
                };
                let mut framed = Vec::new();
                if protocol::write_message(&mut framed, &response).is_err()
                    || writer.send(framed).is_err()
                {
                    break;
                }
                continue;
            }
            ClientMessage::Detach => {
                let _ = server_event_tx.blocking_send(ServerEvent::ClientDetach { client_id });
                break;
            }
            ClientMessage::AttachTerminal {
                terminal_id,
                takeover,
            } => ServerEvent::ClientAttachTerminal {
                client_id,
                terminal_id,
                takeover,
            },
            ClientMessage::AttachScroll {
                source,
                direction,
                lines,
                column,
                row,
                modifiers,
            } => ServerEvent::ClientAttachScroll {
                client_id,
                source,
                direction,
                lines,
                column,
                row,
                modifiers,
            },
            ClientMessage::AttachMouse {
                kind,
                position,
                geometry,
                modifiers,
                lines,
            } => ServerEvent::ClientAttachMouse {
                client_id,
                kind,
                position,
                geometry,
                modifiers,
                lines,
            },
            ClientMessage::StreamSnapshotRequest { history_rows } => ServerEvent::StreamResync {
                client_id,
                history_rows: protocol::clamp_stream_history_rows(history_rows),
            },
            ClientMessage::StreamHistoryRequest { before_row, rows } => {
                ServerEvent::StreamHistory {
                    client_id,
                    before_row,
                    rows,
                }
            }
            ClientMessage::TerminalHello { .. }
            | ClientMessage::ClientShellHello { .. }
            | ClientMessage::TerminalStreamHello { .. } => {
                // Duplicate handshake — ignore.
                continue;
            }
        };

        if server_event_tx.blocking_send(event).is_err() {
            break; // Main loop gone.
        }
    }

    debug!(client_id, "client read thread exiting");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use interprocess::local_socket::traits::Listener as _;
    use std::path::PathBuf;

    struct TestSocketPath(PathBuf);

    impl Drop for TestSocketPath {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn unique_test_path(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        unique_test_path_at(name, nanos)
    }

    /// A process-wide counter keeps paths made on one clock tick apart: Windows
    /// clocks move in 100 ns steps, and a second pipe with a taken name fails to bind.
    /// On Unix the name stays short for the socket path limit.
    fn unique_test_path_at(name: &str, nanos: u128) -> std::path::PathBuf {
        static NEXT_PATH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT_PATH.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let filename = format!("h{}-{nanos}-{n}.sock", std::process::id());
        #[cfg(unix)]
        {
            let _ = name;
            PathBuf::from("/tmp").join(filename)
        }
        #[cfg(windows)]
        {
            std::env::temp_dir().join(format!("herdr-{name}-{filename}"))
        }
    }

    #[test]
    fn test_paths_made_on_one_clock_tick_differ() {
        assert_ne!(unique_test_path_at("x", 7), unique_test_path_at("x", 7));
    }

    fn local_stream_pair(name: &str) -> (LocalStream, LocalStream, TestSocketPath) {
        let path = unique_test_path(name);
        let _ = std::fs::remove_file(&path);
        let listener = crate::ipc::bind_local_listener(&path).unwrap();
        let client = crate::ipc::connect_local_stream(&path).unwrap();
        let server = listener.accept().unwrap();
        (client, server, TestSocketPath(path))
    }

    fn endpoint_hello(surface_cols: u16, surface_rows: u16) -> ClientMessage {
        let hello = EndpointClientHello {
            generation: ENDPOINT_PROTOCOL_GENERATION,
            cell_width_px: 8,
            cell_height_px: 16,
            surface_size: crate::protocol::ClientSurfaceSize {
                cols: surface_cols,
                rows: surface_rows,
            },
            pixel_mouse: true,
            direct_graphics: true,
            endpoint_keybindings: true,
            mouse_capture: true,
            surface_active: true,
            surface_reuse: false,
            surface_delta: false,
            surface_scroll: false,
            snapshot_codecs: vec![crate::protocol::endpoint::SNAPSHOT_CODEC_V1.into()],
            surface_codecs: vec![crate::protocol::endpoint::SURFACE_CODEC_V1.into()],
            input_codecs: vec![crate::protocol::endpoint::INPUT_CODEC_V1.into()],
            blob_codecs: vec![crate::protocol::endpoint::BLOB_CODEC_V1.into()],
        };
        ClientMessage::EndpointControl {
            kind: ENDPOINT_HELLO_KIND.into(),
            data: serde_json::to_string(&hello).unwrap(),
        }
    }

    fn endpoint_welcome(message: ServerMessage) -> EndpointServerWelcome {
        let ServerMessage::EndpointControl { kind, data } = message else {
            panic!("expected endpoint welcome");
        };
        assert_eq!(kind, ENDPOINT_WELCOME_KIND);
        serde_json::from_str(&data).unwrap()
    }

    fn recv_server_event(receiver: &mut mpsc::Receiver<ServerEvent>, context: &str) -> ServerEvent {
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        loop {
            match receiver.try_recv() {
                Ok(event) => return event,
                Err(mpsc::error::TryRecvError::Empty) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(err) => panic!("{context}: {err}"),
            }
        }
    }

    fn bracketed_paste_with_total_len(total_len: usize) -> Vec<u8> {
        const DELIMITER_BYTES: usize = b"\x1b[200~".len() + b"\x1b[201~".len();
        assert!(total_len >= DELIMITER_BYTES);
        let mut data = Vec::with_capacity(total_len);
        data.extend_from_slice(b"\x1b[200~");
        data.resize(total_len - b"\x1b[201~".len(), b'x');
        data.extend_from_slice(b"\x1b[201~");
        data
    }

    fn test_queue_writer() -> (ClientWriter, Arc<ClientWriterQueue>) {
        let queue = ClientWriterQueue::new();
        (ClientWriter::for_queue(queue.clone()), queue)
    }

    fn frame_server_message(message: &ServerMessage) -> Vec<u8> {
        let mut bytes = Vec::new();
        protocol::write_message(&mut bytes, message).expect("frame server message");
        bytes
    }

    #[test]
    fn client_writer_queue_keeps_render_slot_bounded() {
        let (writer, _queue) = test_queue_writer();
        let first = frame_server_message(&ServerMessage::WindowTitle {
            title: Some("first".into()),
        });
        let second = frame_server_message(&ServerMessage::WindowTitle {
            title: Some("second".into()),
        });

        writer.render.try_send(first).expect("first render fits");
        assert!(matches!(
            writer.render.try_send(second),
            Err(TrySendError::Full(_))
        ));
    }

    #[test]
    fn ordered_direct_follows_older_render_and_stays_bounded() {
        let (writer, queue) = test_queue_writer();
        writer.render.try_send(b"old".to_vec()).unwrap();
        writer.render.send_ordered(b"direct".to_vec()).unwrap();
        assert!(matches!(
            writer.render.send_ordered(b"second".to_vec()),
            Err(TrySendError::Full(_))
        ));
        writer.render.try_send(b"new".to_vec()).unwrap();

        for expected in [b"old".as_slice(), b"direct", b"new"] {
            assert_eq!(
                queue.recv(),
                Some(ClientWriteItem::Render(expected.to_vec()))
            );
        }
        queue.close_writer();
        assert!(matches!(
            writer.render.send_ordered(b"closed".to_vec()),
            Err(TrySendError::Disconnected(_))
        ));
    }

    #[test]
    fn client_writer_prioritizes_control_and_reports_render_drain() {
        let (mut client_stream, server_stream, _path) = local_stream_pair("client-writer-priority");
        let (writer, queue) = test_queue_writer();
        writer
            .render
            .try_send(frame_server_message(&ServerMessage::WindowTitle {
                title: Some("render".into()),
            }))
            .expect("queue render");
        writer
            .control
            .send(frame_server_message(&ServerMessage::ReloadSoundConfig))
            .expect("queue control");

        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let handle = std::thread::spawn(move || {
            client_writer_loop(server_stream, 9, queue, server_event_tx);
        });

        match protocol::read_message(&mut client_stream, MAX_FRAME_SIZE).expect("read control") {
            ServerMessage::ReloadSoundConfig => {}
            other => panic!("expected control message first, got {other:?}"),
        }
        match protocol::read_message(&mut client_stream, MAX_FRAME_SIZE).expect("read render") {
            ServerMessage::WindowTitle { title } => assert_eq!(title.as_deref(), Some("render")),
            other => panic!("expected render message second, got {other:?}"),
        }
        match server_event_rx
            .blocking_recv()
            .expect("writer drained render slot")
        {
            ServerEvent::ClientWriterDrained { client_id } => assert_eq!(client_id, 9),
            other => panic!("expected writer drained event, got {other:?}"),
        }

        drop(writer);
        handle.join().expect("writer exits after senders drop");
    }

    #[test]
    fn client_writer_exits_when_all_writer_handles_drop() {
        let (_client_stream, server_stream, _path) = local_stream_pair("client-writer-drop");
        let (writer, queue) = test_queue_writer();
        let (server_event_tx, _server_event_rx) = mpsc::channel(4);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            client_writer_loop(server_stream, 11, queue, server_event_tx);
            let _ = done_tx.send(());
        });

        drop(writer);
        done_rx
            .recv_timeout(Duration::from_millis(100))
            .expect("writer exits without polling after senders drop");
    }

    #[test]
    fn client_writer_clone_keeps_loop_alive_until_final_drop() {
        let (mut client_stream, server_stream, _path) =
            local_stream_pair("client-writer-clone-drop");
        let (writer, queue) = test_queue_writer();
        let cloned_writer = writer.clone();
        let (server_event_tx, _server_event_rx) = mpsc::channel(4);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            client_writer_loop(server_stream, 12, queue, server_event_tx);
            let _ = done_tx.send(());
        });

        drop(writer);
        cloned_writer
            .control
            .send(frame_server_message(&ServerMessage::ReloadSoundConfig))
            .expect("cloned writer still sends after original drops");
        match protocol::read_message(&mut client_stream, MAX_FRAME_SIZE)
            .expect("read control from cloned writer")
        {
            ServerMessage::ReloadSoundConfig => {}
            other => panic!("expected cloned control message, got {other:?}"),
        }
        assert!(
            done_rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "writer exited while cloned handles were still alive"
        );

        drop(cloned_writer);
        done_rx
            .recv_timeout(Duration::from_millis(100))
            .expect("writer exits after final cloned writer drops");
    }

    #[test]
    fn client_writer_closes_queue_after_socket_write_failure() {
        let (client_stream, server_stream, _path) =
            local_stream_pair("client-writer-socket-failure");
        #[cfg(not(windows))]
        server_stream
            .set_send_timeout(Some(Duration::from_millis(100)))
            .expect("set test send timeout");
        let (writer, queue) = test_queue_writer();
        let (server_event_tx, _server_event_rx) = mpsc::channel(4);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            client_writer_loop(server_stream, 13, queue, server_event_tx);
            let _ = done_tx.send(());
        });

        drop(client_stream);
        writer
            .control
            .send(vec![b'x'; 1024 * 1024])
            .expect("message is accepted before the writer observes socket failure");
        done_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("writer exits after socket write failure");

        assert!(matches!(writer.control.send(vec![b'y']), Err(SendError(_))));
        assert!(matches!(
            writer.render.try_send(vec![b'z']),
            Err(TrySendError::Disconnected(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn observer_write_timeout_resets_when_sending_makes_progress() {
        use std::io::Read as _;

        let (mut client, mut server, _path) = local_stream_pair("slow-observer");
        server
            .set_send_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        server.set_nonblocking(true).unwrap();
        let worker = std::thread::spawn(move || {
            assert!(write_framed_bytes(&mut server, &vec![b'x'; 1024 * 1024]));
        });
        client
            .set_recv_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut received = 0;
        let mut buffer = [0; 16 * 1024];
        while received < 1024 * 1024 {
            let count = client.read(&mut buffer).unwrap();
            assert_ne!(count, 0, "observer disconnected while making progress");
            received += count;
            std::thread::sleep(Duration::from_millis(5));
        }
        worker.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn stalled_observer_timeout_releases_writer_and_reader() {
        let (mut client, server, _path) = local_stream_pair("stalled-observer");
        let writer_stream = server.try_clone().expect("clone writer stream");
        let (writer, queue) = test_queue_writer();
        let (events, event_rx) = mpsc::channel(8);
        let reader_events = events.clone();
        let (reader_done_tx, reader_done) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            let result = client_read_loop(
                server,
                14,
                &reader_events,
                &Arc::new(AtomicBool::new(false)),
            );
            let _ = reader_done_tx.send(result);
        });
        protocol::write_message(
            &mut client,
            &ClientMessage::ObserveTerminal {
                target: "w1:p1".into(),
            },
        )
        .expect("observe request");
        let mut event_rx = event_rx;
        assert!(matches!(
            event_rx.blocking_recv(),
            Some(ServerEvent::ClientObserveTerminal { client_id: 14, .. })
        ));
        let LocalStream::UdSocket(socket) = &writer_stream;
        assert_eq!(
            socket.inner().write_timeout().unwrap(),
            Some(Duration::from_secs(30))
        );
        assert_eq!(socket.inner().read_timeout().unwrap(), None);
        let mut resize = Vec::new();
        protocol::write_message(
            &mut resize,
            &ClientMessage::Resize {
                cols: 80,
                rows: 24,
                cell_width_px: 0,
                cell_height_px: 0,
                pixel_mouse: false,
            },
        )
        .unwrap();
        client.write_all(&resize[..2]).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        client.write_all(&resize[2..]).unwrap();
        assert!(matches!(
            event_rx.blocking_recv(),
            Some(ServerEvent::ClientResize { client_id: 14, .. })
        ));
        writer_stream
            .set_send_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        let (writer_done_tx, writer_done) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            client_writer_loop(writer_stream, 14, queue, events);
            let _ = writer_done_tx.send(());
        });
        writer.render.try_send(vec![0; 4 * 1024 * 1024]).unwrap();
        writer_done
            .recv_timeout(Duration::from_millis(350))
            .expect("writer timed out");
        reader_done
            .recv_timeout(Duration::from_secs(2))
            .expect("reader released")
            .unwrap();
        worker.join().unwrap();
        reader.join().unwrap();
        assert!(writer.control.send(vec![1]).is_err());
    }

    #[test]
    fn clamp_terminal_size_zero_zero() {
        assert_eq!(
            clamp_terminal_size(0, 0),
            (MIN_CLIENT_COLS, MIN_CLIENT_ROWS)
        );
    }

    #[test]
    fn clamp_terminal_size_one_one() {
        assert_eq!(clamp_terminal_size(1, 1), (1, 1));
    }

    #[test]
    fn clamp_terminal_size_preserves_narrow_client_size() {
        assert_eq!(clamp_terminal_size(40, 12), (40, 12));
    }

    #[test]
    fn clamp_terminal_size_valid() {
        assert_eq!(clamp_terminal_size(120, 40), (120, 40));
    }

    #[test]
    fn clamp_terminal_size_exact_minimum() {
        assert_eq!(
            clamp_terminal_size(MIN_CLIENT_COLS, MIN_CLIENT_ROWS),
            (MIN_CLIENT_COLS, MIN_CLIENT_ROWS)
        );
    }

    #[test]
    fn client_shell_geometry_rejects_unsafe_dimensions_and_cell_sizes() {
        assert!(client_shell_geometry_error(
            crate::protocol::ClientSurfaceSize { cols: 80, rows: 24 },
            8,
            16,
        )
        .is_none());
        assert!(client_shell_geometry_error(
            crate::protocol::ClientSurfaceSize {
                cols: MAX_CLIENT_SHELL_DIMENSION,
                rows: MAX_CLIENT_SHELL_DIMENSION,
            },
            8,
            16,
        )
        .is_some());
        assert!(client_shell_geometry_error(
            crate::protocol::ClientSurfaceSize { cols: 80, rows: 24 },
            MAX_CLIENT_CELL_SIZE_PX + 1,
            16,
        )
        .is_some());
    }

    #[test]
    fn unknown_endpoint_method_returns_correlated_error() {
        let decoded = decode_endpoint_request(
            r#"{"id":"req-1","method":"plugin.future","params":{"value":1}}"#,
        )
        .unwrap();
        assert!(matches!(
            decoded,
            DecodedEndpointRequest::Error {
                request_id,
                code: "unsupported_method",
                ..
            } if request_id == "req-1"
        ));
    }

    #[test]
    fn malformed_known_endpoint_method_returns_correlated_error() {
        let decoded =
            decode_endpoint_request(r#"{"id":"req-2","method":"workspace.focus","params":{}}"#)
                .unwrap();
        assert!(matches!(
            decoded,
            DecodedEndpointRequest::Error {
                request_id,
                code: "invalid_request",
                ..
            } if request_id == "req-2"
        ));
    }

    #[test]
    fn handshake_negotiates_terminal_ansi_encoding() {
        let (mut client_stream, server_stream, _path) = local_stream_pair("client-handshake-ansi");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let handshake_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            handle_client_handshake(server_stream, 42, &server_event_tx, &handshake_quit)
        });

        protocol::write_message(
            &mut client_stream,
            &ClientMessage::TerminalHello {
                version: PROTOCOL_VERSION,
                cols: 100,
                rows: 30,
                cell_width_px: 8,
                cell_height_px: 16,
                pixel_mouse: true,
            },
        )
        .expect("write hello");

        let welcome: ServerMessage =
            protocol::read_message(&mut client_stream, MAX_FRAME_SIZE).expect("read welcome");
        match welcome {
            ServerMessage::Welcome {
                version,
                encoding,
                error,
            } => {
                assert_eq!(version, PROTOCOL_VERSION);
                assert_eq!(encoding, RenderEncoding::TerminalAnsi);
                assert_eq!(error, None);
            }
            other => panic!("expected Welcome, got {other:?}"),
        }

        match server_event_rx
            .blocking_recv()
            .expect("client connected event")
        {
            ServerEvent::ClientConnected {
                client_id,
                cols,
                rows,
                cell_width_px,
                cell_height_px,
                pixel_mouse,
                writer,
            } => {
                assert_eq!(client_id, 42);
                assert_eq!((cols, rows), (100, 30));
                assert_eq!((cell_width_px, cell_height_px), (8, 16));
                assert!(pixel_mouse);
                drop(writer);
            }
            other => panic!("expected ClientConnected, got {other:?}"),
        }

        drop(client_stream);
        should_quit.store(true, Ordering::Release);
        handle
            .join()
            .expect("handshake thread join")
            .expect("handshake thread result");
    }

    #[test]
    fn dedicated_client_shell_handshake_uses_surface_viewport() {
        let (mut client_stream, server_stream, _path) = local_stream_pair("client-shell-handshake");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let handshake_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            handle_client_handshake(server_stream, 43, &server_event_tx, &handshake_quit)
        });

        protocol::write_message(&mut client_stream, &endpoint_hello(80, 29))
            .expect("write shell hello");

        let welcome: ServerMessage =
            protocol::read_message(&mut client_stream, MAX_FRAME_SIZE).expect("read welcome");
        let welcome = endpoint_welcome(welcome);
        assert_eq!(welcome.generation, ENDPOINT_PROTOCOL_GENERATION);
        assert!(welcome.error.is_none());
        match server_event_rx
            .blocking_recv()
            .expect("client shell connected event")
        {
            ServerEvent::ClientShellConnected {
                client_id,
                surface_cols,
                surface_rows,
                cell_width_px,
                cell_height_px,
                pixel_mouse,
                direct_graphics,
                endpoint_keybindings,
                mouse_capture,
                surface_active,
                surface_reuse,
                surface_delta,
                surface_scroll,
                writer,
            } => {
                assert!(!surface_reuse);
                assert!(!surface_delta);
                assert!(!surface_scroll);
                assert_eq!(client_id, 43);
                assert_eq!((surface_cols, surface_rows), (80, 29));
                assert_eq!((cell_width_px, cell_height_px), (8, 16));
                assert!(pixel_mouse);
                assert!(direct_graphics);
                assert!(endpoint_keybindings);
                assert!(mouse_capture);
                assert!(surface_active);
                drop(writer);
            }
            other => panic!("expected ClientShellConnected, got {other:?}"),
        }

        drop(client_stream);
        should_quit.store(true, Ordering::Release);
        handle
            .join()
            .expect("handshake thread join")
            .expect("handshake thread result");
    }

    #[test]
    fn dedicated_client_shell_handshake_rejects_empty_surface() {
        let (mut client_stream, server_stream, _path) =
            local_stream_pair("client-shell-empty-surface");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let handshake_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            handle_client_handshake(server_stream, 43, &server_event_tx, &handshake_quit)
        });

        protocol::write_message(&mut client_stream, &endpoint_hello(0, 29))
            .expect("write empty shell hello");

        let welcome: ServerMessage =
            protocol::read_message(&mut client_stream, MAX_FRAME_SIZE).expect("read welcome");
        let welcome = endpoint_welcome(welcome);
        assert!(welcome
            .error
            .is_some_and(|error| error.message.contains("non-empty pane surface")));
        handle
            .join()
            .expect("handshake thread join")
            .expect("handshake thread result");
        assert!(server_event_rx.try_recv().is_err());
    }

    fn handshake_reply(name: &str, hello: ClientMessage) -> (ServerMessage, ServerEvent) {
        let (mut client_stream, server_stream, _path) = local_stream_pair(name);
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let handshake_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            handle_client_handshake(server_stream, 42, &server_event_tx, &handshake_quit)
        });
        protocol::write_message(&mut client_stream, &hello).expect("write hello");
        let welcome: ServerMessage =
            protocol::read_message(&mut client_stream, MAX_FRAME_SIZE).expect("read welcome");
        let event = recv_server_event(&mut server_event_rx, "connected event");
        drop(client_stream);
        should_quit.store(true, Ordering::Release);
        handle
            .join()
            .expect("handshake thread join")
            .expect("handshake thread result");
        (welcome, event)
    }

    fn stream_hello(history_rows: u16) -> ClientMessage {
        ClientMessage::TerminalStreamHello {
            version: PROTOCOL_VERSION,
            target: "w1:p1".into(),
            takeover: true,
            cols: 0,
            rows: 30,
            cell_width_px: 8,
            cell_height_px: 16,
            history_rows,
        }
    }

    // A stream hello must negotiate the byte stream encoding and reach the main
    // loop as a stream connection, while a plain terminal hello keeps its
    // stock encoding and event.
    #[test]
    fn handshake_negotiates_byte_stream_encoding() {
        let (welcome, event) = handshake_reply("client-handshake-stream", stream_hello(60_000));
        assert_eq!(
            welcome,
            ServerMessage::Welcome {
                version: PROTOCOL_VERSION,
                encoding: RenderEncoding::ByteStream,
                error: None,
            }
        );
        match event {
            ServerEvent::ClientStreamConnected {
                client_id,
                target,
                takeover,
                cols,
                rows,
                cell_width_px,
                cell_height_px,
                history_rows,
                writer,
                input,
            } => {
                assert_eq!(client_id, 42);
                assert_eq!(target, "w1:p1");
                assert!(takeover);
                assert_eq!((cols, rows), clamp_terminal_size(0, 30));
                assert_eq!((cell_width_px, cell_height_px), (8, 16));
                assert_eq!(history_rows, protocol::STREAM_HISTORY_ROWS_MAX);
                assert!(!input.is_set(), "input slot starts empty");
                drop(writer);
            }
            other => panic!("expected ClientStreamConnected, got {other:?}"),
        }

        let (welcome, event) = handshake_reply(
            "client-handshake-plain",
            ClientMessage::TerminalHello {
                version: PROTOCOL_VERSION,
                cols: 100,
                rows: 30,
                cell_width_px: 8,
                cell_height_px: 16,
                pixel_mouse: false,
            },
        );
        assert!(matches!(
            welcome,
            ServerMessage::Welcome {
                encoding: RenderEncoding::TerminalAnsi,
                error: None,
                ..
            }
        ));
        assert!(matches!(event, ServerEvent::ClientConnected { .. }));
    }

    // A version mismatch is reported in the stream's own encoding and never
    // registers a client.
    #[test]
    fn stream_handshake_rejects_incompatible_version() {
        let (mut client_stream, server_stream, _path) =
            local_stream_pair("client-handshake-stream-version");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let handle = std::thread::spawn(move || {
            handle_client_handshake(server_stream, 42, &server_event_tx, &should_quit)
        });
        let ClientMessage::TerminalStreamHello {
            target,
            takeover,
            cols,
            rows,
            cell_width_px,
            cell_height_px,
            history_rows,
            ..
        } = stream_hello(500)
        else {
            unreachable!()
        };
        protocol::write_message(
            &mut client_stream,
            &ClientMessage::TerminalStreamHello {
                version: PROTOCOL_VERSION + 1,
                target,
                takeover,
                cols,
                rows,
                cell_width_px,
                cell_height_px,
                history_rows,
            },
        )
        .unwrap();
        let welcome: ServerMessage =
            protocol::read_message(&mut client_stream, MAX_FRAME_SIZE).unwrap();
        assert!(matches!(
            welcome,
            ServerMessage::Welcome {
                encoding: RenderEncoding::ByteStream,
                error: Some(_),
                ..
            }
        ));
        handle.join().unwrap().unwrap();
        assert!(server_event_rx.try_recv().is_err());
    }

    struct RecordingSink(std::sync::mpsc::Sender<Vec<u8>>);

    impl StreamInputSink for RecordingSink {
        fn send(&self, data: Vec<u8>) {
            let _ = self.0.send(data);
        }
    }

    fn spawn_stream_read_loop(
        name: &str,
        slot: StreamInputSlot,
    ) -> (
        LocalStream,
        mpsc::Receiver<ServerEvent>,
        std::thread::JoinHandle<io::Result<()>>,
        TestSocketPath,
    ) {
        let (client_stream, server_stream, path) = local_stream_pair(name);
        let (server_event_tx, server_event_rx) = mpsc::channel(8);
        let should_quit = Arc::new(AtomicBool::new(false));
        let handle = std::thread::spawn(move || {
            client_read_loop_with_endpoint_controls(
                server_stream,
                7,
                &server_event_tx,
                &should_quit,
                None,
                Some(&slot),
            )
        });
        (client_stream, server_event_rx, handle, path)
    }

    // A second hello on an established stream connection is ignored, not
    // treated as a new client.
    #[test]
    fn read_loop_ignores_duplicate_stream_hello() {
        let (mut client_stream, mut server_event_rx, handle, _path) =
            spawn_stream_read_loop("client-read-dup-stream-hello", StreamInputSlot::default());
        let mut messages = Vec::new();
        protocol::write_message(&mut messages, &stream_hello(500)).unwrap();
        protocol::write_message(&mut messages, &ClientMessage::Detach).unwrap();
        client_stream.write_all(&messages).unwrap();

        assert!(matches!(
            recv_server_event(&mut server_event_rx, "detach after duplicate hello"),
            ServerEvent::ClientDetach { client_id: 7 }
        ));
        handle.join().unwrap().unwrap();
        assert!(server_event_rx.try_recv().is_err());
    }

    // Stream input must reach the pane through the slot, in order, without
    // ever passing through the main loop's event channel.
    #[test]
    fn read_loop_routes_stream_input_to_slot_without_main_loop() {
        let slot = StreamInputSlot::default();
        let (input_tx, input_rx) = std::sync::mpsc::channel();
        slot.set(Box::new(RecordingSink(input_tx)));
        let (mut client_stream, mut server_event_rx, handle, _path) =
            spawn_stream_read_loop("client-read-stream-input", slot.clone());
        let mut messages = Vec::new();
        for chunk in [&b"ab"[..], b"\x1b[A", b"c"] {
            protocol::write_message(
                &mut messages,
                &ClientMessage::Input {
                    data: chunk.to_vec(),
                },
            )
            .unwrap();
        }
        protocol::write_message(&mut messages, &ClientMessage::Detach).unwrap();
        client_stream.write_all(&messages).unwrap();

        assert!(matches!(
            recv_server_event(&mut server_event_rx, "detach after stream input"),
            ServerEvent::ClientDetach { client_id: 7 }
        ));
        handle.join().unwrap().unwrap();
        assert!(server_event_rx.try_recv().is_err(), "no ClientInput event");
        let received: Vec<Vec<u8>> = input_rx.try_iter().collect();
        assert_eq!(
            received,
            vec![b"ab".to_vec(), b"\x1b[A".to_vec(), b"c".to_vec()]
        );
    }

    // Input that arrives before the client is registered (empty slot) is
    // dropped rather than handed to the main loop as stock attach input.
    #[test]
    fn read_loop_drops_stream_input_while_slot_is_empty() {
        let slot = StreamInputSlot::default();
        let (mut client_stream, mut server_event_rx, handle, _path) =
            spawn_stream_read_loop("client-read-stream-input-empty", slot);
        let mut messages = Vec::new();
        protocol::write_message(
            &mut messages,
            &ClientMessage::Input {
                data: b"x".to_vec(),
            },
        )
        .unwrap();
        protocol::write_message(&mut messages, &ClientMessage::Detach).unwrap();
        client_stream.write_all(&messages).unwrap();

        assert!(matches!(
            recv_server_event(&mut server_event_rx, "detach after early input"),
            ServerEvent::ClientDetach { client_id: 7 }
        ));
        handle.join().unwrap().unwrap();
    }

    // A clear must stop delivery: an evicted client cannot type into the pane.
    #[test]
    fn stream_input_slot_clear_stops_delivery() {
        let slot = StreamInputSlot::default();
        let (input_tx, input_rx) = std::sync::mpsc::channel();
        slot.set(Box::new(RecordingSink(input_tx)));
        assert!(slot.send(b"a".to_vec()));
        slot.clone().clear();
        assert!(!slot.is_set());
        assert!(!slot.send(b"b".to_vec()));
        assert_eq!(input_rx.try_iter().collect::<Vec<_>>(), vec![b"a".to_vec()]);
    }

    // A snapshot request becomes a resync with the window clamped like the hello's.
    #[test]
    fn read_loop_stream_snapshot_request_emits_resync() {
        let (mut client_stream, mut server_event_rx, handle, _path) =
            spawn_stream_read_loop("client-read-stream-resync", StreamInputSlot::default());
        let mut messages = Vec::new();
        for history_rows in [0, 700, u16::MAX] {
            protocol::write_message(
                &mut messages,
                &ClientMessage::StreamSnapshotRequest { history_rows },
            )
            .unwrap();
        }
        protocol::write_message(&mut messages, &ClientMessage::Detach).unwrap();
        client_stream.write_all(&messages).unwrap();

        for expected in [0, 700, protocol::STREAM_HISTORY_ROWS_MAX] {
            match recv_server_event(&mut server_event_rx, "resync event") {
                ServerEvent::StreamResync {
                    client_id: 7,
                    history_rows,
                } => assert_eq!(history_rows, expected),
                other => panic!("expected StreamResync, got {other:?}"),
            }
        }
        assert!(matches!(
            recv_server_event(&mut server_event_rx, "detach after resync"),
            ServerEvent::ClientDetach { client_id: 7 }
        ));
        handle.join().unwrap().unwrap();
    }

    // A history request reaches the main loop unchanged.
    #[test]
    fn read_loop_stream_history_request_emits_history_event() {
        let (mut client_stream, mut server_event_rx, handle, _path) =
            spawn_stream_read_loop("client-read-stream-history", StreamInputSlot::default());
        let mut messages = Vec::new();
        protocol::write_message(
            &mut messages,
            &ClientMessage::StreamHistoryRequest {
                before_row: 12_345,
                rows: 500,
            },
        )
        .unwrap();
        protocol::write_message(&mut messages, &ClientMessage::Detach).unwrap();
        client_stream.write_all(&messages).unwrap();

        assert!(matches!(
            recv_server_event(&mut server_event_rx, "history event"),
            ServerEvent::StreamHistory {
                client_id: 7,
                before_row: 12_345,
                rows: 500,
            }
        ));
        assert!(matches!(
            recv_server_event(&mut server_event_rx, "detach after history"),
            ServerEvent::ClientDetach { client_id: 7 }
        ));
        handle.join().unwrap().unwrap();
    }

    fn lane_snapshot(offset: u64, ansi: &[u8]) -> crate::protocol::StreamSnapshot {
        crate::protocol::StreamSnapshot {
            offset,
            reason: crate::protocol::StreamSnapshotReason::Subscribe,
            cols: 10,
            rows: 4,
            payload: crate::protocol::StreamSnapshotPayload::VtReplay {
                ansi: ansi.to_vec(),
                state: crate::protocol::StreamStateRecord {
                    cols: 10,
                    rows: 4,
                    cell_width_px: 8,
                    cell_height_px: 16,
                    alternate_screen: false,
                    primary_omitted: false,
                    cursor_x: 0,
                    cursor_y: 0,
                    cursor_visible: true,
                    cursor_blinking: false,
                    cursor_style: 0,
                    modes: Vec::new(),
                    kitty_keyboard_flags: 0,
                    modify_other_keys: false,
                    default_fg: None,
                    default_bg: None,
                    cursor_color: None,
                    palette: Vec::new(),
                    history_first_row: 0,
                    oldest_row: 0,
                    history_epoch: 0,
                    history_rows_sent: 0,
                    window_rows: 0,
                },
            },
        }
    }

    fn lane_bytes(offset: u64, bytes: &[u8]) -> StreamLaneItem {
        StreamLaneItem::Bytes {
            offset,
            bytes: bytes::Bytes::copy_from_slice(bytes),
        }
    }

    // The stream lane is its own lane: a full render slot never refuses a
    // stream push, control overtakes queued stream items, and stream items
    // go ahead of the droppable render slot.
    #[test]
    fn stream_lane_is_separate_from_render_slot_and_control() {
        let writer = ClientWriter::test_queued(STREAM_LANE_MAX_BYTES);
        writer.test_fill_render(b"render".to_vec());
        assert!(matches!(
            writer.render.try_send(b"second render".to_vec()),
            Err(TrySendError::Full(_))
        ));

        writer
            .stream
            .try_push(lane_bytes(0, b"stream"))
            .expect("a full render slot does not block the stream lane");
        writer.control.send(b"control".to_vec()).unwrap();

        assert_eq!(
            writer.test_pop_writes(),
            vec![
                TestWrite::Control(b"control".to_vec()),
                TestWrite::Stream(frame_server_message(&ServerMessage::StreamBytes {
                    offset: 0,
                    bytes: b"stream".to_vec(),
                })),
                TestWrite::Render(b"render".to_vec()),
            ]
        );
    }

    // Overflow -> needs-snapshot: a push past the budget is refused without
    // blocking, marking the lane overflowed drops what is queued and refuses
    // pushes, the writer asks for a resync exactly once, and a reset with a
    // Snapshot accepts pushes again.
    #[test]
    fn stream_lane_overflow_marks_resync_and_drops_queue() {
        let lane = ClientStreamWriter::test_with_budget(16);
        lane.try_push(lane_bytes(0, b"0123456789")).unwrap();
        assert_eq!(
            lane.try_push(lane_bytes(10, b"0123456789")),
            Err(StreamPushError::Full)
        );

        lane.mark_overflowed();
        assert_eq!(
            lane.try_push(lane_bytes(10, b"x")),
            Err(StreamPushError::Full),
            "an overflowed lane refuses pushes until it is reset"
        );
        assert_eq!(lane.test_next(), Some(ClientWriteItem::StreamResyncNeeded));
        assert_eq!(lane.test_next(), None, "the resync is requested once");
        lane.mark_overflowed();
        assert_eq!(
            lane.test_next(),
            None,
            "still waiting for the same Snapshot"
        );

        lane.reset_with_snapshot(lane_snapshot(40, b"replay"))
            .unwrap();
        lane.try_push(lane_bytes(40, b"after")).unwrap();
        assert_eq!(
            lane.test_next(),
            Some(ClientWriteItem::Stream(StreamLaneItem::Snapshot(Box::new(
                lane_snapshot(40, b"replay")
            ))))
        );
        assert_eq!(
            lane.test_next(),
            Some(ClientWriteItem::Stream(lane_bytes(40, b"after")))
        );
        assert_eq!(lane.test_next(), None);

        // A later overflow owes another resync.
        lane.mark_overflowed();
        assert_eq!(lane.test_next(), Some(ClientWriteItem::StreamResyncNeeded));
    }

    // Snapshots and history chunks are always queued, even over budget, and
    // a dead writer turns every push into Disconnected.
    #[test]
    fn stream_lane_accepts_snapshots_over_budget_and_reports_disconnect() {
        let lane = ClientStreamWriter::test_with_budget(4);
        lane.push_snapshot(lane_snapshot(0, b"bigger than the budget"))
            .unwrap();
        lane.push_history_chunk(StreamHistoryChunk {
            before_row: 10,
            first_row: 5,
            oldest_row: 0,
            history_epoch: 1,
            rows: 5,
            ansi: b"history rows".to_vec(),
        })
        .unwrap();
        assert_eq!(
            lane.try_push(lane_bytes(0, b"x")),
            Err(StreamPushError::Full)
        );

        lane.queue.close_writer();
        assert_eq!(
            lane.try_push(lane_bytes(0, b"x")),
            Err(StreamPushError::Disconnected)
        );
        assert_eq!(
            lane.push_snapshot(lane_snapshot(0, b"")),
            Err(StreamPushError::Disconnected)
        );
        assert_eq!(
            lane.reset_with_snapshot(lane_snapshot(0, b"")),
            Err(StreamPushError::Disconnected)
        );
    }

    // Contiguous small pushes coalesce into one queued item, anything else
    // starts a new one, and the writer merges a contiguous burst into frames
    // of at most 64 KiB, splitting a larger item, with every offset kept.
    #[test]
    fn stream_lane_coalesces_contiguous_bytes_and_keeps_offsets() {
        let lane = ClientStreamWriter::test_with_budget(STREAM_LANE_MAX_BYTES);
        lane.try_push(lane_bytes(0, b"ab")).unwrap();
        lane.try_push(lane_bytes(2, b"cd")).unwrap();
        lane.try_push(StreamLaneItem::Event {
            offset: 4,
            event: crate::protocol::StreamEvent::ColorScheme { light: Some(true) },
        })
        .unwrap();
        lane.try_push(lane_bytes(4, b"ef")).unwrap();
        // A gap (a resync elsewhere would be the only cause) is never merged.
        lane.try_push(lane_bytes(100, b"gh")).unwrap();
        {
            let state = lane.queue.lock_state();
            assert_eq!(state.stream.len(), 4, "ab+cd coalesced, event split them");
            assert_eq!(
                state.stream_bytes,
                8 + StreamLaneItem::Event {
                    offset: 0,
                    event: crate::protocol::StreamEvent::ColorScheme { light: None },
                }
                .budget_bytes()
            );
        }
        assert_eq!(
            lane.test_next(),
            Some(ClientWriteItem::Stream(lane_bytes(0, b"abcd")))
        );
        assert!(matches!(
            lane.test_next(),
            Some(ClientWriteItem::Stream(StreamLaneItem::Event {
                offset: 4,
                ..
            }))
        ));
        assert_eq!(
            lane.test_next(),
            Some(ClientWriteItem::Stream(lane_bytes(4, b"ef")))
        );
        assert_eq!(
            lane.test_next(),
            Some(ClientWriteItem::Stream(lane_bytes(100, b"gh")))
        );
        assert_eq!(lane.queue.lock_state().stream_bytes, 0);

        // Coalescing stops once the last item reaches 16 KiB.
        let big = vec![b'x'; STREAM_COALESCE_BYTES];
        lane.try_push(lane_bytes(1000, &big)).unwrap();
        lane.try_push(lane_bytes(1000 + big.len() as u64, b"y"))
            .unwrap();
        assert_eq!(lane.queue.lock_state().stream.len(), 2);
        // ... but the writer still sends both as one frame.
        let mut expected = big.clone();
        expected.push(b'y');
        assert_eq!(
            lane.test_next(),
            Some(ClientWriteItem::Stream(lane_bytes(1000, &expected)))
        );

        // A burst of 5 x 16 KiB goes out as 64 KiB, then the rest.
        let chunk: Vec<u8> = (0..STREAM_COALESCE_BYTES).map(|i| i as u8).collect();
        let mut all = Vec::new();
        for i in 0..5u64 {
            lane.try_push(lane_bytes(i * chunk.len() as u64, &chunk))
                .unwrap();
            all.extend_from_slice(&chunk);
        }
        assert_eq!(
            lane.test_next(),
            Some(ClientWriteItem::Stream(lane_bytes(
                0,
                &all[..STREAM_FRAME_MAX_BYTES]
            )))
        );
        assert_eq!(
            lane.test_next(),
            Some(ClientWriteItem::Stream(lane_bytes(
                STREAM_FRAME_MAX_BYTES as u64,
                &all[STREAM_FRAME_MAX_BYTES..]
            )))
        );

        // One item over 64 KiB is split at the frame size.
        let huge: Vec<u8> = (0..STREAM_FRAME_MAX_BYTES * 2 + 3)
            .map(|i| (i % 251) as u8)
            .collect();
        lane.try_push(lane_bytes(7, &huge)).unwrap();
        let mut offset = 7;
        let mut rebuilt = Vec::new();
        while let Some(ClientWriteItem::Stream(StreamLaneItem::Bytes {
            offset: item_offset,
            bytes,
        })) = lane.test_next()
        {
            assert_eq!(
                item_offset, offset,
                "offsets stay contiguous across a split"
            );
            assert!(bytes.len() <= STREAM_FRAME_MAX_BYTES);
            offset += bytes.len() as u64;
            rebuilt.extend_from_slice(&bytes);
        }
        assert_eq!(rebuilt, huge);
        assert_eq!(lane.queue.lock_state().stream_bytes, 0);
    }

    // The real writer loop frames stream items as their wire messages, in
    // order, and turns a drained overflowed lane into one StreamResync for
    // the main loop (with the window unchanged).
    #[test]
    fn client_writer_frames_stream_items_and_nudges_resync_on_overflow() {
        let (mut client_stream, server_stream, _path) = local_stream_pair("client-writer-stream");
        let (writer, queue) = test_queue_writer();
        writer
            .stream
            .push_snapshot(lane_snapshot(5, b"replay"))
            .unwrap();
        writer.stream.try_push(lane_bytes(5, b"one ")).unwrap();
        writer.stream.try_push(lane_bytes(9, b"two")).unwrap();

        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let handle = std::thread::spawn(move || {
            client_writer_loop(server_stream, 9, queue, server_event_tx);
        });

        let read = |stream: &mut LocalStream| -> ServerMessage {
            protocol::read_message(stream, MAX_FRAME_SIZE).expect("read stream frame")
        };
        assert_eq!(
            read(&mut client_stream),
            ServerMessage::StreamSnapshot(Box::new(lane_snapshot(5, b"replay")))
        );
        assert_eq!(
            read(&mut client_stream),
            ServerMessage::StreamBytes {
                offset: 5,
                bytes: b"one two".to_vec(),
            }
        );

        writer.stream.mark_overflowed();
        match recv_server_event(&mut server_event_rx, "resync nudge") {
            ServerEvent::StreamResync {
                client_id: 9,
                history_rows: 0,
            } => {}
            other => panic!("expected StreamResync, got {other:?}"),
        }
        writer
            .stream
            .reset_with_snapshot(lane_snapshot(50, b""))
            .unwrap();
        assert_eq!(
            read(&mut client_stream),
            ServerMessage::StreamSnapshot(Box::new(lane_snapshot(50, b"")))
        );
        assert!(
            server_event_rx.try_recv().is_err(),
            "one nudge per overflow"
        );

        drop(writer);
        handle.join().expect("writer exits after senders drop");
    }

    /// Measures what one stream push costs the PTY reader while the writer
    /// thread drains concurrently, over six clients at once. The decision rule
    /// for the queue mutex is p99 <= 20 us. Run with `--ignored --nocapture`.
    #[test]
    #[ignore = "measurement; run explicitly"]
    fn stream_lane_push_cost_under_load() {
        const CLIENTS: usize = 6;
        const PUSHES: usize = 200_000;
        let sizes = [1usize, 7, 64, 512, 4096];
        let handles: Vec<_> = (0..CLIENTS)
            .map(|client| {
                std::thread::spawn(move || {
                    let (writer, queue) = test_queue_writer();
                    let stop = Arc::new(AtomicBool::new(false));
                    let drain_stop = stop.clone();
                    let drain = std::thread::spawn(move || {
                        let mut framed = 0usize;
                        while !drain_stop.load(Ordering::Relaxed) {
                            let item = {
                                let mut state = queue.lock_state();
                                queue.next_item(&mut state)
                            };
                            match item {
                                Some(ClientWriteItem::Stream(item)) => {
                                    framed += frame_stream_item(item).unwrap().len();
                                }
                                Some(_) => {}
                                None => std::thread::yield_now(),
                            }
                        }
                        framed
                    });
                    let mut samples = Vec::with_capacity(PUSHES);
                    let mut offset = 0u64;
                    let mut refused = 0usize;
                    for i in 0..PUSHES {
                        let size = sizes[(i + client) % sizes.len()];
                        let item = StreamLaneItem::Bytes {
                            offset,
                            bytes: bytes::Bytes::from(vec![b'x'; size]),
                        };
                        let start = std::time::Instant::now();
                        let result = writer.stream.try_push(item);
                        samples.push(start.elapsed().as_nanos() as u64);
                        match result {
                            Ok(()) => offset += size as u64,
                            Err(_) => {
                                refused += 1;
                                writer
                                    .stream
                                    .reset_with_snapshot(lane_snapshot(offset, b""))
                                    .ok();
                            }
                        }
                    }
                    stop.store(true, Ordering::Relaxed);
                    let framed = drain.join().unwrap();
                    (samples, refused, framed)
                })
            })
            .collect();
        let mut samples = Vec::new();
        let mut refused = 0;
        let mut framed = 0;
        for handle in handles {
            let (client_samples, client_refused, client_framed) = handle.join().unwrap();
            samples.extend(client_samples);
            refused += client_refused;
            framed += client_framed;
        }
        samples.sort_unstable();
        let pct = |p: f64| samples[((samples.len() as f64 * p) as usize).min(samples.len() - 1)];
        println!(
            "stream lane push cost over {} pushes ({CLIENTS} clients): p50 {} ns, p99 {} ns, p99.9 {} ns, max {} ns; refused {refused}; framed {framed} bytes",
            samples.len(),
            pct(0.50),
            pct(0.99),
            pct(0.999),
            samples[samples.len() - 1],
        );
        assert!(
            pct(0.99) <= 20_000,
            "p99 push over 20 us: switch to a lock-free ring"
        );
    }

    #[test]
    fn client_read_loop_stops_after_detach() {
        let (mut client_stream, server_stream, _path) = local_stream_pair("client-read-detach");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let read_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            client_read_loop(server_stream, 7, &server_event_tx, &read_quit)
        });

        let mut messages = Vec::new();
        protocol::write_message(&mut messages, &ClientMessage::Detach).unwrap();
        protocol::write_message(
            &mut messages,
            &ClientMessage::ClipboardImage {
                target: crate::protocol::ClientClipboardImageTarget::DirectTerminal,
                extension: "png".into(),
                data: vec![1, 2, 3],
            },
        )
        .unwrap();
        client_stream
            .write_all(&messages)
            .expect("write detach and trailing message");

        assert!(matches!(
            recv_server_event(&mut server_event_rx, "detach event"),
            ServerEvent::ClientDetach { client_id: 7 }
        ));
        handle
            .join()
            .expect("read thread join")
            .expect("read thread result");
        assert!(server_event_rx.try_recv().is_err());
    }

    #[test]
    fn client_read_loop_ignores_unknown_endpoint_control() {
        let (mut client_stream, server_stream, _path) =
            local_stream_pair("client-read-future-control");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let read_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            client_read_loop(server_stream, 7, &server_event_tx, &read_quit)
        });

        protocol::write_message(
            &mut client_stream,
            &ClientMessage::EndpointControl {
                kind: "future.optional.v1".into(),
                data: "{}".into(),
            },
        )
        .unwrap();
        protocol::write_message(&mut client_stream, &ClientMessage::Detach).unwrap();

        assert!(matches!(
            recv_server_event(&mut server_event_rx, "detach after future control"),
            ServerEvent::ClientDetach { client_id: 7 }
        ));
        handle
            .join()
            .expect("read thread join")
            .expect("read thread result");
    }

    #[test]
    fn client_read_loop_closes_on_unsafe_shell_resize() {
        let (mut client_stream, server_stream, _path) =
            local_stream_pair("client-read-unsafe-resize");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let read_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            client_read_loop(server_stream, 7, &server_event_tx, &read_quit)
        });

        protocol::write_message(
            &mut client_stream,
            &ClientMessage::ClientShellResize {
                cell_width_px: 8,
                cell_height_px: 16,
                surface_size: crate::protocol::ClientSurfaceSize {
                    cols: MAX_CLIENT_SHELL_DIMENSION,
                    rows: MAX_CLIENT_SHELL_DIMENSION,
                },
                pixel_mouse: false,
            },
        )
        .unwrap();

        assert!(matches!(
            recv_server_event(&mut server_event_rx, "unsafe resize disconnect"),
            ServerEvent::ClientDisconnected { client_id: 7 }
        ));
        handle
            .join()
            .expect("read thread join")
            .expect("read thread result");
    }

    #[test]
    fn client_read_loop_rejects_oversized_bracketed_paste_without_disconnect() {
        let (mut client_stream, server_stream, _path) = local_stream_pair("client-read-oversized");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let read_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            client_read_loop(server_stream, 7, &server_event_tx, &read_quit)
        });

        protocol::write_message(
            &mut client_stream,
            &ClientMessage::Input {
                data: bracketed_paste_with_total_len(MAX_INPUT_PAYLOAD),
            },
        )
        .expect("write maximum-size bracketed paste");

        match recv_server_event(&mut server_event_rx, "maximum-size paste event") {
            ServerEvent::ClientInput { client_id, data } => {
                assert_eq!(client_id, 7);
                assert_eq!(data.len(), MAX_INPUT_PAYLOAD);
            }
            other => panic!("expected maximum-size ClientInput, got {other:?}"),
        }

        protocol::write_message(
            &mut client_stream,
            &ClientMessage::Input {
                data: bracketed_paste_with_total_len(MAX_INPUT_PAYLOAD + 1),
            },
        )
        .expect("write oversized bracketed paste");

        match recv_server_event(&mut server_event_rx, "oversized paste rejection") {
            ServerEvent::ClientPasteRejected {
                client_id,
                size,
                max,
            } => {
                assert_eq!(client_id, 7);
                assert_eq!(size, MAX_INPUT_PAYLOAD + 1);
                assert_eq!(max, MAX_INPUT_PAYLOAD);
            }
            ServerEvent::ClientDisconnected { .. } => {
                panic!("oversized input must be rejected without disconnecting the client")
            }
            other => panic!("expected ClientPasteRejected, got {other:?}"),
        }

        protocol::write_message(
            &mut client_stream,
            &ClientMessage::Input {
                data: b"still connected".to_vec(),
            },
        )
        .expect("write valid input after rejection");

        match recv_server_event(&mut server_event_rx, "valid input after rejection") {
            ServerEvent::ClientInput { client_id, data } => {
                assert_eq!(client_id, 7);
                assert_eq!(data, b"still connected");
            }
            other => panic!("expected ClientInput after rejection, got {other:?}"),
        }

        drop(client_stream);
        should_quit.store(true, Ordering::Release);
        handle
            .join()
            .expect("read thread join")
            .expect("read thread result");
    }

    #[test]
    fn client_read_loop_disconnects_oversized_non_paste_input() {
        let (mut client_stream, server_stream, _path) =
            local_stream_pair("client-read-oversized-non-paste");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let read_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            client_read_loop(server_stream, 7, &server_event_tx, &read_quit)
        });

        protocol::write_message(
            &mut client_stream,
            &ClientMessage::Input {
                data: vec![b'x'; MAX_INPUT_PAYLOAD + 1],
            },
        )
        .expect("write oversized non-paste input");

        assert!(matches!(
            recv_server_event(&mut server_event_rx, "oversized non-paste disconnect"),
            ServerEvent::ClientDisconnected { client_id: 7 }
        ));

        drop(client_stream);
        should_quit.store(true, Ordering::Release);
        handle
            .join()
            .expect("read thread join")
            .expect("read thread result");
    }

    #[test]
    fn client_read_loop_disconnects_marker_wrapped_invalid_utf8() {
        let (mut client_stream, server_stream, _path) =
            local_stream_pair("client-read-invalid-utf8-paste");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let read_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            client_read_loop(server_stream, 7, &server_event_tx, &read_quit)
        });
        let mut data = bracketed_paste_with_total_len(MAX_INPUT_PAYLOAD + 1);
        data[b"\x1b[200~".len()] = 0xff;

        protocol::write_message(&mut client_stream, &ClientMessage::Input { data })
            .expect("write marker-wrapped invalid UTF-8 input");

        assert!(matches!(
            recv_server_event(&mut server_event_rx, "invalid UTF-8 input disconnect"),
            ServerEvent::ClientDisconnected { client_id: 7 }
        ));

        drop(client_stream);
        should_quit.store(true, Ordering::Release);
        handle
            .join()
            .expect("read thread join")
            .expect("read thread result");
    }

    #[test]
    fn client_read_loop_uses_authoritative_shell_resize_surface() {
        let (mut client_stream, server_stream, _path) = local_stream_pair("client-read-resize");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let read_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            client_read_loop(server_stream, 7, &server_event_tx, &read_quit)
        });

        protocol::write_message(
            &mut client_stream,
            &ClientMessage::ClientShellResize {
                cell_width_px: 8,
                cell_height_px: 16,
                surface_size: crate::protocol::ClientSurfaceSize { cols: 60, rows: 15 },
                pixel_mouse: true,
            },
        )
        .expect("write shell resize");
        assert!(matches!(
            recv_server_event(&mut server_event_rx, "shell resize"),
            ServerEvent::ClientShellResize {
                client_id: 7,
                surface_cols: 60,
                surface_rows: 15,
                cell_width_px: 8,
                cell_height_px: 16,
                pixel_mouse: true,
            }
        ));

        protocol::write_message(&mut client_stream, &ClientMessage::Detach).expect("write detach");
        assert!(matches!(
            recv_server_event(&mut server_event_rx, "detach event"),
            ServerEvent::ClientDetach { client_id: 7 }
        ));
        handle
            .join()
            .expect("read thread join")
            .expect("read thread result");
    }

    #[test]
    fn client_read_loop_keeps_single_host_theme_updates_ordered_and_palette_bounded() {
        let (mut client_stream, server_stream, _path) = local_stream_pair("client-read-host-theme");
        let (server_event_tx, mut server_event_rx) = mpsc::channel(4);
        let should_quit = Arc::new(AtomicBool::new(false));
        let read_quit = should_quit.clone();
        let handle = std::thread::spawn(move || {
            client_read_loop(server_stream, 7, &server_event_tx, &read_quit)
        });

        let colors = (0..=u8::MAX)
            .map(|index| {
                (
                    index,
                    crate::protocol::ClientHostColor {
                        r: index,
                        g: 0,
                        b: 0,
                    },
                )
            })
            .collect();
        protocol::write_message(
            &mut client_stream,
            &ClientMessage::ClientShellHostTheme {
                update: crate::protocol::ClientHostThemeUpdate::PaletteColors(colors),
            },
        )
        .expect("write bounded palette update");
        protocol::write_message(
            &mut client_stream,
            &ClientMessage::ClientShellHostTheme {
                update: crate::protocol::ClientHostThemeUpdate::Appearance(
                    crate::protocol::ClientHostAppearance::Dark,
                ),
            },
        )
        .expect("write ordered appearance update");

        assert!(matches!(
            recv_server_event(&mut server_event_rx, "bounded palette update"),
            ServerEvent::ClientShellHostTheme {
                client_id: 7,
                update: crate::protocol::ClientHostThemeUpdate::PaletteColors(colors),
            } if colors.len() == 256
        ));
        assert!(matches!(
            recv_server_event(&mut server_event_rx, "ordered appearance update"),
            ServerEvent::ClientShellHostTheme {
                client_id: 7,
                update: crate::protocol::ClientHostThemeUpdate::Appearance(
                    crate::protocol::ClientHostAppearance::Dark
                ),
            }
        ));

        let colors = vec![(0, crate::protocol::ClientHostColor { r: 0, g: 0, b: 0 },); 257];
        protocol::write_message(
            &mut client_stream,
            &ClientMessage::ClientShellHostTheme {
                update: crate::protocol::ClientHostThemeUpdate::PaletteColors(colors),
            },
        )
        .expect("write oversized palette update");
        assert!(matches!(
            recv_server_event(&mut server_event_rx, "oversized palette disconnect"),
            ServerEvent::ClientDisconnected { client_id: 7 }
        ));

        drop(client_stream);
        should_quit.store(true, Ordering::Release);
        handle
            .join()
            .expect("read thread join")
            .expect("read thread result");
    }

    #[test]
    fn pane_input_limits_charge_scroll_repeats() {
        let oversized_scroll = ClientPaneInputEvent::Mouse {
            kind: crate::protocol::ClientMouseKind::ScrollUp,
            position: crate::protocol::ClientMousePosition::Cell { column: 0, row: 0 },
            geometry: None,
            modifiers: 0,
            lines: (MAX_INPUT_EVENT_BATCH + 1) as u16,
        };
        assert_eq!(
            pane_input_event_limit(&[oversized_scroll]),
            InputEventLimit::TooManyEvents
        );
    }

    #[test]
    fn handshake_timeout_is_within_five_second_deadline() {
        // The handshake timeout must be short enough that
        // the connection is guaranteed to close within 5 seconds even with
        // OS overhead (thread scheduling, timer slack, cleanup).
        assert!(
            HANDSHAKE_TIMEOUT < Duration::from_secs(5),
            "HANDSHAKE_TIMEOUT ({:?}) must be less than 5 seconds to guarantee \
             connection close within the 5-second deadline",
            HANDSHAKE_TIMEOUT
        );
    }
}

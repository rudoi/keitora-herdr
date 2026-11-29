// Modified by Keitora (keitora-herdr, a fork of herdr v0.9.5): the stream tee that mirrors pane VT input to byte stream clients.

//! The stream tee: every byte the pane's VT engine consumes, mirrored in order
//! to byte stream subscribers, with zero-width events for state changes that
//! have no byte form.
//!
//! The tee lives in `GhosttyPaneCore` and is only touched under the pane's core
//! lock, at the same place as the VT mutation it mirrors, so a Snapshot taken
//! under that lock at offset N is followed by exactly the bytes from N.

use bytes::Bytes;

use crate::protocol::{
    StreamEvent, StreamSnapshot, StreamSnapshotReason, STREAM_HISTORY_CHUNK_ROWS_MAX,
    STREAM_SNAPSHOT_CELL_BUDGET,
};

/// One item queued for a stream client, in stream order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StreamLaneItem {
    Snapshot(Box<StreamSnapshot>),
    /// `offset` is the Stream offset of `bytes[0]`.
    Bytes {
        offset: u64,
        bytes: Bytes,
    },
    /// `offset` is the offset of the next byte after the change.
    Event {
        offset: u64,
        event: StreamEvent,
    },
    HistoryChunk(StreamHistoryChunk),
}

impl StreamLaneItem {
    /// Bytes this item counts against a lane budget.
    pub(crate) fn budget_bytes(&self) -> usize {
        match self {
            Self::Snapshot(snapshot) => match &snapshot.payload {
                crate::protocol::StreamSnapshotPayload::VtReplay { ansi, .. } => ansi.len(),
            },
            Self::Bytes { bytes, .. } => bytes.len(),
            Self::Event { .. } => std::mem::size_of::<StreamEvent>(),
            Self::HistoryChunk(chunk) => chunk.ansi.len(),
        }
    }
}

/// Rows `first_row..before_row` of the pane's history, oldest first, as a
/// replay. Not tied to the Stream offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StreamHistoryChunk {
    pub before_row: u64,
    pub first_row: u64,
    pub oldest_row: u64,
    pub history_epoch: u32,
    pub rows: u16,
    pub ansi: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamPushError {
    /// The lane is over budget or overflowed; the subscriber needs a Snapshot.
    Full,
    /// The client is gone.
    Disconnected,
}

/// Where a subscriber's items go. Pushes never block. Snapshots and history
/// chunks are always accepted; bytes and events are bounded.
pub(crate) trait StreamLane: Send + std::fmt::Debug {
    fn try_push(&self, item: StreamLaneItem) -> Result<(), StreamPushError>;
    fn push_snapshot(&self, snapshot: StreamSnapshot) -> Result<(), StreamPushError>;
    fn push_history_chunk(&self, chunk: StreamHistoryChunk) -> Result<(), StreamPushError>;
    /// Drops everything queued, then queues `snapshot` and accepts pushes again.
    fn reset_with_snapshot(&self, snapshot: StreamSnapshot) -> Result<(), StreamPushError>;
    /// Drops everything queued and refuses pushes until the next reset.
    fn mark_overflowed(&self);
}

/// A test lane: the same contract as a client's stream lane, without a
/// writer, so pane tests can read what the tee queued.
#[cfg(test)]
mod test_lane {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use super::{StreamHistoryChunk, StreamLane, StreamLaneItem, StreamPushError};
    use crate::protocol::StreamSnapshot;

    /// Budget of the in-memory sink, in queued bytes.
    const STREAM_SINK_MAX_BYTES: usize = 4 * 1024 * 1024;

    /// A bounded in-memory lane that tests drain directly.
    #[derive(Debug, Clone)]
    pub(crate) struct StreamSink {
        state: Arc<Mutex<StreamSinkState>>,
    }

    #[derive(Debug)]
    struct StreamSinkState {
        items: VecDeque<StreamLaneItem>,
        queued_bytes: usize,
        budget: usize,
        overflowed: bool,
        closed: bool,
    }

    impl Default for StreamSink {
        fn default() -> Self {
            Self::with_budget(STREAM_SINK_MAX_BYTES)
        }
    }

    impl StreamSink {
        pub(crate) fn with_budget(budget: usize) -> Self {
            Self {
                state: Arc::new(Mutex::new(StreamSinkState {
                    items: VecDeque::new(),
                    queued_bytes: 0,
                    budget,
                    overflowed: false,
                    closed: false,
                })),
            }
        }

        /// Takes every queued item, oldest first.
        pub(crate) fn drain(&self) -> Vec<StreamLaneItem> {
            let mut state = self.lock();
            state.queued_bytes = 0;
            state.items.drain(..).collect()
        }

        /// Whether the lane dropped its queue and waits for a Snapshot.
        pub(crate) fn is_overflowed(&self) -> bool {
            self.lock().overflowed
        }

        /// Refuses every later push with `Disconnected`.
        pub(crate) fn close(&self) {
            let mut state = self.lock();
            state.closed = true;
            state.items.clear();
            state.queued_bytes = 0;
        }

        fn lock(&self) -> std::sync::MutexGuard<'_, StreamSinkState> {
            self.state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        }

        fn push_unbounded(&self, item: StreamLaneItem) -> Result<(), StreamPushError> {
            let mut state = self.lock();
            if state.closed {
                return Err(StreamPushError::Disconnected);
            }
            state.queued_bytes += item.budget_bytes();
            state.items.push_back(item);
            Ok(())
        }
    }

    impl StreamLane for StreamSink {
        fn try_push(&self, item: StreamLaneItem) -> Result<(), StreamPushError> {
            let mut state = self.lock();
            if state.closed {
                return Err(StreamPushError::Disconnected);
            }
            let size = item.budget_bytes();
            if state.overflowed || state.queued_bytes + size > state.budget {
                return Err(StreamPushError::Full);
            }
            state.queued_bytes += size;
            state.items.push_back(item);
            Ok(())
        }

        fn push_snapshot(&self, snapshot: StreamSnapshot) -> Result<(), StreamPushError> {
            self.push_unbounded(StreamLaneItem::Snapshot(Box::new(snapshot)))
        }

        fn push_history_chunk(&self, chunk: StreamHistoryChunk) -> Result<(), StreamPushError> {
            self.push_unbounded(StreamLaneItem::HistoryChunk(chunk))
        }

        fn reset_with_snapshot(&self, snapshot: StreamSnapshot) -> Result<(), StreamPushError> {
            {
                let mut state = self.lock();
                state.items.clear();
                state.queued_bytes = 0;
                state.overflowed = false;
            }
            self.push_snapshot(snapshot)
        }

        fn mark_overflowed(&self) {
            let mut state = self.lock();
            state.items.clear();
            state.queued_bytes = 0;
            state.overflowed = true;
        }
    }
}
#[cfg(test)]
pub(crate) use test_lane::StreamSink;

/// History rows a Snapshot carries: the subscriber's window, cut to what the
/// cell budget leaves after the screen. The screen is always sent whole, so a
/// screen at or over the budget carries no history.
pub(crate) fn snapshot_history_rows(window: u16, cols: u16, rows: u16) -> usize {
    let cols = usize::from(cols.max(1));
    let budget_rows = STREAM_SNAPSHOT_CELL_BUDGET.saturating_sub(cols * usize::from(rows)) / cols;
    usize::from(window).min(budget_rows)
}

/// Rows one history chunk may carry at `cols` columns.
pub(crate) fn history_chunk_rows(cols: u16) -> usize {
    usize::from(STREAM_HISTORY_CHUNK_ROWS_MAX)
        .min(STREAM_SNAPSHOT_CELL_BUDGET / usize::from(cols.max(1)))
}

/// The absolute rows `first..before` a chunk request reads: at most `rows`
/// rows just above `before_row`, within the retained history
/// `oldest_row..history_end`. Empty when nothing retained lies above
/// `before_row`.
pub(crate) fn history_chunk_range(
    before_row: u64,
    rows: usize,
    oldest_row: u64,
    history_end: u64,
) -> (u64, u64) {
    let before = before_row.min(history_end);
    if before <= oldest_row {
        return (before, before);
    }
    let first = before.saturating_sub(rows as u64).max(oldest_row);
    (first, before)
}

/// Re-place the history anchor once it sits this many screen heights above
/// the active area, so it stays far from the pruned top of history.
const ANCHOR_DRIFT_SCREENS: usize = 1;

#[derive(Debug)]
struct HistoryAnchor {
    row: crate::ghostty::TrackedRow,
    /// Screen row of `row` at the last sync.
    last_y: usize,
}

#[derive(Debug)]
struct StreamSubscriber {
    client_id: u64,
    lane: Box<dyn StreamLane>,
    /// The clamped history window.
    history_rows: u16,
    /// Set on overflow or invalidation; pushes skip this subscriber until a
    /// fresh Snapshot resets its lane.
    needs_snapshot: bool,
    /// Why the next Snapshot is owed, when the tee decided it.
    pending_reason: Option<StreamSnapshotReason>,
    /// The last Snapshot was the alternate screen; returning to the primary
    /// screen owes a fresh one.
    primary_omitted: bool,
}

/// Mirrors the pane's VT input to byte stream subscribers. See the module docs.
#[derive(Debug, Default)]
pub(crate) struct StreamTee {
    /// Stream offset of the next byte. Counts every byte the VT engine was fed
    /// since the pane started in this server process, PTY or synthetic.
    offset: u64,
    /// History rows the scrollback cap dropped off the top: the absolute index
    /// of the oldest retained row.
    evicted_rows: u64,
    /// Bumped whenever history is renumbered (resize, invalidation).
    history_epoch: u32,
    anchor: Option<HistoryAnchor>,
    subscribers: Vec<StreamSubscriber>,
}

impl StreamTee {
    pub(crate) fn offset(&self) -> u64 {
        self.offset
    }

    pub(crate) fn evicted_rows(&self) -> u64 {
        self.evicted_rows
    }

    pub(crate) fn history_epoch(&self) -> u32 {
        self.history_epoch
    }

    #[cfg(test)]
    pub(crate) fn has_subscribers(&self) -> bool {
        !self.subscribers.is_empty()
    }

    pub(crate) fn is_subscribed(&self, client_id: u64) -> bool {
        self.subscribers
            .iter()
            .any(|subscriber| subscriber.client_id == client_id)
    }

    #[cfg(test)]
    pub(crate) fn subscriber_needs_snapshot(&self, client_id: u64) -> Option<bool> {
        self.subscriber(client_id)
            .map(|subscriber| subscriber.needs_snapshot)
    }

    /// Mirrors bytes the VT engine just consumed. Without subscribers this
    /// only advances the offset.
    pub(crate) fn push_bytes(&mut self, terminal: &crate::ghostty::Terminal, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        if !self.subscribers.is_empty() {
            self.sync_history(terminal);
            let chunk = Bytes::copy_from_slice(bytes);
            let offset = self.offset;
            self.push_to_all(|| StreamLaneItem::Bytes {
                offset,
                bytes: chunk.clone(),
            });
        }
        self.offset += bytes.len() as u64;
        if self
            .subscribers
            .iter()
            .any(|subscriber| subscriber.primary_omitted && !subscriber.needs_snapshot)
            && terminal.active_screen().ok() == Some(crate::ghostty::ActiveScreen::Primary)
        {
            for subscriber in &mut self.subscribers {
                if subscriber.primary_omitted {
                    subscriber.primary_omitted = false;
                    subscriber.owe_snapshot(StreamSnapshotReason::Invalidated);
                }
            }
        }
    }

    /// Bytes written while the pane is being seeded, before any subscriber
    /// can exist.
    pub(crate) fn push_seed_bytes(&mut self, terminal: &crate::ghostty::Terminal, bytes: &[u8]) {
        debug_assert!(
            self.subscribers.is_empty(),
            "pane seeding runs before any stream subscriber"
        );
        self.push_bytes(terminal, bytes);
    }

    /// A state change with no byte form, at the current offset.
    pub(crate) fn push_event(&mut self, event: StreamEvent) {
        if self.subscribers.is_empty() {
            return;
        }
        let offset = self.offset;
        self.push_to_all(|| StreamLaneItem::Event {
            offset,
            event: event.clone(),
        });
    }

    /// A seed-time event, before any subscriber can exist.
    #[cfg(unix)]
    pub(crate) fn push_seed_event(&mut self, event: StreamEvent) {
        debug_assert!(
            self.subscribers.is_empty(),
            "pane seeding runs before any stream subscriber"
        );
        self.push_event(event);
    }

    /// The pane was resized: history was reflowed and renumbered.
    pub(crate) fn resized(
        &mut self,
        terminal: &crate::ghostty::Terminal,
        cols: u16,
        rows: u16,
        cell_width_px: u32,
        cell_height_px: u32,
    ) {
        self.history_epoch = self.history_epoch.wrapping_add(1);
        self.rebaseline_anchor(terminal);
        self.push_event(StreamEvent::Resize {
            cols,
            rows,
            cell_width_px,
            cell_height_px,
        });
    }

    /// Something changed the grid without bytes: every subscriber drops what
    /// is queued and gets a fresh Snapshot through the resync path.
    pub(crate) fn invalidate_all(&mut self) {
        self.history_epoch = self.history_epoch.wrapping_add(1);
        self.anchor = None;
        for subscriber in &mut self.subscribers {
            subscriber.owe_snapshot(StreamSnapshotReason::Invalidated);
        }
    }

    /// Brings `evicted_rows` up to date. Called under the core lock before
    /// anything reads absolute history rows.
    pub(crate) fn sync_history(&mut self, terminal: &crate::ghostty::Terminal) {
        if terminal.max_scrollback() == 0 {
            // No history is retained, so there is nothing to number.
            self.anchor = None;
            return;
        }
        let primary = terminal.active_screen().ok() == Some(crate::ghostty::ActiveScreen::Primary);
        let lost = match &mut self.anchor {
            Some(anchor) => match anchor.row.screen_row() {
                Some(y) if y <= anchor.last_y => {
                    self.evicted_rows += (anchor.last_y - y) as u64;
                    anchor.last_y = y;
                    false
                }
                _ => true,
            },
            None => false,
        };
        if lost {
            // The anchor was pruned or moved down: the numbering is lost, so
            // subscribers start a new history epoch from a fresh Snapshot.
            self.invalidate_all();
        }
        if !primary {
            // The anchor tracks the primary screen, which does not change
            // while the alternate screen is active.
            return;
        }
        let (Ok(total), Ok(rows)) = (terminal.total_rows(), terminal.rows()) else {
            return;
        };
        let active_top = total.saturating_sub(usize::from(rows));
        let drift_limit = usize::from(rows) * ANCHOR_DRIFT_SCREENS;
        let stale = self
            .anchor
            .as_ref()
            .is_none_or(|anchor| active_top.saturating_sub(anchor.last_y) >= drift_limit);
        if stale {
            self.anchor = terminal
                .track_screen_row(active_top)
                .ok()
                .map(|row| HistoryAnchor {
                    row,
                    last_y: active_top,
                });
        }
    }

    /// Re-reads the anchor's row after a reflow without counting the move as
    /// eviction.
    fn rebaseline_anchor(&mut self, terminal: &crate::ghostty::Terminal) {
        match self.anchor.as_mut().and_then(|anchor| {
            let y = anchor.row.screen_row()?;
            anchor.last_y = y;
            Some(())
        }) {
            Some(()) => {}
            None => self.anchor = None,
        }
        self.sync_history(terminal);
    }

    /// Registers a subscriber whose Snapshot was just queued on `lane`.
    pub(crate) fn add_subscriber(
        &mut self,
        client_id: u64,
        lane: Box<dyn StreamLane>,
        history_rows: u16,
        primary_omitted: bool,
    ) {
        self.subscribers
            .retain(|subscriber| subscriber.client_id != client_id);
        self.subscribers.push(StreamSubscriber {
            client_id,
            lane,
            history_rows,
            needs_snapshot: false,
            pending_reason: None,
            primary_omitted,
        });
    }

    pub(crate) fn remove_subscriber(&mut self, client_id: u64) -> bool {
        let before = self.subscribers.len();
        self.subscribers
            .retain(|subscriber| subscriber.client_id != client_id);
        self.subscribers.len() != before
    }

    /// The subscriber's history window, after `window` (when non-zero)
    /// replaces it.
    pub(crate) fn update_window(&mut self, client_id: u64, window: u16) -> Option<u16> {
        let subscriber = self.subscriber_mut(client_id)?;
        if window != 0 {
            subscriber.history_rows = window;
        }
        Some(subscriber.history_rows)
    }

    /// The reason the next Snapshot for `client_id` carries: the tee's own
    /// reason if it marked the subscriber, else `requested`.
    pub(crate) fn resnapshot_reason(
        &self,
        client_id: u64,
        requested: StreamSnapshotReason,
    ) -> Option<StreamSnapshotReason> {
        let subscriber = self.subscriber(client_id)?;
        Some(subscriber.pending_reason.unwrap_or(requested))
    }

    /// Resets the subscriber's lane with a fresh Snapshot and resumes pushes.
    pub(crate) fn reset_subscriber(
        &mut self,
        client_id: u64,
        snapshot: StreamSnapshot,
        primary_omitted: bool,
    ) -> bool {
        let Some(index) = self
            .subscribers
            .iter()
            .position(|subscriber| subscriber.client_id == client_id)
        else {
            return false;
        };
        let subscriber = &mut self.subscribers[index];
        if subscriber.lane.reset_with_snapshot(snapshot).is_err() {
            self.subscribers.remove(index);
            return false;
        }
        subscriber.needs_snapshot = false;
        subscriber.pending_reason = None;
        subscriber.primary_omitted = primary_omitted;
        true
    }

    /// Queues a history chunk for the subscriber; never touches the offset or
    /// its Snapshot state.
    pub(crate) fn push_history_chunk(&mut self, client_id: u64, chunk: StreamHistoryChunk) -> bool {
        let Some(index) = self
            .subscribers
            .iter()
            .position(|subscriber| subscriber.client_id == client_id)
        else {
            return false;
        };
        if self.subscribers[index]
            .lane
            .push_history_chunk(chunk)
            .is_err()
        {
            self.subscribers.remove(index);
            return false;
        }
        true
    }

    fn subscriber(&self, client_id: u64) -> Option<&StreamSubscriber> {
        self.subscribers
            .iter()
            .find(|subscriber| subscriber.client_id == client_id)
    }

    fn subscriber_mut(&mut self, client_id: u64) -> Option<&mut StreamSubscriber> {
        self.subscribers
            .iter_mut()
            .find(|subscriber| subscriber.client_id == client_id)
    }

    fn push_to_all(&mut self, item: impl Fn() -> StreamLaneItem) {
        self.subscribers.retain_mut(|subscriber| {
            if subscriber.needs_snapshot {
                return true;
            }
            match subscriber.lane.try_push(item()) {
                Ok(()) => true,
                Err(StreamPushError::Full) => {
                    subscriber.owe_snapshot(StreamSnapshotReason::Overflow);
                    true
                }
                Err(StreamPushError::Disconnected) => false,
            }
        });
    }
}

impl StreamSubscriber {
    fn owe_snapshot(&mut self, reason: StreamSnapshotReason) {
        self.lane.mark_overflowed();
        self.needs_snapshot = true;
        self.pending_reason = Some(match self.pending_reason {
            // An overflow cannot downgrade an invalidation.
            Some(StreamSnapshotReason::Invalidated) => StreamSnapshotReason::Invalidated,
            _ => reason,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{StreamSnapshotPayload, StreamStateRecord};

    fn snapshot(offset: u64) -> StreamSnapshot {
        StreamSnapshot {
            offset,
            reason: StreamSnapshotReason::Subscribe,
            cols: 10,
            rows: 4,
            payload: StreamSnapshotPayload::VtReplay {
                ansi: Vec::new(),
                state: StreamStateRecord {
                    cols: 10,
                    rows: 4,
                    cell_width_px: 0,
                    cell_height_px: 0,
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

    fn terminal() -> crate::ghostty::Terminal {
        crate::ghostty::Terminal::new(10, 4, 10_000_000).unwrap()
    }

    fn subscribed(budget: usize) -> (StreamTee, StreamSink) {
        let mut tee = StreamTee::default();
        let sink = StreamSink::with_budget(budget);
        sink.push_snapshot(snapshot(0)).unwrap();
        tee.add_subscriber(1, Box::new(sink.clone()), 500, false);
        (tee, sink)
    }

    // With no subscriber a push only advances the offset: nothing is copied,
    // queued or tracked.
    #[test]
    fn push_bytes_without_subscribers_only_moves_the_offset() {
        let mut tee = StreamTee::default();
        let terminal = terminal();
        tee.push_bytes(&terminal, b"hello");
        tee.push_bytes(&terminal, b"");
        tee.push_event(StreamEvent::ColorScheme { light: None });
        assert_eq!(tee.offset(), 5);
        assert!(!tee.has_subscribers());
        assert!(tee.anchor.is_none());
        assert_eq!((tee.evicted_rows(), tee.history_epoch()), (0, 0));
    }

    // Bytes carry the offset of their first byte and events the offset of
    // the next byte, so the client can check contiguity.
    #[test]
    fn pushed_items_carry_contiguous_offsets() {
        let (mut tee, sink) = subscribed(1 << 20);
        let terminal = terminal();
        tee.push_bytes(&terminal, b"abc");
        tee.push_event(StreamEvent::ColorScheme { light: Some(true) });
        tee.push_bytes(&terminal, b"de");
        let items = sink.drain();
        assert_eq!(
            items[1..],
            [
                StreamLaneItem::Bytes {
                    offset: 0,
                    bytes: Bytes::from_static(b"abc"),
                },
                StreamLaneItem::Event {
                    offset: 3,
                    event: StreamEvent::ColorScheme { light: Some(true) },
                },
                StreamLaneItem::Bytes {
                    offset: 3,
                    bytes: Bytes::from_static(b"de"),
                },
            ]
        );
        assert_eq!(tee.offset(), 5);
    }

    // An over-budget push drops the queue and flags the subscriber; later
    // pushes skip it until a Snapshot resets the lane.
    #[test]
    fn overflow_flags_the_subscriber_until_a_reset() {
        let (mut tee, sink) = subscribed(4);
        sink.drain();
        let terminal = terminal();
        tee.push_bytes(&terminal, b"12");
        tee.push_bytes(&terminal, b"345");
        assert!(sink.is_overflowed());
        assert_eq!(tee.subscriber_needs_snapshot(1), Some(true));
        assert_eq!(
            tee.resnapshot_reason(1, StreamSnapshotReason::Requested),
            Some(StreamSnapshotReason::Overflow)
        );
        tee.push_bytes(&terminal, b"6");
        assert!(sink.drain().is_empty());

        assert!(tee.reset_subscriber(1, snapshot(6), false));
        tee.push_bytes(&terminal, b"7");
        assert_eq!(
            sink.drain(),
            [
                StreamLaneItem::Snapshot(Box::new(snapshot(6))),
                StreamLaneItem::Bytes {
                    offset: 6,
                    bytes: Bytes::from_static(b"7"),
                },
            ]
        );
        assert_eq!(
            tee.resnapshot_reason(1, StreamSnapshotReason::Requested),
            Some(StreamSnapshotReason::Requested)
        );
    }

    // A closed lane drops its subscriber on the next push.
    #[test]
    fn disconnected_lane_drops_the_subscriber() {
        let (mut tee, sink) = subscribed(1 << 20);
        sink.close();
        tee.push_bytes(&terminal(), b"x");
        assert!(!tee.is_subscribed(1));
    }

    // Invalidation outranks overflow as the reason for the owed Snapshot, and
    // bumps the history epoch.
    #[test]
    fn invalidation_owes_an_invalidated_snapshot() {
        let (mut tee, sink) = subscribed(1);
        tee.invalidate_all();
        assert!(sink.is_overflowed());
        tee.push_bytes(&terminal(), b"overflow");
        assert_eq!(
            tee.resnapshot_reason(1, StreamSnapshotReason::Requested),
            Some(StreamSnapshotReason::Invalidated)
        );
        assert_eq!(tee.history_epoch(), 1);
    }

    // The Snapshot's history is the window cut to the cell budget, and the
    // screen alone never shrinks below itself.
    #[test]
    fn snapshot_history_rows_fit_the_cell_budget() {
        assert_eq!(snapshot_history_rows(500, 80, 24), 500);
        assert_eq!(snapshot_history_rows(10_000, 80, 24), 1851);
        assert_eq!(snapshot_history_rows(10_000, 200, 60), 690);
        assert_eq!(snapshot_history_rows(10_000, 120, 150), 1100);
        assert_eq!(snapshot_history_rows(500, 1000, 200), 0);
        assert_eq!(snapshot_history_rows(0, 80, 24), 0);
    }

    // Chunks hold at most 500 rows, fewer at widths where 500 rows exceed the
    // cell budget.
    #[test]
    fn history_chunk_rows_are_capped_by_rows_and_cells() {
        assert_eq!(history_chunk_rows(80), 500);
        assert_eq!(history_chunk_rows(300), 500);
        assert_eq!(history_chunk_rows(400), 375);
        assert_eq!(history_chunk_rows(0), 500);
    }

    // A chunk range never reaches below the oldest retained row or above the
    // end of history, and is empty when nothing retained lies above it.
    #[test]
    fn history_chunk_range_clamps_to_retained_history() {
        assert_eq!(history_chunk_range(1000, 500, 0, 2000), (500, 1000));
        assert_eq!(history_chunk_range(1000, 500, 700, 2000), (700, 1000));
        assert_eq!(history_chunk_range(600, 500, 700, 2000), (600, 600));
        assert_eq!(history_chunk_range(700, 500, 700, 2000), (700, 700));
        assert_eq!(history_chunk_range(5000, 500, 0, 2000), (1500, 2000));
    }

    // The anchor counts rows pruned off the top of history as evicted.
    #[test]
    fn sync_history_counts_pruned_rows() {
        let mut tee = StreamTee::default();
        let mut terminal = crate::ghostty::Terminal::new(40, 5, 1).unwrap();
        tee.sync_history(&terminal);
        let line = format!("{}\r\n", "y".repeat(39));
        let mut written = 0u64;
        for _ in 0..40 {
            terminal.write(line.repeat(100).as_bytes());
            written += 100;
            tee.sync_history(&terminal);
        }
        let retained_history = (terminal.total_rows().unwrap() - 5) as u64;
        assert!(tee.evicted_rows() > 0, "the tiny cap pruned history");
        // Every line scrolled one row into history; what is not retained was
        // evicted. The first rows written fill the screen before scrolling.
        assert_eq!(tee.evicted_rows() + retained_history, written - 4);
        assert_eq!(tee.history_epoch(), 0, "numbering never lost");
    }
}

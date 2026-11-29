// Modified by Keitora (keitora-herdr, a fork of herdr v0.9.5): tests for the stream tee, its out-of-band events and the Snapshot.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::mpsc;

use super::super::stream::{StreamLaneItem, StreamSink};
use super::*;
use crate::protocol::{
    StreamEvent, StreamSnapshot, StreamSnapshotPayload, StreamSnapshotReason, StreamStateRecord,
};

const CLIENT: u64 = 1;

fn pane(cols: u16, rows: u16, scrollback: usize) -> (GhosttyPaneTerminal, mpsc::Sender<Bytes>) {
    let (tx, _rx) = mpsc::channel(64);
    let terminal = crate::ghostty::Terminal::new(cols, rows, scrollback).unwrap();
    (GhosttyPaneTerminal::new(terminal, tx.clone()).unwrap(), tx)
}

fn feed(pane: &GhosttyPaneTerminal, tx: &mpsc::Sender<Bytes>, bytes: &[u8]) {
    pane.process_pty_bytes(PaneId::from_raw(1), 0, bytes, tx);
}

fn subscribe(pane: &GhosttyPaneTerminal, window: u16) -> StreamSink {
    let sink = StreamSink::default();
    pane.stream_subscribe(CLIENT, Box::new(sink.clone()), window)
        .unwrap();
    sink
}

fn offset(pane: &GhosttyPaneTerminal) -> u64 {
    pane.core.lock().unwrap().stream.offset()
}

fn host_theme() -> crate::terminal_theme::TerminalTheme {
    crate::terminal_theme::TerminalTheme {
        foreground: Some(crate::terminal_theme::RgbColor {
            r: 0xaa,
            g: 0xbb,
            b: 0xcc,
        }),
        background: Some(crate::terminal_theme::RgbColor {
            r: 0x11,
            g: 0x22,
            b: 0x33,
        }),
        ..Default::default()
    }
}

fn expect_snapshot(item: &StreamLaneItem) -> (&StreamSnapshot, &[u8], &StreamStateRecord) {
    match item {
        StreamLaneItem::Snapshot(snapshot) => match &snapshot.payload {
            StreamSnapshotPayload::VtReplay { ansi, state } => (snapshot, ansi, state),
        },
        other => panic!("expected a Snapshot, got {other:?}"),
    }
}

/// A stream client: applies lane items to its own terminal the way the
/// client contract says, checking offsets as it goes.
struct Client {
    terminal: Option<crate::ghostty::Terminal>,
    next_offset: u64,
    snapshots: Vec<StreamSnapshotReason>,
}

impl Client {
    fn new() -> Self {
        Self {
            terminal: None,
            next_offset: 0,
            snapshots: Vec::new(),
        }
    }

    fn apply_all(&mut self, items: Vec<StreamLaneItem>) {
        for item in items {
            self.apply(item);
        }
    }

    fn apply(&mut self, item: StreamLaneItem) {
        match item {
            StreamLaneItem::Snapshot(snapshot) => {
                let StreamSnapshotPayload::VtReplay { ansi, state } = snapshot.payload;
                let mut terminal =
                    crate::ghostty::Terminal::new(snapshot.cols, snapshot.rows, 10_000_000)
                        .unwrap();
                terminal
                    .resize(
                        snapshot.cols,
                        snapshot.rows,
                        state.cell_width_px,
                        state.cell_height_px,
                    )
                    .unwrap();
                terminal.write(&ansi);
                apply_state(&mut terminal, &state);
                self.terminal = Some(terminal);
                self.next_offset = snapshot.offset;
                self.snapshots.push(snapshot.reason);
            }
            StreamLaneItem::Bytes { offset, bytes } => {
                assert_eq!(offset, self.next_offset, "bytes are contiguous");
                self.terminal().write(&bytes);
                self.next_offset += bytes.len() as u64;
            }
            StreamLaneItem::Event { offset, event } => {
                assert_eq!(offset, self.next_offset, "events sit between bytes");
                let terminal = self.terminal();
                match event {
                    StreamEvent::Resize {
                        cols,
                        rows,
                        cell_width_px,
                        cell_height_px,
                    } => terminal
                        .resize(cols, rows, cell_width_px, cell_height_px)
                        .unwrap(),
                    StreamEvent::DefaultPalette { palette } => {
                        let mut colors = [crate::ghostty::RgbColor::default(); 256];
                        for (slot, [r, g, b]) in colors.iter_mut().zip(palette) {
                            *slot = crate::ghostty::RgbColor { r, g, b };
                        }
                        terminal.set_default_palette(&colors).unwrap();
                    }
                    StreamEvent::ColorScheme { light } => {
                        terminal.set_color_scheme(light.map(|light| {
                            if light {
                                crate::ghostty::ColorScheme::Light
                            } else {
                                crate::ghostty::ColorScheme::Dark
                            }
                        }));
                    }
                    StreamEvent::Mode { mode, enabled } => {
                        terminal.mode_set(mode, enabled).unwrap();
                    }
                }
            }
            StreamLaneItem::HistoryChunk(_) => {}
        }
    }

    fn terminal(&mut self) -> &mut crate::ghostty::Terminal {
        self.terminal.as_mut().expect("a Snapshot came first")
    }
}

/// Applies the authoritative state a Snapshot carries beside its replay.
fn apply_state(terminal: &mut crate::ghostty::Terminal, state: &StreamStateRecord) {
    for &(mode, enabled) in &state.modes {
        terminal.write(format!("\x1b[?{mode}{}", if enabled { 'h' } else { 'l' }).as_bytes());
    }
    for (command, color) in [(10, state.default_fg), (11, state.default_bg)] {
        if let Some([r, g, b]) = color {
            terminal.write(format!("\x1b]{command};rgb:{r:02x}/{g:02x}/{b:02x}\x1b\\").as_bytes());
        }
    }
    terminal.write(format!("\x1b[{};{}H", state.cursor_y + 1, state.cursor_x + 1).as_bytes());
}

/// The last `rows` rows of a terminal, soft wraps unwrapped, plus its cursor.
fn tail(terminal: &crate::ghostty::Terminal, rows: usize) -> (String, u16, u16) {
    let total = terminal.total_rows().unwrap();
    let cols = terminal.cols().unwrap();
    let grid = terminal
        .read_ansi_screen(
            (0, total.saturating_sub(rows) as u32),
            (cols - 1, (total - 1) as u32),
            false,
            true,
        )
        .unwrap();
    (
        grid,
        terminal.cursor_x().unwrap(),
        terminal.cursor_y().unwrap(),
    )
}

fn hash(value: &impl std::hash::Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

/// Asserts the client's grid matches the server's over every row the client
/// holds, at the same offset.
fn assert_client_matches_server(pane: &GhosttyPaneTerminal, client: &mut Client) {
    let core = pane.core.lock().unwrap();
    assert_eq!(client.next_offset, core.stream.offset(), "same offset");
    let terminal = client.terminal();
    let rows = terminal.total_rows().unwrap();
    assert_eq!(
        hash(&tail(terminal, rows)),
        hash(&tail(&core.terminal, rows)),
        "client grid {:?}\nserver grid {:?}",
        tail(terminal, rows),
        tail(&core.terminal, rows)
    );
}

// A subscriber that joins while a writer thread is streaming gets a Snapshot
// at offset N and then bytes from exactly N with no gap or repeat, and its
// replayed grid equals the server's at the final offset.
#[test]
fn stream_snapshot_then_bytes_is_continuous_under_concurrent_writes() {
    let (pane, tx) = pane(60, 12, 10_000_000);
    let pane = Arc::new(pane);
    let writer = {
        let pane = Arc::clone(&pane);
        std::thread::spawn(move || {
            for i in 0..3000 {
                let line = format!(
                    "\x1b[3{}mline {i:05}\x1b[0m {}\r\n",
                    i % 8,
                    "~".repeat(i % 40)
                );
                feed(&pane, &tx, line.as_bytes());
            }
        })
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while offset(&pane) < 20_000 && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let sink = subscribe(&pane, 500);
    writer.join().unwrap();

    let items = sink.drain();
    let (snapshot, _, _) = expect_snapshot(&items[0]);
    let snapshot_offset = snapshot.offset;
    assert!(snapshot_offset > 0, "joined mid-stream");
    match &items[1] {
        StreamLaneItem::Bytes { offset, .. } => assert_eq!(*offset, snapshot_offset),
        other => panic!("expected bytes after the Snapshot, got {other:?}"),
    }
    let mut client = Client::new();
    client.apply_all(items);
    assert_client_matches_server(&pane, &mut client);
}

// Row 1 and 2 of the out-of-band table: PTY segments are pushed per slice,
// and the host color written for an OSC 110 sits between the segment that
// carried the reset and the rest of the read.
#[test]
fn stream_events_are_ordered_with_bytes_osc_110_injected_write() {
    let (pane, tx) = pane(40, 6, 10_000_000);
    pane.apply_host_terminal_theme(host_theme());
    let sink = subscribe(&pane, 0);
    sink.drain();

    feed(
        &pane,
        &tx,
        b"AAA\x1b]10;rgb:01/02/03\x1b\\BBB\x1b]110\x1b\\CCC",
    );

    let bytes: Vec<Vec<u8>> = sink
        .drain()
        .into_iter()
        .map(|item| match item {
            StreamLaneItem::Bytes { bytes, .. } => bytes.to_vec(),
            other => panic!("only bytes expected, got {other:?}"),
        })
        .collect();
    let injected = crate::terminal_theme::osc_set_default_color_sequence(
        crate::terminal_theme::DefaultColorKind::Foreground,
        host_theme().foreground.unwrap(),
    );
    let position = bytes
        .iter()
        .position(|chunk| chunk == injected.as_bytes())
        .expect("the injected host color is mirrored");
    assert!(bytes[..position].concat().ends_with(b"\x1b]110\x1b\\"));
    assert_eq!(bytes[position + 1..].concat(), b"CCC");
    let pty: Vec<u8> = bytes
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != position)
        .flat_map(|(_, chunk)| chunk.clone())
        .collect();
    assert_eq!(pty, b"AAA\x1b]10;rgb:01/02/03\x1b\\BBB\x1b]110\x1b\\CCC");
}

// Row 3: a resize emits the applied size first, at the offset before any
// bytes the resize replays into the VT; only replay bytes may follow it. (The
// replay itself fires only when a reflow blanks a non-blank screen, which a
// unit-sized terminal does not reproduce; the checksum test covers resizes
// end to end.)
#[test]
fn stream_events_are_ordered_with_bytes_resize_then_replay() {
    let (pane, tx) = pane(10, 3, 10_000_000);
    feed(&pane, &tx, b"aaaaaaaaaabbbbbbbbbbcc");
    let sink = subscribe(&pane, 0);
    sink.drain();
    let before = offset(&pane);

    pane.resize(3, 30, 9, 18);

    let items = sink.drain();
    assert_eq!(
        items.first(),
        Some(&StreamLaneItem::Event {
            offset: before,
            event: StreamEvent::Resize {
                cols: 30,
                rows: 3,
                cell_width_px: 9,
                cell_height_px: 18,
            },
        })
    );
    let mut next = before;
    for item in &items[1..] {
        let StreamLaneItem::Bytes { offset, bytes } = item else {
            panic!("only replay bytes follow the resize: {items:?}");
        };
        assert_eq!(*offset, next);
        next += bytes.len() as u64;
    }
    assert_eq!(next, offset(&pane));
}

// Row 4: the host theme sets the default palette (an event), then writes the
// default colors (bytes).
#[test]
fn stream_events_are_ordered_with_bytes_host_theme() {
    let (pane, _tx) = pane(20, 4, 10_000_000);
    let sink = subscribe(&pane, 0);
    sink.drain();
    let mut theme = host_theme();
    theme.palette[1] = Some(crate::terminal_theme::RgbColor { r: 9, g: 8, b: 7 });

    pane.apply_host_terminal_theme(theme);

    let items = sink.drain();
    let StreamLaneItem::Event {
        event: StreamEvent::DefaultPalette { palette },
        ..
    } = &items[0]
    else {
        panic!("expected the palette first, got {items:?}");
    };
    assert_eq!(palette.len(), 256);
    assert_eq!(palette[1], [9, 8, 7]);
    let written: Vec<u8> = items[1..]
        .iter()
        .flat_map(|item| match item {
            StreamLaneItem::Bytes { bytes, .. } => bytes.to_vec(),
            other => panic!("only bytes follow, got {other:?}"),
        })
        .collect();
    assert_eq!(
        written,
        format!(
            "{}{}",
            crate::terminal_theme::osc_set_default_color_sequence(
                crate::terminal_theme::DefaultColorKind::Foreground,
                theme.foreground.unwrap(),
            ),
            crate::terminal_theme::osc_set_default_color_sequence(
                crate::terminal_theme::DefaultColorKind::Background,
                theme.background.unwrap(),
            )
        )
        .into_bytes()
    );
}

// Row 5: the host appearance is an informational event with no bytes.
#[test]
fn stream_events_are_ordered_with_bytes_color_scheme() {
    let (pane, _tx) = pane(20, 4, 10_000_000);
    let sink = subscribe(&pane, 0);
    sink.drain();
    let at = offset(&pane);

    pane.apply_host_terminal_appearance(Some(crate::terminal_theme::HostAppearance::Light));

    assert_eq!(
        sink.drain(),
        [StreamLaneItem::Event {
            offset: at,
            event: StreamEvent::ColorScheme { light: Some(true) },
        }]
    );
}

// Row 6: restoring the host colors after a transient override mirrors the
// bytes it writes.
#[test]
fn stream_events_are_ordered_with_bytes_theme_restore() {
    let (pane, _tx) = pane(20, 4, 10_000_000);
    pane.apply_host_terminal_theme(host_theme());
    let sink = subscribe(&pane, 0);
    sink.drain();
    let shell_pid = 7;
    let shell_job = crate::platform::ForegroundJob {
        process_group_id: shell_pid,
        processes: vec![crate::platform::ForegroundProcess {
            pid: shell_pid,
            name: "sh".to_owned(),
            argv0: Some("sh".to_owned()),
            argv: Some(vec!["sh".to_owned()]),
            cmdline: Some("sh".to_owned()),
        }],
    };
    {
        let mut core = pane.core.lock().unwrap();
        core.transient_default_color_owner_pgid = Some(42);
        assert!(super::super::osc::restore_host_terminal_theme_if_needed(
            &mut core,
            PaneId::from_raw(1),
            shell_pid,
            false,
            Some(&shell_job),
        ));
    }

    let items = sink.drain();
    assert_eq!(items.len(), 1);
    let StreamLaneItem::Bytes { bytes, .. } = &items[0] else {
        panic!("expected restore bytes, got {items:?}");
    };
    assert!(bytes.starts_with(b"\x1b]10;rgb:aa/bb/cc"));
}

// Row 7: a clear has no byte form, so it empties the lane, flags the
// subscriber and the next Snapshot is marked Invalidated.
#[test]
fn stream_events_are_ordered_with_bytes_clear_screen_invalidates() {
    let (pane, tx) = pane(20, 4, 10_000_000);
    let sink = subscribe(&pane, 0);
    feed(&pane, &tx, b"before\r\n");

    pane.clear_screen().unwrap();

    assert!(sink.drain().is_empty(), "queued items dropped");
    assert!(sink.is_overflowed());
    assert_eq!(
        pane.core
            .lock()
            .unwrap()
            .stream
            .subscriber_needs_snapshot(CLIENT),
        Some(true)
    );
    feed(&pane, &tx, b"skipped");
    assert!(sink.drain().is_empty(), "pushes skip a flagged subscriber");

    assert_eq!(
        pane.stream_resnapshot(CLIENT, 0, StreamSnapshotReason::Requested),
        Ok(true)
    );
    let items = sink.drain();
    let (snapshot, _, _) = expect_snapshot(&items[0]);
    assert_eq!(snapshot.reason, StreamSnapshotReason::Invalidated);
    assert_eq!(snapshot.offset, offset(&pane));
    let mut client = Client::new();
    client.apply_all(items);
    feed(&pane, &tx, b" after");
    client.apply_all(sink.drain());
    assert_client_matches_server(&pane, &mut client);
}

// Row 8: seeded history goes through the tee, so the offset counts it and a
// later Snapshot starts after it.
#[test]
fn stream_events_are_ordered_with_bytes_seed_history() {
    let (pane, _tx) = pane(20, 4, 10_000_000);
    pane.seed_history_ansi("seeded\r\nrows\r\n");
    assert_eq!(offset(&pane), 14);
    let sink = subscribe(&pane, 0);
    let items = sink.drain();
    let (snapshot, _, _) = expect_snapshot(&items[0]);
    assert_eq!(snapshot.offset, 14);
}

// Seeding runs before any subscriber can exist; a seed after subscribing is a
// bug the tee catches in debug builds.
#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "pane seeding runs before any stream subscriber")]
fn stream_seed_after_subscribe_is_caught() {
    let (pane, _tx) = pane(20, 4, 10_000_000);
    let _sink = subscribe(&pane, 0);
    pane.seed_history_ansi("late seed");
}

// Rows 8 and 9 on Unix: keyboard and handoff input-state seeds write through
// the tee too, and their mode switches change nothing a byte stream misses.
#[cfg(unix)]
#[test]
fn stream_events_are_ordered_with_bytes_handoff_seeds() {
    let (pane, _tx) = pane(20, 4, 10_000_000);
    pane.seed_keyboard_protocol_flags(3);
    let after_keyboard = offset(&pane);
    assert_eq!(after_keyboard, "\x1b[>3u".len() as u64);
    pane.seed_handoff_input_state(InputState {
        alternate_screen: true,
        application_cursor: true,
        bracketed_paste: true,
        focus_reporting: false,
        mouse_protocol_mode: crate::input::MouseProtocolMode::PressRelease,
        mouse_protocol_encoding: crate::input::MouseProtocolEncoding::Sgr,
        mouse_alternate_scroll: false,
        modify_other_keys: true,
        color_scheme_reporting: false,
    });
    let written = "\x1b[?1049h\x1b[?9l\x1b[?1000l\x1b[?1002l\x1b[?1003l\x1b[?1000h\
                   \x1b[?1005l\x1b[?1006l\x1b[?1016l\x1b[?1006h\x1b[>4;2m";
    assert_eq!(offset(&pane), after_keyboard + written.len() as u64);

    let sink = subscribe(&pane, 0);
    let items = sink.drain();
    let (_, _, state) = expect_snapshot(&items[0]);
    assert!(state.modes.contains(&(1, true)), "DECCKM from the seed");
    assert!(
        state.modes.contains(&(2004, true)),
        "bracketed paste from the seed"
    );
}

// A Snapshot taken on the alternate screen says it omits the primary screen;
// returning to the primary screen owes a fresh Snapshot that carries it.
#[test]
fn stream_alt_screen_snapshot_sets_primary_omitted_and_resnapshots_on_exit() {
    let (pane, tx) = pane(30, 5, 10_000_000);
    for i in 0..12 {
        feed(&pane, &tx, format!("primary {i}\r\n").as_bytes());
    }
    feed(&pane, &tx, b"\x1b[?1049h\x1b[Halt screen");
    let sink = subscribe(&pane, 500);
    let items = sink.drain();
    let (_, _, state) = expect_snapshot(&items[0]);
    assert!(state.alternate_screen && state.primary_omitted);
    assert_eq!(state.history_rows_sent, 0);

    let mut client = Client::new();
    client.apply_all(items);
    feed(&pane, &tx, b" more");
    client.apply_all(sink.drain());
    assert_client_matches_server(&pane, &mut client);

    feed(&pane, &tx, b"\x1b[?1049l");
    assert!(sink.is_overflowed(), "a Snapshot is owed");
    assert_eq!(
        pane.stream_resnapshot(CLIENT, 0, StreamSnapshotReason::Requested),
        Ok(true)
    );
    let items = sink.drain();
    let (_, _, state) = expect_snapshot(&items[0]);
    assert!(!state.alternate_screen && !state.primary_omitted);
    assert!(state.history_rows_sent > 0);
    let mut client = Client::new();
    client.apply_all(items);
    assert_client_matches_server(&pane, &mut client);
    feed(&pane, &tx, b"\x1b[?1049h");
    assert!(
        !sink.is_overflowed(),
        "entering the alternate screen streams on"
    );
}

// A replay over the size cap is rebuilt with half the history until it fits;
// if even the screen alone does not fit, subscribing fails with TooLarge and
// nothing is subscribed.
#[test]
fn stream_snapshot_respects_size_cap_and_ends_with_snapshot_too_large() {
    let (pane, tx) = pane(80, 10, 10_000_000);
    for i in 0..600 {
        feed(
            &pane,
            &tx,
            format!("{i:05} {}\r\n", "z".repeat(70)).as_bytes(),
        );
    }
    let sink = StreamSink::default();
    pane.stream_subscribe_with_cap(CLIENT, Box::new(sink.clone()), 500, 20_000)
        .unwrap();
    let items = sink.drain();
    let (_, ansi, state) = expect_snapshot(&items[0]);
    assert!(ansi.len() <= 20_000);
    assert!(state.history_rows_sent > 0 && state.history_rows_sent < 500);
    assert_eq!(500 % state.history_rows_sent, 0, "halved from the window");
    assert_eq!(state.window_rows, 500);

    let small = StreamSink::default();
    assert_eq!(
        pane.stream_subscribe_with_cap(2, Box::new(small.clone()), 500, 100),
        Err(StreamSnapshotError::TooLarge)
    );
    assert!(small.drain().is_empty());
    assert!(!pane.core.lock().unwrap().stream.is_subscribed(2));

    assert_eq!(
        pane.stream_resnapshot_with_cap(CLIENT, 0, StreamSnapshotReason::Requested, 100),
        Err(StreamSnapshotError::TooLarge)
    );
    assert!(
        !pane.core.lock().unwrap().stream.is_subscribed(CLIENT),
        "a failed resync unsubscribes"
    );
}

// At every size the Snapshot carries min(window, budget rows) history rows
// and the screen whole, even when the screen alone exceeds the budget.
#[test]
fn stream_snapshot_history_fits_cell_budget() {
    for (cols, rows, window) in [
        (80u16, 24u16, 10_000u16),
        (80, 24, 500),
        (200, 60, 10_000),
        (120, 150, 10_000),
        (500, 400, 10_000),
    ] {
        let (pane, tx) = pane(cols, rows, 100_000_000);
        let line = format!("{}\r\n", "h".repeat(usize::from(cols) - 1));
        feed(&pane, &tx, line.repeat(2200).as_bytes());
        let sink = subscribe(&pane, window);
        let items = sink.drain();
        let (snapshot, _, state) = expect_snapshot(&items[0]);
        let budget_rows = crate::protocol::STREAM_SNAPSHOT_CELL_BUDGET
            .saturating_sub(usize::from(cols) * usize::from(rows))
            / usize::from(cols);
        let expected = usize::from(window).min(budget_rows);
        assert_eq!(
            usize::from(state.history_rows_sent),
            expected,
            "{cols}x{rows} window {window}"
        );
        assert_eq!((snapshot.cols, snapshot.rows), (cols, rows));
        let mut client = Client::new();
        client.apply_all(items);
        assert_eq!(
            client.terminal().total_rows().unwrap(),
            usize::from(rows) + expected,
            "the screen whole plus the history rows"
        );
        assert_client_matches_server(&pane, &mut client);
    }
}

fn server_rows(pane: &GhosttyPaneTerminal, first_abs: u64, count: usize) -> String {
    let core = pane.core.lock().unwrap();
    let first = (first_abs - core.stream.evicted_rows()) as u32;
    let cols = core.terminal.cols().unwrap();
    core.terminal
        .read_ansi_screen(
            (0, first),
            (cols - 1, first + count as u32 - 1),
            false,
            true,
        )
        .unwrap()
}

fn expect_chunk(item: StreamLaneItem) -> super::super::stream::StreamHistoryChunk {
    match item {
        StreamLaneItem::HistoryChunk(chunk) => chunk,
        other => panic!("expected a history chunk, got {other:?}"),
    }
}

// A chunk holds the rows just above `before_row`, replays into exactly those
// server rows, is clamped to the chunk size at wide panes, and leaves the
// offset and the byte stream alone.
#[test]
fn stream_history_chunk_reads_rows_above_before_row() {
    let (pane, tx) = pane(80, 24, 10_000_000);
    for i in 0..1200 {
        feed(
            &pane,
            &tx,
            format!("\x1b[1mrow\x1b[0m {i:05}\r\n").as_bytes(),
        );
    }
    let sink = subscribe(&pane, 100);
    let items = sink.drain();
    let (_, _, state) = expect_snapshot(&items[0]);
    let before_row = state.history_first_row;
    let at = offset(&pane);

    assert!(pane.stream_history_chunk(CLIENT, before_row, 300));
    let items = sink.drain();
    assert_eq!(items.len(), 1, "only the chunk is queued");
    let chunk = expect_chunk(items.into_iter().next().unwrap());
    assert_eq!(
        (chunk.before_row, chunk.first_row, chunk.rows),
        (before_row, before_row - 300, 300)
    );
    assert_eq!(chunk.history_epoch, state.history_epoch);
    let mut replica = crate::ghostty::Terminal::new(80, 1, 10_000_000).unwrap();
    replica.write(&chunk.ansi);
    assert_eq!(replica.total_rows().unwrap(), 300);
    assert_eq!(
        tail(&replica, 300).0,
        server_rows(&pane, chunk.first_row, 300)
    );
    assert_eq!(offset(&pane), at, "a chunk is not part of the byte stream");

    drop(pane);
    let (wide, tx) = self::pane(400, 10, 100_000_000);
    feed(&wide, &tx, "w\r\n".repeat(1500).as_bytes());
    let sink = subscribe(&wide, 0);
    let items = sink.drain();
    let (_, _, state) = expect_snapshot(&items[0]);
    assert!(wide.stream_history_chunk(CLIENT, state.history_first_row, 500));
    let chunk = expect_chunk(sink.drain().remove(0));
    assert_eq!(
        chunk.rows, 375,
        "500 rows of 400 columns exceed the cell budget"
    );
}

// Requests reaching below the oldest retained row come back clamped to it, or
// empty if nothing retained lies above `before_row`; both report the oldest row.
#[test]
fn stream_history_chunk_after_eviction_is_clamped_or_empty() {
    let (pane, tx) = pane(40, 5, 1);
    let sink = subscribe(&pane, 0);
    let line = format!("{}\r\n", "e".repeat(39));
    for _ in 0..40 {
        feed(&pane, &tx, line.repeat(100).as_bytes());
    }
    sink.drain();
    let oldest_row = {
        let mut core = pane.core.lock().unwrap();
        let GhosttyPaneCore {
            terminal, stream, ..
        } = &mut *core;
        stream.sync_history(terminal);
        stream.evicted_rows()
    };
    assert!(oldest_row > 0, "the cap evicted rows");

    assert!(pane.stream_history_chunk(CLIENT, oldest_row + 10, 100));
    let chunk = expect_chunk(sink.drain().remove(0));
    assert_eq!(
        (
            chunk.first_row,
            chunk.before_row,
            chunk.rows,
            chunk.oldest_row
        ),
        (oldest_row, oldest_row + 10, 10, oldest_row)
    );

    assert!(pane.stream_history_chunk(CLIENT, oldest_row.saturating_sub(5), 100));
    let chunk = expect_chunk(sink.drain().remove(0));
    assert_eq!((chunk.rows, chunk.oldest_row), (0, oldest_row));
    assert!(chunk.ansi.is_empty());
}

// Resizing (reflow) and invalidating renumber history, so each bumps the epoch
// carried by later Snapshots and chunks.
#[test]
fn stream_history_epoch_bumps_on_resize_and_invalidate() {
    let (pane, tx) = pane(30, 6, 10_000_000);
    feed(&pane, &tx, "x\r\n".repeat(100).as_bytes());
    let sink = subscribe(&pane, 10);
    let epoch = |sink: &StreamSink, pane: &GhosttyPaneTerminal| {
        pane.stream_resnapshot(CLIENT, 0, StreamSnapshotReason::Requested)
            .unwrap();
        let items = sink.drain();
        let (_, _, state) = expect_snapshot(items.last().unwrap());
        state.history_epoch
    };
    let start = epoch(&sink, &pane);

    pane.resize(8, 40, 0, 0);
    assert_eq!(epoch(&sink, &pane), start + 1);

    pane.clear_screen().unwrap();
    assert_eq!(epoch(&sink, &pane), start + 2);

    feed(&pane, &tx, "y\r\n".repeat(40).as_bytes());
    sink.drain();
    assert!(pane.stream_history_chunk(CLIENT, u64::MAX, 5));
    assert_eq!(
        expect_chunk(sink.drain().remove(0)).history_epoch,
        start + 2
    );
}

// Test-only checksum: over a corpus with styles, a resize, a host theme change
// and an OSC 110 reset, a client fed the Snapshot and the lane ends with the
// same grid as the server at the same offset. A mismatch means a VT mutation
// missed the tee.
#[test]
fn stream_grid_checksum_matches_server_at_offset() {
    let (pane, tx) = pane(50, 10, 10_000_000);
    feed(&pane, &tx, b"\x1b[1;32mhello\x1b[0m world\r\n");
    let sink = subscribe(&pane, 200);
    let mut client = Client::new();

    type Step<'a> = Box<dyn Fn(&GhosttyPaneTerminal) + 'a>;
    let steps: Vec<Step<'_>> = vec![
        Box::new(|pane| {
            for i in 0..40 {
                feed(
                    pane,
                    &tx,
                    format!(
                        "\x1b[3{}m{i:03}\x1b[0m wrap me {}\r\n",
                        i % 8,
                        "-".repeat(i)
                    )
                    .as_bytes(),
                );
            }
        }),
        Box::new(|pane| {
            pane.resize(14, 70, 8, 16);
        }),
        Box::new(|pane| pane.apply_host_terminal_theme(host_theme())),
        Box::new(|pane| {
            feed(
                pane,
                &tx,
                b"\x1b]10;rgb:01/02/03\x1b\\set\x1b]110\x1b\\reset\r\n",
            )
        }),
        Box::new(|pane| {
            feed(
                pane,
                &tx,
                b"\x1b]4;3;rgb:40/50/60\x1b\\\x1b[33mpal\x1b[0m\r\n",
            )
        }),
        Box::new(|pane| {
            pane.resize(8, 30, 8, 16);
        }),
        Box::new(|pane| feed(pane, &tx, b"\x1b[?1049h\x1b[2;3Halt\x1b[?1049l tail\r\n")),
        Box::new(|pane| {
            pane.apply_host_terminal_appearance(Some(crate::terminal_theme::HostAppearance::Dark));
        }),
        Box::new(|pane| feed(pane, &tx, "界 e\u{301} end".as_bytes())),
    ];
    for step in steps {
        step(&pane);
        client.apply_all(sink.drain());
        if sink.is_overflowed() {
            pane.stream_resnapshot(CLIENT, 0, StreamSnapshotReason::Requested)
                .unwrap();
            client.apply_all(sink.drain());
        }
        assert_client_matches_server(&pane, &mut client);
    }
}

// Full-budget build cost with the real formatter, for the record: run with
// `--ignored --nocapture`. Prints p50/p95/max of the lock-held Snapshot build
// at a 150 000-cell budget and of one 500-row chunk at 200x60.
#[test]
#[ignore = "measurement, not a check"]
fn stream_snapshot_full_budget_build_cost() {
    fn percentiles(mut samples: Vec<Duration>) -> String {
        samples.sort();
        let at = |p: f64| samples[((samples.len() - 1) as f64 * p).round() as usize];
        format!(
            "p50 {:.3} ms, p95 {:.3} ms, max {:.3} ms",
            at(0.5).as_secs_f64() * 1e3,
            at(0.95).as_secs_f64() * 1e3,
            samples.last().unwrap().as_secs_f64() * 1e3
        )
    }
    // Plain rows take the formatter's fast path; styled rows change the pen
    // every 4 cells and mix in wide characters, its slow path.
    fn plain_line(i: usize, width: usize) -> String {
        format!("\x1b[3{}m{i:06}\x1b[0m {}", i % 8, "s".repeat(width - 12))
    }
    fn styled_line(i: usize, width: usize) -> String {
        let mut line = String::new();
        let mut used = 0;
        let mut segment = 0;
        while used + 4 < width {
            let attr = ["1", "3", "4", "22;23;24"][segment % 4];
            line.push_str(&format!("\x1b[38;5;{};{attr}m", (i + segment) % 256));
            if segment % 5 == 0 {
                line.push_str("界ab");
            } else {
                line.push_str(&format!("{:04}", (i * 7 + segment) % 10_000));
            }
            used += 4;
            segment += 1;
        }
        line.push_str("\x1b[0m");
        line
    }
    type Corpus = (&'static str, fn(usize, usize) -> String);
    let corpora: [Corpus; 2] = [("plain", plain_line), ("styled", styled_line)];
    for ((corpus, line), (cols, rows)) in corpora
        .into_iter()
        .flat_map(|corpus| [(80u16, 24u16), (200, 60), (120, 150)].map(|size| (corpus, size)))
    {
        let (pane, tx) = pane(cols, rows, 10_000_000);
        let width = usize::from(cols);
        for i in 0..4000 {
            feed(&pane, &tx, format!("{}\r\n", line(i, width)).as_bytes());
        }
        let mut builds = Vec::new();
        let mut bytes = 0;
        let mut sent = 0;
        for _ in 0..200 {
            let mut core = pane.core.lock().unwrap();
            let started = Instant::now();
            let (snapshot, _) = build_stream_snapshot(
                &mut core,
                StreamSnapshotReason::Subscribe,
                10_000,
                crate::protocol::STREAM_SNAPSHOT_MAX_BYTES,
            )
            .unwrap();
            builds.push(started.elapsed());
            let StreamSnapshotPayload::VtReplay { ansi, state } = snapshot.payload;
            bytes = ansi.len();
            sent = state.history_rows_sent;
        }
        let cells = width * (usize::from(rows) + usize::from(sent));
        println!(
            "snapshot {corpus} {cols}x{rows}: {sent} history rows, {cells} cells, {bytes} bytes: {}",
            percentiles(builds)
        );
        if (cols, rows) == (200, 60) {
            let mut chunks = Vec::new();
            for _ in 0..200 {
                let mut core = pane.core.lock().unwrap();
                let before = core.stream.evicted_rows() + 3000;
                let started = Instant::now();
                let chunk = build_stream_history_chunk(
                    &mut core,
                    before,
                    500,
                    crate::protocol::STREAM_SNAPSHOT_MAX_BYTES,
                )
                .unwrap();
                chunks.push(started.elapsed());
                assert_eq!(chunk.rows, 500);
            }
            println!("chunk {corpus} 200x60 500 rows: {}", percentiles(chunks));
        }
    }
}

// Pushing with no subscriber copies nothing and queues nothing.
#[test]
fn stream_push_without_subscribers_only_moves_the_offset() {
    let (pane, tx) = pane(20, 4, 10_000_000);
    feed(&pane, &tx, b"no one is listening\r\n");
    let core = pane.core.lock().unwrap();
    assert!(!core.stream.has_subscribers());
    assert_eq!(core.stream.offset(), 21);
    assert_eq!(core.stream.evicted_rows(), 0);
}

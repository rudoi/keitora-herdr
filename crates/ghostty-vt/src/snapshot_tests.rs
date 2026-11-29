// Modified by Keitora (keitora-herdr, a fork of herdr v0.9.5): tests for the replayable snapshot and history row formatters.

use super::*;

/// The last `rows` screen rows of `terminal` as VT, soft wraps unwrapped so a
/// lost or invented wrap shows up as a difference.
fn tail_grid(terminal: &Terminal, rows: usize) -> String {
    let total = terminal.total_rows().unwrap();
    let cols = terminal.cols().unwrap();
    let start = total.saturating_sub(rows);
    terminal
        .read_ansi_screen(
            (0, start as u32),
            (cols - 1, (total - 1) as u32),
            false,
            true,
        )
        .unwrap()
}

fn row_texts(terminal: &Terminal) -> Vec<String> {
    terminal
        .screen_text_rows()
        .unwrap()
        .into_iter()
        .map(|row| {
            row.cells
                .iter()
                .flat_map(|cell| {
                    // A blank cell and a space look alike; a replay writes
                    // spaces where the source has never-written cells.
                    if cell.graphemes.is_empty() {
                        vec![' ']
                    } else {
                        cell.graphemes
                            .iter()
                            .filter_map(|&cp| char::from_u32(cp))
                            .collect()
                    }
                })
                .collect::<String>()
                .trim_end()
                .to_owned()
        })
        .collect()
}

/// Replays `snapshot` into a fresh terminal of `source`'s size and puts the
/// cursor where `source` has it, as a stream client does with the state record.
fn replay(source: &Terminal, snapshot: &[u8]) -> Terminal {
    let mut replica =
        Terminal::new(source.cols().unwrap(), source.rows().unwrap(), 10_000_000).unwrap();
    replica.write(snapshot);
    let (x, y) = (source.cursor_x().unwrap(), source.cursor_y().unwrap());
    replica.write(format!("\x1b[{};{}H", y + 1, x + 1).as_bytes());
    replica
}

fn palette(terminal: &Terminal) -> [RgbColor; 256] {
    let mut render_state = RenderState::new().unwrap();
    render_state.update(terminal).unwrap();
    render_state.colors().unwrap().palette
}

// A replay rebuilds the screen and the requested history rows with their
// styles, hyperlinks and soft wraps, and later output lands identically.
#[test]
fn snapshot_replay_rebuilds_history_screen_and_soft_wraps() {
    let mut source = Terminal::new(20, 6, 10_000_000).unwrap();
    for i in 0..40 {
        source.write(format!("\x1b[3{}mline {i:03}\x1b[0m\r\n", i % 8).as_bytes());
    }
    source.write(b"\x1b]8;;https://example.com\x1b\\link\x1b]8;;\x1b\\ ");
    source.write(b"a soft wrapped line that spans more than one row\r\n");
    source.write("wide 界 e\u{301} tail".as_bytes());

    let snapshot = source.read_ansi_snapshot(15).unwrap();
    let mut replica = replay(&source, &snapshot);

    assert_eq!(
        replica.total_rows().unwrap(),
        6 + 15,
        "screen plus exactly the requested history"
    );
    assert_eq!(tail_grid(&replica, 21), tail_grid(&source, 21));

    for terminal in [&mut source, &mut replica] {
        terminal.write(b" more\r\nnext line\r\n");
    }
    assert_eq!(tail_grid(&replica, 21), tail_grid(&source, 21));
}

// History rows are bounded by what the screen holds, and the alternate screen
// carries none.
#[test]
fn snapshot_history_is_bounded_by_retained_rows() {
    let mut source = Terminal::new(10, 4, 10_000_000).unwrap();
    for i in 0..7 {
        source.write(format!("r{i}\r\n").as_bytes());
    }
    let snapshot = source.read_ansi_snapshot(500).unwrap();
    let replica = replay(&source, &snapshot);
    assert_eq!(replica.total_rows().unwrap(), source.total_rows().unwrap());
    assert_eq!(row_texts(&replica), row_texts(&source));
}

// The formatter extras survive a selection: the scrolling region, tab stops,
// palette, pen and DEC modes replay, so later output that depends on them
// lands identically. This settles whether selection-bounded formatting still
// emits the extras.
#[test]
fn snapshot_replay_restores_scroll_region_tab_stops_palette_and_pen() {
    let mut source = Terminal::new(30, 8, 10_000_000).unwrap();
    source.write(b"header\r\nbody one\r\nbody two\r\n");
    source.write(b"\x1b]4;1;rgb:12/34/56\x1b\\");
    source.write(b"\x1b[3g\x1b[1;6H\x1bH\x1b[1;15H\x1bH");
    source.write(b"\x1b[?2004h\x1b[?1h\x1b[>4;2m");
    source.write(b"\x1b[2;5r");
    source.write(b"\x1b[5;1H\x1b[31;1m");

    let snapshot = source.read_ansi_snapshot(0).unwrap();
    let mut replica = replay(&source, &snapshot);

    assert_eq!(palette(&replica), palette(&source));
    for mode in [MODE_BRACKETED_PASTE, MODE_APPLICATION_CURSOR_KEYS] {
        assert_eq!(
            replica.mode_get(mode).unwrap(),
            source.mode_get(mode).unwrap()
        );
    }
    assert!(replica.modify_other_keys_enabled().unwrap());
    for terminal in [&mut source, &mut replica] {
        // Tabs use the custom stops; the line feeds scroll only rows 2-5;
        // the text takes the red bold pen.
        terminal.write(b"\tA\tB\n\n\n\nscrolled");
    }
    assert_eq!(tail_grid(&replica, 8), tail_grid(&source, 8));
    assert_eq!(
        row_texts(&replica)[0],
        "header",
        "row 1 is outside the region"
    );
}

// Trailing blank screen rows are replayed as rows, so with history above the
// screen the replica's screen starts at the same row as the source's.
#[test]
fn snapshot_replay_keeps_trailing_blank_rows() {
    let mut source = Terminal::new(12, 6, 10_000_000).unwrap();
    for i in 0..20 {
        source.write(format!("hist {i}\r\n").as_bytes());
    }
    source.write(b"\x1b[H\x1b[J");
    source.write(b"\x1b[2;3r\x1b[32mtop");

    let snapshot = source.read_ansi_snapshot(10).unwrap();
    let mut replica = replay(&source, &snapshot);

    assert_eq!(replica.total_rows().unwrap(), 16);
    assert_eq!(tail_grid(&replica, 16), tail_grid(&source, 16));
    for terminal in [&mut source, &mut replica] {
        terminal.write(b"\r\n\n\ngreen");
    }
    assert_eq!(tail_grid(&replica, 16), tail_grid(&source, 16));
}

// With autowrap off, the snapshot still replays soft-wrapped rows as wrapped
// and leaves the source's autowrap mode as it was.
#[test]
fn snapshot_with_autowrap_off_replays_wrapped_rows_and_keeps_the_mode() {
    let mut source = Terminal::new(10, 4, 10_000_000).unwrap();
    source.write(b"0123456789abcdefghij\r\nshort\x1b[?7l");

    let snapshot = source.read_ansi_snapshot(0).unwrap();
    assert!(!source.mode_get(MODE_AUTOWRAP).unwrap(), "mode restored");
    let replica = replay(&source, &snapshot);
    assert_eq!(tail_grid(&replica, 4), tail_grid(&source, 4));
}

// On the alternate screen the replay is the alternate screen: the replica
// ends on it with the same rows.
#[test]
fn snapshot_on_alternate_screen_replays_the_alternate_screen() {
    let mut source = Terminal::new(16, 5, 10_000_000).unwrap();
    for i in 0..12 {
        source.write(format!("primary {i}\r\n").as_bytes());
    }
    source.write(b"\x1b[?1049h\x1b[H\x1b[2Jalt top\x1b[3;4Halt mid");

    let snapshot = source.read_ansi_snapshot(500).unwrap();
    let replica = replay(&source, &snapshot);

    assert_eq!(replica.active_screen().unwrap(), ActiveScreen::Alternate);
    assert_eq!(row_texts(&replica), row_texts(&source));
}

// A row range replays into exactly those rows, trailing blank ones included.
#[test]
fn read_ansi_rows_replays_exactly_the_rows_read() {
    let mut source = Terminal::new(14, 4, 10_000_000).unwrap();
    for i in 0..30 {
        if i % 7 == 3 {
            source.write(b"\r\n");
        } else {
            source.write(format!("\x1b[1mrow {i}\x1b[0m wraps across\r\n").as_bytes());
        }
    }
    let total = source.total_rows().unwrap();
    for (first, count) in [(0, 5), (3, 9), (10, 1), (total - 6, 6)] {
        let ansi = source.read_ansi_rows(first, count).unwrap();
        let mut replica = Terminal::new(14, 1, 10_000_000).unwrap();
        replica.write(&ansi);
        assert_eq!(replica.total_rows().unwrap(), count, "rows {first}+{count}");
        let expected = source
            .read_ansi_screen(
                (0, first as u32),
                (13, (first + count - 1) as u32),
                false,
                true,
            )
            .unwrap();
        assert_eq!(tail_grid(&replica, count), expected, "rows {first}+{count}");
    }
    assert!(source.read_ansi_rows(total, 4).unwrap().is_empty());
}

// A tracked row keeps its identity as rows are added below it, moves up by
// exactly the rows pruned above it, and reports nothing once it is pruned.
// This is how the stream tee counts evicted history rows.
#[test]
fn tracked_row_moves_up_by_pruned_rows_and_ends_when_pruned() {
    let mut terminal = Terminal::new(40, 5, 1).unwrap();
    let first = terminal
        .track_screen_row(terminal.total_rows().unwrap() - 1)
        .unwrap();
    terminal.write(b"a\r\nb\r\n");
    assert_eq!(first.screen_row(), Some(4), "rows appended below");

    // With the cursor on the bottom row, each line appends exactly one row.
    terminal.write(b"c\r\nd\r\ne\r\n");
    assert_eq!(terminal.cursor_y().unwrap(), 4);
    let batch = format!("{}\r\n", "x".repeat(39)).repeat(200);
    let mut saw_prune_above = false;
    for _ in 0..200 {
        let total_before = terminal.total_rows().unwrap();
        let recent = terminal.track_screen_row(total_before - 1).unwrap();
        let recent_before = recent.screen_row().unwrap();
        terminal.write(batch.as_bytes());
        let total_after = terminal.total_rows().unwrap();
        let pruned = total_before + 200 - total_after;
        if let Some(y) = recent.screen_row() {
            assert_eq!(y, recent_before - pruned, "moved up by the pruned rows");
            saw_prune_above |= pruned > 0;
        }
        if saw_prune_above && first.screen_row().is_none() {
            return;
        }
    }
    panic!("pruning never moved a tracked row or never dropped the first one");
}

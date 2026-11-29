// Modified by Keitora (keitora-herdr, a fork of herdr v0.9.5): opt-in perf flags and Windows timer resolution switch.
//! Opt-in latency experiment switches and a raw-timestamp event trace.
//!
//! Modified from herdr v0.9.5 (Apache-2.0) for a local input-latency
//! investigation. Every switch is read once from the environment; with all of
//! them unset the server behaves exactly like the unmodified build.
//!
//! - `KEITORA_PERF_INPUT_RENDER`: terminal attach input only requests a render
//!   when it changed the scroll position, instead of always forcing one.
//! - `KEITORA_PERF_INTERACTIVE`: terminal attach input marks the panes showing
//!   that terminal as interactive, so their echo can use the interactive
//!   render budget.
//! - `KEITORA_PERF_TIMER` (Windows): raise the system timer resolution to 1 ms
//!   and opt out of power-throttled timer resolution.
//! - `KEITORA_PERF_TRACE=<path>`: append `<event> <ticks> <id> <extra>` lines,
//!   with ticks from QueryPerformanceCounter (the first line records the
//!   counter frequency). Lines are written by a background thread.

use std::io::Write;
use std::sync::mpsc;
use std::sync::OnceLock;

pub(crate) struct PerfFlags {
    pub(crate) input_render: bool,
    pub(crate) interactive: bool,
    pub(crate) timer: bool,
    trace: Option<mpsc::Sender<TraceRecord>>,
}

pub(crate) enum TraceId<'a> {
    Client(u64),
    Pane(u32),
    Terminal(&'a str),
}

enum OwnedTraceId {
    Client(u64),
    Pane(u32),
    Terminal(String),
}

struct TraceRecord {
    event: &'static str,
    ticks: i64,
    id: OwnedTraceId,
    extra: u64,
}

static FLAGS: OnceLock<PerfFlags> = OnceLock::new();

fn env_flag(name: &str) -> bool {
    std::env::var_os(name).is_some_and(|value| !value.is_empty() && value != "0")
}

/// The process-wide flags, read from the environment on first use.
pub(crate) fn get() -> &'static PerfFlags {
    FLAGS.get_or_init(|| PerfFlags {
        input_render: env_flag("KEITORA_PERF_INPUT_RENDER"),
        interactive: env_flag("KEITORA_PERF_INTERACTIVE"),
        timer: env_flag("KEITORA_PERF_TIMER"),
        trace: std::env::var_os("KEITORA_PERF_TRACE")
            .filter(|path| !path.is_empty())
            .and_then(|path| start_trace_writer(std::path::PathBuf::from(path))),
    })
}

/// Read the flags and apply the process-level ones. Call once, before the
/// server's async runtime is built.
pub(crate) fn init_server() {
    let flags = get();
    if flags.timer {
        raise_timer_resolution();
    }
}

#[inline]
pub(crate) fn trace(event: &'static str, id: TraceId<'_>, extra: u64) {
    let Some(tx) = get().trace.as_ref() else {
        return;
    };
    let ticks = now_ticks();
    let id = match id {
        TraceId::Client(id) => OwnedTraceId::Client(id),
        TraceId::Pane(id) => OwnedTraceId::Pane(id),
        TraceId::Terminal(id) => OwnedTraceId::Terminal(id.to_owned()),
    };
    let _ = tx.send(TraceRecord {
        event,
        ticks,
        id,
        extra,
    });
}

fn start_trace_writer(path: std::path::PathBuf) -> Option<mpsc::Sender<TraceRecord>> {
    let file = match std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
    {
        Ok(file) => file,
        Err(err) => {
            eprintln!("perf trace disabled: cannot open {}: {err}", path.display());
            return None;
        }
    };
    let (tx, rx) = mpsc::channel::<TraceRecord>();
    let spawned = std::thread::Builder::new()
        .name("herdr-perf-trace".to_owned())
        .spawn(move || {
            let mut out = std::io::BufWriter::with_capacity(64 * 1024, file);
            let _ = writeln!(
                out,
                "qpc_freq {} {} pid={}",
                ticks_per_second(),
                now_ticks(),
                std::process::id()
            );
            let _ = out.flush();
            loop {
                let record = match rx.try_recv() {
                    Ok(record) => record,
                    Err(mpsc::TryRecvError::Empty) => {
                        // Idle: flush what we have, then block for the next event.
                        let _ = out.flush();
                        match rx.recv() {
                            Ok(record) => record,
                            Err(_) => break,
                        }
                    }
                    Err(mpsc::TryRecvError::Disconnected) => break,
                };
                write_record(&mut out, &record);
            }
            let _ = out.flush();
        });
    match spawned {
        Ok(_) => Some(tx),
        Err(err) => {
            eprintln!("perf trace disabled: cannot start writer thread: {err}");
            None
        }
    }
}

fn write_record(out: &mut impl Write, record: &TraceRecord) {
    let _ = match &record.id {
        OwnedTraceId::Client(id) => writeln!(
            out,
            "{} {} c{} {}",
            record.event, record.ticks, id, record.extra
        ),
        OwnedTraceId::Pane(id) => writeln!(
            out,
            "{} {} p{} {}",
            record.event, record.ticks, id, record.extra
        ),
        OwnedTraceId::Terminal(id) => writeln!(
            out,
            "{} {} t{} {}",
            record.event, record.ticks, id, record.extra
        ),
    };
}

#[cfg(windows)]
fn now_ticks() -> i64 {
    let mut ticks = 0i64;
    // SAFETY: the out-pointer is a valid, writable i64.
    unsafe {
        windows_sys::Win32::System::Performance::QueryPerformanceCounter(&mut ticks);
    }
    ticks
}

#[cfg(windows)]
fn ticks_per_second() -> i64 {
    let mut freq = 0i64;
    // SAFETY: the out-pointer is a valid, writable i64.
    unsafe {
        windows_sys::Win32::System::Performance::QueryPerformanceFrequency(&mut freq);
    }
    freq
}

#[cfg(not(windows))]
fn now_ticks() -> i64 {
    static EPOCH: OnceLock<std::time::Instant> = OnceLock::new();
    EPOCH
        .get_or_init(std::time::Instant::now)
        .elapsed()
        .as_nanos() as i64
}

#[cfg(not(windows))]
fn ticks_per_second() -> i64 {
    1_000_000_000
}

#[cfg(windows)]
fn raise_timer_resolution() {
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, ProcessPowerThrottling, SetProcessInformation,
        PROCESS_POWER_THROTTLING_CURRENT_VERSION, PROCESS_POWER_THROTTLING_IGNORE_TIMER_RESOLUTION,
        PROCESS_POWER_THROTTLING_STATE,
    };
    // Control the "ignore timer resolution" policy and turn it off, so the
    // 1 ms request below is honored even when the process is in the background.
    let state = PROCESS_POWER_THROTTLING_STATE {
        Version: PROCESS_POWER_THROTTLING_CURRENT_VERSION,
        ControlMask: PROCESS_POWER_THROTTLING_IGNORE_TIMER_RESOLUTION,
        StateMask: 0,
    };
    // SAFETY: the state struct is valid for the call and its size is passed.
    let throttling_ok = unsafe {
        SetProcessInformation(
            GetCurrentProcess(),
            ProcessPowerThrottling,
            (&state as *const PROCESS_POWER_THROTTLING_STATE).cast(),
            std::mem::size_of::<PROCESS_POWER_THROTTLING_STATE>() as u32,
        )
    } != 0;
    // SAFETY: plain Win32 call; the period is never released, which is fine for
    // a process-lifetime setting.
    let period_result = unsafe { windows_sys::Win32::Media::timeBeginPeriod(1) };
    tracing::info!(
        throttling_ok,
        period_result,
        "perf: requested 1 ms timer resolution"
    );
}

#[cfg(not(windows))]
fn raise_timer_resolution() {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_render_one_line_each() {
        let mut out = Vec::new();
        for record in [
            TraceRecord {
                event: "input",
                ticks: 10,
                id: OwnedTraceId::Terminal("term-1".to_owned()),
                extra: 1,
            },
            TraceRecord {
                event: "pty_read",
                ticks: 11,
                id: OwnedTraceId::Pane(3),
                extra: 42,
            },
            TraceRecord {
                event: "frame_written",
                ticks: 12,
                id: OwnedTraceId::Client(7),
                extra: 0,
            },
        ] {
            write_record(&mut out, &record);
        }
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "input 10 tterm-1 1\npty_read 11 p3 42\nframe_written 12 c7 0\n"
        );
    }

    #[test]
    fn ticks_are_monotonic_and_frequency_positive() {
        let a = now_ticks();
        let b = now_ticks();
        assert!(b >= a);
        assert!(ticks_per_second() > 0);
    }
}

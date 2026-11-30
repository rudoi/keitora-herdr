//! Session persistence — save/restore workspaces, layouts, and working directories.
//!
//! Stored as `session.json` in the session's data dir: the app config dir
//! (`~/.config/keitora-herdr`, `%APPDATA%\keitora-herdr` on Windows, `keitora-herdr-dev`
//! for debug builds; `$XDG_CONFIG_HOME/keitora-herdr` when that is set), or
//! `sessions/<name>/` under it for a named session.
//! Optional pane screen history is stored separately at `session-history.json`.
//! Installed plugins are persisted separately at `plugins.json`.

mod io;
pub mod plugin_registry;
mod restore;
mod snapshot;
mod writer;

pub use self::io::{clear_history, load, load_history};
pub use self::restore::restore;
pub(crate) use self::restore::restored_worktree_space_membership;
#[cfg(unix)]
pub use self::restore::{handoff_pane_aliases, restore_handoff};
pub use self::snapshot::{
    capture, capture_history, DirectionSnapshot, LayoutSnapshot, SessionHistorySnapshot,
    SessionSnapshot, TabSnapshot, WorkspaceSnapshot,
};
pub(crate) use self::writer::SessionWriter;

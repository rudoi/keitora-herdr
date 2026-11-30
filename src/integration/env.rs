// Modified by Keitora (keitora-herdr, a fork of herdr v0.9.5): panes get the server's own dir first on PATH and the user's XDG dirs from the server's carriers; tests share one environment lock and put back the variables they change.
use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::MutexGuard;

use portable_pty::CommandBuilder;

pub(crate) const HERDR_PANE_ID_ENV_VAR: &str = "HERDR_PANE_ID";
pub(crate) const HERDR_TAB_ID_ENV_VAR: &str = "HERDR_TAB_ID";
pub(crate) const HERDR_WORKSPACE_ID_ENV_VAR: &str = "HERDR_WORKSPACE_ID";

pub(crate) const PI_CODING_AGENT_DIR_ENV_VAR: &str = "PI_CODING_AGENT_DIR";
pub(crate) const OMP_CONFIG_DIR_ENV_VAR: &str = "PI_CONFIG_DIR";
pub(crate) const CLAUDE_CONFIG_DIR_ENV_VAR: &str = "CLAUDE_CONFIG_DIR";
pub(crate) const CODEX_HOME_ENV_VAR: &str = "CODEX_HOME";
pub(crate) const KIMI_CODE_HOME_ENV_VAR: &str = "KIMI_CODE_HOME";
pub(crate) const COPILOT_HOME_ENV_VAR: &str = "COPILOT_HOME";
pub(crate) const QODERCLI_CONFIG_DIR_ENV_VAR: &str = "QODER_CONFIG_DIR";
pub(crate) const QWEN_HOME_ENV_VAR: &str = "QWEN_HOME";
pub(crate) const CURSOR_CONFIG_DIR_ENV_VAR: &str = "CURSOR_CONFIG_DIR";
pub(crate) const ANTIGRAVITY_CLI_CONFIG_DIR_ENV_VAR: &str = "ANTIGRAVITY_CLI_CONFIG_DIR";
pub(crate) const GROK_CONFIG_DIR_ENV_VAR: &str = "GROK_CONFIG_DIR";
/// The grok CLI's own config-home override (documented alongside
/// `$GROK_HOME/config.toml` and `$GROK_HOME/auth.json`).
pub(crate) const GROK_HOME_ENV_VAR: &str = "GROK_HOME";
pub(crate) const HERMES_HOME_ENV_VAR: &str = "HERMES_HOME";

/// Server env vars carrying the user's own XDG dirs for panes, set by the app that runs this
/// server in a home of its own: a non-empty value is the pane's `XDG_*`, an empty one removes it.
pub(crate) const PANE_XDG_VARS: [(&str, &str); 2] = [
    ("KEITORA_PANE_XDG_CONFIG_HOME", "XDG_CONFIG_HOME"),
    ("KEITORA_PANE_XDG_STATE_HOME", "XDG_STATE_HOME"),
];

pub(crate) fn apply_pane_base_env(cmd: &mut CommandBuilder) {
    cmd.env(crate::api::SOCKET_PATH_ENV_VAR, crate::api::socket_path());
    if let Ok(executable) = crate::platform::launch_executable() {
        prepend_pane_path(cmd, &executable);
        cmd.env("HERDR_BIN_PATH", executable);
    }
    apply_pane_xdg(cmd, |key| std::env::var_os(key));
}

/// Put the server's own directory first on the pane's `PATH`, so hooks and agents find this
/// build before any other on the machine. In the stock pane env Windows rebuilds a pane's
/// `PATH` from the registry, so the server's own `PATH` alone would not reach it.
fn prepend_pane_path(cmd: &mut CommandBuilder, executable: &Path) {
    let Some(dir) = executable.parent() else {
        return;
    };
    let current: OsString = cmd.get_env("PATH").map(OsString::from).unwrap_or_default();
    let rest =
        std::env::split_paths(&current).filter(|p| !p.as_os_str().is_empty() && p.as_path() != dir);
    if let Ok(joined) = std::env::join_paths(std::iter::once(dir.to_path_buf()).chain(rest)) {
        cmd.env("PATH", joined);
    }
}

/// Give the pane the user's XDG dirs named by [`PANE_XDG_VARS`] in the server's env; without
/// them the pane keeps what it inherited. The carrier vars never reach the pane.
fn apply_pane_xdg(cmd: &mut CommandBuilder, server_env: impl Fn(&str) -> Option<OsString>) {
    for (carrier, xdg) in PANE_XDG_VARS {
        match server_env(carrier) {
            Some(value) if value.is_empty() => cmd.env_remove(xdg),
            Some(value) => cmd.env(xdg, value),
            None => {}
        }
        cmd.env_remove(carrier);
    }
}

pub(crate) fn pi_extension_dir() -> io::Result<PathBuf> {
    Ok(
        config_dir_from_env_or_home(PI_CODING_AGENT_DIR_ENV_VAR, &[".pi", "agent"])?
            .join("extensions"),
    )
}

pub(crate) fn omp_extension_dir() -> io::Result<PathBuf> {
    if let Some(value) =
        std::env::var_os(PI_CODING_AGENT_DIR_ENV_VAR).filter(|value| !value.is_empty())
    {
        return expand_tilde_path(PathBuf::from(value)).map(|path| path.join("extensions"));
    }

    let config_dir = std::env::var_os(OMP_CONFIG_DIR_ENV_VAR)
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| ".omp".into());
    Ok(home_dir()?
        .join(config_dir)
        .join("agent")
        .join("extensions"))
}

pub(crate) fn claude_dir() -> io::Result<PathBuf> {
    config_dir_from_env_or_home(CLAUDE_CONFIG_DIR_ENV_VAR, &[".claude"])
}

pub(crate) fn codex_dir() -> io::Result<PathBuf> {
    config_dir_from_env_or_home(CODEX_HOME_ENV_VAR, &[".codex"])
}

pub(crate) fn kimi_dir() -> io::Result<PathBuf> {
    config_dir_from_env_or_home(KIMI_CODE_HOME_ENV_VAR, &[".kimi-code"])
}

pub(crate) fn copilot_dir() -> io::Result<PathBuf> {
    config_dir_from_env_or_home(COPILOT_HOME_ENV_VAR, &[".copilot"])
}

pub(crate) fn devin_dir() -> io::Result<PathBuf> {
    if let Some(value) = std::env::var_os("XDG_CONFIG_HOME").filter(|value| !value.is_empty()) {
        return expand_tilde_path(PathBuf::from(value)).map(|path| path.join("devin"));
    }

    #[cfg(windows)]
    if let Some(value) = std::env::var_os("APPDATA").filter(|value| !value.is_empty()) {
        return Ok(PathBuf::from(value).join("devin"));
    }

    Ok(home_dir()?.join(".config").join("devin"))
}

pub(crate) fn droid_dir() -> io::Result<PathBuf> {
    Ok(home_dir()?.join(".factory"))
}

pub(crate) fn config_dir_from_env_or_home(
    env_var: &str,
    home_relative_segments: &[&str],
) -> io::Result<PathBuf> {
    if let Some(value) = std::env::var_os(env_var).filter(|value| !value.is_empty()) {
        return expand_tilde_path(PathBuf::from(value));
    }

    let mut path = home_dir()?;
    for segment in home_relative_segments {
        path.push(segment);
    }
    Ok(path)
}

pub(crate) fn expand_tilde_path(path: PathBuf) -> io::Result<PathBuf> {
    let Some(raw) = path.to_str() else {
        return Ok(path);
    };

    if raw == "~" {
        return home_dir();
    }

    if let Some(rest) = raw
        .strip_prefix("~/")
        .or_else(|| raw.strip_prefix("~\\"))
        .or_else(|| raw.strip_prefix('~'))
    {
        return Ok(home_dir()?.join(rest));
    }

    Ok(path)
}

pub(crate) fn opencode_dir() -> io::Result<PathBuf> {
    Ok(home_dir()?.join(".config/opencode"))
}

pub(crate) fn opencode_state_dir() -> io::Result<PathBuf> {
    if let Some(value) = std::env::var_os("XDG_STATE_HOME").filter(|value| !value.is_empty()) {
        return expand_tilde_path(PathBuf::from(value)).map(|path| path.join("opencode"));
    }

    Ok(home_dir()?.join(".local/state/opencode"))
}

pub(crate) fn kilo_dir() -> io::Result<PathBuf> {
    Ok(home_dir()?.join(".config/kilo"))
}

pub(crate) fn hermes_dir() -> io::Result<PathBuf> {
    if let Some(value) = std::env::var_os(HERMES_HOME_ENV_VAR).filter(|value| !value.is_empty()) {
        return expand_tilde_path(PathBuf::from(value));
    }

    #[cfg(windows)]
    {
        let explicit_home = std::env::var_os("HOME").filter(|value| !value.is_empty());
        let profile = std::env::var_os("USERPROFILE").filter(|value| !value.is_empty());
        if let Some(home) = explicit_home.filter(|home| profile.as_ref() != Some(home)) {
            return Ok(PathBuf::from(home).join(".hermes"));
        }
        if let Some(local_app_data) =
            std::env::var_os("LOCALAPPDATA").filter(|value| !value.is_empty())
        {
            return Ok(PathBuf::from(local_app_data).join("hermes"));
        }
    }

    Ok(home_dir()?.join(".hermes"))
}

pub(crate) fn hermes_plugin_dir() -> io::Result<PathBuf> {
    Ok(hermes_dir()?
        .join("plugins")
        .join(super::HERMES_PLUGIN_INSTALL_NAME))
}

pub(crate) fn qodercli_dir() -> io::Result<PathBuf> {
    config_dir_from_env_or_home(QODERCLI_CONFIG_DIR_ENV_VAR, &[".qoder"])
}

pub(crate) fn qwen_dir() -> io::Result<PathBuf> {
    config_dir_from_env_or_home(QWEN_HOME_ENV_VAR, &[".qwen"])
}

pub(crate) fn letta_dir() -> io::Result<PathBuf> {
    Ok(home_dir()?.join(".letta"))
}

pub(crate) fn cursor_dir() -> io::Result<PathBuf> {
    config_dir_from_env_or_home(CURSOR_CONFIG_DIR_ENV_VAR, &[".cursor"])
}

pub(crate) fn mastracode_dir() -> io::Result<PathBuf> {
    Ok(home_dir()?.join(".mastracode"))
}

pub(crate) fn antigravity_cli_dir() -> io::Result<PathBuf> {
    // Antigravity CLI discovers global customizations (hooks.json included)
    // from ~/.gemini/config; ~/.gemini/antigravity-cli holds runtime data and
    // is never read for hooks.
    config_dir_from_env_or_home(ANTIGRAVITY_CLI_CONFIG_DIR_ENV_VAR, &[".gemini", "config"])
}

pub(crate) fn grok_dir() -> io::Result<PathBuf> {
    // GROK_CONFIG_DIR is a herdr-level override only (primarily a test
    // seam); the grok CLI does not honor it, so it stays first and explicit.
    if let Some(value) = std::env::var_os(GROK_CONFIG_DIR_ENV_VAR).filter(|value| !value.is_empty())
    {
        return expand_tilde_path(PathBuf::from(value));
    }
    // The grok CLI honors GROK_HOME as its config home (config.toml,
    // auth.json, hooks/); mirror it so hook installs land where grok looks.
    config_dir_from_env_or_home(GROK_HOME_ENV_VAR, &[".grok"])
}

pub(crate) fn home_dir() -> io::Result<PathBuf> {
    if let Some(home) = std::env::var_os("HOME").filter(|value| !value.is_empty()) {
        return Ok(PathBuf::from(home));
    }

    #[cfg(windows)]
    {
        if let Some(profile) = std::env::var_os("USERPROFILE").filter(|value| !value.is_empty()) {
            return Ok(PathBuf::from(profile));
        }
        if let (Some(drive), Some(path)) = (
            std::env::var_os("HOMEDRIVE").filter(|value| !value.is_empty()),
            std::env::var_os("HOMEPATH").filter(|value| !value.is_empty()),
        ) {
            let mut home = PathBuf::from(drive);
            home.push(path);
            return Ok(home);
        }
    }

    Err(io::Error::other(
        "home directory is not set; cannot locate home directory",
    ))
}

/// The environment lock, holding the folder variables integration tests change; they
/// are put back before the lock is released (fields drop in order).
#[cfg(test)]
pub(crate) struct IntegrationEnvLock {
    _env: crate::config::TestEnvVars,
    _guard: MutexGuard<'static, ()>,
}

#[cfg(test)]
pub(crate) fn integration_env_lock() -> IntegrationEnvLock {
    // The config tests' lock: both sides change the XDG and app data folders.
    let guard = crate::config::test_config_env_lock().lock().unwrap();
    IntegrationEnvLock {
        _env: crate::config::TestEnvVars::saving(&[
            "APPDATA",
            "LOCALAPPDATA",
            "XDG_CONFIG_HOME",
            "XDG_STATE_HOME",
        ]),
        _guard: guard,
    }
}

#[cfg(test)]
mod tests {
    use super::{apply_pane_xdg, prepend_pane_path};
    use portable_pty::CommandBuilder;
    use std::ffi::{OsStr, OsString};
    use std::path::Path;

    #[test]
    fn the_server_dir_comes_first_on_the_pane_path_once() {
        let exe = Path::new(if cfg!(windows) {
            r"C:\x\herdr\keitora-herdr.exe"
        } else {
            "/x/herdr/keitora-herdr"
        });
        let dir = exe.parent().unwrap();
        let other = Path::new(if cfg!(windows) { r"C:\bin" } else { "/bin" });
        let mut cmd = CommandBuilder::new("shell");
        cmd.env("PATH", std::env::join_paths([other, dir, other]).unwrap());
        prepend_pane_path(&mut cmd, exe);
        let path: Vec<_> = std::env::split_paths(cmd.get_env("PATH").unwrap()).collect();
        assert_eq!(path, [dir, other, other]);
    }

    #[test]
    fn the_server_dir_is_the_whole_path_when_there_was_none() {
        let exe = Path::new(if cfg!(windows) {
            r"C:\x\keitora-herdr.exe"
        } else {
            "/x/keitora-herdr"
        });
        let mut cmd = CommandBuilder::new("shell");
        cmd.env_remove("PATH");
        prepend_pane_path(&mut cmd, exe);
        let path: Vec<_> = std::env::split_paths(cmd.get_env("PATH").unwrap()).collect();
        assert_eq!(path, [exe.parent().unwrap()]);
    }

    #[test]
    fn panes_get_the_user_s_xdg_from_the_carriers() {
        let mut cmd = CommandBuilder::new("shell");
        cmd.env("XDG_CONFIG_HOME", "/server/home/config");
        cmd.env("XDG_STATE_HOME", "/server/home/state");
        cmd.env("KEITORA_PANE_XDG_CONFIG_HOME", "leaked");
        let server_env = |key: &str| match key {
            "KEITORA_PANE_XDG_CONFIG_HOME" => Some(OsString::from("/home/me/.config")),
            "KEITORA_PANE_XDG_STATE_HOME" => Some(OsString::new()),
            _ => None,
        };
        apply_pane_xdg(&mut cmd, server_env);
        assert_eq!(
            cmd.get_env("XDG_CONFIG_HOME"),
            Some(OsStr::new("/home/me/.config"))
        );
        assert_eq!(
            cmd.get_env("XDG_STATE_HOME"),
            None,
            "unset for the user, so removed"
        );
        assert_eq!(cmd.get_env("KEITORA_PANE_XDG_CONFIG_HOME"), None);
    }

    #[test]
    fn without_carriers_the_pane_keeps_its_xdg() {
        let mut cmd = CommandBuilder::new("shell");
        cmd.env("XDG_CONFIG_HOME", "/home/me/.config");
        cmd.env_remove("XDG_STATE_HOME");
        apply_pane_xdg(&mut cmd, |_| None);
        assert_eq!(
            cmd.get_env("XDG_CONFIG_HOME"),
            Some(OsStr::new("/home/me/.config"))
        );
        assert_eq!(cmd.get_env("XDG_STATE_HOME"), None);
    }
    use super::*;

    #[test]
    fn opencode_state_dir_defaults_to_local_state() {
        let _lock = integration_env_lock();
        let original = std::env::var_os("XDG_STATE_HOME");
        std::env::remove_var("XDG_STATE_HOME");
        let expected = home_dir().unwrap().join(".local/state/opencode");
        assert_eq!(opencode_state_dir().unwrap(), expected);
        match original {
            Some(value) => std::env::set_var("XDG_STATE_HOME", value),
            None => std::env::remove_var("XDG_STATE_HOME"),
        }
    }

    #[test]
    fn opencode_state_dir_honors_xdg_state_home() {
        let _lock = integration_env_lock();
        let original = std::env::var_os("XDG_STATE_HOME");
        let xdg = std::env::temp_dir().join("herdr-xdg-state");
        std::env::set_var("XDG_STATE_HOME", &xdg);
        assert_eq!(opencode_state_dir().unwrap(), xdg.join("opencode"));
        match original {
            Some(value) => std::env::set_var("XDG_STATE_HOME", value),
            None => std::env::remove_var("XDG_STATE_HOME"),
        }
    }
}

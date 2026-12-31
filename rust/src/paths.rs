use std::collections::BTreeMap;
use std::ffi::CStr;
use std::path::{Path, PathBuf};

use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};

const NODE_CONFIG_FILE: &str = "node.json";

/// Account (`User`) or Linux machine service (`Machine`) folder layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireProgramKind {
    User,
    Machine,
}

/// Call-time path resolution overrides matching TypeScript `WirePathOptions`.
#[derive(Debug, Clone, Default)]
pub struct WirePathOptions {
    pub kind: Option<WireProgramKind>,
    pub root: Option<String>,
    pub home_dir: Option<String>,
    pub env: Option<BTreeMap<String, String>>,
    pub platform: Option<String>,
    pub euid: Option<u32>,
}

/// Drop-in directory resolution options matching TypeScript `WireDropInPathOptions`.
#[derive(Debug, Clone, Default)]
pub struct WireDropInPathOptions {
    pub paths: WirePathOptions,
    pub config_path: Option<String>,
}

pub(crate) fn absolute_path(what: &str, path: &str) -> Result<PathBuf, WireClientError> {
    if !path.starts_with('/') {
        let preview: String = path.chars().take(256).collect();
        return Err(WireClientError::new(
            ClientErrorCode::InvalidRequest,
            format!(
                "{what} must be an absolute path, not {preview:?}: a relative one resolves against each process's own working directory"
            ),
            DeliveryCertainty::NotSent,
        ));
    }
    if path.contains('\0') {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidRequest,
            format!("{what} must not contain a NUL byte"),
            DeliveryCertainty::NotSent,
        ));
    }
    Ok(PathBuf::from(path))
}

fn read_env(name: &str, opts: &WirePathOptions) -> Option<String> {
    if let Some(map) = &opts.env {
        map.get(name).cloned()
    } else {
        std::env::var(name).ok()
    }
}

fn env_path(name: &str, opts: &WirePathOptions) -> Result<Option<PathBuf>, WireClientError> {
    match read_env(name, opts) {
        None => Ok(None),
        Some(val) if val.is_empty() => Ok(None),
        Some(val) => Ok(Some(absolute_path(name, &val)?)),
    }
}

fn current_platform() -> &'static str {
    if cfg!(target_os = "macos") {
        "darwin"
    } else if cfg!(target_os = "linux") {
        "linux"
    } else {
        std::env::consts::OS
    }
}

fn current_euid() -> u32 {
    // SAFETY: `geteuid(2)` has no preconditions and never fails.
    unsafe { libc::geteuid() }
}

fn account_home_dir() -> Option<PathBuf> {
    // SAFETY: `getuid(2)` never fails.
    let uid = unsafe { libc::getuid() };
    let mut pwd = std::mem::MaybeUninit::<libc::passwd>::zeroed();
    let mut buf = vec![0u8; 4096];
    let mut result: *mut libc::passwd = std::ptr::null_mut();
    // SAFETY: `pwd`, `buf`, and `result` are valid pointers for `getpwuid_r`.
    let rc = unsafe {
        libc::getpwuid_r(
            uid,
            pwd.as_mut_ptr(),
            buf.as_mut_ptr().cast::<libc::c_char>(),
            buf.len(),
            &mut result,
        )
    };
    if rc != 0 || result.is_null() {
        return None;
    }
    // SAFETY: `getpwuid_r` initialized `pwd` when returning 0 with non-null `result`.
    let dir_ptr = unsafe { (*result).pw_dir };
    if dir_ptr.is_null() {
        return None;
    }
    // SAFETY: `pw_dir` points to a NUL-terminated string inside `buf`.
    let cstr = unsafe { CStr::from_ptr(dir_ptr) };
    cstr.to_str().ok().map(PathBuf::from)
}

fn normalize_path_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

pub fn default_wire_program_kind(options: &WirePathOptions) -> WireProgramKind {
    if let Some(kind) = options.kind {
        return kind;
    }
    if options.home_dir.as_deref().is_some_and(|h| !h.is_empty()) {
        return WireProgramKind::User;
    }
    let platform = match options.platform.as_deref() {
        Some(p) => p,
        None => current_platform(),
    };
    if platform != "linux" {
        return WireProgramKind::User;
    }
    let euid = options.euid.unwrap_or_else(current_euid);
    if euid != 0 {
        return WireProgramKind::User;
    }
    if let Some(env_home) = read_env("HOME", options) {
        if !env_home.is_empty() {
            if let Some(acc_home) = account_home_dir() {
                if normalize_path_lexical(Path::new(&env_home)) != normalize_path_lexical(&acc_home)
                {
                    return WireProgramKind::User;
                }
            }
        }
    }
    WireProgramKind::Machine
}

fn base_root(options: &WirePathOptions, kind: WireProgramKind) -> Result<PathBuf, WireClientError> {
    match kind {
        WireProgramKind::Machine => match options.root.as_deref() {
            Some(r) if !r.is_empty() => absolute_path("root", r),
            _ => Ok(PathBuf::from("/")),
        },
        WireProgramKind::User => {
            if let Some(home) = options.home_dir.as_deref().filter(|h| !h.is_empty()) {
                return absolute_path("homeDir", home);
            }
            if let Some(root) = options.root.as_deref().filter(|r| !r.is_empty()) {
                return absolute_path("root", root);
            }
            if let Some(env_home) = read_env("HOME", options).filter(|h| !h.is_empty()) {
                return absolute_path("HOME", &env_home);
            }
            if let Some(acc) = account_home_dir() {
                return Ok(acc);
            }
            Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "Cannot resolve user home directory for StitchWire paths",
                DeliveryCertainty::NotSent,
            ))
        }
    }
}

/// Default configuration directory (`STITCHWIRE_CONFIG_DIR` > layout default).
pub fn default_config_dir(options: &WirePathOptions) -> Result<PathBuf, WireClientError> {
    if let Some(override_dir) = env_path("STITCHWIRE_CONFIG_DIR", options)? {
        return Ok(override_dir);
    }
    let kind = default_wire_program_kind(options);
    let root = base_root(options, kind)?;
    match kind {
        WireProgramKind::Machine => Ok(root.join("etc/stitchwire")),
        WireProgramKind::User => Ok(root.join(".config/stitchwire")),
    }
}

/// Default state directory (`STITCHWIRE_STATE_DIR` > layout default).
pub fn default_state_dir(options: &WirePathOptions) -> Result<PathBuf, WireClientError> {
    if let Some(override_dir) = env_path("STITCHWIRE_STATE_DIR", options)? {
        return Ok(override_dir);
    }
    let kind = default_wire_program_kind(options);
    let root = base_root(options, kind)?;
    match kind {
        WireProgramKind::Machine => Ok(root.join("var/lib/stitchwire/state")),
        WireProgramKind::User => Ok(root.join(".local/state/stitchwire")),
    }
}

/// Default local Unix door socket path (`STITCHWIRE_AGENT_SOCKET` > `STITCHWIRE_STATE_DIR/agent.sock` > layout default).
pub fn default_wire_socket_path(options: &WirePathOptions) -> Result<PathBuf, WireClientError> {
    if let Some(override_sock) = env_path("STITCHWIRE_AGENT_SOCKET", options)? {
        return Ok(override_sock);
    }
    Ok(default_state_dir(options)?.join("agent.sock"))
}

/// Default `node.json` path (`STITCHWIRE_CONFIG_DIR/node.json` > layout default).
pub fn default_node_config_path(options: &WirePathOptions) -> Result<PathBuf, WireClientError> {
    Ok(default_config_dir(options)?.join(NODE_CONFIG_FILE))
}

fn default_drop_in_dir(
    options: &WireDropInPathOptions,
    kind: &str,
) -> Result<PathBuf, WireClientError> {
    let config_path = match options.config_path.as_deref() {
        Some(p) if !p.is_empty() => absolute_path("configPath", p)?,
        _ => default_node_config_path(&options.paths)?,
    };
    let is_node_json = config_path
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n == NODE_CONFIG_FILE);
    if !is_node_json {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidRequest,
            format!(
                "{} has no default drop-in directory: only {NODE_CONFIG_FILE} has one; pass the drop_in_dir its agent reads",
                config_path.display()
            ),
            DeliveryCertainty::NotSent,
        ));
    }
    let Some(parent) = config_path.parent() else {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidRequest,
            format!("{} has no parent directory", config_path.display()),
            DeliveryCertainty::NotSent,
        ));
    };
    Ok(parent.join(kind))
}

/// Default `services.d` drop-in directory beside `node.json`.
pub fn default_service_drop_in_dir(
    options: &WireDropInPathOptions,
) -> Result<PathBuf, WireClientError> {
    default_drop_in_dir(options, "services.d")
}

/// Default `events.d` drop-in directory beside `node.json`.
pub fn default_event_drop_in_dir(
    options: &WireDropInPathOptions,
) -> Result<PathBuf, WireClientError> {
    default_drop_in_dir(options, "events.d")
}

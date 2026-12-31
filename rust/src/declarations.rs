use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};
use crate::paths::{absolute_path, default_service_drop_in_dir, WireDropInPathOptions};
use crate::types::{
    ServiceDeclaration, ServiceDescriptor, SERVICE_MAX_DECLARATION_BYTES,
    SERVICE_MAX_DESCRIPTOR_BYTES,
};

#[derive(Debug, Clone, Default)]
pub struct DeclarationFileOptions {
    pub paths: WireDropInPathOptions,
    pub drop_in_dir: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclarationWriteResult {
    pub path: PathBuf,
    pub changed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclarationRemoveResult {
    pub path: PathBuf,
    pub removed: bool,
}

fn filesystem_failure(message: String, err: &io::Error) -> WireClientError {
    let code = if err.kind() == io::ErrorKind::PermissionDenied {
        ClientErrorCode::Permission
    } else {
        ClientErrorCode::Transport
    };
    WireClientError::new(
        code,
        format!("{message}: {err}"),
        DeliveryCertainty::NotSent,
    )
}

fn normalize_drop_in_filename(name: &str) -> Result<String, WireClientError> {
    let stem = name.strip_suffix(".json").unwrap_or(name);
    let bytes = stem.as_bytes();
    let valid_first = bytes
        .first()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    let valid_chars = bytes.iter().all(|&b| {
        b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'_' || b == b'-'
    });
    if bytes.is_empty()
        || bytes.len() > 64
        || !valid_first
        || !valid_chars
        || stem.contains("..")
        || stem.ends_with('.')
        || stem.ends_with(".json")
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
    {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidRequest,
            format!(
                "Invalid drop-in declaration name '{name}': expected lowercase slug [a-z0-9][a-z0-9._-]{{0,63}}"
            ),
            DeliveryCertainty::NotSent,
        ));
    }
    Ok(format!("{stem}.json"))
}

fn current_uid() -> u32 {
    // SAFETY: `getuid(2)` has no preconditions.
    unsafe { libc::getuid() }
}

fn check_private_metadata(
    path: &Path,
    meta: &fs::Metadata,
    want_dir: bool,
) -> Result<(), WireClientError> {
    let type_ok = if want_dir {
        meta.file_type().is_dir()
    } else {
        meta.file_type().is_file()
    };
    if !type_ok {
        return Err(WireClientError::new(
            ClientErrorCode::Permission,
            format!(
                "Drop-in path {} has invalid file type (symlinks are refused)",
                path.display()
            ),
            DeliveryCertainty::NotSent,
        ));
    }
    let uid = current_uid();
    if meta.uid() != uid {
        return Err(WireClientError::new(
            ClientErrorCode::Permission,
            format!(
                "Drop-in path {} is owned by uid {}, expected {uid}",
                path.display(),
                meta.uid()
            ),
            DeliveryCertainty::NotSent,
        ));
    }
    if (meta.mode() & 0o022) != 0 {
        return Err(WireClientError::new(
            ClientErrorCode::Permission,
            format!(
                "Drop-in path {} must not be group- or world-writable (mode {:o})",
                path.display(),
                meta.mode() & 0o777
            ),
            DeliveryCertainty::NotSent,
        ));
    }
    Ok(())
}

fn ensure_private_dir(dir: &Path) -> Result<(), WireClientError> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            check_private_metadata(dir, &meta, true)?;
            return Ok(());
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(filesystem_failure(
                format!("Cannot inspect drop-in directory {}", dir.display()),
                &err,
            ));
        }
    }

    let mut missing = Vec::new();
    let mut cursor = dir.to_path_buf();
    loop {
        match fs::symlink_metadata(&cursor) {
            Ok(_) => break,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                missing.push(cursor.clone());
                let Some(parent) = cursor.parent() else {
                    break;
                };
                if parent == cursor {
                    break;
                }
                cursor = parent.to_path_buf();
            }
            Err(err) => {
                return Err(filesystem_failure(
                    format!("Cannot inspect ancestor directory {}", cursor.display()),
                    &err,
                ));
            }
        }
    }

    for seg in missing.into_iter().rev() {
        match fs::create_dir(&seg) {
            Ok(()) => {
                fs::set_permissions(&seg, fs::Permissions::from_mode(0o700)).map_err(|err| {
                    filesystem_failure(
                        format!("Cannot chmod drop-in directory {}", seg.display()),
                        &err,
                    )
                })?;
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                let meta = fs::symlink_metadata(&seg).map_err(|e| {
                    filesystem_failure(format!("Cannot inspect directory {}", seg.display()), &e)
                })?;
                if !meta.file_type().is_dir() {
                    return Err(WireClientError::new(
                        ClientErrorCode::Permission,
                        format!("Path {} is not a directory", seg.display()),
                        DeliveryCertainty::NotSent,
                    ));
                }
            }
            Err(err) => {
                return Err(filesystem_failure(
                    format!("Cannot create drop-in directory {}", seg.display()),
                    &err,
                ));
            }
        }
    }

    let final_meta = fs::symlink_metadata(dir).map_err(|err| {
        filesystem_failure(
            format!("Cannot inspect drop-in directory {}", dir.display()),
            &err,
        )
    })?;
    check_private_metadata(dir, &final_meta, true)
}

fn matches_existing_private_file(target: &Path, expected: &[u8]) -> Result<bool, WireClientError> {
    let mut opts = OpenOptions::new();
    opts.read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let mut file = match opts.open(target) {
        Ok(f) => f,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(err) => {
            if matches!(err.raw_os_error(), Some(libc::ELOOP | libc::EISDIR)) {
                return Err(WireClientError::new(
                    ClientErrorCode::Permission,
                    format!("Drop-in target {} is not a regular file", target.display()),
                    DeliveryCertainty::NotSent,
                ));
            }
            return Err(filesystem_failure(
                format!("Cannot inspect existing drop-in file {}", target.display()),
                &err,
            ));
        }
    };
    let meta = file.metadata().map_err(|err| {
        filesystem_failure(
            format!("Cannot stat existing drop-in file {}", target.display()),
            &err,
        )
    })?;
    if !meta.file_type().is_file() || meta.uid() != current_uid() {
        return Err(WireClientError::new(
            ClientErrorCode::Permission,
            format!(
                "Drop-in target {} fails ownership or type policy",
                target.display()
            ),
            DeliveryCertainty::NotSent,
        ));
    }
    if (meta.mode() & 0o777) != 0o600 || meta.len() != expected.len() as u64 {
        return Ok(false);
    }
    let mut buf = Vec::with_capacity(expected.len().saturating_add(1));
    let mut limited =
        std::io::Read::by_ref(&mut file).take((expected.len() as u64).saturating_add(1));
    limited.read_to_end(&mut buf).map_err(|err| {
        filesystem_failure(
            format!("Cannot read existing drop-in file {}", target.display()),
            &err,
        )
    })?;
    Ok(buf == expected)
}

fn write_file_atomic_0600(target: &Path, content: &[u8]) -> Result<(), WireClientError> {
    let Some(parent) = target.parent() else {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidRequest,
            format!("Target {} has no parent directory", target.display()),
            DeliveryCertainty::NotSent,
        ));
    };
    let nonce = uuid::Uuid::new_v4();
    let tmp_path = parent.join(format!(".sw-tmp-{nonce}.json"));
    let mut opts = OpenOptions::new();
    opts.write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW);
    let write_res = (|| -> io::Result<()> {
        let mut f = opts.open(&tmp_path)?;
        f.write_all(content)?;
        f.sync_all()?;
        fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))?;
        fs::rename(&tmp_path, target)?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(filesystem_failure(
            format!("Cannot atomically write {}", target.display()),
            &err,
        ));
    }
    Ok(())
}

/// Validates and atomically writes a service declaration (`0600`) into `services.d/`.
pub fn write_service_declaration_file(
    name: &str,
    declaration: &ServiceDeclaration,
    options: &DeclarationFileOptions,
) -> Result<DeclarationWriteResult, WireClientError> {
    declaration.validate()?;
    let mut serialized = serde_json::to_string_pretty(declaration).map_err(|err| {
        WireClientError::new(
            ClientErrorCode::InvalidRequest,
            format!("Cannot serialize service declaration: {err}"),
            DeliveryCertainty::NotSent,
        )
    })?;
    serialized.push('\n');
    let bytes = serialized.as_bytes();
    if bytes.len() > SERVICE_MAX_DECLARATION_BYTES {
        return Err(WireClientError::new(
            ClientErrorCode::Limit,
            format!(
                "Declaration payload is {} bytes, above the {SERVICE_MAX_DECLARATION_BYTES}-byte limit",
                bytes.len()
            ),
            DeliveryCertainty::NotSent,
        ));
    }
    let dir = match options.drop_in_dir.as_deref() {
        Some(d) => absolute_path("dropInDir", d)?,
        None => default_service_drop_in_dir(&options.paths)?,
    };
    let filename = normalize_drop_in_filename(name)?;
    ensure_private_dir(&dir)?;
    let target = dir.join(filename);
    if matches_existing_private_file(&target, bytes)? {
        return Ok(DeclarationWriteResult {
            path: target,
            changed: false,
        });
    }
    write_file_atomic_0600(&target, bytes)?;
    Ok(DeclarationWriteResult {
        path: target,
        changed: true,
    })
}

/// Idempotently removes a service declaration file from `services.d/`.
pub fn remove_service_declaration_file(
    name: &str,
    options: &DeclarationFileOptions,
) -> Result<DeclarationRemoveResult, WireClientError> {
    let dir = match options.drop_in_dir.as_deref() {
        Some(d) => absolute_path("dropInDir", d)?,
        None => default_service_drop_in_dir(&options.paths)?,
    };
    let filename = normalize_drop_in_filename(name)?;
    let target = dir.join(filename);
    match fs::symlink_metadata(&dir) {
        Ok(meta) => check_private_metadata(&dir, &meta, true)?,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Ok(DeclarationRemoveResult {
                path: target,
                removed: false,
            });
        }
        Err(err) => {
            return Err(filesystem_failure(
                format!("Cannot inspect drop-in directory {}", dir.display()),
                &err,
            ));
        }
    }
    match fs::symlink_metadata(&target) {
        Ok(meta) if meta.file_type().is_dir() => Err(WireClientError::new(
            ClientErrorCode::InvalidRequest,
            format!("Drop-in target {} is a directory", target.display()),
            DeliveryCertainty::NotSent,
        )),
        Ok(_) => {
            fs::remove_file(&target).map_err(|err| {
                filesystem_failure(
                    format!("Cannot remove drop-in file {}", target.display()),
                    &err,
                )
            })?;
            Ok(DeclarationRemoveResult {
                path: target,
                removed: true,
            })
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(DeclarationRemoveResult {
            path: target,
            removed: false,
        }),
        Err(err) => Err(filesystem_failure(
            format!("Cannot inspect drop-in file {}", target.display()),
            &err,
        )),
    }
}

/// Validates and atomically writes a [`ServiceDescriptor`] JSON file (`0600`) to `path`.
pub fn write_service_descriptor_file(
    path: &Path,
    descriptor: &ServiceDescriptor,
) -> Result<DeclarationWriteResult, WireClientError> {
    let path_str = path.to_str().ok_or_else(|| {
        WireClientError::new(
            ClientErrorCode::InvalidRequest,
            "descriptor path must be valid UTF-8",
            DeliveryCertainty::NotSent,
        )
    })?;
    let abs = absolute_path("descriptorPath", path_str)?;
    descriptor.validate()?;
    let mut serialized = serde_json::to_string_pretty(descriptor).map_err(|err| {
        WireClientError::new(
            ClientErrorCode::InvalidRequest,
            format!("Cannot serialize service descriptor: {err}"),
            DeliveryCertainty::NotSent,
        )
    })?;
    serialized.push('\n');
    let bytes = serialized.as_bytes();
    if bytes.len() > SERVICE_MAX_DESCRIPTOR_BYTES {
        return Err(WireClientError::new(
            ClientErrorCode::Limit,
            format!(
                "Descriptor payload is {} bytes, above the {SERVICE_MAX_DESCRIPTOR_BYTES}-byte limit",
                bytes.len()
            ),
            DeliveryCertainty::NotSent,
        ));
    }
    if let Some(parent) = abs.parent() {
        ensure_private_dir(parent)?;
    }
    if matches_existing_private_file(&abs, bytes)? {
        return Ok(DeclarationWriteResult {
            path: abs,
            changed: false,
        });
    }
    write_file_atomic_0600(&abs, bytes)?;
    Ok(DeclarationWriteResult {
        path: abs,
        changed: true,
    })
}

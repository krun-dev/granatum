use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

/// Reject every existing symbolic-link component in a user-controlled path.
///
/// `allow_missing_suffix` is used for create-new targets: once the first
/// missing component is reached, no later component can exist. Parent paths
/// that must already exist pass `false` and fail on the first missing entry.
pub(crate) fn reject_symlink_components(
    path: &Path,
    label: &str,
    allow_missing_suffix: bool,
) -> Result<(), String> {
    if path.as_os_str().is_empty() {
        return Err(format!("{label} path is empty"));
    }
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|error| format!("read current directory for {label}: {error}"))?
            .join(path)
    };
    let mut cursor = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::Prefix(prefix) => cursor.push(prefix.as_os_str()),
            Component::RootDir => cursor.push(Path::new(std::path::MAIN_SEPARATOR_STR)),
            Component::CurDir => continue,
            Component::ParentDir => {
                return Err(format!("{label} path must not contain '..'"));
            }
            Component::Normal(value) => cursor.push(value),
        }
        match fs::symlink_metadata(&cursor) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(format!(
                    "{label} path contains a symbolic-link component: {}",
                    cursor.display()
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound && allow_missing_suffix => {
                return Ok(());
            }
            Err(error) => {
                return Err(format!(
                    "inspect {label} path component {}: {error}",
                    cursor.display()
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_PATH: AtomicU64 = AtomicU64::new(1);

    #[cfg(unix)]
    #[test]
    fn rejects_an_existing_ancestor_symlink() {
        use std::os::unix::fs::symlink;

        let base = std::env::temp_dir().join(format!(
            "granatum-path-safety-{}-{}",
            std::process::id(),
            NEXT_PATH.fetch_add(1, Ordering::Relaxed)
        ));
        let real = base.join("real");
        fs::create_dir_all(&real).unwrap();
        let link = base.join("link");
        symlink(&real, &link).unwrap();
        assert!(reject_symlink_components(&link.join("new/file"), "test", true).is_err());
        assert!(!real.join("new").exists());
        fs::remove_file(link).unwrap();
        fs::remove_dir_all(base).unwrap();

        let cwd = std::env::current_dir().unwrap();
        let local = cwd.join(format!(
            ".granatum-path-safety-{}-{}",
            std::process::id(),
            NEXT_PATH.fetch_add(1, Ordering::Relaxed)
        ));
        let real = local.join("real");
        fs::create_dir_all(&real).unwrap();
        let link = local.join("link");
        symlink(&real, &link).unwrap();
        let relative = link.strip_prefix(&cwd).unwrap().join("missing/target");
        assert!(reject_symlink_components(&relative, "relative test", true).is_err());
        fs::remove_file(link).unwrap();
        fs::remove_dir_all(local).unwrap();
    }
}

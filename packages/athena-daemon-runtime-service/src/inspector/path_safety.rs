//! Inspector filesystem operations anchored to directory descriptors.
//!
//! The component `lstat` pass gives callers a clear error for an already
//! present symlink. It is not the security boundary: every subsequent read,
//! traversal, mkdir, temporary-file creation, cleanup, and rename resolves
//! relative to no-follow directory handles, so replacing a checked component
//! cannot redirect the operation outside the workspace.

use std::{
    ffi::{OsStr, OsString},
    fs::{self, File, Metadata},
    io::{self, Read, Write},
    os::{fd::OwnedFd, unix::ffi::OsStringExt},
    path::{Component, Path},
};

use nix::{
    dir::{Dir, Type as DirectoryEntryType},
    errno::Errno,
    fcntl::{open, openat, renameat, OFlag},
    sys::stat::{mkdirat, Mode},
    unistd::{unlinkat, UnlinkatFlags},
};
use thiserror::Error;
use uuid::Uuid;

const DIRECTORY_FLAGS: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_CLOEXEC)
    .union(OFlag::O_NOFOLLOW);
const FILE_READ_FLAGS: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_CLOEXEC)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_NONBLOCK);

#[derive(Debug, Error)]
pub(super) enum InspectorPathError {
    #[error("inspector path escaped the workspace")]
    EscapedWorkspace,
    #[error("inspector path traverses a symlink")]
    Symlink,
    #[error("inspector path is not a regular file")]
    NotRegularFile,
    #[error("could not inspect inspector path: {0}")]
    Io(#[source] io::Error),
}

impl InspectorPathError {
    pub(super) fn is_not_found(&self) -> bool {
        matches!(self, Self::Io(error) if error.kind() == io::ErrorKind::NotFound)
    }
}

#[derive(Debug)]
pub(super) struct RootedDirectoryEntry {
    pub(super) name: OsString,
    pub(super) is_dir: bool,
    pub(super) is_file: bool,
}

pub(super) fn ensure_no_symlink_components(
    root: &Path,
    path: &Path,
) -> Result<(), InspectorPathError> {
    let components = relative_components(root, path)?;
    let mut current = root.to_path_buf();
    for component in components {
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(InspectorPathError::Symlink);
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(InspectorPathError::Io(error)),
        }
    }
    Ok(())
}

pub(super) fn read_to_string_no_symlinks(
    root: &Path,
    path: &Path,
) -> Result<String, InspectorPathError> {
    read_to_string_no_symlinks_with_hook(root, path, || {})
}

pub(super) fn read_bytes_no_symlinks(
    root: &Path,
    path: &Path,
) -> Result<Vec<u8>, InspectorPathError> {
    ensure_no_symlink_components(root, path)?;
    let mut file = File::from(open_regular_file_fd(root, path)?);
    let mut content = Vec::new();
    file.read_to_end(&mut content)
        .map_err(InspectorPathError::Io)?;
    Ok(content)
}

fn read_to_string_no_symlinks_with_hook<F>(
    root: &Path,
    path: &Path,
    before_open: F,
) -> Result<String, InspectorPathError>
where
    F: FnOnce(),
{
    ensure_no_symlink_components(root, path)?;
    before_open();
    let mut file = File::from(open_regular_file_fd(root, path)?);
    let mut content = String::new();
    file.read_to_string(&mut content)
        .map_err(InspectorPathError::Io)?;
    Ok(content)
}

pub(super) fn file_metadata_no_symlinks(
    root: &Path,
    path: &Path,
) -> Result<Metadata, InspectorPathError> {
    open_regular_file_no_symlinks(root, path).map(|(_, metadata)| metadata)
}

pub(super) fn open_regular_file_no_symlinks(
    root: &Path,
    path: &Path,
) -> Result<(File, Metadata), InspectorPathError> {
    ensure_no_symlink_components(root, path)?;
    let file = File::from(open_regular_file_fd(root, path)?);
    let metadata = file.metadata().map_err(InspectorPathError::Io)?;
    Ok((file, metadata))
}

pub(super) fn is_regular_file_no_symlinks(
    root: &Path,
    path: &Path,
) -> Result<bool, InspectorPathError> {
    match file_metadata_no_symlinks(root, path) {
        Ok(_) => Ok(true),
        Err(error) if error.is_not_found() => Ok(false),
        Err(InspectorPathError::NotRegularFile) => Ok(false),
        Err(error) => Err(error),
    }
}

pub(super) fn is_directory_no_symlinks(
    root: &Path,
    path: &Path,
) -> Result<bool, InspectorPathError> {
    ensure_no_symlink_components(root, path)?;
    match open_directory(root, path) {
        Ok(_) => Ok(true),
        Err(error) if error.is_not_found() => Ok(false),
        Err(InspectorPathError::Io(error)) if error.raw_os_error() == Some(libc::ENOTDIR) => {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

pub(super) fn read_directory_no_symlinks(
    root: &Path,
    path: &Path,
) -> Result<Vec<RootedDirectoryEntry>, InspectorPathError> {
    ensure_no_symlink_components(root, path)?;
    let fd = open_directory(root, path)?;
    let lookup_fd = fd.try_clone().map_err(InspectorPathError::Io)?;
    let mut directory = Dir::from_fd(fd).map_err(path_error)?;
    let mut entries = Vec::new();
    for entry in directory.iter() {
        let entry = entry.map_err(path_error)?;
        if entry.file_name().to_bytes() == b"." || entry.file_name().to_bytes() == b".." {
            continue;
        }
        if entry.file_type() == Some(DirectoryEntryType::Symlink) {
            continue;
        }
        let name = OsString::from_vec(entry.file_name().to_bytes().to_vec());
        let fd = match openat(&lookup_fd, Path::new(&name), FILE_READ_FLAGS, Mode::empty()) {
            Ok(fd) => fd,
            Err(Errno::ENOENT | Errno::ELOOP) => continue,
            Err(error) => return Err(path_error(error)),
        };
        let metadata = File::from(fd).metadata().map_err(InspectorPathError::Io)?;
        entries.push(RootedDirectoryEntry {
            name,
            is_dir: metadata.is_dir(),
            is_file: metadata.is_file(),
        });
    }
    Ok(entries)
}

pub(super) fn create_dir_all_no_symlinks(
    root: &Path,
    path: &Path,
) -> Result<(), InspectorPathError> {
    create_dir_all_no_symlinks_with_hook(root, path, || {})
}

fn create_dir_all_no_symlinks_with_hook<F>(
    root: &Path,
    path: &Path,
    before_open: F,
) -> Result<(), InspectorPathError>
where
    F: FnOnce(),
{
    ensure_no_symlink_components(root, path)?;
    let components = relative_components(root, path)?;
    before_open();
    let mut current = open_root(root)?;
    for component in components {
        // If another command wins the ENOENT -> mkdirat race with a symlink,
        // mkdirat returns EEXIST and this no-follow open rejects it.
        match open_directory_at(&current, &component) {
            Ok(next) => current = next,
            Err(Errno::ENOENT) => {
                match mkdirat(
                    &current,
                    Path::new(&component),
                    Mode::from_bits_truncate(0o755),
                ) {
                    Ok(()) | Err(Errno::EEXIST) => {}
                    Err(error) => return Err(path_error(error)),
                }
                current = open_directory_at(&current, &component).map_err(path_error)?;
            }
            Err(error) => return Err(path_error(error)),
        }
    }
    Ok(())
}

pub(super) fn write_atomic_no_symlinks(
    root: &Path,
    destination: &Path,
    content: &[u8],
) -> Result<(), InspectorPathError> {
    write_atomic_no_symlinks_with_hook(root, destination, content, || {})
}

fn write_atomic_no_symlinks_with_hook<F>(
    root: &Path,
    destination: &Path,
    content: &[u8],
    before_open: F,
) -> Result<(), InspectorPathError>
where
    F: FnOnce(),
{
    ensure_no_symlink_components(root, destination)?;
    let (components, file_name) = parent_components(root, destination)?;
    before_open();
    // Keep one parent handle through create, cleanup, and rename. A concurrent
    // rename or symlink replacement of the lexical parent cannot retarget I/O.
    let parent = open_directory_components(root, components)?;
    let temporary = OsString::from(format!(
        ".{}.{}.tmp",
        file_name.to_string_lossy(),
        Uuid::new_v4()
    ));
    let fd = openat(
        &parent,
        Path::new(&temporary),
        OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_CLOEXEC | OFlag::O_NOFOLLOW,
        Mode::from_bits_truncate(0o666),
    )
    .map_err(path_error)?;
    let write_result = (|| -> Result<(), InspectorPathError> {
        let mut file = File::from(fd);
        file.write_all(content).map_err(InspectorPathError::Io)?;
        file.flush().map_err(InspectorPathError::Io)?;
        drop(file);
        renameat(
            &parent,
            Path::new(&temporary),
            &parent,
            Path::new(&file_name),
        )
        .map_err(path_error)
    })();
    if write_result.is_err() {
        let _ = unlinkat(&parent, Path::new(&temporary), UnlinkatFlags::NoRemoveDir);
    }
    write_result
}

fn open_regular_file_fd(root: &Path, path: &Path) -> Result<OwnedFd, InspectorPathError> {
    let (components, file_name) = parent_components(root, path)?;
    let parent = open_directory_components(root, components)?;
    let fd = openat(
        &parent,
        Path::new(&file_name),
        FILE_READ_FLAGS,
        Mode::empty(),
    )
    .map_err(path_error)?;
    let metadata = File::from(fd.try_clone().map_err(InspectorPathError::Io)?)
        .metadata()
        .map_err(InspectorPathError::Io)?;
    if !metadata.is_file() {
        return Err(InspectorPathError::NotRegularFile);
    }
    Ok(fd)
}

fn open_directory(root: &Path, path: &Path) -> Result<OwnedFd, InspectorPathError> {
    let components = relative_components(root, path)?;
    open_directory_components(root, components)
}

fn open_directory_components(
    root: &Path,
    components: Vec<OsString>,
) -> Result<OwnedFd, InspectorPathError> {
    let mut current = open_root(root)?;
    for component in components {
        current = open_directory_at(&current, &component).map_err(path_error)?;
    }
    Ok(current)
}

fn open_root(root: &Path) -> Result<OwnedFd, InspectorPathError> {
    open(root, DIRECTORY_FLAGS, Mode::empty()).map_err(path_error)
}

fn open_directory_at(parent: &OwnedFd, name: &OsStr) -> Result<OwnedFd, Errno> {
    openat(parent, Path::new(name), DIRECTORY_FLAGS, Mode::empty())
}

fn parent_components(
    root: &Path,
    path: &Path,
) -> Result<(Vec<OsString>, OsString), InspectorPathError> {
    let mut components = relative_components(root, path)?;
    let file_name = components
        .pop()
        .ok_or(InspectorPathError::EscapedWorkspace)?;
    Ok((components, file_name))
}

fn relative_components(root: &Path, path: &Path) -> Result<Vec<OsString>, InspectorPathError> {
    let relative = path
        .strip_prefix(root)
        .map_err(|_| InspectorPathError::EscapedWorkspace)?;
    let mut components = Vec::new();
    for component in relative.components() {
        match component {
            Component::Normal(part) => components.push(part.to_os_string()),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(InspectorPathError::EscapedWorkspace);
            }
        }
    }
    Ok(components)
}

fn path_error(error: Errno) -> InspectorPathError {
    if error == Errno::ELOOP {
        InspectorPathError::Symlink
    } else {
        InspectorPathError::Io(io::Error::from_raw_os_error(error as i32))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn source_read_rejects_a_parent_swapped_to_a_symlink_after_validation() {
        let workspace = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        let source = workspace.path().join("inspectors/chart/src");
        fs::create_dir_all(&source).unwrap();
        fs::write(source.join("index.html"), "workspace source").unwrap();
        fs::write(external.path().join("index.html"), "external secret").unwrap();
        let source_file = source.join("index.html");

        let error = read_to_string_no_symlinks_with_hook(workspace.path(), &source_file, || {
            fs::rename(&source, workspace.path().join("src-original")).unwrap();
            symlink(external.path(), &source).unwrap();
        })
        .unwrap_err();

        assert!(matches!(
            error,
            InspectorPathError::Symlink | InspectorPathError::Io(_)
        ));
    }

    #[test]
    fn atomic_write_rejects_a_parent_swapped_to_a_symlink_after_validation() {
        let workspace = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        let dist = workspace.path().join("inspectors/chart/dist");
        fs::create_dir_all(&dist).unwrap();
        let destination = dist.join("index.html");

        let error = write_atomic_no_symlinks_with_hook(
            workspace.path(),
            &destination,
            b"must stay local",
            || {
                fs::rename(&dist, workspace.path().join("dist-original")).unwrap();
                symlink(external.path(), &dist).unwrap();
            },
        )
        .unwrap_err();

        assert!(matches!(
            error,
            InspectorPathError::Symlink | InspectorPathError::Io(_)
        ));
        assert!(!external.path().join("index.html").exists());
    }

    #[test]
    fn directory_creation_rejects_an_existing_symlink_component() {
        let workspace = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        fs::create_dir_all(workspace.path().join("inspectors/chart")).unwrap();
        symlink(
            external.path(),
            workspace.path().join("inspectors/chart/dist"),
        )
        .unwrap();

        let error = create_dir_all_no_symlinks(
            workspace.path(),
            &workspace.path().join("inspectors/chart/dist/assets"),
        )
        .unwrap_err();

        assert!(matches!(error, InspectorPathError::Symlink));
        assert!(!external.path().join("assets").exists());
    }

    #[test]
    fn directory_creation_rejects_a_parent_swapped_to_a_symlink_after_validation() {
        let workspace = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        let chart = workspace.path().join("inspectors/chart");
        fs::create_dir_all(&chart).unwrap();
        let dist = chart.join("dist");

        let error =
            create_dir_all_no_symlinks_with_hook(workspace.path(), &dist.join("assets"), || {
                fs::rename(&chart, workspace.path().join("chart-original")).unwrap();
                symlink(external.path(), &chart).unwrap();
            })
            .unwrap_err();

        assert!(matches!(
            error,
            InspectorPathError::Symlink | InspectorPathError::Io(_)
        ));
        assert!(!external.path().join("dist/assets").exists());
    }
}

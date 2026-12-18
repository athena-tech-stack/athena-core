//! Exclusive ownership of physical Git clones by a sync and its subprocesses.
//!
//! Locks belong to the Git common directory, independent of endpoint identity,
//! credential directory, server URL, or the set/order of mounted workspaces.
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io,
    os::fd::AsRawFd,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::Command,
};

use fs2::FileExt;

#[derive(Debug)]
pub(crate) struct CloneOwnership {
    // Do not explicitly unlock on Drop: surviving child processes must keep
    // ownership until they exit, even after a daemon crash.
    _locks: Vec<File>,
}

pub(crate) fn common_git_dir(root: &Path) -> io::Result<PathBuf> {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["rev-parse", "--path-format=absolute", "--git-common-dir"])
        .output()?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "cannot resolve Git clone for {}: {}",
            root.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let path = std::str::from_utf8(&output.stdout)
        .map_err(io::Error::other)?
        .trim();
    Path::new(path).canonicalize()
}

impl CloneOwnership {
    pub(crate) fn acquire(roots: &[PathBuf]) -> io::Result<Self> {
        let directories = roots
            .iter()
            .map(|root| common_git_dir(root))
            .collect::<io::Result<BTreeSet<_>>>()?;
        let mut locks = Vec::with_capacity(directories.len());
        for directory in directories {
            let parent = directory.join("athena");
            fs::create_dir_all(&parent)?;
            let metadata = fs::symlink_metadata(&parent)?;
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(io::Error::other(
                    "Git clone ownership directory must be a real directory",
                ));
            }
            let lock = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(parent.join("sync.lock"))?;
            lock.try_lock_exclusive().map_err(|error| {
                io::Error::new(error.kind(), format!(
                    "Git clone {} is already owned by another sync or one of its running commands; stop that owner before syncing this clone",
                    directory.display()
                ))
            })?;
            locks.push(lock);
        }
        // Only make locks inheritable after the whole set has been acquired.
        // Every daemon child retains ownership for its lifetime. A second sync
        // cannot adopt while an orphaned shell/scanner/execution still runs.
        for lock in &locks {
            let fd = lock.as_raw_fd();
            // SAFETY: fd is owned by a live File; fcntl does not take ownership.
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
            if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) } < 0
            {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(Self { _locks: locks })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repository(path: &Path) {
        assert!(Command::new("git")
            .args(["init", "-q"])
            .arg(path)
            .status()
            .unwrap()
            .success());
    }

    #[test]
    fn overlapping_sets_exclude_each_other_and_failed_acquisition_releases_locks() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        repository(&a);
        repository(&b);
        let owner = CloneOwnership::acquire(std::slice::from_ref(&b)).unwrap();
        assert!(CloneOwnership::acquire(&[a.clone(), b.clone()]).is_err());
        let a_owner = CloneOwnership::acquire(std::slice::from_ref(&a)).unwrap();
        drop((owner, a_owner));
        CloneOwnership::acquire(&[b, a]).unwrap();
    }

    #[test]
    fn child_keeps_ownership_after_parent_releases_its_descriptors() {
        let dir = tempfile::tempdir().unwrap();
        repository(dir.path());
        let roots = vec![dir.path().to_owned()];
        let owner = CloneOwnership::acquire(&roots).unwrap();
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        drop(owner);
        let blocked = CloneOwnership::acquire(&roots).is_err();
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(blocked);
        CloneOwnership::acquire(&roots).unwrap();
    }

    #[test]
    fn linked_worktrees_share_clone_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        repository(&root);
        assert!(Command::new("git")
            .arg("-C")
            .arg(&root)
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.test",
                "commit",
                "--allow-empty",
                "-qm",
                "initial"
            ])
            .status()
            .unwrap()
            .success());
        let linked = dir.path().join("linked");
        assert!(Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(["worktree", "add", "--detach", "-q"])
            .arg(&linked)
            .status()
            .unwrap()
            .success());
        let owner = CloneOwnership::acquire(&[root]).unwrap();
        assert!(CloneOwnership::acquire(&[linked]).is_err());
        drop(owner);
    }
}

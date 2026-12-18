//! Immutable serving bytes. Revision identity includes every asset and injected runtime.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

use athena_core_control::inspector_bundle::{
    self, MAX_ASSET_BYTES, MAX_BUNDLE_ASSETS, MAX_BUNDLE_BYTES,
};

use super::{
    path_safety::{open_regular_file_no_symlinks, read_directory_no_symlinks},
    service::inject_platform_runtime,
    InspectorBuildError,
};

const MAX_BUNDLE_DEPTH: usize = 32;

#[derive(Debug, Clone)]
pub struct InspectorBundle {
    revision: String,
    assets: BTreeMap<String, Arc<[u8]>>,
    byte_len: usize,
}

impl InspectorBundle {
    /// Capture after building and before publishing the build observation. The owner must
    /// recheck its input fingerprint before admitting this snapshot as current.
    pub fn capture(
        workspace: &Path,
        package: &Path,
        allowed_files: Option<&BTreeSet<PathBuf>>,
    ) -> Result<Self, InspectorBuildError> {
        let mut assets = BTreeMap::new();
        let mut byte_len = 0;
        capture_directory(
            workspace,
            package,
            &package.join("dist"),
            &mut assets,
            &mut byte_len,
            allowed_files,
        )?;
        if !assets.contains_key("dist/index.html") {
            return Err(InspectorBuildError::Build(
                "inspector bundle has no dist/index.html".into(),
            ));
        }
        let revision = inspector_bundle::revision_for_assets(
            assets
                .iter()
                .map(|(path, bytes)| (path.as_str(), bytes.as_ref())),
        );
        Ok(Self {
            revision,
            assets,
            byte_len,
        })
    }

    pub fn revision(&self) -> &str {
        &self.revision
    }

    pub fn byte_len(&self) -> usize {
        self.byte_len
    }

    pub fn encoded(&self) -> Result<Vec<u8>, String> {
        athena_core_control::inspector_bundle::encode(
            self.assets
                .iter()
                .map(|(path, bytes)| (path.as_str(), bytes.as_ref())),
        )
    }

    /// Exact keys only: serving never consults the worktree or starts a build.
    pub fn asset(&self, path: &str) -> Option<Arc<[u8]>> {
        self.assets.get(path).cloned()
    }
}

fn capture_directory(
    workspace: &Path,
    package: &Path,
    directory: &Path,
    assets: &mut BTreeMap<String, Arc<[u8]>>,
    byte_len: &mut usize,
    allowed_files: Option<&BTreeSet<PathBuf>>,
) -> Result<(), InspectorBuildError> {
    if directory
        .strip_prefix(package)
        .map_or(usize::MAX, |path| path.components().count())
        > MAX_BUNDLE_DEPTH
    {
        return Err(InspectorBuildError::Build(
            "inspector bundle exceeds directory depth limit".into(),
        ));
    }
    for entry in read_directory_no_symlinks(workspace, directory)? {
        let path = directory.join(entry.name);
        if entry.is_dir {
            capture_directory(workspace, package, &path, assets, byte_len, allowed_files)?;
            continue;
        }
        if allowed_files.is_some_and(|files| !files.contains(&path)) {
            continue;
        }
        if assets.len() >= MAX_BUNDLE_ASSETS {
            return Err(InspectorBuildError::Build(
                "inspector bundle exceeds asset count limit".into(),
            ));
        }
        // Opening through the rooted no-follow helper rejects symlinks and special files.
        let (file, _) = open_regular_file_no_symlinks(workspace, &path)?;
        let mut bytes = Vec::new();
        file.take((MAX_ASSET_BYTES + 1) as u64)
            .read_to_end(&mut bytes)?;
        let key = path
            .strip_prefix(package)
            .ok()
            .and_then(Path::to_str)
            .ok_or_else(|| InspectorBuildError::Build("invalid inspector asset path".into()))?;
        if key == "dist/index.html" {
            let html = std::str::from_utf8(&bytes).map_err(|_| {
                InspectorBuildError::Build("inspector entrypoint is not UTF-8".into())
            })?;
            bytes = inject_platform_runtime(html).into_bytes();
        }
        if bytes.len() > MAX_ASSET_BYTES || bytes.len() > MAX_BUNDLE_BYTES.saturating_sub(*byte_len)
        {
            return Err(InspectorBuildError::Build(
                "inspector bundle exceeds asset or total byte limit".into(),
            ));
        }
        *byte_len += bytes.len();
        assets.insert(key.to_owned(), bytes.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn revisions_cover_supporting_assets_and_keep_previous_bytes() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("dist")).unwrap();
        fs::write(
            root.path().join("dist/index.html"),
            "<html><body><img src=\"image.svg\"></body></html>",
        )
        .unwrap();
        fs::write(root.path().join("dist/image.svg"), "first").unwrap();
        let first = InspectorBundle::capture(root.path(), root.path(), None).unwrap();
        assert_eq!(
            first.revision(),
            InspectorBundle::capture(root.path(), root.path(), None)
                .unwrap()
                .revision()
        );
        fs::write(root.path().join("dist/image.svg"), "second").unwrap();
        let second = InspectorBundle::capture(root.path(), root.path(), None).unwrap();
        assert_ne!(first.revision(), second.revision());
        fs::remove_dir_all(root.path().join("dist")).unwrap();
        assert_eq!(&*first.asset("dist/image.svg").unwrap(), b"first");
        assert_eq!(&*second.asset("dist/image.svg").unwrap(), b"second");
        assert!(first.asset("dist/../secret").is_none());
    }

    #[test]
    fn excessive_directory_depth_is_rejected() {
        let root = tempfile::tempdir().unwrap();
        let mut nested = root.path().join("dist");
        for _ in 0..MAX_BUNDLE_DEPTH {
            nested = nested.join("nested");
        }
        fs::create_dir_all(&nested).unwrap();
        let error = InspectorBundle::capture(root.path(), root.path(), None).unwrap_err();
        assert!(error.to_string().contains("directory depth limit"));
    }

    #[test]
    fn excludes_symlink_assets() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("dist")).unwrap();
        fs::write(root.path().join("dist/index.html"), "<html></html>").unwrap();
        fs::write(root.path().join("secret"), "private").unwrap();
        std::os::unix::fs::symlink(root.path().join("secret"), root.path().join("dist/leak"))
            .unwrap();
        let bundle = InspectorBundle::capture(root.path(), root.path(), None).unwrap();
        assert!(bundle.asset("dist/leak").is_none());
    }
}

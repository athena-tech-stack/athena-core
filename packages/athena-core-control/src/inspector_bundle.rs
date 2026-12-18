//! Immutable inspector bytes and the bounded index used for object-store range reads.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const MAGIC: &[u8] = b"athena-inspector-bundle-v1\0";
pub const MAX_ASSET_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_BUNDLE_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_BUNDLE_ASSETS: usize = 4096;
pub const MAX_ENCODED_BYTES: usize =
    MAX_BUNDLE_BYTES + MAX_BUNDLE_ASSETS * (4096 + 16) + MAGIC.len();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectorBundleAsset {
    pub offset: u64,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectorBundleManifest {
    pub assets: BTreeMap<String, InspectorBundleAsset>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrepareInspectorBundle {
    pub binding_id: Uuid,
    pub revision: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum InspectorBundlePreparation {
    Ready,
    Upload {
        upload_id: Uuid,
        url: String,
        headers: BTreeMap<String, String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitInspectorBundle {
    pub upload_id: Uuid,
    pub binding_id: Uuid,
}

pub fn valid_revision(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub fn encode<'a>(
    assets: impl IntoIterator<Item = (&'a str, &'a [u8])>,
) -> Result<Vec<u8>, String> {
    let mut bytes = MAGIC.to_vec();
    for (path, body) in assets {
        if path.len() > 4096
            || body.len() > MAX_ASSET_BYTES
            || bytes
                .len()
                .saturating_add(path.len())
                .saturating_add(body.len())
                .saturating_add(16)
                > MAX_ENCODED_BYTES
        {
            return Err("inspector bundle exceeds its size limit".into());
        }
        bytes.extend_from_slice(&(path.len() as u64).to_be_bytes());
        bytes.extend_from_slice(path.as_bytes());
        bytes.extend_from_slice(&(body.len() as u64).to_be_bytes());
        bytes.extend_from_slice(body);
    }
    inspect(&bytes)?;
    Ok(bytes)
}

pub fn revision_for_assets<'a>(assets: impl IntoIterator<Item = (&'a str, &'a [u8])>) -> String {
    let mut hash = Sha256::new();
    hash.update(MAGIC);
    for (path, body) in assets {
        hash.update((path.len() as u64).to_be_bytes());
        hash.update(path.as_bytes());
        hash.update((body.len() as u64).to_be_bytes());
        hash.update(body);
    }
    format!("{:x}", hash.finalize())
}

pub fn revision(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn inspect(bytes: &[u8]) -> Result<InspectorBundleManifest, String> {
    let mut verifier = InspectorBundleVerifier::default();
    verifier.update(bytes)?;
    Ok(verifier.finish()?.manifest)
}

#[derive(Debug, PartialEq, Eq)]
enum BundlePart {
    Magic,
    PathLength,
    Path,
    AssetLength,
    Asset,
}

pub struct VerifiedInspectorBundle {
    pub revision: String,
    pub size_bytes: u64,
    pub manifest: InspectorBundleManifest,
}

/// Hashes and indexes a bundle without retaining asset bodies. Only the current
/// header/path and the size-limited manifest survive between input chunks.
pub struct InspectorBundleVerifier {
    part: BundlePart,
    remaining: usize,
    header: Vec<u8>,
    path: String,
    offset: usize,
    asset_bytes: usize,
    assets: BTreeMap<String, InspectorBundleAsset>,
    hash: Sha256,
}

impl Default for InspectorBundleVerifier {
    fn default() -> Self {
        Self {
            part: BundlePart::Magic,
            remaining: MAGIC.len(),
            header: Vec::new(),
            path: String::new(),
            offset: 0,
            asset_bytes: 0,
            assets: BTreeMap::new(),
            hash: Sha256::new(),
        }
    }
}

impl InspectorBundleVerifier {
    pub fn size_bytes(&self) -> u64 {
        self.offset as u64
    }

    pub fn update(&mut self, mut bytes: &[u8]) -> Result<(), String> {
        if self.offset.saturating_add(bytes.len()) > MAX_ENCODED_BYTES {
            return Err("inspector bundle exceeds its size limit".into());
        }
        self.hash.update(bytes);
        while !bytes.is_empty() || self.remaining == 0 {
            let length = self.remaining.min(bytes.len());
            if self.part != BundlePart::Asset {
                self.header.extend_from_slice(&bytes[..length]);
            }
            self.offset += length;
            self.remaining -= length;
            bytes = &bytes[length..];
            if self.remaining != 0 {
                break;
            }
            (self.part, self.remaining) = match self.part {
                BundlePart::Magic => {
                    if self.header != MAGIC {
                        return Err("invalid inspector bundle encoding".into());
                    }
                    (BundlePart::PathLength, 8)
                }
                BundlePart::PathLength => {
                    let length = self.length()?;
                    if length == 0 || length > 4096 {
                        return Err("invalid inspector asset path length".into());
                    }
                    (BundlePart::Path, length)
                }
                BundlePart::Path => {
                    let path = std::str::from_utf8(&self.header)
                        .map_err(|_| "invalid inspector asset path")?;
                    if !path.starts_with("dist/")
                        || self
                            .assets
                            .last_key_value()
                            .is_some_and(|(last, _)| path <= last.as_str())
                        || path.contains(['\\', '\0'])
                        || path
                            .split('/')
                            .any(|part| part.is_empty() || part == "." || part == "..")
                    {
                        return Err(
                            "inspector asset paths must be canonical, unique, and sorted".into(),
                        );
                    }
                    self.path = path.to_owned();
                    (BundlePart::AssetLength, 8)
                }
                BundlePart::AssetLength => {
                    let size = self.length()?;
                    self.asset_bytes = self.asset_bytes.saturating_add(size);
                    if size > MAX_ASSET_BYTES
                        || self.asset_bytes > MAX_BUNDLE_BYTES
                        || self.assets.len() >= MAX_BUNDLE_ASSETS
                    {
                        return Err("inspector bundle exceeds its size limit".into());
                    }
                    self.assets.insert(
                        std::mem::take(&mut self.path),
                        InspectorBundleAsset {
                            offset: self.offset as u64,
                            size_bytes: size as u64,
                        },
                    );
                    (BundlePart::Asset, size)
                }
                BundlePart::Asset => (BundlePart::PathLength, 8),
            };
            self.header.clear();
        }
        Ok(())
    }

    fn length(&self) -> Result<usize, String> {
        let length = u64::from_be_bytes(
            self.header
                .as_slice()
                .try_into()
                .map_err(|_| "invalid inspector bundle length")?,
        );
        usize::try_from(length).map_err(|_| "inspector bundle length overflow".into())
    }

    pub fn finish(self) -> Result<VerifiedInspectorBundle, String> {
        if self.part != BundlePart::PathLength || !self.header.is_empty() {
            return Err("truncated inspector bundle".into());
        }
        if !self.assets.contains_key("dist/index.html") {
            return Err("inspector bundle has no dist/index.html".into());
        }
        Ok(VerifiedInspectorBundle {
            revision: format!("{:x}", self.hash.finalize()),
            size_bytes: self.offset as u64,
            manifest: InspectorBundleManifest {
                assets: self.assets,
            },
        })
    }
}

pub fn content_type(path: &str) -> &'static str {
    match path
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" | "jsx" => "application/javascript; charset=utf-8",
        "ts" | "tsx" => "application/typescript",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "wasm" => "application/wasm",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn indexes_exact_asset_ranges_and_hashes_supporting_files() {
        let bytes = encode([
            ("dist/app.js", b"script".as_slice()),
            ("dist/index.html", b"html".as_slice()),
        ])
        .unwrap();
        assert_eq!(
            revision(&bytes),
            revision_for_assets([
                ("dist/app.js", b"script".as_slice()),
                ("dist/index.html", b"html".as_slice())
            ])
        );
        let manifest = inspect(&bytes).unwrap();
        let asset = &manifest.assets["dist/app.js"];
        assert_eq!(
            &bytes[asset.offset as usize..(asset.offset + asset.size_bytes) as usize],
            b"script"
        );
        let changed = encode([
            ("dist/app.js", b"changed".as_slice()),
            ("dist/index.html", b"html".as_slice()),
        ])
        .unwrap();
        assert_ne!(revision(&bytes), revision(&changed));
        assert!(valid_revision(&revision(&bytes)));
        assert!(inspect(&bytes[..bytes.len() - 1]).is_err());
    }

    #[test]
    fn streaming_verification_accepts_every_chunk_boundary() {
        let bytes = encode([
            ("dist/empty.js", b"".as_slice()),
            ("dist/index.html", b"html".as_slice()),
            ("dist/\u{03bb}.js", b"script".as_slice()),
        ])
        .unwrap();
        let expected = inspect(&bytes).unwrap();
        for chunk_size in 1..=bytes.len() {
            let mut verifier = InspectorBundleVerifier::default();
            for chunk in bytes.chunks(chunk_size) {
                verifier.update(chunk).unwrap();
            }
            let verified = verifier.finish().unwrap();
            assert_eq!(verified.revision, revision(&bytes));
            assert_eq!(verified.size_bytes, bytes.len() as u64);
            assert_eq!(verified.manifest, expected);
        }
    }

    #[test]
    fn rejects_truncation_and_oversized_headers_without_reading_bodies() {
        let bytes = encode([("dist/index.html", b"html".as_slice())]).unwrap();
        for end in 0..bytes.len() {
            assert!(inspect(&bytes[..end]).is_err(), "truncated at {end}");
        }
        let mut path = MAGIC.to_vec();
        path.extend_from_slice(&u64::MAX.to_be_bytes());
        assert!(inspect(&path).is_err());
        let mut body = MAGIC.to_vec();
        body.extend_from_slice(&15_u64.to_be_bytes());
        body.extend_from_slice(b"dist/index.html");
        body.extend_from_slice(&(MAX_ASSET_BYTES as u64 + 1).to_be_bytes());
        let mut verifier = InspectorBundleVerifier::default();
        assert!(verifier.update(&body).is_err());
    }

    #[test]
    fn streaming_verification_retains_no_asset_body() {
        let mut header = MAGIC.to_vec();
        header.extend_from_slice(&15_u64.to_be_bytes());
        header.extend_from_slice(b"dist/index.html");
        header.extend_from_slice(&(MAX_ASSET_BYTES as u64).to_be_bytes());
        let mut verifier = InspectorBundleVerifier::default();
        verifier.update(&header).unwrap();
        let chunk = [42; 64 * 1024];
        for _ in 0..MAX_ASSET_BYTES / chunk.len() {
            verifier.update(&chunk).unwrap();
            assert!(verifier.header.is_empty());
            assert!(verifier.header.capacity() <= 4096);
        }
        let verified = verifier.finish().unwrap();
        assert_eq!(
            verified.manifest.assets["dist/index.html"].size_bytes,
            MAX_ASSET_BYTES as u64
        );
        assert_eq!(verified.size_bytes, (header.len() + MAX_ASSET_BYTES) as u64);
    }

    #[test]
    fn rejects_ambiguous_or_escaping_paths() {
        for path in [
            "dist/../index.html",
            "/dist/index.html",
            "dist//index.html",
            "dist/./index.html",
        ] {
            assert!(encode([(path, b"html".as_slice())]).is_err());
        }
        assert!(encode([
            ("dist/index.html", b"a".as_slice()),
            ("dist/index.html", b"b".as_slice())
        ])
        .is_err());
    }
}

//! `DavFileSystem` implementation mapping WebDAV operations onto R2 objects.

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use dav_server::davpath::DavPath;
use dav_server::fs::{
    DavDirEntry, DavFile, DavFileSystem, DavMetaData, FsError, FsFuture, FsResult, FsStream,
    OpenOptions, ReadDirMeta,
};
use futures_util::stream::{self, StreamExt};

use super::client::R2;
use super::file::R2File;
use super::meta::{to_system_time, R2DirEntry, R2MetaData};
use super::{dir_key, is_file_key, path_to_key, public_url};
use crate::config::Config;

/// Max in-flight server-side copies when moving/copying a directory tree.
const COPY_CONCURRENCY: usize = 16;

#[derive(Clone)]
pub struct R2FileSystem {
    r2: Arc<R2>,
    /// Public base URL for `GET` redirects; `None` disables redirecting.
    public_base: Option<Arc<str>>,
}

impl std::fmt::Debug for R2FileSystem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("R2FileSystem")
    }
}

impl R2FileSystem {
    pub fn new(cfg: &Config) -> Self {
        R2FileSystem {
            r2: Arc::new(R2::new(cfg)),
            public_base: cfg.public_base_url.as_deref().map(Arc::from),
        }
    }

    /// Resolve directory metadata for a key, via an explicit `key/` marker or,
    /// failing that, the presence of any object under the prefix.
    async fn dir_metadata(&self, key: &str) -> FsResult<Box<dyn DavMetaData>> {
        let dk = dir_key(key);
        // Probe the explicit marker and the prefix concurrently; the marker
        // gives us an mtime, the prefix probe catches marker-less directories.
        let (head, exists) = tokio::join!(self.r2.head_opt(&dk), self.r2.prefix_exists(&dk));
        if let Some(h) = head? {
            let modified = h.last_modified().map(to_system_time);
            return Ok(Box::new(R2MetaData {
                len: 0,
                modified,
                is_dir: true,
                etag: None,
            }));
        }
        if exists? {
            return Ok(Box::new(R2MetaData::dir()));
        }
        Err(FsError::NotFound)
    }

    /// The slash-less twin of a directory prefix (`photos` for `photos/`), when
    /// it exists as a zero-byte object. Other R2/S3 WebDAV front-ends mark a
    /// directory that way; next to the real directory it is a shadow of it, not
    /// a file of its own.
    async fn dir_shadow(&self, dir_prefix: &str) -> FsResult<Option<String>> {
        let key = dir_prefix.trim_end_matches('/');
        if !is_file_key(key) {
            return Ok(None);
        }
        let empty = self
            .r2
            .head_opt(key)
            .await?
            .is_some_and(|h| h.content_length().unwrap_or(0) == 0);
        Ok(empty.then(|| key.to_string()))
    }

    /// Server-side copy every `(source, destination)` pair with bounded
    /// concurrency. Returns the first error encountered.
    async fn copy_pairs(&self, pairs: Vec<(String, String)>) -> FsResult<()> {
        stream::iter(pairs)
            .map(|(src, dst)| async move { self.r2.copy(&src, &dst).await })
            .buffer_unordered(COPY_CONCURRENCY)
            .collect::<Vec<FsResult<()>>>()
            .await
            .into_iter()
            .collect()
    }
}

/// Pair every key under `fprefix` with the same relative key under `tprefix`.
/// Whether a listed object is only the slash-less marker of a directory that
/// is listed beside it (see `R2Fs::dir_shadow`).
fn is_dir_shadow(name: &str, size: i64, dir_names: &HashSet<&str>) -> bool {
    size == 0 && dir_names.contains(name)
}

fn rebase_keys(keys: &[String], fprefix: &str, tprefix: &str) -> Vec<(String, String)> {
    keys.iter()
        .map(|k| {
            let rel = k.strip_prefix(fprefix).unwrap_or(k);
            (k.clone(), format!("{tprefix}{rel}"))
        })
        .collect()
}

impl DavFileSystem for R2FileSystem {
    fn open<'a>(
        &'a self,
        path: &'a DavPath,
        options: OpenOptions,
    ) -> FsFuture<'a, Box<dyn DavFile>> {
        Box::pin(async move {
            let key = path_to_key(path);
            if key.is_empty() || key.ends_with('/') {
                return Err(FsError::Forbidden);
            }

            if options.write {
                if options.create_new && self.r2.head_opt(&key).await?.is_some() {
                    return Err(FsError::Exists);
                }
                // R2 objects are immutable: only whole-object replacement is
                // possible. Anything else (ranged / appending PUT) is flagged
                // so the file refuses the write instead of clobbering the
                // object with just the fragment.
                let partial = options.append || !options.truncate;
                Ok(Box::new(R2File::new_write(
                    self.r2.clone(),
                    key,
                    partial,
                    options.size,
                )) as Box<dyn DavFile>)
            } else {
                let head = self.r2.head(&key).await?;
                let size = head.content_length().unwrap_or(0).max(0) as u64;
                let modified = head.last_modified().map(to_system_time);
                let etag = head.e_tag().map(String::from);
                let redirect = self.public_base.as_ref().map(|base| public_url(base, &key));
                Ok(Box::new(R2File::new_read(
                    self.r2.clone(),
                    key,
                    size,
                    modified,
                    etag,
                    redirect,
                )) as Box<dyn DavFile>)
            }
        })
    }

    fn metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        Box::pin(async move {
            let key = path_to_key(path);
            if key.is_empty() {
                return Ok(Box::new(R2MetaData::dir()) as Box<dyn DavMetaData>);
            }
            if key.ends_with('/') {
                return self.dir_metadata(&key).await;
            }
            match self.r2.head(&key).await {
                Ok(h) => {
                    let size = h.content_length().unwrap_or(0).max(0) as u64;
                    // A zero-byte object that shares its name with a directory
                    // is a foreign directory marker: answer as the directory.
                    if size == 0 && self.r2.prefix_exists(&dir_key(&key)).await? {
                        return self.dir_metadata(&key).await;
                    }
                    let modified = h.last_modified().map(to_system_time);
                    let etag = h.e_tag().map(String::from);
                    Ok(Box::new(R2MetaData {
                        len: size,
                        modified,
                        is_dir: false,
                        etag,
                    }) as Box<dyn DavMetaData>)
                }
                Err(FsError::NotFound) => self.dir_metadata(&key).await,
                Err(e) => Err(e),
            }
        })
    }

    fn symlink_metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        // R2 has no symlinks; identical to metadata.
        self.metadata(path)
    }

    fn read_dir<'a>(
        &'a self,
        path: &'a DavPath,
        _meta: ReadDirMeta,
    ) -> FsFuture<'a, FsStream<Box<dyn DavDirEntry>>> {
        Box::pin(async move {
            let key = path_to_key(path);
            let prefix = dir_key(&key);
            let (files, dirs) = self.r2.list_dir(&prefix).await?;

            let mut entries: Vec<FsResult<Box<dyn DavDirEntry>>> = Vec::new();
            let mut dir_names: HashSet<&str> = HashSet::new();

            for cp in &dirs {
                if let Some(p) = cp.prefix() {
                    let name = p
                        .strip_prefix(prefix.as_str())
                        .unwrap_or(p)
                        .trim_end_matches('/');
                    if name.is_empty() {
                        continue;
                    }
                    dir_names.insert(name);
                    entries.push(Ok(Box::new(R2DirEntry {
                        name: name.as_bytes().to_vec(),
                        meta: R2MetaData::dir(),
                    })));
                }
            }

            for obj in files {
                let k = obj.key().unwrap_or_default();
                // Skip the directory's own marker object.
                if k == prefix {
                    continue;
                }
                let name = k.strip_prefix(prefix.as_str()).unwrap_or(k);
                if name.is_empty() || name.ends_with('/') {
                    continue;
                }
                if is_dir_shadow(name, obj.size().unwrap_or(0), &dir_names) {
                    continue;
                }
                let meta = R2MetaData {
                    len: obj.size().unwrap_or(0).max(0) as u64,
                    modified: obj.last_modified().map(to_system_time),
                    is_dir: false,
                    etag: obj.e_tag().map(String::from),
                };
                entries.push(Ok(Box::new(R2DirEntry {
                    name: name.as_bytes().to_vec(),
                    meta,
                })));
            }

            let stream = futures_util::stream::iter(entries);
            Ok(Box::pin(stream) as FsStream<Box<dyn DavDirEntry>>)
        })
    }

    fn create_dir<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            let key = path_to_key(path);
            let dk = dir_key(&key);
            if dk.is_empty() {
                return Err(FsError::Forbidden);
            }
            // Fail if a directory or a file already exists at this path.
            let (dir, file) = tokio::join!(self.r2.head_opt(&dk), self.r2.head_opt(&key));
            if dir?.is_some() || file?.is_some() {
                return Err(FsError::Exists);
            }
            self.r2.put(&dk, Bytes::new()).await
        })
    }

    fn remove_file<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            let key = path_to_key(path);
            // HEAD first so a missing object yields 404 rather than a silent 204.
            self.r2.head(&key).await?;
            self.r2.delete(&key).await
        })
    }

    fn remove_dir<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            let key = path_to_key(path);
            let dk = dir_key(&key);
            // Recursively delete everything under the prefix, marker included,
            // in batched DeleteObjects requests (up to 1000 keys each).
            let objs = self.r2.list_all(&dk).await?;
            let mut keys: Vec<String> = objs
                .iter()
                .filter_map(|o| o.key().map(String::from))
                .collect();
            // A foreign slash-less marker would otherwise resurface as a file.
            keys.extend(self.dir_shadow(&dk).await?);
            if !keys.iter().any(|k| k == &dk) {
                keys.push(dk);
            }
            self.r2.delete_many(&keys).await
        })
    }

    fn rename<'a>(&'a self, from: &'a DavPath, to: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            let fk = path_to_key(from);
            let tk = path_to_key(to);

            // Single file: copy then delete the source. A source ending in `/`
            // is a directory (dav-server appends the slash for collections);
            // its `dir/` marker object answers HEAD too, so it must not be
            // mistaken for a file or only the marker would be moved.
            if is_file_key(&fk) && self.r2.head_opt(&fk).await?.is_some() {
                // A file can only be moved onto a file path. `metadata()`
                // resolves `dst/` as a directory only, so dav-server's
                // Overwrite check never sees a file `dst` behind it; mapping
                // `dst/` to `dst` here would overwrite that file unchecked.
                if !is_file_key(&tk) {
                    return Err(FsError::Forbidden);
                }
                self.r2.copy(&fk, &tk).await?;
                self.r2.delete(&fk).await?;
                return Ok(());
            }

            // Directory: move every object under the prefix.
            let fprefix = dir_key(&fk);
            let tprefix = dir_key(&tk);
            // Refuse to move the bucket root, or a directory into itself:
            // dav-server only rejects source == destination, and such a move
            // would copy objects over sources that are deleted afterwards.
            if fprefix.is_empty() || tprefix.starts_with(&fprefix) {
                return Err(FsError::Forbidden);
            }
            let objs = self.r2.list_all(&fprefix).await?;
            if objs.is_empty() {
                return Err(FsError::NotFound);
            }
            let mut keys: Vec<String> = objs
                .iter()
                .filter_map(|o| o.key().map(String::from))
                .collect();
            let pairs = rebase_keys(&keys, &fprefix, &tprefix);
            let copied: Vec<String> = pairs.iter().map(|(_, dst)| dst.clone()).collect();
            if let Err(e) = self.copy_pairs(pairs).await {
                // R2 has no atomic rename. The source is still complete, so
                // undo the half-made destination (best effort) and report the
                // failure, rather than leave two partial trees. The destination
                // did not exist before: dav-server removes it ahead of an
                // overwriting MOVE.
                if self.r2.delete_many(&copied).await.is_err() {
                    tracing::error!(%tprefix, "rollback of a failed directory move was incomplete");
                }
                return Err(e);
            }
            // Drop a foreign slash-less marker with the source, or it would
            // stay behind as an empty file under the old name.
            keys.extend(self.dir_shadow(&fprefix).await?);
            self.r2.delete_many(&keys).await
        })
    }

    fn copy<'a>(&'a self, from: &'a DavPath, to: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            let fk = path_to_key(from);
            let tk = path_to_key(to);

            if is_file_key(&fk) && self.r2.head_opt(&fk).await?.is_some() {
                if !is_file_key(&tk) {
                    return Err(FsError::Forbidden);
                }
                return self.r2.copy(&fk, &tk).await;
            }

            let fprefix = dir_key(&fk);
            let tprefix = dir_key(&tk);
            let objs = self.r2.list_all(&fprefix).await?;
            if objs.is_empty() {
                return Err(FsError::NotFound);
            }
            let keys: Vec<String> = objs
                .iter()
                .filter_map(|o| o.key().map(String::from))
                .collect();
            self.copy_pairs(rebase_keys(&keys, &fprefix, &tprefix))
                .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{is_dir_shadow, rebase_keys};
    use std::collections::HashSet;

    #[test]
    fn only_an_empty_object_beside_its_directory_is_a_shadow() {
        let dirs: HashSet<&str> = ["Apps"].into();
        assert!(is_dir_shadow("Apps", 0, &dirs));
        assert!(!is_dir_shadow("Apps", 5, &dirs));
        assert!(!is_dir_shadow("notes", 0, &dirs));
    }

    #[test]
    fn rebase_keys_keeps_relative_paths_and_the_marker() {
        let keys = vec!["a/".to_string(), "a/x".to_string(), "a/b/y".to_string()];
        let pairs = rebase_keys(&keys, "a/", "z/");
        let dst: Vec<&str> = pairs.iter().map(|(_, d)| d.as_str()).collect();
        assert_eq!(dst, ["z/", "z/x", "z/b/y"]);
        assert_eq!(pairs[2].0, "a/b/y");
    }
}

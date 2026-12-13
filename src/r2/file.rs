//! `DavFile` implementation: streaming reads via ranged GET, streaming writes
//! via S3 multipart upload so memory stays bounded regardless of file size.

use std::io::SeekFrom;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::CompletedPart;
use bytes::{Buf, Bytes, BytesMut};
use dav_server::fs::{DavFile, DavMetaData, FsError, FsFuture, FsResult};

use super::client::R2;
use super::meta::R2MetaData;

const MIB: u64 = 1024 * 1024;

/// Smallest multipart part we send. R2's minimum is 5 MiB (all but the last
/// part); 8 MiB gives headroom and keeps the request count reasonable.
const MIN_PART_SIZE: u64 = 8 * MIB;

/// R2 / S3 allow at most this many parts per multipart upload.
const MAX_PARTS: u64 = 10_000;

/// With no usable size hint the part size doubles every this many parts.
const GROWTH_STEP: u64 = 2_000;

/// Cap on that doubling (8 MiB << 4 = 128 MiB), which bounds memory for
/// uploads of unknown length while still allowing ~484 GiB.
const MAX_GROWTH_SHIFT: u64 = 4;

/// Size of multipart part number `part_number` (1-based).
///
/// A fixed 8 MiB part would cap objects at ~78 GiB (10,000 parts) and fail only
/// at the very end of the upload. Instead:
/// - when the client announced the length, parts are sized so the whole object
///   fits in `MAX_PARTS`;
/// - independently, the size doubles every `GROWTH_STEP` parts, which covers
///   chunked uploads of unknown length and wrong hints.
///
/// The larger of the two wins. One part is buffered in memory at a time, so
/// this is also the upload's memory footprint.
fn part_size(expected: Option<u64>, part_number: u64) -> usize {
    let shift = (part_number.saturating_sub(1) / GROWTH_STEP).min(MAX_GROWTH_SHIFT);
    let progressive = MIN_PART_SIZE << shift;
    // Round up to a whole MiB so every non-final part has the same size.
    let fitted = expected.map_or(0, |len| len.div_ceil(MAX_PARTS).div_ceil(MIB) * MIB);
    progressive.max(fitted) as usize
}

/// Multipart aborts spawned from `Drop` that have not finished yet. Lets
/// shutdown wait for them so interrupted uploads do not leave orphaned parts.
static PENDING_ABORTS: AtomicUsize = AtomicUsize::new(0);

/// Wait until every in-flight multipart abort has finished, up to `limit`.
pub async fn drain_aborts(limit: Duration) {
    let deadline = tokio::time::Instant::now() + limit;
    while PENDING_ABORTS.load(Ordering::Acquire) > 0 {
        if tokio::time::Instant::now() >= deadline {
            tracing::warn!("timed out aborting interrupted multipart uploads");
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

impl std::fmt::Debug for R2File {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("R2File")
            .field("key", &self.key)
            .field("is_write", &self.is_write)
            .field("partial", &self.partial)
            .finish()
    }
}

pub struct R2File {
    r2: Arc<R2>,
    key: String,
    is_write: bool,
    /// Opened for a write that does not replace the whole object (ranged or
    /// appending PUT). R2 cannot do that, so every write/flush is refused.
    partial: bool,
    /// Length the client announced for this upload, if any.
    expected_size: Option<u64>,

    // --- read state ---
    pos: u64,
    size: u64,
    modified: Option<SystemTime>,
    etag: Option<String>,
    stream: Option<ByteStream>,
    read_buf: Bytes,
    /// If set, GET is answered with a 302 redirect to this URL (handler must be
    /// built with `.redirect(true)`).
    redirect: Option<String>,

    // --- write state ---
    write_buf: BytesMut,
    upload_id: Option<String>,
    parts: Vec<CompletedPart>,
    written: u64,
}

impl R2File {
    pub fn new_read(
        r2: Arc<R2>,
        key: String,
        size: u64,
        modified: Option<SystemTime>,
        etag: Option<String>,
        redirect: Option<String>,
    ) -> Self {
        R2File {
            r2,
            key,
            is_write: false,
            partial: false,
            expected_size: None,
            pos: 0,
            size,
            modified,
            etag,
            stream: None,
            read_buf: Bytes::new(),
            redirect,
            write_buf: BytesMut::new(),
            upload_id: None,
            parts: Vec::new(),
            written: 0,
        }
    }

    pub fn new_write(r2: Arc<R2>, key: String, partial: bool, expected_size: Option<u64>) -> Self {
        R2File {
            r2,
            key,
            is_write: true,
            partial,
            expected_size,
            pos: 0,
            size: 0,
            modified: None,
            etag: None,
            stream: None,
            read_buf: Bytes::new(),
            redirect: None,
            write_buf: BytesMut::new(),
            upload_id: None,
            parts: Vec::new(),
            written: 0,
        }
    }

    /// Upload the buffered data as one multipart part, starting the upload on
    /// first use.
    async fn flush_part(&mut self, data: Bytes) -> FsResult<()> {
        if self.upload_id.is_none() {
            self.upload_id = Some(self.r2.create_multipart(&self.key).await?);
        }
        let upload_id = self.upload_id.as_ref().unwrap();
        if self.parts.len() as u64 >= MAX_PARTS {
            tracing::error!(key = %self.key, "upload exceeds the multipart part limit");
            return Err(FsError::TooLarge);
        }
        let part_number = self.parts.len() as i32 + 1;
        let part = self
            .r2
            .upload_part(&self.key, upload_id, part_number, data)
            .await?;
        self.parts.push(part);
        Ok(())
    }
}

impl DavFile for R2File {
    fn metadata(&mut self) -> FsFuture<'_, Box<dyn DavMetaData>> {
        let meta = if self.is_write {
            R2MetaData {
                len: self.written,
                modified: Some(SystemTime::now()),
                is_dir: false,
                etag: None,
            }
        } else {
            R2MetaData {
                len: self.size,
                modified: self.modified,
                is_dir: false,
                etag: self.etag.clone(),
            }
        };
        Box::pin(async move { Ok(Box::new(meta) as Box<dyn DavMetaData>) })
    }

    fn write_buf(&mut self, mut buf: Box<dyn Buf + Send>) -> FsFuture<'_, ()> {
        Box::pin(async move {
            if self.partial {
                return Err(FsError::NotImplemented);
            }
            let bytes = buf.copy_to_bytes(buf.remaining());
            self.write_bytes(bytes).await
        })
    }

    fn write_bytes(&mut self, buf: Bytes) -> FsFuture<'_, ()> {
        Box::pin(async move {
            if self.partial {
                return Err(FsError::NotImplemented);
            }
            self.written += buf.len() as u64;
            self.write_buf.extend_from_slice(&buf);
            loop {
                let size = part_size(self.expected_size, self.parts.len() as u64 + 1);
                if self.write_buf.len() < size {
                    break;
                }
                let part = self.write_buf.split_to(size).freeze();
                self.flush_part(part).await?;
            }
            Ok(())
        })
    }

    fn read_bytes(&mut self, count: usize) -> FsFuture<'_, Bytes> {
        Box::pin(async move {
            if self.read_buf.is_empty() {
                if self.stream.is_none() {
                    if self.pos >= self.size {
                        return Ok(Bytes::new());
                    }
                    self.stream = Some(self.r2.get_range(&self.key, self.pos).await?);
                }
                let stream = self.stream.as_mut().unwrap();
                match stream.next().await {
                    Some(Ok(chunk)) => self.read_buf = chunk,
                    Some(Err(e)) => {
                        tracing::error!(error = ?e, "R2 stream read failed");
                        return Err(FsError::GeneralFailure);
                    }
                    None => return Ok(Bytes::new()),
                }
            }
            let n = count.min(self.read_buf.len());
            let out = self.read_buf.split_to(n);
            self.pos += n as u64;
            Ok(out)
        })
    }

    fn seek(&mut self, pos: SeekFrom) -> FsFuture<'_, u64> {
        Box::pin(async move {
            let new_pos = match pos {
                SeekFrom::Start(n) => n,
                SeekFrom::Current(n) => (self.pos as i64 + n).max(0) as u64,
                SeekFrom::End(n) => (self.size as i64 + n).max(0) as u64,
            };
            self.pos = new_pos;
            // Force the next read to re-open the stream at the new offset.
            self.stream = None;
            self.read_buf = Bytes::new();
            Ok(new_pos)
        })
    }

    fn flush(&mut self) -> FsFuture<'_, ()> {
        Box::pin(async move {
            if !self.is_write {
                return Ok(());
            }
            if self.partial {
                // Never reached by a plain LOCK (it opens without flushing);
                // a ranged PUT with an empty body must not truncate the object.
                return Err(FsError::NotImplemented);
            }
            if self.upload_id.is_some() {
                if !self.write_buf.is_empty() {
                    let part = std::mem::take(&mut self.write_buf).freeze();
                    self.flush_part(part).await?;
                }
                let upload_id = self.upload_id.clone().unwrap();
                let parts = std::mem::take(&mut self.parts);
                self.r2
                    .complete_multipart(&self.key, &upload_id, parts)
                    .await?;
                // Mark complete so Drop does not abort a finished upload.
                self.upload_id = None;
            } else {
                // Small file that never reached a full part: single PUT.
                let body = std::mem::take(&mut self.write_buf).freeze();
                self.r2.put(&self.key, body).await?;
            }
            Ok(())
        })
    }

    fn redirect_url(&mut self) -> FsFuture<'_, Option<String>> {
        let url = self.redirect.clone();
        Box::pin(async move { Ok(url) })
    }
}

impl Drop for R2File {
    fn drop(&mut self) {
        // Abort any multipart upload that was started but never completed
        // (e.g. the client disconnected mid-PUT) to avoid orphaned parts.
        if let Some(upload_id) = self.upload_id.take() {
            let r2 = self.r2.clone();
            let key = self.key.clone();
            PENDING_ABORTS.fetch_add(1, Ordering::AcqRel);
            tokio::spawn(async move {
                let _ = r2.abort_multipart(&key, &upload_id).await;
                PENDING_ABORTS.fetch_sub(1, Ordering::AcqRel);
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use dav_server::fs::{DavFile, FsError};

    use super::{part_size, R2File, MAX_PARTS, MIB, MIN_PART_SIZE, R2};
    use crate::config::Config;

    /// A client that is never contacted: the calls under test must fail
    /// before any request is made.
    fn offline_r2() -> Arc<R2> {
        Arc::new(R2::new(&Config {
            endpoint: "http://127.0.0.1:9".to_string(),
            access_key_id: "ak".to_string(),
            secret_access_key: "sk".to_string(),
            bucket: "bucket".to_string(),
            username: "u".to_string(),
            password: "p".to_string(),
            bind_addr: "127.0.0.1:0".to_string(),
            public_base_url: None,
            max_connections: 1,
            idle_timeout: std::time::Duration::from_secs(1),
        }))
    }

    #[tokio::test]
    async fn partial_writes_are_refused_without_touching_r2() {
        let mut file = R2File::new_write(offline_r2(), "k".to_string(), true, None);
        assert_eq!(
            file.write_bytes(Bytes::from_static(b"ab")).await,
            Err(FsError::NotImplemented)
        );
        assert_eq!(
            file.write_buf(Box::new(Bytes::from_static(b"ab"))).await,
            Err(FsError::NotImplemented)
        );
        // An empty-bodied ranged PUT reaches flush directly.
        assert_eq!(file.flush().await, Err(FsError::NotImplemented));
    }

    /// Total bytes that fit in `MAX_PARTS` parts for a given size hint.
    fn capacity(expected: Option<u64>) -> u64 {
        (1..=MAX_PARTS).map(|n| part_size(expected, n) as u64).sum()
    }

    #[test]
    fn small_and_unknown_uploads_start_at_the_minimum() {
        assert_eq!(part_size(None, 1) as u64, MIN_PART_SIZE);
        assert_eq!(part_size(Some(50 * MIB), 1) as u64, MIN_PART_SIZE);
    }

    #[test]
    fn announced_length_always_fits_in_the_part_limit() {
        for gib in [1u64, 78, 79, 500, 2048, 4900] {
            let len = gib * 1024 * MIB;
            assert!(capacity(Some(len)) >= len, "{gib} GiB does not fit");
        }
    }

    #[test]
    fn unknown_length_grows_but_stays_bounded() {
        assert_eq!(part_size(None, 2_000) as u64, MIN_PART_SIZE);
        assert_eq!(part_size(None, 2_001) as u64, 2 * MIN_PART_SIZE);
        assert_eq!(part_size(None, 10_000) as u64, 128 * MIB);
        // Far beyond the old fixed-size ceiling of ~78 GiB.
        assert!(capacity(None) > 480 * 1024 * MIB);
    }
}

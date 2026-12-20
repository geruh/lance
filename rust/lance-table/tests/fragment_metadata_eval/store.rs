// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::fmt::{Debug, Formatter};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OSResult,
};

#[derive(Debug, Clone, Copy, Default)]
pub struct IoStats {
    pub gets: u64,
    pub range_gets: u64,
    pub puts: u64,
    pub heads: u64,
    pub lists: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
}

impl IoStats {
    pub fn total_gets(&self) -> u64 {
        self.gets + self.range_gets
    }

    pub fn modeled_s3_cost_per_million(&self) -> f64 {
        // AWS S3 Standard: $5.00/1M PUT or LIST, $0.40/1M GET/HEAD.
        (self.puts + self.lists) as f64 * 5.0 + (self.total_gets() + self.heads) as f64 * 0.40
    }
}

#[derive(Default, Debug)]
pub struct Counters {
    gets: AtomicU64,
    range_gets: AtomicU64,
    puts: AtomicU64,
    heads: AtomicU64,
    lists: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
}

impl Counters {
    pub fn reset(&self) {
        self.gets.store(0, Ordering::Relaxed);
        self.range_gets.store(0, Ordering::Relaxed);
        self.puts.store(0, Ordering::Relaxed);
        self.heads.store(0, Ordering::Relaxed);
        self.lists.store(0, Ordering::Relaxed);
        self.bytes_read.store(0, Ordering::Relaxed);
        self.bytes_written.store(0, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> IoStats {
        IoStats {
            gets: self.gets.load(Ordering::Relaxed),
            range_gets: self.range_gets.load(Ordering::Relaxed),
            puts: self.puts.load(Ordering::Relaxed),
            heads: self.heads.load(Ordering::Relaxed),
            lists: self.lists.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
        }
    }
}

pub struct CountingStore {
    inner: Arc<dyn ObjectStore>,
    counters: Arc<Counters>,
}

impl Debug for CountingStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CountingStore").finish()
    }
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

impl CountingStore {
    pub fn new_memory() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemory::new()),
            counters: Arc::new(Counters::default()),
        })
    }

    pub fn reset(&self) {
        self.counters.reset();
    }

    pub fn stats(&self) -> IoStats {
        self.counters.snapshot()
    }

    pub async fn put_bytes(&self, path: &Path, bytes: Bytes) -> OSResult<()> {
        ObjectStore::put_opts(
            self,
            path,
            PutPayload::from_bytes(bytes),
            PutOptions::default(),
        )
        .await?;
        Ok(())
    }

    pub async fn get_bytes(&self, path: &Path) -> OSResult<Bytes> {
        ObjectStore::get_opts(self, path, GetOptions::default())
            .await?
            .bytes()
            .await
    }

    pub async fn get_range_bytes(&self, path: &Path, range: Range<u64>) -> OSResult<Bytes> {
        let opts = GetOptions {
            range: Some(object_store::GetRange::Bounded(range)),
            ..Default::default()
        };
        ObjectStore::get_opts(self, path, opts).await?.bytes().await
    }

    pub async fn all_objects_stats(&self) -> OSResult<(u64, u64)> {
        use futures::StreamExt;
        let mut stream = self.inner.list(None);
        let mut count = 0u64;
        let mut bytes = 0u64;
        while let Some(item) = stream.next().await {
            let meta = item?;
            count += 1;
            bytes += meta.size;
        }
        Ok((count, bytes))
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OSResult<PutResult> {
        let len = payload.content_length() as u64;
        self.counters.puts.fetch_add(1, Ordering::Relaxed);
        self.counters
            .bytes_written
            .fetch_add(len, Ordering::Relaxed);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> OSResult<Box<dyn MultipartUpload>> {
        self.counters.puts.fetch_add(1, Ordering::Relaxed);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> OSResult<GetResult> {
        let is_range = options.range.is_some();
        let res = self.inner.get_opts(location, options).await?;
        let read_len = res.range.end.saturating_sub(res.range.start);
        if is_range {
            self.counters.range_gets.fetch_add(1, Ordering::Relaxed);
        } else {
            self.counters.gets.fetch_add(1, Ordering::Relaxed);
        }
        self.counters
            .bytes_read
            .fetch_add(read_len, Ordering::Relaxed);
        Ok(res)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> OSResult<Vec<Bytes>> {
        let out = self.inner.get_ranges(location, ranges).await?;
        self.counters
            .range_gets
            .fetch_add(ranges.len() as u64, Ordering::Relaxed);
        let total: u64 = out.iter().map(|b| b.len() as u64).sum();
        self.counters.bytes_read.fetch_add(total, Ordering::Relaxed);
        Ok(out)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, OSResult<Path>>,
    ) -> BoxStream<'static, OSResult<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, OSResult<ObjectMeta>> {
        self.counters.lists.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> OSResult<ListResult> {
        self.counters.lists.fetch_add(1, Ordering::Relaxed);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> OSResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

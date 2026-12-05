//! Segment files, and the parts of them scans read, kept on local disk (design.md D24): a scan
//! that reads a part again reads it from here instead of downloading it. Objects never change
//! once written (every segment key holds a random part, storage::segment_key; a graph's is its
//! segment's), so an entry is never stale and outlives the aggregator: the cache only has to
//! forget files once they are deleted, and the least recently used ones when it is full.
//!
//! A part is a byte range of an object: a scan reads a file's footer and the column chunks it
//! needs (storage::Storage::read_parts); a flush, compaction or graph keeps the whole object.

use std::collections::HashMap;
use std::fs::{File, TryLockError};
use std::io::ErrorKind;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::SystemTime;

use anyhow::{Context, Result, bail};
use aws_lc_rs::digest;
use bytes::Bytes;

const LOCK: &str = ".lock";
/// A part, named `<object>-<start>-<end>.part`, or a whole object, `<object>-0-<end>.file`.
const PART: &str = "part";
const WHOLE: &str = "file";
const TMP: &str = "tmp";

pub struct SegmentCache {
    dir: PathBuf,
    budget: u64,
    index: Mutex<Index>,
    /// Locked while this aggregator runs.
    _lock: File,
}

#[derive(Default)]
struct Index {
    /// By object (`object_name`): the parts held.
    objects: HashMap<String, Vec<Part>>,
    bytes: u64,
    /// Counts uses, for least recently used; also numbers temporary files.
    clock: u64,
}

#[derive(Clone, Copy)]
struct Part {
    start: u64,
    end: u64,
    whole: bool,
    used: u64,
}

impl Part {
    fn len(&self) -> u64 {
        self.end - self.start
    }

    fn holds(&self, range: &Range<u64>) -> bool {
        self.start <= range.start && range.end <= self.end
    }
}

impl SegmentCache {
    /// Takes `dir` for this aggregator, with the files an earlier one kept there.
    pub fn open(dir: &Path, mb: usize) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let lock = File::create(dir.join(LOCK))?;
        match lock.try_lock() {
            Ok(()) => {}
            // Not named after STRATA_SEGMENT_CACHE_DIR: the directory may be the default one.
            Err(TryLockError::WouldBlock) => bail!(
                "segment cache directory {} is in use by another aggregator",
                dir.display()
            ),
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
        // Only files named as this module names them: the directory may hold anything else.
        let mut found: Vec<(SystemTime, String, Part)> = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            match parse_name(&path) {
                Some(Name::Tmp) => std::fs::remove_file(&path)
                    .with_context(|| format!("remove {}", path.display()))?,
                Some(Name::Part(object, part)) => {
                    let meta = entry.metadata()?;
                    // Cut short by a crash between write and rename cannot happen (the rename
                    // follows the whole write); a size that disagrees is someone else's file.
                    if meta.len() == part.len() {
                        found.push((meta.modified()?, object, part));
                    }
                }
                None => {}
            }
        }
        // Least recently written first: what was used before the restart is not known.
        found.sort_by_key(|(modified, _, _)| *modified);
        let mut index = Index::default();
        for (_, object, mut part) in found {
            index.clock += 1;
            part.used = index.clock;
            index.bytes += part.len();
            index.objects.entry(object).or_default().push(part);
        }
        let cache = Self {
            dir: dir.to_owned(),
            budget: (mb as u64) << 20,
            index: Mutex::new(Index::default()),
            _lock: lock,
        };
        // STRATA_SEGMENT_CACHE_MB may be lower than when the files were kept.
        let evicted = cache.evict(&mut index);
        for (object, part) in evicted {
            let path = cache.path(&object, &part);
            std::fs::remove_file(&path).with_context(|| format!("remove {}", path.display()))?;
        }
        *cache.lock() = index;
        Ok(cache)
    }

    /// The whole object `key`, if kept.
    pub async fn get(&self, key: &str) -> Option<Bytes> {
        let object = object_name(key);
        let part = self.find(&object, |p| p.whole)?;
        self.read(key, &object, part, 0..part.end).await
    }

    /// Bytes `range` of object `key`, if a part kept holds them.
    pub async fn get_range(&self, key: &str, range: Range<u64>) -> Option<Bytes> {
        let object = object_name(key);
        let part = self.find(&object, |p| p.holds(&range))?;
        self.read(key, &object, part, range).await
    }

    /// Keeps the whole object `key`, in place of any parts of it.
    pub async fn put(&self, key: &str, bytes: &Bytes) {
        self.keep(key, 0, bytes, true).await;
    }

    /// Keeps bytes from `start` of object `key`.
    pub async fn put_range(&self, key: &str, start: u64, bytes: &Bytes) {
        self.keep(key, start, bytes, false).await;
    }

    /// Forgets the files of `keys`, which are deleted from object storage.
    pub async fn remove<'a>(&self, keys: impl IntoIterator<Item = &'a str>) {
        let removed = {
            let mut index = self.lock();
            let mut removed = Vec::new();
            for key in keys {
                let object = object_name(key);
                if let Some(parts) = index.objects.remove(&object) {
                    for part in parts {
                        index.bytes -= part.len();
                        removed.push((object.clone(), part));
                    }
                }
            }
            removed
        };
        self.remove_files(removed).await;
    }

    /// The part of `object` that `pick` takes, marked used.
    fn find(&self, object: &str, pick: impl Fn(&Part) -> bool) -> Option<Part> {
        let mut index = self.lock();
        index.clock += 1;
        let clock = index.clock;
        let part = index
            .objects
            .get_mut(object)?
            .iter_mut()
            .find(|p| pick(p))?;
        part.used = clock;
        Some(*part)
    }

    async fn read(&self, key: &str, object: &str, part: Part, range: Range<u64>) -> Option<Bytes> {
        let path = self.path(object, &part);
        let read = tokio::task::spawn_blocking(move || {
            let file = File::open(path)?;
            let mut bytes = vec![0; (range.end - range.start) as usize];
            file.read_exact_at(&mut bytes, range.start - part.start)?;
            std::io::Result::Ok(bytes)
        })
        .await;
        match read {
            Ok(Ok(bytes)) => Some(Bytes::from(bytes)),
            // Evicted since it was looked up.
            Ok(Err(e)) if e.kind() == ErrorKind::NotFound => None,
            Ok(Err(e)) => {
                tracing::warn!(key, error = %e, "segment cache read failed");
                None
            }
            Err(e) => {
                tracing::warn!(key, error = %e, "segment cache read failed");
                None
            }
        }
    }

    /// Keeps `bytes` from `start` of `key`, making room by forgetting the least recently used
    /// files. A failure to write only means a later download.
    async fn keep(&self, key: &str, start: u64, bytes: &Bytes, whole: bool) {
        let object = object_name(key);
        let range = start..start + bytes.len() as u64;
        let tmp = {
            let mut index = self.lock();
            let held = index.objects.get(&object).is_some_and(|parts| {
                parts
                    .iter()
                    .any(|p| if whole { p.whole } else { p.holds(&range) })
            });
            if range.end - range.start > self.budget || held {
                return;
            }
            index.clock += 1;
            self.dir.join(format!("{}.{TMP}", index.clock))
        };
        let part = Part {
            start,
            end: range.end,
            whole,
            used: 0,
        };
        let path = self.path(&object, &part);
        let written = async {
            // `Bytes` itself, not a reference: tokio hands it to the blocking write as it is, but
            // copies anything else first, 16 MiB per segment a scan downloads or a flush uploads,
            // which the stream budget does not count. T8's scan of big_col peaked at 266–330 MB
            // with the copy, 230–245 MB without.
            tokio::fs::write(&tmp, bytes.clone()).await?;
            tokio::fs::rename(&tmp, &path).await
        }
        .await;
        if let Err(e) = written {
            tracing::warn!(key, error = %e, "segment cache write failed");
            let _ = tokio::fs::remove_file(&tmp).await;
            return;
        }
        let removed = {
            let mut index = self.lock();
            index.clock += 1;
            let part = Part {
                used: index.clock,
                ..part
            };
            let parts = index.objects.entry(object.clone()).or_default();
            if parts
                .iter()
                .any(|p| p.start == part.start && p.end == part.end)
            {
                // Another read of the same part got here first, into the same file name.
                Vec::new()
            } else {
                // Parts the new one holds are no longer needed.
                let (inside, mut kept): (Vec<Part>, Vec<Part>) =
                    parts.drain(..).partition(|p| part.holds(&(p.start..p.end)));
                kept.push(part);
                *parts = kept;
                let freed: u64 = inside.iter().map(Part::len).sum();
                index.bytes = index.bytes + part.len() - freed;
                let mut removed: Vec<(String, Part)> =
                    inside.into_iter().map(|p| (object.clone(), p)).collect();
                removed.extend(self.evict(&mut index));
                removed
            }
        };
        self.remove_files(removed).await;
    }

    fn evict(&self, index: &mut Index) -> Vec<(String, Part)> {
        let mut evicted = Vec::new();
        while index.bytes > self.budget {
            let Some((object, k)) = index
                .objects
                .iter()
                .flat_map(|(o, parts)| parts.iter().enumerate().map(move |(k, p)| (o, k, p.used)))
                .min_by_key(|(_, _, used)| *used)
                .map(|(o, k, _)| (o.clone(), k))
            else {
                break;
            };
            let parts = index.objects.get_mut(&object).expect("just found");
            let part = parts.swap_remove(k);
            if parts.is_empty() {
                index.objects.remove(&object);
            }
            index.bytes -= part.len();
            evicted.push((object, part));
        }
        evicted
    }

    async fn remove_files(&self, files: Vec<(String, Part)>) {
        for (object, part) in files {
            if let Err(e) = tokio::fs::remove_file(self.path(&object, &part)).await
                && e.kind() != ErrorKind::NotFound
            {
                tracing::warn!(object, error = %e, "segment cache removal failed");
            }
        }
    }

    fn path(&self, object: &str, part: &Part) -> PathBuf {
        let extension = if part.whole { WHOLE } else { PART };
        self.dir
            .join(format!("{object}-{}-{}.{extension}", part.start, part.end))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Index> {
        self.index
            .lock()
            .expect("the segment cache index is never poisoned")
    }
}

/// An object key as a file name: a key holds the table's name, which may hold anything a file
/// name cannot. 128 bits of SHA-256.
fn object_name(key: &str) -> String {
    let hash = digest::digest(&digest::SHA256, key.as_bytes());
    hash.as_ref()[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

enum Name {
    Tmp,
    Part(String, Part),
}

/// A file this module wrote: finished (a part or whole object) or not.
fn parse_name(path: &Path) -> Option<Name> {
    let extension = path.extension()?.to_str()?;
    let stem = path.file_stem()?.to_str()?;
    if extension == TMP {
        return stem.parse::<u64>().ok().map(|_| Name::Tmp);
    }
    let whole = match extension {
        WHOLE => true,
        PART => false,
        _ => return None,
    };
    let mut fields = stem.splitn(3, '-');
    let object = fields.next()?;
    let start: u64 = fields.next()?.parse().ok()?;
    let end: u64 = fields.next()?.parse().ok()?;
    let named = object.len() == 32 && object.bytes().all(|b| b.is_ascii_hexdigit());
    if !named || end < start || (whole && start != 0) {
        return None;
    }
    let part = Part {
        start,
        end,
        whole,
        used: 0,
    };
    Some(Name::Part(object.to_owned(), part))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n != LOCK)
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn a_full_cache_forgets_the_least_recently_used() {
        let dir = tempfile::tempdir().unwrap();
        let cache = SegmentCache::open(dir.path(), 1).unwrap();
        let third = Bytes::from(vec![7; 400 << 10]);
        cache.put("a", &third).await;
        cache.put("b", &third).await;
        assert_eq!(cache.get("a").await.as_deref(), Some(&third[..]));
        // 1.2 MiB with c: b, read longest ago, goes.
        cache.put("c", &third).await;
        assert!(cache.get("b").await.is_none());
        assert!(cache.get("a").await.is_some() && cache.get("c").await.is_some());
        assert_eq!(files(dir.path()).len(), 2);
        // Larger than the whole cache: not kept, and nothing else goes for it.
        cache.put("d", &Bytes::from(vec![0; 2 << 20])).await;
        assert!(cache.get("d").await.is_none());
        assert!(cache.get("a").await.is_some());
        cache.remove(["a", "c"]).await;
        assert!(files(dir.path()).is_empty());
        assert_eq!(cache.lock().bytes, 0);
    }

    // A scan reads the column chunks it needs, not the file: a part answers the ranges inside it,
    // and only those; a whole file answers any, and takes the place of the parts it holds.
    #[tokio::test]
    async fn parts_answer_the_ranges_they_hold() {
        let dir = tempfile::tempdir().unwrap();
        let cache = SegmentCache::open(dir.path(), 1).unwrap();
        let file: Vec<u8> = (0..100).collect();
        cache
            .put_range("a", 10, &Bytes::copy_from_slice(&file[10..30]))
            .await;
        assert_eq!(
            cache.get_range("a", 12..20).await.as_deref(),
            Some(&file[12..20])
        );
        assert!(cache.get_range("a", 25..35).await.is_none());
        assert!(cache.get("a").await.is_none(), "a part is not the file");
        assert!(cache.get_range("b", 12..20).await.is_none());
        cache.put("a", &Bytes::from(file.clone())).await;
        assert_eq!(files(dir.path()).len(), 1, "{:?}", files(dir.path()));
        assert_eq!(cache.lock().bytes, 100);
        assert_eq!(
            cache.get_range("a", 25..35).await.as_deref(),
            Some(&file[25..35])
        );
        assert_eq!(cache.get("a").await.as_deref(), Some(&file[..]));
        // Held already: nothing more is written.
        cache
            .put_range("a", 40, &Bytes::copy_from_slice(&file[40..50]))
            .await;
        assert_eq!(files(dir.path()).len(), 1);
    }

    // A restarted aggregator reads what the one before kept: keys never repeat (segment_key). The
    // directory may hold files that are not the cache's, and a write cut short is no part.
    #[tokio::test]
    async fn a_restarted_aggregator_keeps_its_files_and_others() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("notes.txt"), "mine").unwrap();
        {
            let cache = SegmentCache::open(dir.path(), 1).unwrap();
            cache.put("a", &Bytes::from_static(b"kept")).await;
            cache.put_range("b", 4, &Bytes::from_static(b"part")).await;
            std::fs::write(dir.path().join("9.tmp"), "half written").unwrap();
        }
        let cache = SegmentCache::open(dir.path(), 1).unwrap();
        assert_eq!(cache.get("a").await.as_deref(), Some(&b"kept"[..]));
        assert_eq!(
            cache.get_range("b", 5..7).await.as_deref(),
            Some(&b"ar"[..])
        );
        assert_eq!(cache.lock().bytes, 8);
        assert_eq!(files(dir.path()).len(), 3);
        assert!(files(dir.path()).contains(&"notes.txt".to_owned()));
        drop(cache);
        // A smaller budget than the files kept: the oldest go.
        std::fs::write(
            dir.path()
                .join(format!("{}-0-1048576.file", object_name("big"))),
            vec![0; 1 << 20],
        )
        .unwrap();
        let cache = SegmentCache::open(dir.path(), 1).unwrap();
        assert!(cache.get("a").await.is_none() && cache.get("big").await.is_some());
        assert_eq!(cache.lock().bytes, 1 << 20);
    }

    #[tokio::test]
    async fn one_aggregator_per_directory() {
        let dir = tempfile::tempdir().unwrap();
        let _first = SegmentCache::open(dir.path(), 1).unwrap();
        let e = SegmentCache::open(dir.path(), 1).err().unwrap();
        assert!(
            e.to_string().contains("in use by another aggregator"),
            "{e}"
        );
    }
}

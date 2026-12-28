//! 通用缓存：快照环形缓冲 + 任务详情/日志 + 可用节点，内存与磁盘双份。
//! 份数与体积双上限（每类最多 10 份、目录默认 50MB），超出后从最旧文件开始删除。

use crate::slurm::validate_job_id;
use crate::slurm::HistoryRange;
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

/// 每类缓存保留的最大份数（快照按范围计）。
pub const CACHE_KEEP_MAX: usize = 10;
pub const SNAPSHOT_KEYS: [&str; 3] = ["active", "24h", "7d"];

/// 磁盘文件名用的进程内递增序号，避免同一秒写入多个快照时互相覆盖。
static CACHE_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// 快照范围在缓存里的键名。
pub fn range_key(range: HistoryRange) -> &'static str {
    match range {
        HistoryRange::ActiveOnly => "active",
        HistoryRange::Hours24 => "24h",
        HistoryRange::Days7 => "7d",
    }
}

/// 使用统计结果的缓存键：查询内容 + 5 分钟时间桶。
pub fn usage_cache_key(query_json: &str, bucket: u64) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    query_json.hash(&mut hasher);
    bucket.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// 使用统计缓存时间桶宽度（秒）。
pub const USAGE_BUCKET_SECS: u64 = 300;

/// 快照内容哈希（忽略 fetched_at）：增量请求用，内容没变就不用重传。
pub fn snapshot_content_hash(value: &Value) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    value
        .get("jobs")
        .map(|jobs| jobs.to_string())
        .unwrap_or_default()
        .hash(&mut hasher);
    value
        .get("nodes")
        .map(|nodes| nodes.to_string())
        .unwrap_or_default()
        .hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[derive(Clone, Debug)]
pub struct CacheEntry {
    pub saved_at: u64,
    pub value: Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobKind {
    Details,
    Bundles,
}

impl JobKind {
    pub fn subdir(self) -> &'static str {
        match self {
            Self::Details => "details",
            Self::Bundles => "bundles",
        }
    }
}

#[derive(Clone, Debug)]
pub struct CacheConfig {
    pub dir: PathBuf,
    pub keep: usize,
    pub max_bytes: u64,
}

impl CacheConfig {
    fn normalized(mut self) -> Self {
        self.keep = self.keep.clamp(1, CACHE_KEEP_MAX);
        self
    }
}

/// 搬一个缓存文件；同名目标先覆盖（跨分区时退化为复制后删除）。
fn move_cache_file(from: &Path, to: &Path) -> std::io::Result<()> {
    if let Some(parent) = to.parent() {
        fs::create_dir_all(parent)?;
    }
    match fs::rename(from, to) {
        Ok(()) => Ok(()),
        Err(_) => {
            fs::copy(from, to)?;
            fs::remove_file(from)
        }
    }
}

/// 换缓存目录时把旧目录的缓存文件搬到新目录（尽力而为），返回成功搬迁的文件数。
pub fn migrate_cache_dir(from: &Path, to: &Path) -> usize {
    if from == to || !from.is_dir() {
        return 0;
    }
    let _ = fs::create_dir_all(to);
    let mut moved = 0;
    for sub in ["snapshots", "details", "bundles", "usage"] {
        if let Ok(items) = fs::read_dir(from.join(sub)) {
            for item in items.flatten() {
                if item.path().is_file()
                    && move_cache_file(&item.path(), &to.join(sub).join(item.file_name())).is_ok()
                {
                    moved += 1;
                }
            }
        }
    }
    if move_cache_file(&from.join("available_nodes.json"), &to.join("available_nodes.json")).is_ok()
    {
        moved += 1;
    }
    // 搬空后清掉旧目录里的空壳子目录（remove_dir 只删空目录，不动其它内容）。
    for sub in ["snapshots", "details", "bundles", "usage"] {
        let _ = fs::remove_dir(from.join(sub));
    }
    let _ = fs::remove_dir(from);
    moved
}

pub struct Cache {
    config: Mutex<CacheConfig>,
    snapshots: Mutex<BTreeMap<String, VecDeque<CacheEntry>>>,
    details: Mutex<BTreeMap<String, CacheEntry>>,
    bundles: Mutex<BTreeMap<String, CacheEntry>>,
    usage: Mutex<BTreeMap<String, CacheEntry>>,
    nodes: Mutex<Option<CacheEntry>>,
    pub last_cycle_at: Mutex<Option<u64>>,
    pub last_error: Mutex<Option<String>>,
    pub refreshing_snapshots: AtomicBool,
    pub refreshing_nodes: AtomicBool,
    pub prefetch_running: AtomicBool,
}

impl Cache {
    pub fn new(config: CacheConfig) -> Self {
        let cache = Self {
            config: Mutex::new(config.normalized()),
            snapshots: Mutex::new(BTreeMap::new()),
            details: Mutex::new(BTreeMap::new()),
            bundles: Mutex::new(BTreeMap::new()),
            usage: Mutex::new(BTreeMap::new()),
            nodes: Mutex::new(None),
            last_cycle_at: Mutex::new(None),
            last_error: Mutex::new(None),
            refreshing_snapshots: AtomicBool::new(false),
            refreshing_nodes: AtomicBool::new(false),
            prefetch_running: AtomicBool::new(false),
        };
        cache.load_from_disk();
        cache
    }

    pub fn config(&self) -> CacheConfig {
        lock(&self.config).clone()
    }

    /// 应用新配置；目录变化时把旧缓存搬到新目录再加载，份数/上限变化时立即裁剪。
    pub fn reconfigure(&self, config: CacheConfig) {
        let next = config.normalized();
        let old_dir;
        let changed_dir = {
            let mut guard = lock(&self.config);
            let changed = guard.dir != next.dir;
            old_dir = guard.dir.clone();
            *guard = next;
            changed
        };
        if changed_dir {
            migrate_cache_dir(&old_dir, &self.config().dir);
            lock(&self.snapshots).clear();
            lock(&self.details).clear();
            lock(&self.bundles).clear();
            lock(&self.usage).clear();
            *lock(&self.nodes) = None;
            self.load_from_disk();
        } else {
            self.prune_all();
        }
    }

    pub fn store_snapshot(&self, key: &str, value: Value) {
        let (entry, dir, keep) = {
            let cfg = self.config();
            (
                CacheEntry {
                    saved_at: now_secs(),
                    value,
                },
                cfg.dir,
                cfg.keep,
            )
        };
        {
            let mut map = lock(&self.snapshots);
            let ring = map.entry(key.to_string()).or_default();
            ring.push_back(entry.clone());
            while ring.len() > keep {
                ring.pop_front();
            }
        }
        let dir = dir.join("snapshots");
        if fs::create_dir_all(&dir).is_err() {
            return;
        }
        let seq = CACHE_FILE_SEQ.fetch_add(1, Ordering::SeqCst);
        write_cache_file(&dir.join(format!("{key}-{}-{seq}.json", entry.saved_at)), &entry);
        prune_snapshot_files(&dir, key, keep);
        self.enforce_size();
    }

    pub fn latest_snapshot(&self, key: &str) -> Option<CacheEntry> {
        lock(&self.snapshots).get(key).and_then(|ring| ring.back()).cloned()
    }

    pub fn store_job(&self, kind: JobKind, job_id: &str, value: Value) {
        if !validate_job_id(job_id) {
            return;
        }
        let cfg = self.config();
        let entry = CacheEntry {
            saved_at: now_secs(),
            value,
        };
        let map = self.job_map(kind);
        let mut guard = lock(map);
        guard.insert(job_id.to_string(), entry.clone());
        while guard.len() > cfg.keep {
            let oldest = guard
                .iter()
                .min_by_key(|(_, item)| item.saved_at)
                .map(|(id, _)| id.clone());
            match oldest {
                Some(id) => {
                    guard.remove(&id);
                    let _ = fs::remove_file(cfg.dir.join(kind.subdir()).join(format!("{id}.json")));
                }
                None => break,
            }
        }
        drop(guard);
        let dir = cfg.dir.join(kind.subdir());
        if fs::create_dir_all(&dir).is_ok() {
            write_cache_file(&dir.join(format!("{job_id}.json")), &entry);
        }
        self.enforce_size();
    }

    pub fn job(&self, kind: JobKind, job_id: &str) -> Option<CacheEntry> {
        lock(self.job_map(kind)).get(job_id).cloned()
    }

    /// 使用统计结果缓存：键为查询哈希，超过两个时间桶宽自动淘汰。
    pub fn store_usage(&self, key: &str, value: Value) {
        let cfg = self.config();
        let entry = CacheEntry {
            saved_at: now_secs(),
            value,
        };
        {
            let mut map = lock(&self.usage);
            map.insert(key.to_string(), entry.clone());
            map.retain(|_, item| item.saved_at + 2 * USAGE_BUCKET_SECS >= now_secs());
            while map.len() > cfg.keep {
                let oldest = map
                    .iter()
                    .min_by_key(|(_, item)| item.saved_at)
                    .map(|(id, _)| id.clone());
                match oldest {
                    Some(id) => {
                        map.remove(&id);
                        let _ = fs::remove_file(cfg.dir.join("usage").join(format!("{id}.json")));
                    }
                    None => break,
                }
            }
        }
        let dir = cfg.dir.join("usage");
        if fs::create_dir_all(&dir).is_ok() {
            write_cache_file(&dir.join(format!("{key}.json")), &entry);
        }
        self.enforce_size();
    }

    pub fn usage(&self, key: &str) -> Option<CacheEntry> {
        lock(&self.usage).get(key).cloned()
    }

    pub fn store_nodes(&self, value: Value) {
        let cfg = self.config();
        let entry = CacheEntry {
            saved_at: now_secs(),
            value,
        };
        *lock(&self.nodes) = Some(entry.clone());
        if fs::create_dir_all(&cfg.dir).is_ok() {
            write_cache_file(&cfg.dir.join("available_nodes.json"), &entry);
        }
        self.enforce_size();
    }

    pub fn nodes(&self) -> Option<CacheEntry> {
        lock(&self.nodes).clone()
    }

    /// 清掉列表类缓存（配置里节点列表变化后调用）。
    pub fn invalidate_lists(&self) {
        lock(&self.snapshots).clear();
        *lock(&self.nodes) = None;
    }

    pub fn record_error(&self, error: &str) {
        *lock(&self.last_error) = Some(error.to_string());
    }

    pub fn status_json(&self) -> Value {
        let cfg = self.config();
        let mut snapshots = serde_json::Map::new();
        for key in SNAPSHOT_KEYS {
            let (count, newest) = {
                let guard = lock(&self.snapshots);
                let ring = guard.get(key);
                (
                    ring.map(|ring| ring.len()).unwrap_or(0),
                    ring.and_then(|ring| ring.back()).map(|entry| entry.saved_at),
                )
            };
            snapshots.insert(
                (*key).to_string(),
                json!({
                    "count": count,
                    "newest_saved_at": newest,
                    "disk_files": count_snapshot_files(&cfg.dir.join("snapshots"), key),
                }),
            );
        }
        let job_stats = |map: &Mutex<BTreeMap<String, CacheEntry>>| {
            let guard = lock(map);
            json!({
                "count": guard.len(),
                "newest_saved_at": guard.values().map(|entry| entry.saved_at).max(),
            })
        };
        json!({
            "cache_dir": cfg.dir.display().to_string(),
            "keep_per_range": cfg.keep,
            "job_keep": cfg.keep,
            "max_mb": cfg.max_bytes / (1024 * 1024),
            "size_bytes": dir_size(&cfg.dir),
            "last_cycle_at": *lock(&self.last_cycle_at),
            "last_error": *lock(&self.last_error),
            "refreshing": {
                "snapshots": self.refreshing_snapshots.load(Ordering::SeqCst),
                "nodes": self.refreshing_nodes.load(Ordering::SeqCst),
                "prefetch": self.prefetch_running.load(Ordering::SeqCst),
            },
            "snapshots": Value::Object(snapshots),
            "details": job_stats(&self.details),
            "bundles": job_stats(&self.bundles),
            "usage": job_stats(&self.usage),
            "nodes": {
                "count": lock(&self.nodes).is_some() as u32,
                "newest_saved_at": lock(&self.nodes).as_ref().map(|entry| entry.saved_at),
            },
        })
    }

    fn job_map(&self, kind: JobKind) -> &Mutex<BTreeMap<String, CacheEntry>> {
        match kind {
            JobKind::Details => &self.details,
            JobKind::Bundles => &self.bundles,
        }
    }

    fn load_from_disk(&self) {
        let cfg = self.config();
        // 快照：snapshots/<range>-<unix秒>-<序号>.json
        let dir = cfg.dir.join("snapshots");
        let mut per_key: BTreeMap<String, Vec<((u64, u64), CacheEntry)>> = BTreeMap::new();
        if let Ok(items) = fs::read_dir(&dir) {
            for item in items.flatten() {
                let name = item.file_name().to_string_lossy().into_owned();
                let Some(key) = SNAPSHOT_KEYS
                    .iter()
                    .find(|key| snapshot_file_parts(&name, key).is_some())
                else {
                    continue;
                };
                let stamp = snapshot_file_parts(&name, key).unwrap_or((0, 0));
                if let Some(entry) = read_cache_file(&item.path()) {
                    per_key.entry((*key).to_string()).or_default().push((stamp, entry));
                }
            }
        }
        {
            let mut map = lock(&self.snapshots);
            for (key, mut items) in per_key {
                items.sort_by_key(|(stamp, _)| *stamp);
                let mut ring: VecDeque<CacheEntry> = items.into_iter().map(|(_, entry)| entry).collect();
                while ring.len() > cfg.keep {
                    ring.pop_front();
                }
                map.insert(key, ring);
            }
        }
        for key in SNAPSHOT_KEYS {
            prune_snapshot_files(&dir, key, cfg.keep);
        }

        // 详情 / 日志 bundle：<job_id>.json
        for kind in [JobKind::Details, JobKind::Bundles] {
            let dir = cfg.dir.join(kind.subdir());
            let mut map = lock(self.job_map(kind));
            if let Ok(items) = fs::read_dir(&dir) {
                for item in items.flatten() {
                    let name = item.file_name().to_string_lossy().into_owned();
                    let Some(job_id) = name.strip_suffix(".json") else {
                        continue;
                    };
                    if !validate_job_id(job_id) {
                        continue;
                    }
                    if let Some(entry) = read_cache_file(&item.path()) {
                        map.insert(job_id.to_string(), entry);
                    }
                }
            }
            while map.len() > cfg.keep {
                let oldest = map
                    .iter()
                    .min_by_key(|(_, item)| item.saved_at)
                    .map(|(id, _)| id.clone());
                match oldest {
                    Some(id) => {
                        map.remove(&id);
                        let _ = fs::remove_file(cfg.dir.join(kind.subdir()).join(format!("{id}.json")));
                    }
                    None => break,
                }
            }
        }

        // 使用统计：<查询哈希>.json
        {
            let dir = cfg.dir.join("usage");
            let mut map = lock(&self.usage);
            if let Ok(items) = fs::read_dir(&dir) {
                for item in items.flatten() {
                    let name = item.file_name().to_string_lossy().into_owned();
                    let Some(key) = name.strip_suffix(".json") else {
                        continue;
                    };
                    if !key.chars().all(|c| c.is_ascii_alphanumeric()) {
                        continue;
                    }
                    if let Some(entry) = read_cache_file(&item.path()) {
                        if entry.saved_at + 2 * USAGE_BUCKET_SECS >= now_secs() {
                            map.insert(key.to_string(), entry);
                        } else {
                            let _ = fs::remove_file(item.path());
                        }
                    }
                }
            }
            while map.len() > cfg.keep {
                let oldest = map
                    .iter()
                    .min_by_key(|(_, item)| item.saved_at)
                    .map(|(id, _)| id.clone());
                match oldest {
                    Some(id) => {
                        map.remove(&id);
                        let _ = fs::remove_file(dir.join(format!("{id}.json")));
                    }
                    None => break,
                }
            }
        }

        if let Some(entry) = read_cache_file(&cfg.dir.join("available_nodes.json")) {
            *lock(&self.nodes) = Some(entry);
        }
        self.enforce_size();
    }

    /// 目录超过体积上限时，按文件修改时间从最旧开始删除。
    fn enforce_size(&self) {
        let cfg = self.config();
        let mut files = Vec::new();
        collect_files(&cfg.dir, &mut files);
        let mut total: u64 = files.iter().map(|(_, size, _)| *size).sum();
        if total <= cfg.max_bytes {
            return;
        }
        files.sort_by(|a, b| a.0.cmp(&b.0));
        for (_, size, path) in files {
            if total <= cfg.max_bytes {
                break;
            }
            if fs::remove_file(&path).is_ok() {
                total -= size;
            }
        }
        // 删除磁盘文件后把内存里超出份数的条目同步裁掉。
        self.prune_memory_only();
    }

    fn prune_all(&self) {
        self.prune_memory_only();
        let cfg = self.config();
        for key in SNAPSHOT_KEYS {
            prune_snapshot_files(&cfg.dir.join("snapshots"), key, cfg.keep);
        }
        self.enforce_size();
    }

    fn prune_memory_only(&self) {
        let cfg = self.config();
        {
            let mut map = lock(&self.snapshots);
            for ring in map.values_mut() {
                while ring.len() > cfg.keep {
                    ring.pop_front();
                }
            }
        }
        for kind in [JobKind::Details, JobKind::Bundles] {
            let mut map = lock(self.job_map(kind));
            while map.len() > cfg.keep {
                let oldest = map
                    .iter()
                    .min_by_key(|(_, item)| item.saved_at)
                    .map(|(id, _)| id.clone());
                match oldest {
                    Some(id) => {
                        map.remove(&id);
                    }
                    None => break,
                }
            }
        }
        {
            let mut map = lock(&self.usage);
            map.retain(|_, item| item.saved_at + 2 * USAGE_BUCKET_SECS >= now_secs());
            while map.len() > cfg.keep {
                let oldest = map
                    .iter()
                    .min_by_key(|(_, item)| item.saved_at)
                    .map(|(id, _)| id.clone());
                match oldest {
                    Some(id) => {
                        map.remove(&id);
                    }
                    None => break,
                }
            }
        }
    }
}

fn cache_entry_json(entry: &CacheEntry) -> Value {
    json!({"saved_at": entry.saved_at, "value": entry.value})
}

fn entry_from_json(value: &Value) -> Option<CacheEntry> {
    Some(CacheEntry {
        saved_at: value.get("saved_at")?.as_u64()?,
        value: value.get("value")?.clone(),
    })
}

fn write_cache_file(path: &Path, entry: &CacheEntry) {
    let Ok(text) = serde_json::to_string(&cache_entry_json(entry)) else {
        return;
    };
    let temp = path.with_extension("json.tmp");
    if fs::write(&temp, &text).is_ok() {
        let _ = fs::rename(&temp, path);
    }
}

fn read_cache_file(path: &Path) -> Option<CacheEntry> {
    let text = fs::read_to_string(path).ok()?;
    let value: Value = serde_json::from_str(&text).ok()?;
    entry_from_json(&value)
}

/// 快照文件名形如 `active-<unix秒>-<序号>.json`，返回 (unix秒, 序号)。
fn snapshot_file_parts(name: &str, key: &str) -> Option<(u64, u64)> {
    let rest = name.strip_prefix(&format!("{key}-"))?.strip_suffix(".json")?;
    let mut parts = rest.split('-');
    let stamp = parts.next()?.parse::<u64>().ok()?;
    let seq = parts.next().and_then(|part| part.parse::<u64>().ok()).unwrap_or(0);
    Some((stamp, seq))
}

fn prune_snapshot_files(dir: &Path, key: &str, keep: usize) {
    let mut stamps: Vec<((u64, u64), PathBuf)> = Vec::new();
    if let Ok(items) = fs::read_dir(dir) {
        for item in items.flatten() {
            let name = item.file_name().to_string_lossy().into_owned();
            if let Some(stamp) = snapshot_file_parts(&name, key) {
                stamps.push((stamp, item.path()));
            }
        }
    }
    stamps.sort_by(|a, b| b.0.cmp(&a.0));
    for (_, path) in stamps.into_iter().skip(keep) {
        let _ = fs::remove_file(path);
    }
}

fn count_snapshot_files(dir: &Path, key: &str) -> usize {
    fs::read_dir(dir)
        .map(|items| {
            items
                .flatten()
                .filter(|item| snapshot_file_parts(&item.file_name().to_string_lossy(), key).is_some())
                .count()
        })
        .unwrap_or(0)
}

/// 只收集缓存自己管理的文件：四个子目录里的 .json 和根下的 available_nodes.json。
/// 体积统计与清理都限于此，绝不动缓存目录里的其它内容。
fn collect_files(dir: &Path, out: &mut Vec<(u64, u64, PathBuf)>) {
    let mut push = |path: PathBuf| {
        if let Ok(meta) = fs::metadata(&path) {
            let mtime = meta
                .modified()
                .ok()
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(0);
            out.push((mtime, meta.len(), path));
        }
    };
    push(dir.join("available_nodes.json"));
    for sub in ["snapshots", "details", "bundles", "usage"] {
        let Ok(items) = fs::read_dir(dir.join(sub)) else {
            continue;
        };
        for item in items.flatten() {
            let path = item.path();
            if path.is_file() && path.extension().map(|ext| ext == "json").unwrap_or(false) {
                push(path);
            }
        }
    }
}

fn dir_size(dir: &Path) -> u64 {
    let mut files = Vec::new();
    collect_files(dir, &mut files);
    files.iter().map(|(_, size, _)| *size).sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_cache(name: &str, keep: usize, max_bytes: u64) -> (Cache, PathBuf) {
        let dir = std::env::temp_dir().join(format!("tyson-cache2-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        (
            Cache::new(CacheConfig {
                dir: dir.clone(),
                keep,
                max_bytes,
            }),
            dir,
        )
    }

    #[test]
    fn keeps_at_most_ten_and_roundtrips() {
        let (cache, dir) = temp_cache("ring", 10, 50 * 1024 * 1024);
        for seq in 0..14 {
            cache.store_snapshot("active", json!({"seq": seq}));
        }
        let ring = lock(&cache.snapshots).get("active").cloned().unwrap();
        assert_eq!(ring.len(), 10);
        assert_eq!(ring.front().unwrap().value["seq"], 4);
        assert_eq!(count_snapshot_files(&dir.join("snapshots"), "active"), 10);

        let reloaded = Cache::new(CacheConfig {
            dir: dir.clone(),
            keep: 10,
            max_bytes: 50 * 1024 * 1024,
        });
        let ring = lock(&reloaded.snapshots).get("active").cloned().unwrap();
        assert_eq!(ring.len(), 10);
        assert_eq!(ring.back().unwrap().value["seq"], 13);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_invalid_job_ids_and_trims_job_entries() {
        let (cache, dir) = temp_cache("jobs", 10, 50 * 1024 * 1024);
        cache.store_job(JobKind::Details, "../escape", json!({"bad": true}));
        assert!(cache.job(JobKind::Details, "../escape").is_none());
        for seq in 0..13 {
            cache.store_job(JobKind::Bundles, &format!("{seq}"), json!({"seq": seq}));
        }
        assert_eq!(lock(&cache.bundles).len(), 10);
        assert!(cache.job(JobKind::Bundles, "12").is_some());
        assert!(cache.job(JobKind::Bundles, "0").is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn enforces_size_limit_on_disk() {
        let (cache, dir) = temp_cache("size", 10, 1024);
        for seq in 0..8 {
            cache.store_snapshot("7d", json!({"payload": "x".repeat(400), "seq": seq}));
        }
        assert!(dir_size(&dir) <= 1024);
        let ring = lock(&cache.snapshots).get("7d").cloned().unwrap();
        // 体积裁剪删除磁盘旧文件后，内存也同步只留最新条目。
        assert!(!ring.is_empty());
        assert!(ring.len() <= 10);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reconfigure_keeps_within_ten() {
        let (cache, dir) = temp_cache("reconf", 10, 50 * 1024 * 1024);
        for seq in 0..6 {
            cache.store_snapshot("24h", json!({"seq": seq}));
        }
        cache.reconfigure(CacheConfig {
            dir: dir.clone(),
            keep: 99,
            max_bytes: 50 * 1024 * 1024,
        });
        assert_eq!(cache.config().keep, 10);
        cache.reconfigure(CacheConfig {
            dir: dir.clone(),
            keep: 3,
            max_bytes: 50 * 1024 * 1024,
        });
        assert_eq!(cache.config().keep, 3);
        let ring = lock(&cache.snapshots).get("24h").cloned().unwrap();
        assert_eq!(ring.len(), 3);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn usage_cache_keyed_by_query_and_bucket() {
        let (cache, dir) = temp_cache("usage", 10, 50 * 1024 * 1024);
        let key_a = usage_cache_key(r#"{"work_dir":"/a"}"#, 100);
        let key_b = usage_cache_key(r#"{"work_dir":"/a"}"#, 100);
        let key_c = usage_cache_key(r#"{"work_dir":"/b"}"#, 100);
        assert_eq!(key_a, key_b);
        assert_ne!(key_a, key_c);
        cache.store_usage(&key_a, json!({"job_count": 1}));
        assert!(cache.usage(&key_a).is_some());
        assert!(cache.usage(&key_c).is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn migrate_cache_dir_moves_files() {
        let base = std::env::temp_dir().join(format!("tyson-cache-migrate-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let old = base.join("old");
        let new = base.join("new");
        fs::create_dir_all(old.join("snapshots")).unwrap();
        fs::create_dir_all(old.join("bundles")).unwrap();
        fs::write(old.join("snapshots").join("active-1-0.json"), "{}").unwrap();
        fs::write(old.join("bundles").join("5218745_2.json"), "{}").unwrap();
        fs::write(old.join("available_nodes.json"), "[]").unwrap();

        let moved = migrate_cache_dir(&old, &new);
        assert_eq!(moved, 3);
        assert!(new.join("snapshots").join("active-1-0.json").is_file());
        assert!(new.join("bundles").join("5218745_2.json").is_file());
        assert!(new.join("available_nodes.json").is_file());
        assert!(!old.join("available_nodes.json").exists());
        // 搬空后的旧目录不再残留文件
        assert_eq!(migrate_cache_dir(&old, &new), 0);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn enforce_size_never_touches_non_cache_files() {
        let (cache, dir) = temp_cache("enforce", 10, 1024);
        fs::create_dir_all(dir.join("snapshots")).unwrap();
        // 缓存文件（超出 1KB 上限）与一个非缓存文件混在同一目录树
        fs::write(dir.join("snapshots").join("active-1-0.json"), vec![b'x'; 4096]).unwrap();
        fs::write(dir.join("important.txt"), "do not delete").unwrap();
        fs::create_dir_all(dir.join("subdir")).unwrap();
        fs::write(dir.join("subdir").join("notes.md"), "do not delete either").unwrap();

        cache.enforce_size();

        assert!(!dir.join("snapshots").join("active-1-0.json").exists(), "超限的缓存文件应被删除");
        assert!(dir.join("important.txt").is_file(), "非缓存文件不能被清理逻辑删除");
        assert!(dir.join("subdir").join("notes.md").is_file(), "缓存目录里的其它内容不能被删除");
        let _ = fs::remove_dir_all(&dir);
    }
}

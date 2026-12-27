//! Tyson Slurm Viewer 的 Web 版后端。
//!
//! 复用桌面版 `src-tauri/src/{config,slurm,usage}.rs` 的只读 Slurm 查询逻辑，
//! 用标准库起一个很小的 HTTP 服务：静态文件 + `/api/invoke`（对应 Tauri 的 invoke 命令）。
//! 不依赖 Tauri / WebView / Windows 通知。

#![allow(dead_code)]

#[path = "../../src-tauri/src/config.rs"]
mod config;
#[path = "../../src-tauri/src/slurm.rs"]
mod slurm;
#[path = "../../src-tauri/src/usage.rs"]
mod usage;

use config::Settings;
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::env;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct AppState {
    settings: Mutex<Settings>,
    config_path: PathBuf,
    dist_dir: PathBuf,
    cache: Cache,
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 每个范围保留的快照份数下限（内存与磁盘一致），可由环境变量调大。
const CACHE_KEEP_MIN: usize = 10;
/// 详情 / 日志 bundle 的缓存份数。
const JOB_CACHE_KEEP: usize = 20;
/// 日志 bundle 返回缓存后触发异步刷新的阈值（秒）：显式再次“加载日志”会强制拉新。
const BUNDLE_REFRESH_SECS: u64 = 30;
const SNAPSHOT_KEYS: [&str; 3] = ["active", "24h", "7d"];

/// 磁盘文件名用的进程内递增序号，避免同一秒写入多个快照时互相覆盖。
static CACHE_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug)]
struct CacheEntry {
    saved_at: u64,
    value: Value,
}

/// 后台缓存：快照按范围保留环形缓冲，任务详情 / 日志 bundle 按任务号各保留最近若干份，
/// 全部落盘到 `cache/` 目录，重启后加载回来继续用。
struct Cache {
    dir: PathBuf,
    interval_secs: u64,
    keep: usize,
    snapshots: Mutex<BTreeMap<String, VecDeque<CacheEntry>>>,
    details: Mutex<BTreeMap<String, CacheEntry>>,
    bundles: Mutex<BTreeMap<String, CacheEntry>>,
    nodes: Mutex<Option<CacheEntry>>,
    last_cycle_at: Mutex<Option<u64>>,
    last_error: Mutex<Option<String>>,
    refreshing_snapshots: AtomicBool,
    refreshing_nodes: AtomicBool,
    prefetch_running: AtomicBool,
}

impl Cache {
    fn new(dir: PathBuf, interval_secs: u64, keep: usize) -> Self {
        Self {
            dir,
            interval_secs,
            keep: keep.max(CACHE_KEEP_MIN),
            snapshots: Mutex::new(BTreeMap::new()),
            details: Mutex::new(BTreeMap::new()),
            bundles: Mutex::new(BTreeMap::new()),
            nodes: Mutex::new(None),
            last_cycle_at: Mutex::new(None),
            last_error: Mutex::new(None),
            refreshing_snapshots: AtomicBool::new(false),
            refreshing_nodes: AtomicBool::new(false),
            prefetch_running: AtomicBool::new(false),
        }
    }
}

fn parse_interval(text: Option<&str>) -> u64 {
    text.and_then(|text| text.trim().parse::<u64>().ok())
        .map(|secs| secs.clamp(10, 3600))
        .unwrap_or(120)
}

fn parse_keep(text: Option<&str>) -> usize {
    text.and_then(|text| text.trim().parse::<usize>().ok())
        .map(|keep| keep.clamp(10, 200))
        .unwrap_or(12)
}

fn range_cache_key(range: slurm::HistoryRange) -> &'static str {
    match range {
        slurm::HistoryRange::ActiveOnly => "active",
        slurm::HistoryRange::Hours24 => "24h",
        slurm::HistoryRange::Days7 => "7d",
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

/// 快照文件名形如 `active-<unix秒>-<序号>.json`，返回其中的 unix 秒。
fn snapshot_file_stamp(name: &str, key: &str) -> Option<u64> {
    let rest = name.strip_prefix(&format!("{key}-"))?.strip_suffix(".json")?;
    rest.split('-').next()?.parse::<u64>().ok()
}

fn store_snapshot(cache: &Cache, key: &str, value: Value) {
    let entry = CacheEntry {
        saved_at: now_secs(),
        value,
    };
    {
        let mut map = lock(&cache.snapshots);
        let ring = map.entry(key.to_string()).or_default();
        ring.push_back(entry.clone());
        while ring.len() > cache.keep {
            ring.pop_front();
        }
    }
    let dir = cache.dir.join("snapshots");
    if fs::create_dir_all(&dir).is_err() {
        return;
    }
    let seq = CACHE_FILE_SEQ.fetch_add(1, Ordering::SeqCst);
    write_cache_file(&dir.join(format!("{key}-{}-{seq}.json", entry.saved_at)), &entry);
    prune_snapshot_files(&dir, key, cache.keep);
}

fn prune_snapshot_files(dir: &Path, key: &str, keep: usize) {
    let mut stamps: Vec<(u64, PathBuf)> = Vec::new();
    if let Ok(items) = fs::read_dir(dir) {
        for item in items.flatten() {
            let name = item.file_name().to_string_lossy().into_owned();
            if let Some(stamp) = snapshot_file_stamp(&name, key) {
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
                .filter(|item| snapshot_file_stamp(&item.file_name().to_string_lossy(), key).is_some())
                .count()
        })
        .unwrap_or(0)
}

fn latest_snapshot(cache: &Cache, key: &str) -> Option<CacheEntry> {
    lock(&cache.snapshots).get(key).and_then(|ring| ring.back()).cloned()
}

fn job_cache_map<'a>(cache: &'a Cache, kind: &str) -> &'a Mutex<BTreeMap<String, CacheEntry>> {
    if kind == "bundles" {
        &cache.bundles
    } else {
        &cache.details
    }
}

fn job_entry(cache: &Cache, kind: &str, job_id: &str) -> Option<CacheEntry> {
    lock(job_cache_map(cache, kind)).get(job_id).cloned()
}

fn store_job_entry(cache: &Cache, kind: &str, job_id: &str, value: Value) {
    if !slurm::validate_job_id(job_id) {
        return;
    }
    let entry = CacheEntry {
        saved_at: now_secs(),
        value,
    };
    let map = job_cache_map(cache, kind);
    let mut guard = lock(map);
    guard.insert(job_id.to_string(), entry.clone());
    while guard.len() > JOB_CACHE_KEEP {
        let oldest = guard
            .iter()
            .min_by_key(|(_, item)| item.saved_at)
            .map(|(id, _)| id.clone());
        match oldest {
            Some(id) => {
                guard.remove(&id);
                let _ = fs::remove_file(cache.dir.join(kind).join(format!("{id}.json")));
            }
            None => break,
        }
    }
    drop(guard);
    let dir = cache.dir.join(kind);
    if fs::create_dir_all(&dir).is_ok() {
        write_cache_file(&dir.join(format!("{job_id}.json")), &entry);
    }
}

fn store_nodes(cache: &Cache, value: Value) {
    let entry = CacheEntry {
        saved_at: now_secs(),
        value,
    };
    *lock(&cache.nodes) = Some(entry.clone());
    if fs::create_dir_all(&cache.dir).is_ok() {
        write_cache_file(&cache.dir.join("available_nodes.json"), &entry);
    }
}

fn record_cache_error(cache: &Cache, error: &str) {
    *lock(&cache.last_error) = Some(error.to_string());
}

fn load_cache_from_disk(cache: &Cache) {
    // 快照：snapshots/<range>-<unix秒>-<序号>.json
    let dir = cache.dir.join("snapshots");
    let mut per_key: BTreeMap<String, Vec<(u64, CacheEntry)>> = BTreeMap::new();
    if let Ok(items) = fs::read_dir(&dir) {
        for item in items.flatten() {
            let name = item.file_name().to_string_lossy().into_owned();
            let Some(key) = SNAPSHOT_KEYS
                .iter()
                .find(|key| snapshot_file_stamp(&name, key).is_some())
            else {
                continue;
            };
            let stamp = snapshot_file_stamp(&name, key).unwrap_or(0);
            if let Some(entry) = read_cache_file(&item.path()) {
                per_key.entry((*key).to_string()).or_default().push((stamp, entry));
            }
        }
    }
    {
        let mut map = lock(&cache.snapshots);
        for (key, mut items) in per_key {
            items.sort_by_key(|(stamp, _)| *stamp);
            let mut ring: VecDeque<CacheEntry> = items.into_iter().map(|(_, entry)| entry).collect();
            while ring.len() > cache.keep {
                ring.pop_front();
            }
            map.insert(key, ring);
        }
    }
    prune_snapshot_files(&dir, "active", cache.keep);
    prune_snapshot_files(&dir, "24h", cache.keep);
    prune_snapshot_files(&dir, "7d", cache.keep);

    // 详情 / 日志 bundle：<job_id>.json
    for kind in ["details", "bundles"] {
        let dir = cache.dir.join(kind);
        let mut map = lock(job_cache_map(cache, kind));
        if let Ok(items) = fs::read_dir(&dir) {
            for item in items.flatten() {
                let name = item.file_name().to_string_lossy().into_owned();
                let Some(job_id) = name.strip_suffix(".json") else {
                    continue;
                };
                if !slurm::validate_job_id(job_id) {
                    continue;
                }
                if let Some(entry) = read_cache_file(&item.path()) {
                    map.insert(job_id.to_string(), entry);
                }
            }
        }
        while map.len() > JOB_CACHE_KEEP {
            let oldest = map
                .iter()
                .min_by_key(|(_, item)| item.saved_at)
                .map(|(id, _)| id.clone());
            match oldest {
                Some(id) => {
                    map.remove(&id);
                    let _ = fs::remove_file(cache.dir.join(kind).join(format!("{id}.json")));
                }
                None => break,
            }
        }
    }

    // 可用节点列表
    if let Some(entry) = read_cache_file(&cache.dir.join("available_nodes.json")) {
        *lock(&cache.nodes) = Some(entry);
    }
}

fn invalidate_list_caches(cache: &Cache) {
    lock(&cache.snapshots).clear();
    *lock(&cache.nodes) = None;
}

/// 刷新可用节点列表（single-flight：后台与请求触发的刷新不重叠）。
fn refresh_nodes(state: &AppState, settings: &Settings) {
    if state.cache.refreshing_nodes.swap(true, Ordering::SeqCst) {
        return;
    }
    match slurm::fetch_available_nodes(settings) {
        Ok(nodes) => match serde_json::to_value(&nodes) {
            Ok(value) => store_nodes(&state.cache, value),
            Err(error) => record_cache_error(&state.cache, &format!("序列化节点列表失败：{error}")),
        },
        Err(error) => record_cache_error(&state.cache, &format!("刷新节点列表失败：{error}")),
    }
    state.cache.refreshing_nodes.store(false, Ordering::SeqCst);
}

/// 刷新三个范围的快照，返回活跃任务号列表供预取使用（single-flight）。
fn refresh_snapshots(state: &AppState, settings: &Settings) -> Vec<String> {
    if state.cache.refreshing_snapshots.swap(true, Ordering::SeqCst) {
        return Vec::new();
    }
    let mut active_jobs = Vec::new();
    for (key, range) in [
        ("active", slurm::HistoryRange::ActiveOnly),
        ("24h", slurm::HistoryRange::Hours24),
        ("7d", slurm::HistoryRange::Days7),
    ] {
        match slurm::fetch_snapshot(settings, range) {
            Ok(snapshot) => {
                if key == "active" {
                    active_jobs = snapshot.jobs.iter().map(|job| job.id.clone()).collect();
                }
                match serde_json::to_value(&snapshot) {
                    Ok(value) => store_snapshot(&state.cache, key, value),
                    Err(error) => {
                        record_cache_error(&state.cache, &format!("序列化 {key} 快照失败：{error}"))
                    }
                }
            }
            Err(error) => {
                record_cache_error(&state.cache, &format!("刷新 {key} 快照失败：{error}"))
            }
        }
    }
    state.cache.refreshing_snapshots.store(false, Ordering::SeqCst);
    active_jobs
}

/// 预取一个任务的详情与日志 bundle（bundle 内含详情，一并写入详情缓存）。
fn prefetch_one_job(state: &AppState, settings: &Settings, job_id: &str) {
    if !slurm::validate_job_id(job_id) {
        return;
    }
    match slurm::fetch_job_bundle(settings, job_id) {
        Ok(bundle) => {
            if let Ok(details) = serde_json::to_value(&bundle.details) {
                store_job_entry(&state.cache, "details", job_id, details);
            }
            match serde_json::to_value(&bundle) {
                Ok(value) => store_job_entry(&state.cache, "bundles", job_id, value),
                Err(error) => {
                    record_cache_error(&state.cache, &format!("序列化任务 {job_id} 日志失败：{error}"))
                }
            }
        }
        Err(error) => {
            record_cache_error(&state.cache, &format!("预取任务 {job_id} 失败：{error}"))
        }
    }
}

/// 用少量并行 worker 预取一批任务；SSH 已不设全局锁，可并发执行。
fn prefetch_job_caches(state: &Arc<AppState>, settings: &Settings, job_ids: Vec<String>) {
    if job_ids.is_empty() {
        return;
    }
    if state.cache.prefetch_running.swap(true, Ordering::SeqCst) {
        return;
    }
    let queue: Arc<Mutex<VecDeque<String>>> = Arc::new(Mutex::new(job_ids.into_iter().collect()));
    let mut workers = Vec::new();
    for _ in 0..4 {
        let queue = Arc::clone(&queue);
        let state = Arc::clone(state);
        let settings = settings.clone();
        workers.push(thread::spawn(move || loop {
            let job_id = lock(&queue).pop_front();
            let Some(job_id) = job_id else { break };
            prefetch_one_job(&state, &settings, &job_id);
        }));
    }
    for worker in workers {
        let _ = worker.join();
    }
    state.cache.prefetch_running.store(false, Ordering::SeqCst);
}

/// 后台一轮完整刷新：节点列表 + 快照 + 活跃任务详情/日志预取。
fn refresh_cycle(state: &Arc<AppState>) {
    let settings = lock(&state.settings).clone();
    refresh_nodes(state, &settings);
    let active_jobs = refresh_snapshots(state, &settings);
    prefetch_job_caches(state, &settings, active_jobs);
    *lock(&state.cache.last_cycle_at) = Some(now_secs());
}

/// 缓存过期时的异步刷新：先把缓存返回给请求方，后台慢慢拉新（single-flight）。
fn spawn_snapshot_refresh(state: &Arc<AppState>) {
    let state = Arc::clone(state);
    thread::spawn(move || {
        let settings = lock(&state.settings).clone();
        let active_jobs = refresh_snapshots(&state, &settings);
        prefetch_job_caches(&state, &settings, active_jobs);
    });
}

fn spawn_nodes_refresh(state: &Arc<AppState>) {
    let state = Arc::clone(state);
    thread::spawn(move || {
        let settings = lock(&state.settings).clone();
        refresh_nodes(&state, &settings);
    });
}

fn spawn_job_prefetch(state: &Arc<AppState>, job_id: String) {
    if state.cache.prefetch_running.swap(true, Ordering::SeqCst) {
        return;
    }
    let state = Arc::clone(state);
    thread::spawn(move || {
        let settings = lock(&state.settings).clone();
        prefetch_one_job(&state, &settings, &job_id);
        state.cache.prefetch_running.store(false, Ordering::SeqCst);
    });
}

fn cache_status(state: &AppState) -> Value {
    let cache = &state.cache;
    let mut snapshots = serde_json::Map::new();
    for key in SNAPSHOT_KEYS {
        let (count, newest) = {
            let guard = lock(&cache.snapshots);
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
                "disk_files": count_snapshot_files(&cache.dir.join("snapshots"), key),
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
        "interval_secs": cache.interval_secs,
        "keep_per_range": cache.keep,
        "job_keep": JOB_CACHE_KEEP,
        "cache_dir": cache.dir.display().to_string(),
        "last_cycle_at": *lock(&cache.last_cycle_at),
        "last_error": *lock(&cache.last_error),
        "refreshing": {
            "snapshots": cache.refreshing_snapshots.load(Ordering::SeqCst),
            "nodes": cache.refreshing_nodes.load(Ordering::SeqCst),
            "prefetch": cache.prefetch_running.load(Ordering::SeqCst),
        },
        "snapshots": Value::Object(snapshots),
        "details": job_stats(&cache.details),
        "bundles": job_stats(&cache.bundles),
        "nodes": {
            "count": lock(&cache.nodes).is_some() as u32,
            "newest_saved_at": lock(&cache.nodes).as_ref().map(|entry| entry.saved_at),
        },
    })
}
fn main() {
    let config_path = PathBuf::from(
        env::var("TYSON_SLURM_VIEWER_CONFIG")
            .unwrap_or_else(|_| "/opt/tyson-slurm-viewer/settings.json".to_string()),
    );
    let dist_dir = PathBuf::from(
        env::var("TYSON_SLURM_VIEWER_DIST")
            .unwrap_or_else(|_| "/opt/tyson-slurm-viewer/dist".to_string()),
    );
    let bind = env::var("TYSON_SLURM_VIEWER_BIND").unwrap_or_else(|_| "0.0.0.0:18085".to_string());
    let cache_dir = env::var("TYSON_SLURM_VIEWER_CACHE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            config_path
                .parent()
                .unwrap_or_else(|| Path::new("/opt/tyson-slurm-viewer"))
                .join("cache")
        });
    let cache_interval =
        parse_interval(env::var("TYSON_SLURM_VIEWER_CACHE_INTERVAL").ok().as_deref());
    let cache_keep = parse_keep(env::var("TYSON_SLURM_VIEWER_CACHE_KEEP").ok().as_deref());

    let settings = load_settings(&config_path);
    let cache = Cache::new(cache_dir, cache_interval, cache_keep);
    load_cache_from_disk(&cache);
    let state = Arc::new(AppState {
        settings: Mutex::new(settings),
        config_path,
        dist_dir,
        cache,
    });

    let listener = match TcpListener::bind(&bind) {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("无法监听 {bind}：{error}");
            std::process::exit(1);
        }
    };
    println!(
        "Tyson Slurm Viewer Web listening on http://{bind} (dist: {}, config: {})",
        state.dist_dir.display(),
        state.config_path.display()
    );

    // 后台缓存线程：启动立即拉一轮，之后每 interval 秒刷新一次；
    // HTTP 读路径先回缓存，冷启动才同步等待。
    {
        let state = Arc::clone(&state);
        thread::spawn(move || loop {
            refresh_cycle(&state);
            thread::sleep(Duration::from_secs(state.cache.interval_secs));
        });
    }

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let state = Arc::clone(&state);
                thread::spawn(move || {
                    if let Err(error) = handle_connection(stream, state) {
                        eprintln!("连接处理失败：{error}");
                    }
                });
            }
            Err(error) => eprintln!("接受连接失败：{error}"),
        }
    }
}

fn default_settings() -> Settings {
    let mut settings = Settings::default();
    let home = env::var("HOME").unwrap_or_else(|_| "/root".to_string());
    settings.identity = format!("{home}/.ssh/id_ed25519_tongji");
    settings
}

fn load_settings(path: &Path) -> Settings {
    let mut settings = fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str::<Settings>(&text).ok())
        .unwrap_or_else(default_settings);
    settings.normalize();
    settings
}

fn persist_settings(path: &Path, settings: &Settings) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|error| format!("无法创建配置目录 {}：{error}", parent.display()))?;
    }
    let text = serde_json::to_string_pretty(settings).map_err(|e| format!("配置序列化失败：{e}"))?;
    let temp = path.with_extension("json.tmp");
    fs::write(&temp, text).map_err(|e| format!("无法写入配置 {}：{e}", temp.display()))?;
    fs::rename(&temp, path).map_err(|e| format!("无法替换配置 {}：{e}", path.display()))
}

fn clean_nodes(nodes: &[String]) -> Result<Vec<String>, String> {
    let mut clean = Vec::new();
    for node in nodes {
        let trimmed = node.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !slurm::validate_node_name(trimmed) {
            return Err(format!("节点名格式异常：{trimmed}"));
        }
        if !clean.iter().any(|existing: &String| existing == trimmed) {
            clean.push(trimmed.to_string());
        }
    }
    if clean.is_empty() {
        return Err("至少需要一个目标节点。".to_string());
    }
    Ok(clean)
}

fn monitor_status(settings: &Settings) -> Value {
    // 网页版不运行 Windows Toast 提醒；只回传配置与“未启用”的稳定状态，
    // 前端据此不显示错误。定时提醒页签在网页版中隐藏。
    let monitor = &settings.monitor;
    json!({
        "enabled": false,
        "interval_minutes": monitor.interval_minutes,
        "nodes": monitor.nodes,
        "job_prefix": monitor.job_prefix,
        "checking": false,
        "last_check_at": Value::Null,
        "next_check_at": Value::Null,
        "last_result": "disabled",
        "last_error": Value::Null,
        "active_count": 0,
        "last_notified_at": Value::Null,
        "last_finished": [],
        "baseline_done": true,
    })
}

fn dispatch(state: &Arc<AppState>, cmd: &str, args: &Value) -> Result<Value, String> {
    let current = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    let arg_str = |key: &str| -> String {
        args.get(key).and_then(Value::as_str).unwrap_or("").to_string()
    };
    let arg_force = |key: &str| -> bool {
        args.get(key).and_then(Value::as_bool).unwrap_or(false)
    };

    match cmd {
        "get_settings" => serde_json::to_value(&current).map_err(|e| e.to_string()),

        "save_settings" => {
            let mut next: Settings = serde_json::from_value(
                args.get("settings").cloned().unwrap_or(Value::Null),
            )
            .map_err(|e| format!("设置格式异常：{e}"))?;
            next.nodes = clean_nodes(&next.nodes)?;
            // 网页版：SSH 连接参数由服务器配置固定，页面修改无效。
            next.host = current.host.clone();
            next.user = current.user.clone();
            next.port = current.port;
            next.identity = current.identity.clone();
            next.normalize();
            next.monitor = current.monitor.clone();
            persist_settings(&state.config_path, &next)?;
            let mut guard = state
                .settings
                .lock()
                .map_err(|_| "保存配置失败：配置锁异常。".to_string())?;
            *guard = next.clone();
            drop(guard);
            // 节点列表变了，清掉列表类缓存并让后台重新拉一轮。
            invalidate_list_caches(&state.cache);
            let background = Arc::clone(state);
            thread::spawn(move || refresh_cycle(&background));
            serde_json::to_value(&next).map_err(|e| e.to_string())
        }

        "fetch_snapshot" => {
            let range = slurm::HistoryRange::from_key(&arg_str("range"));
            let key = range_cache_key(range);
            if !arg_force("force") {
                if let Some(entry) = latest_snapshot(&state.cache, key) {
                    if entry.saved_at + state.cache.interval_secs <= now_secs() {
                        spawn_snapshot_refresh(state);
                    }
                    return Ok(entry.value);
                }
            }
            let snapshot = slurm::fetch_snapshot(&current, range)?;
            let value = serde_json::to_value(snapshot).map_err(|e| e.to_string())?;
            store_snapshot(&state.cache, key, value.clone());
            Ok(value)
        }

        "fetch_job_details" => {
            let job_id = arg_str("jobId");
            if !arg_force("force") {
                if let Some(entry) = job_entry(&state.cache, "details", &job_id) {
                    if entry.saved_at + state.cache.interval_secs <= now_secs() {
                        spawn_job_prefetch(state, job_id.clone());
                    }
                    return Ok(entry.value);
                }
            }
            let details = slurm::fetch_job_details(&current, &job_id)?;
            let value = serde_json::to_value(details).map_err(|e| e.to_string())?;
            store_job_entry(&state.cache, "details", &job_id, value.clone());
            Ok(value)
        }

        "fetch_job_bundle" => {
            let job_id = arg_str("jobId");
            if !arg_force("force") {
                if let Some(entry) = job_entry(&state.cache, "bundles", &job_id) {
                    if entry.saved_at + BUNDLE_REFRESH_SECS <= now_secs() {
                        spawn_job_prefetch(state, job_id.clone());
                    }
                    return Ok(entry.value);
                }
            }
            let bundle = slurm::fetch_job_bundle(&current, &job_id)?;
            if let Ok(details) = serde_json::to_value(&bundle.details) {
                store_job_entry(&state.cache, "details", &job_id, details);
            }
            let value = serde_json::to_value(bundle).map_err(|e| e.to_string())?;
            store_job_entry(&state.cache, "bundles", &job_id, value.clone());
            Ok(value)
        }

        "fetch_log_tail" => {
            let path = arg_str("path");
            let lines = args
                .get("lines")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(current.log_lines);
            let text = slurm::fetch_log_tail(&current, &path, lines)?;
            Ok(Value::String(text))
        }

        "fetch_available_nodes" => {
            if !arg_force("force") {
                if let Some(entry) = lock(&state.cache.nodes).clone() {
                    if entry.saved_at + state.cache.interval_secs <= now_secs() {
                        spawn_nodes_refresh(state);
                    }
                    return Ok(entry.value);
                }
            }
            let nodes = slurm::fetch_available_nodes(&current)?;
            let value = serde_json::to_value(nodes).map_err(|e| e.to_string())?;
            store_nodes(&state.cache, value.clone());
            Ok(value)
        }

        "fetch_usage_stats" => {
            let query: usage::UsageQuery = serde_json::from_value(
                args.get("query").cloned().unwrap_or(Value::Null),
            )
            .map_err(|e| format!("统计参数格式异常：{e}"))?;
            let stats = usage::fetch_usage_stats(&current, query)?;
            serde_json::to_value(stats).map_err(|e| e.to_string())
        }

        "get_monitor_status" => Ok(monitor_status(&current)),

        "save_monitor_config" => {
            let minutes = args.get("minutes").and_then(Value::as_u64).unwrap_or(0) as u32;
            if !(1..=1440).contains(&minutes) {
                return Err("检查间隔必须在 1 到 1440 分钟之间。".to_string());
            }
            let nodes: Vec<String> = args
                .get("nodes")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let nodes = clean_nodes(&nodes).map_err(|_| "至少选择一个监控节点。".to_string())?;
            let prefix = arg_str("prefix");
            let mut guard = state
                .settings
                .lock()
                .map_err(|_| "保存监控配置失败：配置锁异常。".to_string())?;
            guard.monitor.interval_minutes = minutes;
            guard.monitor.nodes = nodes;
            guard.monitor.job_prefix = prefix.trim().to_string();
            guard.monitor.normalize();
            persist_settings(&state.config_path, &guard)?;
            Ok(monitor_status(&guard))
        }

        "set_monitor_enabled" => {
            let enabled = args.get("enabled").and_then(Value::as_bool).unwrap_or(false);
            let mut guard = state
                .settings
                .lock()
                .map_err(|_| "保存监控配置失败：配置锁异常。".to_string())?;
            guard.monitor.enabled = enabled;
            persist_settings(&state.config_path, &guard)?;
            Ok(monitor_status(&guard))
        }

        "run_monitor_now" => Ok(monitor_status(&current)),

        "send_test_notification" => {
            Err("网页版不支持 Windows 桌面通知；请使用桌面版 TysonSlurmViewer.exe。".to_string())
        }

        other => Err(format!("未知命令：{other}")),
    }
}

fn handle_connection(mut stream: TcpStream, state: Arc<AppState>) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
    stream.set_write_timeout(Some(Duration::from_secs(300))).ok();

    let mut buf: Vec<u8> = Vec::with_capacity(8192);
    let mut chunk = [0u8; 8192];
    let header_end;
    loop {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..read]);
        if let Some(position) = find_bytes(&buf, b"\r\n\r\n") {
            header_end = position;
            break;
        }
        if buf.len() > 64 * 1024 {
            return respond(&mut stream, 431, "text/plain; charset=utf-8", "headers too large".as_bytes());
        }
    }

    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("/");
    let path = target.split('?').next().unwrap_or("/").to_string();

    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0);
            }
        }
    }
    if content_length > 2 * 1024 * 1024 {
        return respond(&mut stream, 413, "text/plain; charset=utf-8", "payload too large".as_bytes());
    }
    let mut body = buf[(header_end + 4).min(buf.len())..].to_vec();
    while body.len() < content_length {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(content_length);

    if method == "GET" && (path == "/api/health" || path == "/healthz") {
        let payload = json!({"ok": true, "service": "tyson-slurm-viewer-web"}).to_string();
        return respond(&mut stream, 200, "application/json; charset=utf-8", payload.as_bytes());
    }

    if method == "GET" && path == "/api/cache/status" {
        let payload = cache_status(&state).to_string();
        return respond(&mut stream, 200, "application/json; charset=utf-8", payload.as_bytes());
    }

    if method == "POST" && path == "/api/invoke" {
        let payload: Value = match serde_json::from_slice(&body) {
            Ok(value) => value,
            Err(error) => {
                let payload = json!({"ok": false, "error": format!("请求不是合法 JSON：{error}")}).to_string();
                return respond(&mut stream, 200, "application/json; charset=utf-8", payload.as_bytes());
            }
        };
        let cmd = payload.get("cmd").and_then(Value::as_str).unwrap_or("");
        let args = payload.get("args").cloned().unwrap_or_else(|| json!({}));
        let result = dispatch(&state, cmd, &args);
        let payload = match result {
            Ok(data) => json!({"ok": true, "data": data}),
            Err(error) => json!({"ok": false, "error": error}),
        }
        .to_string();
        return respond(&mut stream, 200, "application/json; charset=utf-8", payload.as_bytes());
    }

    if method == "GET" || method == "HEAD" {
        return serve_static(&mut stream, &state.dist_dir, &path, method == "HEAD");
    }

    respond(&mut stream, 405, "text/plain; charset=utf-8", b"method not allowed")
}

fn serve_static(
    stream: &mut TcpStream,
    dist_dir: &Path,
    path: &str,
    head_only: bool,
) -> std::io::Result<()> {
    let relative = if path == "/" {
        "index.html".to_string()
    } else {
        path.trim_start_matches('/').to_string()
    };
    if relative.is_empty()
        || relative.contains("..")
        || relative.contains('\\')
        || relative.contains('\0')
    {
        return respond(stream, 404, "text/plain; charset=utf-8", b"not found");
    }
    let file_path = dist_dir.join(&relative);
    let data = match fs::read(&file_path) {
        Ok(data) => data,
        Err(_) => return respond(stream, 404, "text/plain; charset=utf-8", b"not found"),
    };
    let content_type = match file_path.extension().and_then(|ext| ext.to_str()).unwrap_or("") {
        "html" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" => "application/javascript; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "png" => "image/png",
        "svg" => "image/svg+xml",
        "ico" => "image/x-icon",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    };
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\n\r\n",
        data.len()
    );
    stream.write_all(header.as_bytes())?;
    if !head_only {
        stream.write_all(&data)?;
    }
    stream.flush()
}

fn respond(
    stream: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &[u8],
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        _ => "OK",
    };
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_cache_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("tyson-cache-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn parses_cache_env_settings() {
        assert_eq!(parse_interval(None), 120);
        assert_eq!(parse_interval(Some("45")), 45);
        assert_eq!(parse_interval(Some("1")), 10);
        assert_eq!(parse_interval(Some("99999")), 3600);
        assert_eq!(parse_keep(None), 12);
        // 每个范围至少保留 10 份快照。
        assert_eq!(parse_keep(Some("3")), 10);
        assert_eq!(parse_keep(Some("30")), 30);
    }

    #[test]
    fn keeps_recent_snapshots_and_prunes_disk() {
        let dir = temp_cache_dir("ring");
        let cache = Cache::new(dir.clone(), 120, 10);
        for seq in 0..14 {
            store_snapshot(&cache, "active", json!({"seq": seq}));
        }
        let ring = lock(&cache.snapshots).get("active").cloned().unwrap();
        assert_eq!(ring.len(), 10);
        assert_eq!(ring.front().unwrap().value["seq"], 4);
        assert_eq!(ring.back().unwrap().value["seq"], 13);
        assert_eq!(count_snapshot_files(&dir.join("snapshots"), "active"), 10);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn loads_snapshot_ring_from_disk() {
        let dir = temp_cache_dir("load");
        let cache = Cache::new(dir.clone(), 120, 12);
        store_snapshot(&cache, "24h", json!({"seq": 1}));
        store_snapshot(&cache, "24h", json!({"seq": 2}));

        let reloaded = Cache::new(dir.clone(), 120, 12);
        load_cache_from_disk(&reloaded);
        let ring = lock(&reloaded.snapshots).get("24h").cloned().unwrap();
        assert_eq!(ring.len(), 2);
        assert_eq!(ring.front().unwrap().value["seq"], 1);
        assert_eq!(ring.back().unwrap().value["seq"], 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stores_job_entries_under_validated_ids() {
        let dir = temp_cache_dir("jobs");
        let cache = Cache::new(dir.clone(), 120, 12);
        store_job_entry(&cache, "details", "5218745_2", json!({"job_id": "5218745_2"}));
        store_job_entry(&cache, "details", "../escape", json!({"job_id": "bad"}));
        assert!(job_entry(&cache, "details", "5218745_2").is_some());
        assert!(job_entry(&cache, "details", "../escape").is_none());
        assert!(!dir.join("details").join("..").join("escape.json").exists());
        let _ = fs::remove_dir_all(&dir);
    }
}

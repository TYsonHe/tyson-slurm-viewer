//! Tyson Slurm Viewer 的 Web 版后端。
//!
//! 复用桌面版 `src-tauri/src/{config,slurm,usage}.rs` 的只读 Slurm 查询逻辑，
//! 用标准库起一个很小的 HTTP 服务：静态文件 + `/api/invoke`（对应 Tauri 的 invoke 命令）。
//! 不依赖 Tauri / WebView / Windows 通知。

#![allow(dead_code)]

#[path = "../../src-tauri/src/cache.rs"]
mod cache;
#[path = "../../src-tauri/src/config.rs"]
mod config;
#[path = "../../src-tauri/src/email.rs"]
mod email;
#[path = "../../src-tauri/src/slurm.rs"]
mod slurm;
#[path = "../../src-tauri/src/webhook.rs"]
mod webhook;
#[path = "../../src-tauri/src/usage.rs"]
mod usage;

use cache::JobKind;
use config::Settings;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::env;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

struct AppState {
    settings: Mutex<Settings>,
    config_path: PathBuf,
    dist_dir: PathBuf,
    cache: cache::Cache,
    cache_interval: u64,
    email_runtime: Mutex<EmailRuntime>,
}

/// 邮件提醒运行状态：最近发送时间、最近错误、最近测试/通知时间。
#[derive(Default)]
struct EmailRuntime {
    last_sent_at: Option<String>,
    last_error: Option<String>,
    last_test_at: Option<u64>,
    last_notify_at: Option<u64>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 快照/详情缓存的有效期（秒）：超过后请求先回缓存、后台异步刷新。
fn parse_interval(text: Option<&str>) -> u64 {
    text.and_then(|text| text.trim().parse::<u64>().ok())
        .map(|secs| secs.clamp(10, 3600))
        .unwrap_or(120)
}

/// 缓存配置：设置里的保存位置优先，其次环境变量，最后数据目录下的 cache/。
/// 份数无论来源一律不超过 10 份。
fn resolve_cache_config(settings: &Settings, config_path: &Path) -> cache::CacheConfig {
    let dir = if !settings.cache_dir.trim().is_empty() {
        PathBuf::from(settings.cache_dir.trim())
    } else if let Ok(dir) = env::var("TYSON_SLURM_VIEWER_CACHE_DIR") {
        PathBuf::from(dir)
    } else {
        config_path
            .parent()
            .unwrap_or_else(|| Path::new("/opt/tyson-slurm-viewer"))
            .join("cache")
    };
    // 份数以设置为准（界面上限 10 份）；保留位置的优先级：设置 > 环境变量 > 默认目录。
    let keep = (settings.cache_keep as usize).min(cache::CACHE_KEEP_MAX);
    cache::CacheConfig {
        dir,
        keep,
        max_bytes: settings.cache_max_mb as u64 * 1024 * 1024,
    }
}

/// 返回缓存后触发异步刷新的阈值（秒）：日志 bundle 要求更灵一些。
const BUNDLE_REFRESH_SECS: u64 = 30;

/// 网页版多用户共用一份服务器配置：快照固定查询全部 GPU 节点（缓存优先），
/// 页面“节点概览”展示哪些由各浏览器的本地偏好过滤，互不覆盖。
fn snapshot_settings(state: &AppState, settings: Settings) -> Settings {
    let cached: Vec<String> = state
        .cache
        .nodes()
        .and_then(|entry| {
            entry.value.as_array().map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.get("name").and_then(Value::as_str))
                    .map(ToString::to_string)
                    .filter(|name| slurm::validate_node_name(name))
                    .collect()
            })
        })
        .unwrap_or_default();
    let names = if cached.is_empty() {
        slurm::fetch_available_nodes(&settings)
            .map(|list| list.into_iter().map(|node| node.name).collect())
            .unwrap_or_default()
    } else {
        cached
    };
    if names.is_empty() {
        settings
    } else {
        Settings { nodes: names, ..settings }
    }
}

/// 刷新可用节点列表（single-flight：后台与请求触发的刷新不重叠）。
fn refresh_nodes(state: &AppState, settings: &Settings) {
    if state.cache.refreshing_nodes.swap(true, Ordering::SeqCst) {
        return;
    }
    match slurm::fetch_available_nodes(settings) {
        Ok(nodes) => match serde_json::to_value(&nodes) {
            Ok(value) => state.cache.store_nodes(value),
            Err(error) => state.cache.record_error(&format!("序列化节点列表失败：{error}")),
        },
        Err(error) => state.cache.record_error(&format!("刷新节点列表失败：{error}")),
    }
    state.cache.refreshing_nodes.store(false, Ordering::SeqCst);
}

/// 刷新三个范围的快照，返回活跃任务号列表供预取使用（single-flight）。
fn refresh_snapshots(state: &Arc<AppState>, settings: &Settings) -> Vec<String> {
    if state.cache.refreshing_snapshots.swap(true, Ordering::SeqCst) {
        return Vec::new();
    }
    let mut active_jobs = Vec::new();
    for (key, range) in [
        ("active", slurm::HistoryRange::ActiveOnly),
        ("24h", slurm::HistoryRange::Hours24),
        ("7d", slurm::HistoryRange::Days7),
    ] {
        match slurm::fetch_snapshot(&snapshot_settings(state, settings.clone()), range) {
            Ok(snapshot) => {
                if key == "active" {
                    active_jobs = snapshot.jobs.iter().map(|job| job.id.clone()).collect();
                }
                match serde_json::to_value(&snapshot) {
                    Ok(value) => state.cache.store_snapshot(key, value),
                    Err(error) => {
                        state.cache.record_error(&format!("序列化 {key} 快照失败：{error}"))
                    }
                }
            }
            Err(error) => state.cache.record_error(&format!("刷新 {key} 快照失败：{error}")),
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
                state.cache.store_job(JobKind::Details, job_id, details);
            }
            match serde_json::to_value(&bundle) {
                Ok(value) => state.cache.store_job(JobKind::Bundles, job_id, value),
                Err(error) => state
                    .cache
                    .record_error(&format!("序列化任务 {job_id} 日志失败：{error}")),
            }
        }
        Err(error) => state
            .cache
            .record_error(&format!("预取任务 {job_id} 失败：{error}")),
    }
}

/// 用少量并行 worker 预取一批任务；SSH 不设全局锁，可并发执行。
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
    *lock(&state.cache.last_cycle_at) = Some(cache::now_secs());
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
    let mut status = state.cache.status_json();
    if let Some(map) = status.as_object_mut() {
        map.insert("interval_secs".to_string(), json!(state.cache_interval));
    }
    status
}

/// 给出站快照附上内容哈希，前端下次用 since 传回即可跳过无变化的传输。
fn with_snapshot_hash(mut value: Value) -> Value {
    let hash = cache::snapshot_content_hash(&value);
    value["_hash"] = json!(hash);
    value
}

fn now_rfc3339() -> String {
    chrono::Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// 从 24h 快照里挑出指定任务号且为终态的任务（浏览器通知请求只认这些，正文由服务器生成）。
fn pick_finished_jobs(job_ids: &[String], recent: &[slurm::JobRow]) -> Vec<slurm::JobRow> {
    job_ids
        .iter()
        .filter_map(|id| {
            recent
                .iter()
                .find(|row| &row.id == id && slurm::is_terminal_state(&row.state))
                .cloned()
        })
        .collect()
}

fn email_status_json(state: &AppState, settings: &Settings) -> Value {
    let runtime = lock(&state.email_runtime);
    json!({
        "smtp_configured": email::smtp_ready(&settings.email),
        "smtp_user": settings.email.smtp_user,
        "smtp_host": settings.email.smtp_host,
        "last_sent_at": runtime.last_sent_at,
        "last_error": runtime.last_error,
    })
}

/// 出站设置脱敏：SMTP 授权码不回传给浏览器，只告诉前端是否已设置。
fn redact_settings(settings: &Settings) -> Value {
    let mut value = serde_json::to_value(settings).unwrap_or(Value::Null);
    if let Some(email) = value.get_mut("email").and_then(Value::as_object_mut) {
        let has_password = email
            .get("smtp_password")
            .and_then(Value::as_str)
            .map(|text| !text.is_empty())
            .unwrap_or(false);
        email.insert("smtp_password".to_string(), Value::String(String::new()));
        email.insert("has_password".to_string(), Value::Bool(has_password));
    }
    value
}

/// 管理员发件邮箱（SMTP）由服务器环境变量统一配置，网页界面不暴露、也不能修改。
/// 变量：TYSON_SLURM_VIEWER_SMTP_HOST / _PORT / _SECURITY / _USER / _PASSWORD / _FROM。
fn apply_smtp_env(settings: &mut Settings) {
    let set = |target: &mut String, key: &str| {
        if let Ok(value) = env::var(key) {
            if !value.trim().is_empty() {
                *target = value.trim().to_string();
            }
        }
    };
    set(&mut settings.email.smtp_host, "TYSON_SLURM_VIEWER_SMTP_HOST");
    set(&mut settings.email.smtp_security, "TYSON_SLURM_VIEWER_SMTP_SECURITY");
    set(&mut settings.email.smtp_user, "TYSON_SLURM_VIEWER_SMTP_USER");
    if let Ok(value) = env::var("TYSON_SLURM_VIEWER_SMTP_PASSWORD") {
        if !value.is_empty() {
            settings.email.smtp_password = value;
        }
    }
    set(&mut settings.email.from, "TYSON_SLURM_VIEWER_SMTP_FROM");
    if let Ok(port) = env::var("TYSON_SLURM_VIEWER_SMTP_PORT") {
        if let Ok(parsed) = port.trim().parse::<u16>() {
            settings.email.smtp_port = parsed;
        }
    }
    settings.email.normalize();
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
    let cache_interval =
        parse_interval(env::var("TYSON_SLURM_VIEWER_CACHE_INTERVAL").ok().as_deref());

    let mut settings = load_settings(&config_path);
    apply_smtp_env(&mut settings);
    let cache = cache::Cache::new(resolve_cache_config(&settings, &config_path));
    let state = Arc::new(AppState {
        settings: Mutex::new(settings),
        config_path,
        dist_dir,
        cache,
        cache_interval,
        email_runtime: Mutex::new(EmailRuntime::default()),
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
            thread::sleep(Duration::from_secs(state.cache_interval));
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
        "get_settings" => Ok(redact_settings(&current)),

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
            // 管理员发件邮箱只由服务器部署配置（环境变量 / 服务器 settings.json）决定，页面不可修改。
            next.email = current.email.clone();
            next.normalize();
            persist_settings(&state.config_path, &next)?;
            let mut guard = state
                .settings
                .lock()
                .map_err(|_| "保存配置失败：配置锁异常。".to_string())?;
            *guard = next.clone();
            drop(guard);
            // 缓存配置/节点列表可能变了：应用新配置，清掉列表类缓存并让后台重新拉一轮。
            state
                .cache
                .reconfigure(resolve_cache_config(&next, &state.config_path));
            state.cache.invalidate_lists();
            let background = Arc::clone(state);
            thread::spawn(move || refresh_cycle(&background));
            Ok(redact_settings(&next))
        }

        "fetch_snapshot" => {
            let range = slurm::HistoryRange::from_key(&arg_str("range"));
            let key = cache::range_key(range);
            let since = arg_str("since");
            if !arg_force("force") {
                if let Some(entry) = state.cache.latest_snapshot(key) {
                    // 数据内容没变化：回 null，前端保留现有列表（省掉大传输）。
                    if !since.is_empty() && cache::snapshot_content_hash(&entry.value) == since {
                        return Ok(Value::Null);
                    }
                    if entry.saved_at + state.cache_interval <= cache::now_secs() {
                        spawn_snapshot_refresh(state);
                    }
                    return Ok(with_snapshot_hash(entry.value));
                }
            }
            let snapshot = slurm::fetch_snapshot(&snapshot_settings(state, current), range)?;
            let value = serde_json::to_value(snapshot).map_err(|e| e.to_string())?;
            state.cache.store_snapshot(key, value.clone());
            Ok(with_snapshot_hash(value))
        }

        "fetch_job_details" => {
            let job_id = arg_str("jobId");
            if !arg_force("force") {
                if let Some(entry) = state.cache.job(JobKind::Details, &job_id) {
                    if entry.saved_at + state.cache_interval <= cache::now_secs() {
                        spawn_job_prefetch(state, job_id.clone());
                    }
                    return Ok(entry.value);
                }
            }
            let details = slurm::fetch_job_details(&current, &job_id)?;
            let value = serde_json::to_value(details).map_err(|e| e.to_string())?;
            state.cache.store_job(JobKind::Details, &job_id, value.clone());
            Ok(value)
        }

        "fetch_job_bundle" => {
            let job_id = arg_str("jobId");
            let cache_only = arg_force("cacheOnly");
            if !arg_force("force") {
                if let Some(entry) = state.cache.job(JobKind::Bundles, &job_id) {
                    if entry.saved_at + BUNDLE_REFRESH_SECS <= cache::now_secs() {
                        spawn_job_prefetch(state, job_id.clone());
                    }
                    return Ok(entry.value);
                }
            }
            // 只查缓存：未命中就回 null，前端保留“加载日志”按钮，不偷偷发 SSH。
            if cache_only {
                return Ok(Value::Null);
            }
            let bundle = slurm::fetch_job_bundle(&current, &job_id)?;
            if let Ok(details) = serde_json::to_value(&bundle.details) {
                state.cache.store_job(JobKind::Details, &job_id, details);
            }
            let value = serde_json::to_value(bundle).map_err(|e| e.to_string())?;
            state.cache.store_job(JobKind::Bundles, &job_id, value.clone());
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

        "fetch_log_follow" => {
            let path = arg_str("path");
            let since_line = args.get("sinceLine").and_then(Value::as_u64).map(|n| n as usize);
            let follow = slurm::fetch_log_follow(&current, &path, since_line)?;
            serde_json::to_value(follow).map_err(|e| e.to_string())
        }

        "fetch_available_nodes" => {
            if !arg_force("force") {
                if let Some(entry) = state.cache.nodes() {
                    if entry.saved_at + state.cache_interval <= cache::now_secs() {
                        spawn_nodes_refresh(state);
                    }
                    return Ok(entry.value);
                }
            }
            let nodes = slurm::fetch_available_nodes(&current)?;
            let value = serde_json::to_value(nodes).map_err(|e| e.to_string())?;
            state.cache.store_nodes(value.clone());
            Ok(value)
        }

        "fetch_usage_stats" => {
            let query: usage::UsageQuery = serde_json::from_value(
                args.get("query").cloned().unwrap_or(Value::Null),
            )
            .map_err(|e| format!("统计参数格式异常：{e}"))?;
            let query_key = args
                .get("query")
                .map(|value| value.to_string())
                .unwrap_or_default();
            let cache_key = cache::usage_cache_key(
                &query_key,
                cache::now_secs() / cache::USAGE_BUCKET_SECS,
            );
            if !arg_force("force") {
                if let Some(entry) = state.cache.usage(&cache_key) {
                    return Ok(entry.value);
                }
            }
            let stats = usage::fetch_usage_stats(&current, query)?;
            let value = serde_json::to_value(stats).map_err(|e| e.to_string())?;
            state.cache.store_usage(&cache_key, value.clone());
            Ok(value)
        }

        "get_monitor_status" => Ok(monitor_status(&current)),

        "fetch_history_stats" => {
            let days = args.get("days").and_then(Value::as_u64).unwrap_or(7).clamp(1, 90) as u32;
            let cache_key = cache::usage_cache_key(
                &format!("history_stats|{days}"),
                cache::now_secs() / cache::USAGE_BUCKET_SECS,
            );
            if !arg_force("force") {
                if let Some(entry) = state.cache.usage(&cache_key) {
                    return Ok(entry.value);
                }
            }
            let mut stats = slurm::fetch_history_stats(&current, days)?;
            let daily_path = state
                .config_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join("stats-daily.json");
            slurm::merge_daily_history(&daily_path, &mut stats, chrono::Local::now());
            let value = serde_json::to_value(&stats).map_err(|e| e.to_string())?;
            state.cache.store_usage(&cache_key, value.clone());
            Ok(value)
        }

        "test_webhook" => {
            webhook::send_test(&arg_str("kind"), &arg_str("url")).map(|_| json!({ "ok": true }))
        }

        // 网页版由浏览器端扫描触发：把通知内容（标题 + 行）发给服务器，由服务器 POST 到群机器人。
        "send_webhook" => {
            let kind = arg_str("kind");
            let url = arg_str("url");
            let title = arg_str("title");
            let lines: Vec<String> = args
                .get("lines")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(ToString::to_string)
                        .collect()
                })
                .unwrap_or_default();
            {
                let mut runtime = lock(&state.email_runtime);
                let now = cache::now_secs();
                if let Some(last) = runtime.last_notify_at {
                    if now < last + 1 {
                        return Err("通知发送过于频繁，请稍后再试。".to_string());
                    }
                }
                runtime.last_notify_at = Some(now);
            }
            let result = webhook::send_webhook(&kind, &url, &title, &lines);
            if let Err(error) = &result {
                if let Ok(mut runtime) = state.email_runtime.lock() {
                    runtime.last_error = Some(format!("群机器人发送失败：{error}"));
                }
            }
            result.map(|_| json!({ "ok": true }))
        }

        // 浏览器扫描到新开始运行的任务后调用：用管理员邮箱发送“任务开始”邮件。
        "notify_job_started" => {
            let address = arg_str("email").trim().to_lowercase();
            if !email::is_valid_email(&address) {
                return Err("收件邮箱格式不正确。".to_string());
            }
            if !email::smtp_ready(&current.email) {
                return Err("管理员尚未配置发件邮箱（SMTP）。".to_string());
            }
            let job_ids: Vec<String> = args
                .get("jobIds")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(ToString::to_string)
                        .collect()
                })
                .unwrap_or_default();
            if job_ids.is_empty() {
                return Err("没有需要通知的任务。".to_string());
            }
            let active: Vec<slurm::JobRow> = state
                .cache
                .latest_snapshot("active")
                .and_then(|entry| serde_json::from_value::<slurm::Snapshot>(entry.value).ok())
                .map(|snapshot| snapshot.jobs)
                .unwrap_or_default();
            let started: Vec<slurm::JobRow> = job_ids
                .iter()
                .filter_map(|id| {
                    active
                        .iter()
                        .find(|row| &row.id == id && slurm::state_rank(&row.state) == 0)
                        .cloned()
                })
                .collect();
            if started.is_empty() {
                return Err("这些任务不在当前运行中的任务里（可能已结束）。".to_string());
            }
            {
                let mut runtime = lock(&state.email_runtime);
                let now = cache::now_secs();
                if let Some(last) = runtime.last_notify_at {
                    if now < last + 2 {
                        return Err("邮件发送过于频繁，请稍后再试。".to_string());
                    }
                }
                runtime.last_notify_at = Some(now);
            }
            let infos: Vec<email::FinishedJobInfo> = started
                .iter()
                .map(email::FinishedJobInfo::from_row)
                .collect();
            let result = email::send_started_jobs(&current.email, &[address], &infos);
            {
                let mut runtime = lock(&state.email_runtime);
                match &result {
                    Ok(()) => {
                        runtime.last_sent_at = Some(now_rfc3339());
                        runtime.last_error = None;
                    }
                    Err(error) => runtime.last_error = Some(error.clone()),
                }
            }
            result.map(|_| json!({ "sent": infos.len() }))
        }

        "get_email_status" => Ok(email_status_json(state, &current)),

        "send_test_email" => {
            if !email::smtp_ready(&current.email) {
                return Err("管理员尚未配置发件邮箱（SMTP），请先填写并保存。".to_string());
            }
            let text = arg_str("email");
            let to = if text.trim().is_empty() {
                email::parse_recipients(&current.email.to)
            } else {
                email::parse_recipients(&text)
            };
            if to.is_empty() {
                return Err("请先填写收件邮箱。".to_string());
            }
            if to.iter().any(|item| !email::is_valid_email(item)) {
                return Err("收件邮箱格式不正确。".to_string());
            }
            {
                let mut runtime = lock(&state.email_runtime);
                let now = cache::now_secs();
                if let Some(last) = runtime.last_test_at {
                    if now < last + 5 {
                        return Err("测试邮件发送过于频繁，请稍后再试。".to_string());
                    }
                }
                runtime.last_test_at = Some(now);
            }
            let result = email::send_test(&current.email, &to);
            {
                let mut runtime = lock(&state.email_runtime);
                match &result {
                    Ok(()) => {
                        runtime.last_sent_at = Some(now_rfc3339());
                        runtime.last_error = None;
                    }
                    Err(error) => runtime.last_error = Some(error.clone()),
                }
            }
            result.map(|_| json!({ "ok": true }))
        }

        // 浏览器（客户端）定时扫描发现任务结束后调用：用管理员配置的统一发件邮箱给该用户发信。
        // 只接受最近 24h 快照里确实处于终态的任务号，正文由服务器根据缓存数据生成。
        "notify_job_finished" => {
            let address = arg_str("email").trim().to_lowercase();
            if !email::is_valid_email(&address) {
                return Err("收件邮箱格式不正确。".to_string());
            }
            if !email::smtp_ready(&current.email) {
                return Err("管理员尚未配置发件邮箱（SMTP）。".to_string());
            }
            let job_ids: Vec<String> = args
                .get("jobIds")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(ToString::to_string)
                        .collect()
                })
                .unwrap_or_default();
            if job_ids.is_empty() {
                return Err("没有需要通知的任务。".to_string());
            }
            let recent: Vec<slurm::JobRow> = state
                .cache
                .latest_snapshot("24h")
                .and_then(|entry| serde_json::from_value::<slurm::Snapshot>(entry.value).ok())
                .map(|snapshot| snapshot.jobs)
                .unwrap_or_default();
            let finished = pick_finished_jobs(&job_ids, &recent);
            if finished.is_empty() {
                return Err("这些任务不在最近 24 小时结束记录里（可能已过期或尚未入账）。".to_string());
            }
            {
                let mut runtime = lock(&state.email_runtime);
                let now = cache::now_secs();
                if let Some(last) = runtime.last_notify_at {
                    if now < last + 2 {
                        return Err("邮件发送过于频繁，请稍后再试。".to_string());
                    }
                }
                runtime.last_notify_at = Some(now);
            }
            let infos: Vec<email::FinishedJobInfo> = finished
                .iter()
                .map(email::FinishedJobInfo::from_row)
                .collect();
            let result = email::send_finished_jobs(&current.email, &[address], &infos);
            {
                let mut runtime = lock(&state.email_runtime);
                match &result {
                    Ok(()) => {
                        runtime.last_sent_at = Some(now_rfc3339());
                        runtime.last_error = None;
                    }
                    Err(error) => runtime.last_error = Some(error.clone()),
                }
            }
            result.map(|_| json!({ "sent": infos.len() }))
        }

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

struct Request {
    method: String,
    path: String,
    body: Vec<u8>,
    accepts_gzip: bool,
    if_none_match: String,
    keep_alive: bool,
    /// 请求头/请求体超限时置为对应状态码，处理时直接拒绝并关闭连接。
    error: Option<u16>,
}

/// 读出一个完整请求；对端关闭或首个请求空闲超时返回 None。
fn read_request(stream: &mut TcpStream, leftover: &mut Vec<u8>) -> std::io::Result<Option<Request>> {
    let mut buf: Vec<u8> = std::mem::take(leftover);
    let mut chunk = [0u8; 8192];
    let header_end;
    loop {
        if let Some(position) = find_bytes(&buf, b"\r\n\r\n") {
            header_end = position;
            break;
        }
        if buf.len() > 64 * 1024 {
            return Ok(Some(Request {
                method: String::new(),
                path: String::new(),
                body: Vec::new(),
                accepts_gzip: false,
                if_none_match: String::new(),
                keep_alive: false,
                error: Some(431),
            }));
        }
        match stream.read(&mut chunk) {
            Ok(0) => return Ok(None),
            Ok(read) => buf.extend_from_slice(&chunk[..read]),
            Err(error) => {
                if buf.is_empty()
                    && matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock
                            | std::io::ErrorKind::TimedOut
                            | std::io::ErrorKind::ConnectionReset
                    )
                {
                    return Ok(None);
                }
                return Err(error);
            }
        }
    }

    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("/");
    let path = target.split('?').next().unwrap_or("/").to_string();
    let http_11 = request_line.contains("HTTP/1.1");

    let mut content_length = 0usize;
    let mut accepts_gzip = false;
    let mut if_none_match = String::new();
    let mut want_close = false;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = value.parse().unwrap_or(0);
        } else if name.eq_ignore_ascii_case("accept-encoding") {
            accepts_gzip = value
                .split(',')
                .any(|token| token.trim().to_ascii_lowercase().starts_with("gzip"));
        } else if name.eq_ignore_ascii_case("if-none-match") {
            if_none_match = value.to_string();
        } else if name.eq_ignore_ascii_case("connection") && value.eq_ignore_ascii_case("close") {
            want_close = true;
        }
    }

    let mut rest = buf[(header_end + 4).min(buf.len())..].to_vec();
    if content_length > 2 * 1024 * 1024 {
        return Ok(Some(Request {
            method,
            path,
            body: Vec::new(),
            accepts_gzip,
            if_none_match,
            keep_alive: false,
            error: Some(413),
        }));
    }
    while rest.len() < content_length {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(read) => rest.extend_from_slice(&chunk[..read]),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                break;
            }
            Err(error) => return Err(error),
        }
    }
    let keep_alive = http_11 && !want_close;
    // 请求体之后多读到的字节是下一个请求（管线化），留给下一轮。
    let overflow = if rest.len() > content_length {
        rest.split_off(content_length)
    } else {
        Vec::new()
    };
    rest.truncate(content_length);
    *leftover = overflow;
    Ok(Some(Request {
        method,
        path,
        body: rest,
        accepts_gzip,
        if_none_match,
        keep_alive,
        error: None,
    }))
}

/// 在一条连接上循环处理请求（HTTP/1.1 keep-alive）。
fn handle_connection(mut stream: TcpStream, state: Arc<AppState>) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
    stream.set_write_timeout(Some(Duration::from_secs(300))).ok();
    let mut leftover: Vec<u8> = Vec::new();
    loop {
        let request = match read_request(&mut stream, &mut leftover)? {
            Some(request) => request,
            None => return Ok(()),
        };
        serve_request(&mut stream, &state, &request)?;
        if !request.keep_alive || request.error.is_some() {
            return Ok(());
        }
        // 后续请求的空闲等待短一些，避免连接长期占用。
        stream.set_read_timeout(Some(Duration::from_secs(10))).ok();
    }
}

fn serve_request(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    request: &Request,
) -> std::io::Result<()> {
    let opts = RespondOptions {
        gzip: request.accepts_gzip,
        keep_alive: request.keep_alive,
        ..RespondOptions::default()
    };
    if let Some(status) = request.error {
        return respond(
            stream,
            status,
            "text/plain; charset=utf-8",
            b"request too large",
            &RespondOptions {
                keep_alive: false,
                ..opts
            },
        );
    }
    let (method, path) = (&request.method, &request.path);

    if method == "GET" && (path == "/api/health" || path == "/healthz") {
        let payload = json!({"ok": true, "service": "tyson-slurm-viewer-web"}).to_string();
        return respond(stream, 200, "application/json; charset=utf-8", payload.as_bytes(), &opts);
    }

    if method == "GET" && path == "/api/cache/status" {
        let payload = cache_status(state).to_string();
        return respond(stream, 200, "application/json; charset=utf-8", payload.as_bytes(), &opts);
    }

    if method == "GET" && path == "/api/events" {
        return serve_events(stream, state);
    }

    if method == "POST" && path == "/api/invoke" {
        let payload: Value = match serde_json::from_slice(&request.body) {
            Ok(value) => value,
            Err(error) => {
                let payload =
                    json!({"ok": false, "error": format!("请求不是合法 JSON：{error}")}).to_string();
                return respond(stream, 200, "application/json; charset=utf-8", payload.as_bytes(), &opts);
            }
        };
        let cmd = payload.get("cmd").and_then(Value::as_str).unwrap_or("");
        let args = payload.get("args").cloned().unwrap_or_else(|| json!({}));
        let result = dispatch(state, cmd, &args);
        let payload = match result {
            Ok(data) => json!({"ok": true, "data": data}),
            Err(error) => json!({"ok": false, "error": error}),
        }
        .to_string();
        return respond(stream, 200, "application/json; charset=utf-8", payload.as_bytes(), &opts);
    }

    if method == "GET" || method == "HEAD" {
        return serve_static(
            stream,
            &state.dist_dir,
            path,
            method == "HEAD",
            &opts,
            &request.if_none_match,
        );
    }

    respond(stream, 405, "text/plain; charset=utf-8", b"method not allowed", &opts)
}

/// SSE：推送快照版本变化（后台缓存每轮刷新后 version 变化），前端据此按需拉新。
fn serve_events(stream: &mut TcpStream, state: &Arc<AppState>) -> std::io::Result<()> {
    stream.set_write_timeout(None).ok();
    let header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n";
    stream.write_all(header.as_bytes())?;
    stream.flush()?;
    let mut last_version = 0u64;
    let mut last_ping = Instant::now();
    loop {
        let version = state
            .cache
            .latest_snapshot("active")
            .map(|entry| entry.saved_at)
            .unwrap_or(0);
        if version != last_version {
            last_version = version;
            let payload = format!(
                "data: {}\n\n",
                json!({"active": version, "at": cache::now_secs()})
            );
            if stream.write_all(payload.as_bytes()).is_err() {
                return Ok(());
            }
            if stream.flush().is_err() {
                return Ok(());
            }
            last_ping = Instant::now();
        } else if last_ping.elapsed() >= Duration::from_secs(15) {
            if stream.write_all(b": ping\n\n").is_err() || stream.flush().is_err() {
                return Ok(());
            }
            last_ping = Instant::now();
        }
        thread::sleep(Duration::from_millis(1500));
    }
}

#[derive(Clone, Copy)]
struct RespondOptions<'a> {
    gzip: bool,
    keep_alive: bool,
    cache_control: &'a str,
    etag: Option<&'a str>,
}

impl Default for RespondOptions<'_> {
    fn default() -> Self {
        Self {
            gzip: false,
            keep_alive: true,
            cache_control: "no-store",
            etag: None,
        }
    }
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        304 => "Not Modified",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        413 => "Payload Too Large",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        _ => "OK",
    }
}

fn compressible(content_type: &str) -> bool {
    content_type.starts_with("text/")
        || content_type.starts_with("application/json")
        || content_type.starts_with("application/javascript")
        || content_type.starts_with("image/svg")
}

fn gzip_bytes(data: &[u8]) -> Option<Vec<u8>> {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(data).ok()?;
    encoder.finish().ok()
}

/// 客户端 If-None-Match 与当前 ETag 是否命中（支持 `*` 与多值列表）。
fn etag_matches(if_none_match: &str, etag: &str) -> bool {
    let trimmed = if_none_match.trim();
    if trimmed == "*" {
        return true;
    }
    trimmed.split(',').any(|item| {
        let item = item.trim().trim_start_matches("W/");
        item == etag
    })
}

fn respond(
    stream: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &[u8],
    opts: &RespondOptions,
) -> std::io::Result<()> {
    let connection = if opts.keep_alive {
        "keep-alive"
    } else {
        "close"
    };
    let compressed = if opts.gzip && body.len() >= 512 && compressible(content_type) {
        gzip_bytes(body)
    } else {
        None
    };
    let mut header = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: {content_type}\r\nCache-Control: {}\r\nConnection: {connection}\r\n",
        reason_phrase(status),
        opts.cache_control,
    );
    if let Some(etag) = opts.etag {
        header.push_str(&format!("ETag: {etag}\r\n"));
    }
    let payload: &[u8] = match &compressed {
        Some(data) => {
            header.push_str("Content-Encoding: gzip\r\nVary: Accept-Encoding\r\n");
            data.as_slice()
        }
        None => {
            if compressible(content_type) {
                header.push_str("Vary: Accept-Encoding\r\n");
            }
            body
        }
    };
    header.push_str(&format!("Content-Length: {}\r\n\r\n", payload.len()));
    stream.write_all(header.as_bytes())?;
    stream.write_all(payload)?;
    stream.flush()
}

fn respond_not_modified(
    stream: &mut TcpStream,
    etag: &str,
    opts: &RespondOptions,
) -> std::io::Result<()> {
    let connection = if opts.keep_alive {
        "keep-alive"
    } else {
        "close"
    };
    let header = format!(
        "HTTP/1.1 304 Not Modified\r\nETag: {etag}\r\nCache-Control: {}\r\nVary: Accept-Encoding\r\nConnection: {connection}\r\n\r\n",
        opts.cache_control,
    );
    stream.write_all(header.as_bytes())?;
    stream.flush()
}

fn serve_static(
    stream: &mut TcpStream,
    dist_dir: &Path,
    path: &str,
    head_only: bool,
    opts: &RespondOptions,
    if_none_match: &str,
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
        return respond(stream, 404, "text/plain; charset=utf-8", b"not found", opts);
    }
    let file_path = dist_dir.join(&relative);
    let data = match fs::read(&file_path) {
        Ok(data) => data,
        Err(_) => return respond(stream, 404, "text/plain; charset=utf-8", b"not found", opts),
    };
    let mtime = fs::metadata(&file_path)
        .and_then(|meta| meta.modified())
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let etag = format!("\"{mtime}-{}\"", data.len());
    if !if_none_match.is_empty() && etag_matches(if_none_match, &etag) {
        return respond_not_modified(stream, &etag, opts);
    }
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
    let opts = RespondOptions {
        cache_control: "no-cache",
        etag: Some(&etag),
        ..*opts
    };
    if head_only {
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-cache\r\nETag: {etag}\r\nVary: Accept-Encoding\r\nConnection: {}\r\n\r\n",
            data.len(),
            if opts.keep_alive { "keep-alive" } else { "close" },
        );
        stream.write_all(header.as_bytes())?;
        return stream.flush();
    }
    respond(stream, 200, content_type, &data, &opts)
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

    #[test]
    fn parses_cache_interval() {
        assert_eq!(parse_interval(None), 120);
        assert_eq!(parse_interval(Some("45")), 45);
        assert_eq!(parse_interval(Some("1")), 10);
        assert_eq!(parse_interval(Some("99999")), 3600);
    }

    #[test]
    fn cache_config_respects_settings_bounds() {
        let mut settings = Settings::default();
        settings.cache_dir = "  /data/my-cache  ".to_string();
        settings.cache_keep = 99;
        settings.cache_max_mb = 30;
        let config = resolve_cache_config(&settings, Path::new("/opt/tyson-slurm-viewer/data/settings.json"));
        assert_eq!(config.dir, PathBuf::from("/data/my-cache"));
        // 份数一律不超过 10 份。
        assert_eq!(config.keep, 10);
        assert_eq!(config.max_bytes, 30 * 1024 * 1024);

        let mut empty = Settings::default();
        empty.cache_dir = String::new();
        let config = resolve_cache_config(&empty, Path::new("/opt/tyson-slurm-viewer/data/settings.json"));
        assert_eq!(config.dir, PathBuf::from("/opt/tyson-slurm-viewer/data/cache"));
    }

    fn job_row(id: &str, name: &str, state: &str) -> slurm::JobRow {
        slurm::JobRow {
            id: id.to_string(),
            name: name.to_string(),
            user: "tjfbb".to_string(),
            state: state.to_string(),
            partition: "L40-fbb".to_string(),
            nodes: "gpu4039".to_string(),
            gpus: 1,
            cpus: 6,
            elapsed: "00:10:00".to_string(),
            time_limit: "01:00:00".to_string(),
            start: "2026-12-29T08:00:00".to_string(),
            end: "2026-12-29T08:10:00".to_string(),
            reason: "None".to_string(),
            priority: "1".to_string(),
            exit_code: "0:0".to_string(),
            work_dir: String::new(),
            submit_line: String::new(),
            qos: String::new(),
            account: String::new(),
            source: slurm::JobSource::History,
        }
    }

    #[test]
    fn picks_only_terminal_jobs_from_recent_snapshot() {
        let recent = vec![
            job_row("100", "tyson-a", "COMPLETED"),
            job_row("101", "tyson-b", "RUNNING"),
            job_row("102", "lyb-c", "FAILED"),
        ];
        let ids: Vec<String> = ["100", "101", "102", "999"]
            .iter()
            .map(|id| id.to_string())
            .collect();
        let picked = pick_finished_jobs(&ids, &recent);
        let got: Vec<&str> = picked.iter().map(|job| job.id.as_str()).collect();
        assert_eq!(got, vec!["100", "102"]);
    }

    #[test]
    fn smtp_ready_requires_auth_for_tls() {
        let mut settings = Settings::default();
        settings.email.smtp_host = "smtp.qq.com".to_string();
        settings.email.smtp_user = "me@qq.com".to_string();
        settings.email.smtp_password = "auth-code".to_string();
        settings.email.smtp_security = "ssl".to_string();
        assert!(email::smtp_ready(&settings.email));
        settings.email.smtp_password.clear();
        assert!(!email::smtp_ready(&settings.email));
        // 本地明文测试模式只要求服务器地址
        settings.email.smtp_security = "none".to_string();
        assert!(email::smtp_ready(&settings.email));
        settings.email.smtp_host.clear();
        assert!(!email::smtp_ready(&settings.email));
    }
}

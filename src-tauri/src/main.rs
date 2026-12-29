#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod cache;
mod config;
mod email;
mod email_service;
mod monitor;
mod webhook;
mod slurm;
mod usage;

use cache::{Cache, CacheConfig, JobKind};
use config::Settings;
use email_service::EmailService;
use monitor::{MonitorService, MonitorStatus};
use slurm::{ClusterNode, HistoryRange, JobBundle, JobDetails, LogFollow, Snapshot};
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use tauri::menu::{Menu, MenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{Manager, State};

struct AppState {
    settings: Arc<Mutex<Settings>>,
    monitor: MonitorService,
    email: EmailService,
    cache: Arc<Cache>,
}

/// 缓存有效期：与网页版后台刷新周期一致。
const CACHE_TTL_SECS: u64 = 120;

fn cache_config(settings: &Settings) -> CacheConfig {
    let dir = if settings.cache_dir.trim().is_empty() {
        Settings::default_cache_dir()
    } else {
        std::path::PathBuf::from(settings.cache_dir.trim())
    };
    CacheConfig {
        dir,
        keep: settings.cache_keep as usize,
        max_bytes: settings.cache_max_mb as u64 * 1024 * 1024,
    }
}

fn spawn_snapshot_refresh(
    cache: Arc<Cache>,
    settings: Settings,
    key: &'static str,
    range: HistoryRange,
) {
    if cache.refreshing_snapshots.swap(true, Ordering::SeqCst) {
        return;
    }
    std::thread::spawn(move || {
        match slurm::fetch_snapshot(&settings, range) {
            Ok(snapshot) => {
                spawn_bundle_prefetch(cache.clone(), settings.clone(), active_job_ids(&snapshot));
                match serde_json::to_value(&snapshot) {
                    Ok(value) => cache.store_snapshot(key, value),
                    Err(error) => cache.record_error(&format!("序列化 {key} 快照失败：{error}")),
                }
            }
            Err(error) => cache.record_error(&format!("刷新 {key} 快照失败：{error}")),
        }
        cache.refreshing_snapshots.store(false, Ordering::SeqCst);
    });
}

/// 快照里的活跃（非终态）任务号。
fn active_job_ids(snapshot: &Snapshot) -> Vec<String> {
    snapshot
        .jobs
        .iter()
        .filter(|job| !slurm::is_terminal_state(&job.state))
        .map(|job| job.id.clone())
        .collect()
}

/// 后台预取活跃任务的详情与日志预览（缓存新鲜的跳过），少量并行 worker。
fn spawn_bundle_prefetch(cache: Arc<Cache>, settings: Settings, job_ids: Vec<String>) {
    if job_ids.is_empty() {
        return;
    }
    if cache.prefetch_running.swap(true, Ordering::SeqCst) {
        return;
    }
    std::thread::spawn(move || {
        let queue: Arc<Mutex<VecDeque<String>>> =
            Arc::new(Mutex::new(job_ids.into_iter().collect()));
        let mut workers = Vec::new();
        for _ in 0..3 {
            let queue = Arc::clone(&queue);
            let cache = Arc::clone(&cache);
            let settings = settings.clone();
            workers.push(std::thread::spawn(move || loop {
                let job_id = queue
                    .lock()
                    .map(|mut items| items.pop_front())
                    .unwrap_or(None);
                let Some(job_id) = job_id else { break };
                if !slurm::validate_job_id(&job_id) {
                    continue;
                }
                if let Some(entry) = cache.job(JobKind::Bundles, &job_id) {
                    if entry.saved_at + CACHE_TTL_SECS > cache::now_secs() {
                        continue;
                    }
                }
                match slurm::fetch_job_bundle(&settings, &job_id) {
                    Ok(bundle) => {
                        if let Ok(details) = serde_json::to_value(&bundle.details) {
                            cache.store_job(JobKind::Details, &job_id, details);
                        }
                        if let Ok(value) = serde_json::to_value(&bundle) {
                            cache.store_job(JobKind::Bundles, &job_id, value);
                        }
                    }
                    Err(error) => {
                        cache.record_error(&format!("预取任务 {job_id} 日志失败：{error}"))
                    }
                }
            }));
        }
        for worker in workers {
            let _ = worker.join();
        }
        cache.prefetch_running.store(false, Ordering::SeqCst);
    });
}

fn spawn_nodes_refresh(cache: Arc<Cache>, settings: Settings) {
    if cache.refreshing_nodes.swap(true, Ordering::SeqCst) {
        return;
    }
    std::thread::spawn(move || {
        match slurm::fetch_available_nodes(&settings) {
            Ok(nodes) => match serde_json::to_value(&nodes) {
                Ok(value) => cache.store_nodes(value),
                Err(error) => cache.record_error(&format!("序列化节点列表失败：{error}")),
            },
            Err(error) => cache.record_error(&format!("刷新节点列表失败：{error}")),
        }
        cache.refreshing_nodes.store(false, Ordering::SeqCst);
    });
}

fn spawn_job_refresh(cache: Arc<Cache>, settings: Settings, job_id: String, kind: JobKind) {
    if cache.prefetch_running.swap(true, Ordering::SeqCst) {
        return;
    }
    std::thread::spawn(move || {
        let result = match kind {
            JobKind::Details => slurm::fetch_job_details(&settings, &job_id)
                .and_then(|details| serde_json::to_value(&details).map_err(|e| e.to_string())),
            JobKind::Bundles => slurm::fetch_job_bundle(&settings, &job_id)
                .and_then(|bundle| serde_json::to_value(&bundle).map_err(|e| e.to_string())),
        };
        match result {
            Ok(value) => cache.store_job(kind, &job_id, value),
            Err(error) => cache.record_error(&format!("刷新任务 {job_id} 缓存失败：{error}")),
        }
        cache.prefetch_running.store(false, Ordering::SeqCst);
    });
}

#[tauri::command]
fn get_settings(state: State<AppState>) -> Result<Settings, String> {
    state
        .settings
        .lock()
        .map(|settings| settings.clone())
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())
}

#[tauri::command]
fn save_settings(state: State<AppState>, mut settings: Settings) -> Result<Settings, String> {
    let mut nodes = Vec::new();
    for node in &settings.nodes {
        let trimmed = node.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !slurm::validate_node_name(trimmed) {
            return Err(format!("节点名格式异常：{trimmed}"));
        }
        if !nodes.iter().any(|existing: &String| existing == trimmed) {
            nodes.push(trimmed.to_string());
        }
    }
    if nodes.is_empty() {
        return Err("至少需要一个目标节点。".to_string());
    }
    if settings.host.trim().is_empty() || settings.user.trim().is_empty() {
        return Err("SSH 主机和用户名不能为空。".to_string());
    }
    settings.nodes = nodes;
    settings.normalize();
    settings.save()?;
    let mut guard = state
        .settings
        .lock()
        .map_err(|_| "保存配置失败：配置锁异常。".to_string())?;
    *guard = settings.clone();
    drop(guard);
    state.cache.reconfigure(cache_config(&settings));
    state.cache.invalidate_lists();
    state.monitor.notify_config_changed(false);
    state.email.notify_config_changed();
    Ok(settings)
}

#[tauri::command]
async fn fetch_snapshot(
    state: State<'_, AppState>,
    range: String,
    force: Option<bool>,
    since: Option<String>,
) -> Result<Option<Snapshot>, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    let range = HistoryRange::from_key(&range);
    let key = cache::range_key(range);
    let cache = state.cache.clone();
    if !force.unwrap_or(false) {
        if let Some(entry) = cache.latest_snapshot(key) {
            let since = since.unwrap_or_default();
            if !since.is_empty() && cache::snapshot_content_hash(&entry.value) == since {
                return Ok(None);
            }
            if entry.saved_at + CACHE_TTL_SECS <= cache::now_secs() {
                spawn_snapshot_refresh(cache.clone(), settings.clone(), key, range);
            }
            return serde_json::from_value(entry.value)
                .map(Some)
                .map_err(|error| format!("缓存快照解析失败：{error}"));
        }
    }
    let settings_for_prefetch = settings.clone();
    let snapshot = tauri::async_runtime::spawn_blocking(move || slurm::fetch_snapshot(&settings, range))
        .await
        .map_err(|error| format!("后台查询线程失败：{error}"))??;
    if let Ok(value) = serde_json::to_value(&snapshot) {
        cache.store_snapshot(key, value);
    }
    spawn_bundle_prefetch(cache.clone(), settings_for_prefetch, active_job_ids(&snapshot));
    Ok(Some(snapshot))
}

#[tauri::command]
async fn fetch_job_details(
    state: State<'_, AppState>,
    job_id: String,
    force: Option<bool>,
) -> Result<JobDetails, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    let cache = state.cache.clone();
    if !force.unwrap_or(false) {
        if let Some(entry) = cache.job(JobKind::Details, &job_id) {
            if entry.saved_at + CACHE_TTL_SECS <= cache::now_secs() {
                spawn_job_refresh(cache.clone(), settings.clone(), job_id.clone(), JobKind::Details);
            }
            return serde_json::from_value(entry.value)
                .map_err(|error| format!("缓存详情解析失败：{error}"));
        }
    }
    let job_id_for_task = job_id.clone();
    let details = tauri::async_runtime::spawn_blocking(move || {
        slurm::fetch_job_details(&settings, &job_id_for_task)
    })
        .await
        .map_err(|error| format!("后台详情线程失败：{error}"))??;
    if let Ok(value) = serde_json::to_value(&details) {
        cache.store_job(JobKind::Details, &job_id, value);
    }
    Ok(details)
}

#[tauri::command]
async fn fetch_job_bundle(
    state: State<'_, AppState>,
    job_id: String,
    force: Option<bool>,
    cache_only: Option<bool>,
) -> Result<Option<JobBundle>, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    let cache = state.cache.clone();
    if !force.unwrap_or(false) {
        if let Some(entry) = cache.job(JobKind::Bundles, &job_id) {
            if entry.saved_at + CACHE_TTL_SECS <= cache::now_secs() {
                spawn_job_refresh(cache.clone(), settings.clone(), job_id.clone(), JobKind::Bundles);
            }
            return serde_json::from_value(entry.value)
                .map(Some)
                .map_err(|error| format!("缓存日志解析失败：{error}"));
        }
    }
    // 只查缓存：未命中回 None，前端保留“加载日志”按钮，不偷偷发 SSH。
    if cache_only.unwrap_or(false) {
        return Ok(None);
    }
    let job_id_for_task = job_id.clone();
    let bundle = tauri::async_runtime::spawn_blocking(move || {
        slurm::fetch_job_bundle(&settings, &job_id_for_task)
    })
        .await
        .map_err(|error| format!("后台详情线程失败：{error}"))??;
    if let Ok(details) = serde_json::to_value(&bundle.details) {
        cache.store_job(JobKind::Details, &job_id, details);
    }
    if let Ok(value) = serde_json::to_value(&bundle) {
        cache.store_job(JobKind::Bundles, &job_id, value);
    }
    Ok(Some(bundle))
}

#[tauri::command]
async fn fetch_log_tail(
    state: State<'_, AppState>,
    path: String,
    lines: Option<usize>,
) -> Result<String, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    let lines = lines.unwrap_or(settings.log_lines);
    tauri::async_runtime::spawn_blocking(move || slurm::fetch_log_tail(&settings, &path, lines))
        .await
        .map_err(|error| format!("后台日志线程失败：{error}"))?
}

#[tauri::command]
async fn fetch_log_follow(
    state: State<'_, AppState>,
    path: String,
    since_line: Option<usize>,
) -> Result<LogFollow, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    tauri::async_runtime::spawn_blocking(move || slurm::fetch_log_follow(&settings, &path, since_line))
        .await
        .map_err(|error| format!("后台日志线程失败：{error}"))?
}

#[tauri::command]
async fn pick_cache_folder() -> Result<Option<String>, String> {
    let folder = rfd::AsyncFileDialog::new()
        .set_title("选择缓存保存位置")
        .pick_folder()
        .await;
    Ok(folder.map(|handle| handle.path().to_string_lossy().into_owned()))
}

#[tauri::command]
fn get_monitor_status(state: State<AppState>) -> Result<MonitorStatus, String> {
    Ok(state.monitor.status())
}

#[tauri::command]
fn save_monitor_config(
    state: State<AppState>,
    minutes: u32,
    nodes: Vec<String>,
    prefix: String,
) -> Result<MonitorStatus, String> {
    if !(1..=1440).contains(&minutes) {
        return Err("检查间隔必须在 1 到 1440 分钟之间。".to_string());
    }
    let mut clean_nodes = Vec::new();
    for node in nodes {
        let trimmed = node.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !slurm::validate_node_name(trimmed) {
            return Err(format!("节点名格式异常：{trimmed}"));
        }
        if !clean_nodes.iter().any(|existing: &String| existing == trimmed) {
            clean_nodes.push(trimmed.to_string());
        }
    }
    if clean_nodes.is_empty() {
        return Err("至少选择一个监控节点。".to_string());
    }
    {
        let mut guard = state
            .settings
            .lock()
            .map_err(|_| "保存监控配置失败：配置锁异常。".to_string())?;
        guard.monitor.interval_minutes = minutes;
        guard.monitor.nodes = clean_nodes;
        guard.monitor.job_prefix = prefix.trim().to_string();
        guard.monitor.normalize();
        guard.save()?;
    }
    state.monitor.notify_config_changed(false);
    Ok(state.monitor.status())
}

#[tauri::command]
fn set_monitor_enabled(
    state: State<AppState>,
    enabled: bool,
) -> Result<MonitorStatus, String> {
    {
        let mut guard = state
            .settings
            .lock()
            .map_err(|_| "保存监控配置失败：配置锁异常。".to_string())?;
        guard.monitor.enabled = enabled;
        guard.save()?;
    }
    state.monitor.notify_config_changed(enabled);
    Ok(state.monitor.status())
}

#[tauri::command]
fn run_monitor_now(state: State<AppState>) -> Result<MonitorStatus, String> {
    state.monitor.check_now()
}

#[tauri::command]
fn send_test_notification() -> Result<(), String> {
    monitor::send_test_notification()
}

#[tauri::command]
async fn send_test_email(state: State<'_, AppState>, email: Option<String>) -> Result<(), String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone()
        .email;
    let to = match email {
        Some(text) if !text.trim().is_empty() => email::parse_recipients(&text),
        _ => email::parse_recipients(&settings.to),
    };
    if to.is_empty() {
        return Err("请先填写收件邮箱。".to_string());
    }
    if to.iter().any(|item| !email::is_valid_email(item)) {
        return Err("收件邮箱格式不正确。".to_string());
    }
    tauri::async_runtime::spawn_blocking(move || email::send_test(&settings, &to))
        .await
        .map_err(|error| format!("后台邮件线程失败：{error}"))?
}

#[tauri::command]
fn get_email_status(state: State<AppState>) -> serde_json::Value {
    let smtp_configured = state
        .settings
        .lock()
        .map(|settings| email::smtp_ready(&settings.email))
        .unwrap_or(false);
    let status = state.email.status();
    let (smtp_user, smtp_host) = state
        .settings
        .lock()
        .map(|settings| (settings.email.smtp_user.clone(), settings.email.smtp_host.clone()))
        .unwrap_or_default();
    serde_json::json!({
        "smtp_configured": smtp_configured,
        "smtp_user": smtp_user,
        "smtp_host": smtp_host,
        "last_sent_at": status.last_sent_at,
        "last_error": status.last_error,
        "last_scan_at": status.last_scan_at,
        "last_result": status.last_result,
        "active_total": status.active_total,
        "active_matched": status.active_matched,
        "last_finished": status.last_finished,
        "next_scan_at": status.next_scan_at,
    })
}

#[tauri::command]
async fn save_log_file(file_name: String, content: String) -> Result<Option<String>, String> {
    let handle = rfd::AsyncFileDialog::new()
        .set_title("保存日志")
        .set_file_name(&file_name)
        .save_file()
        .await;
    let Some(handle) = handle else {
        return Ok(None);
    };
    let path = handle.path().to_path_buf();
    std::fs::write(&path, content.as_bytes()).map_err(|e| format!("写入文件失败：{e}"))?;
    Ok(Some(path.to_string_lossy().into_owned()))
}

#[tauri::command]
async fn fetch_history_stats(
    state: State<'_, AppState>,
    days: Option<u32>,
    force: Option<bool>,
) -> Result<slurm::HistoryStats, String> {
    let days = days.unwrap_or(7).clamp(1, 90);
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    let cache = state.cache.clone();
    let cache_key = cache::usage_cache_key(
        &format!("history_stats|{days}"),
        cache::now_secs() / cache::USAGE_BUCKET_SECS,
    );
    if !force.unwrap_or(false) {
        if let Some(entry) = cache.usage(&cache_key) {
            if let Ok(stats) = serde_json::from_value::<slurm::HistoryStats>(entry.value) {
                return Ok(stats);
            }
        }
    }
    let mut stats = tauri::async_runtime::spawn_blocking(move || slurm::fetch_history_stats(&settings, days))
        .await
        .map_err(|error| format!("后台统计线程失败：{error}"))??;
    let daily_path = Settings::config_path()
        .parent()
        .map(|parent| parent.join("stats-daily.json"))
        .unwrap_or_else(|| std::path::PathBuf::from("stats-daily.json"));
    slurm::merge_daily_history(&daily_path, &mut stats, chrono::Local::now());
    if let Ok(value) = serde_json::to_value(&stats) {
        cache.store_usage(&cache_key, value);
    }
    Ok(stats)
}

#[tauri::command]
fn test_webhook(kind: String, url: String) -> Result<(), String> {
    webhook::send_test(&kind, &url)
}

#[tauri::command]
async fn fetch_available_nodes(
    state: State<'_, AppState>,
    force: Option<bool>,
) -> Result<Vec<ClusterNode>, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    let cache = state.cache.clone();
    if !force.unwrap_or(false) {
        if let Some(entry) = cache.nodes() {
            if entry.saved_at + CACHE_TTL_SECS <= cache::now_secs() {
                spawn_nodes_refresh(cache.clone(), settings.clone());
            }
            return serde_json::from_value(entry.value)
                .map_err(|error| format!("缓存节点列表解析失败：{error}"));
        }
    }
    let nodes = tauri::async_runtime::spawn_blocking(move || slurm::fetch_available_nodes(&settings))
        .await
        .map_err(|error| format!("后台节点列表线程失败：{error}"))??;
    if let Ok(value) = serde_json::to_value(&nodes) {
        cache.store_nodes(value);
    }
    Ok(nodes)
}

#[tauri::command]
async fn fetch_usage_stats(
    state: State<'_, AppState>,
    query: usage::UsageQuery,
    force: Option<bool>,
) -> Result<usage::UsageStats, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    let cache = state.cache.clone();
    let cache_key = cache::usage_cache_key(
        &serde_json::to_string(&query).unwrap_or_default(),
        cache::now_secs() / cache::USAGE_BUCKET_SECS,
    );
    if !force.unwrap_or(false) {
        if let Some(entry) = cache.usage(&cache_key) {
            return serde_json::from_value(entry.value)
                .map_err(|error| format!("缓存统计解析失败：{error}"));
        }
    }
    let stats = tauri::async_runtime::spawn_blocking(move || usage::fetch_usage_stats(&settings, query))
        .await
        .map_err(|error| format!("后台统计线程失败：{error}"))??;
    if let Ok(value) = serde_json::to_value(&stats) {
        cache.store_usage(&cache_key, value);
    }
    Ok(stats)
}

fn main() {
    if std::env::args().any(|arg| arg == "--probe") {
        run_probe();
        return;
    }
    if std::env::args().any(|arg| arg == "--test-toast") {
        match monitor::send_test_notification() {
            Ok(()) => println!("TEST_TOAST_SENT"),
            Err(error) => {
                eprintln!("TEST_TOAST_FAILED: {error}");
                std::process::exit(1);
            }
        }
        return;
    }

    tauri::Builder::default()
        .setup(|app| {
            let loaded = Settings::load();
            let cache = Arc::new(Cache::new(cache_config(&loaded)));
            let settings = Arc::new(Mutex::new(loaded));
            let monitor = MonitorService::start(app.handle().clone(), settings.clone());
            let email = EmailService::start(settings.clone());
            app.manage(AppState {
                settings,
                monitor,
                email,
                cache,
            });
            setup_tray(app)?;
            if let Some(window) = app.get_webview_window("main") {
                let app_handle = app.handle().clone();
                window.on_window_event(move |event| {
                    if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                        api.prevent_close();
                        if let Some(window) = app_handle.get_webview_window("main") {
                            let _ = window.hide();
                        }
                    }
                });
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            get_settings,
            save_settings,
            fetch_snapshot,
            fetch_job_details,
            fetch_job_bundle,
            fetch_log_tail,
            fetch_log_follow,
            fetch_available_nodes,
            fetch_usage_stats,
            pick_cache_folder,
            get_monitor_status,
            save_monitor_config,
            set_monitor_enabled,
            run_monitor_now,
            send_test_notification,
            send_test_email,
            get_email_status,
            fetch_history_stats,
            test_webhook,
            save_log_file
        ])
        .run(tauri::generate_context!())
        .expect("启动 Tyson Slurm Viewer 失败");
}

fn show_main_window(app: &tauri::AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

fn setup_tray(app: &tauri::App) -> tauri::Result<()> {
    let show_item = MenuItem::with_id(app, "show", "显示主窗口", true, None::<&str>)?;
    let quit_item = MenuItem::with_id(app, "quit", "退出 Tyson Slurm Viewer", true, None::<&str>)?;
    let menu = Menu::with_items(app, &[&show_item, &quit_item])?;
    let mut builder = TrayIconBuilder::new()
        .menu(&menu)
        .tooltip("Tyson Slurm Viewer · 后台定时提醒")
        .show_menu_on_left_click(false)
        .on_menu_event(|app, event| {
            if event.id() == "show" {
                show_main_window(app);
            } else if event.id() == "quit" {
                app.exit(0);
            }
        })
        .on_tray_icon_event(|tray, event| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                show_main_window(tray.app_handle());
            }
        });
    if let Some(icon) = app.default_window_icon() {
        builder = builder.icon(icon.clone());
    }
    builder.build(app)?;
    Ok(())
}

fn run_probe() {
    let settings = Settings::load();
    match slurm::fetch_snapshot(&settings, HistoryRange::Hours24) {
        Ok(snapshot) => {
            println!(
                "snapshot fetched_at={} nodes={} jobs={}",
                snapshot.fetched_at,
                snapshot.nodes.len(),
                snapshot.jobs.len()
            );
            for node in &snapshot.nodes {
                println!(
                    "NODE {} state={} gpu={}/{} cpu={}/{}",
                    node.name,
                    node.state,
                    node.gpu_alloc,
                    node.gpu_total,
                    node.cpu_alloc,
                    node.cpu_total
                );
            }
            for job in snapshot.jobs.iter().take(10) {
                println!(
                    "JOB {} {} state={} nodes={} gpu={}",
                    job.id, job.name, job.state, job.nodes, job.gpus
                );
            }
            if let Some(job) = snapshot
                .jobs
                .iter()
                .find(|job| job.state_base() == "RUNNING")
                .or_else(|| snapshot.jobs.first())
            {
                match slurm::fetch_job_bundle(&settings, &job.id) {
                    Ok(bundle) => {
                        println!(
                            "DETAIL {} from_sacct={} workdir={} stdout={} stderr={} candidates={}",
                            bundle.details.job_id,
                            bundle.details.from_sacct,
                            bundle.details.work_dir,
                            bundle.resolved_stdout_path,
                            bundle.resolved_stderr_path,
                            bundle.candidates.len()
                        );
                        for error in &bundle.log_errors {
                            println!("LOG_WARN {error}");
                        }
                        if let Some(log) = &bundle.stdout_log {
                            let lines: Vec<&str> = log.lines().collect();
                            let start = lines.len().saturating_sub(15);
                            for line in &lines[start..] {
                                println!("LOG {line}");
                            }
                        }
                    }
                    Err(error) => {
                        eprintln!("detail probe error: {error}");
                        std::process::exit(1);
                    }
                }
            }
            if let Some(job) = snapshot.jobs.iter().find(|job| {
                job.name.starts_with("tyson")
                    && job.state_base() == "COMPLETED"
                    && !job.nodes.is_empty()
            }) {
                let started = std::time::Instant::now();
                match slurm::fetch_job_bundle(&settings, &job.id) {
                    Ok(bundle) => {
                        println!(
                            "HISTORY {} ms={} from_sacct={} candidates={} stdout={} has_log={}",
                            bundle.details.job_id,
                            started.elapsed().as_millis(),
                            bundle.details.from_sacct,
                            bundle.candidates.len(),
                            bundle.resolved_stdout_path,
                            bundle.stdout_log.is_some()
                        );
                    }
                    Err(error) => println!("HISTORY {} error={error}", job.id),
                }
            }
        }
        Err(error) => {
            eprintln!("snapshot probe error: {error}");
            std::process::exit(1);
        }
    }
}

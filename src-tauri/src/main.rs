#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod config;
mod monitor;
mod slurm;
mod usage;

use config::Settings;
use monitor::{MonitorService, MonitorStatus};
use slurm::{ClusterNode, HistoryRange, JobBundle, JobDetails, Snapshot};
use std::sync::{Arc, Mutex};
use tauri::menu::{Menu, MenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{Manager, State};

struct AppState {
    settings: Arc<Mutex<Settings>>,
    monitor: MonitorService,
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
    state.monitor.notify_config_changed(false);
    Ok(settings)
}

#[tauri::command]
async fn fetch_snapshot(
    state: State<'_, AppState>,
    range: String,
) -> Result<Snapshot, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    let range = HistoryRange::from_key(&range);
    tauri::async_runtime::spawn_blocking(move || slurm::fetch_snapshot(&settings, range))
        .await
        .map_err(|error| format!("后台查询线程失败：{error}"))?
}

#[tauri::command]
async fn fetch_job_details(
    state: State<'_, AppState>,
    job_id: String,
) -> Result<JobDetails, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    tauri::async_runtime::spawn_blocking(move || slurm::fetch_job_details(&settings, &job_id))
        .await
        .map_err(|error| format!("后台详情线程失败：{error}"))?
}

#[tauri::command]
async fn fetch_job_bundle(
    state: State<'_, AppState>,
    job_id: String,
) -> Result<JobBundle, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    tauri::async_runtime::spawn_blocking(move || slurm::fetch_job_bundle(&settings, &job_id))
        .await
        .map_err(|error| format!("后台详情线程失败：{error}"))?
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
async fn fetch_available_nodes(state: State<'_, AppState>) -> Result<Vec<ClusterNode>, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    tauri::async_runtime::spawn_blocking(move || slurm::fetch_available_nodes(&settings))
        .await
        .map_err(|error| format!("后台节点列表线程失败：{error}"))?
}

#[tauri::command]
async fn fetch_usage_stats(
    state: State<'_, AppState>,
    query: usage::UsageQuery,
) -> Result<usage::UsageStats, String> {
    let settings = state
        .settings
        .lock()
        .map_err(|_| "读取配置失败：配置锁异常。".to_string())?
        .clone();
    tauri::async_runtime::spawn_blocking(move || usage::fetch_usage_stats(&settings, query))
        .await
        .map_err(|error| format!("后台统计线程失败：{error}"))?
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
            let settings = Arc::new(Mutex::new(Settings::load()));
            let monitor = MonitorService::start(app.handle().clone(), settings.clone());
            app.manage(AppState { settings, monitor });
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
            fetch_available_nodes,
            fetch_usage_stats,
            get_monitor_status,
            save_monitor_config,
            set_monitor_enabled,
            run_monitor_now,
            send_test_notification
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

use crate::config::{MonitorSettings, Settings};
use crate::email;
use crate::slurm::{self, HistoryRange, JobRow};
use chrono::{Local, NaiveDateTime};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::PathBuf;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tauri::AppHandle;
use winrt_notification::{Duration as ToastDuration, Toast};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FinishedJob {
    pub job_id: String,
    pub job_name: String,
    pub state: String,
    pub nodes: String,
    pub exit_code: String,
    pub elapsed: String,
    pub end: String,
}

impl From<&JobRow> for FinishedJob {
    fn from(job: &JobRow) -> Self {
        Self {
            job_id: job.id.clone(),
            job_name: job.name.clone(),
            state: slurm::base_state(&job.state),
            nodes: job.nodes.clone(),
            exit_code: job.exit_code.clone(),
            elapsed: job.elapsed.clone(),
            end: job.end.clone(),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct MonitorStatus {
    pub enabled: bool,
    pub interval_minutes: u32,
    pub nodes: Vec<String>,
    pub job_prefix: String,
    pub checking: bool,
    pub last_check_at: Option<String>,
    pub next_check_at: Option<String>,
    pub last_result: String,
    pub last_error: Option<String>,
    pub active_count: usize,
    pub last_notified_at: Option<String>,
    pub last_finished: Vec<FinishedJob>,
    pub baseline_done: bool,
    /// 最近一次任务结束邮件发送时间
    pub last_email_at: Option<String>,
    /// 最近一次邮件发送错误（为空表示正常）
    pub last_email_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SeenRecord {
    key: String,
    job_id: String,
    job_name: String,
    nodes: String,
    state: String,
    exit_code: String,
    elapsed: String,
    end: String,
    notified_at: Option<String>,
    baseline: bool,
}

impl SeenRecord {
    fn new(job: &JobRow, key: String, notified_at: Option<String>, baseline: bool) -> Self {
        Self {
            key,
            job_id: job.id.clone(),
            job_name: job.name.clone(),
            nodes: job.nodes.clone(),
            state: slurm::base_state(&job.state),
            exit_code: job.exit_code.clone(),
            elapsed: job.elapsed.clone(),
            end: job.end.clone(),
            notified_at,
            baseline,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
struct MonitorState {
    baseline_done: bool,
    seen: Vec<SeenRecord>,
    last_check_at: Option<String>,
    last_success_at: Option<String>,
    last_notified_at: Option<String>,
    last_result: String,
    last_error: Option<String>,
    active_count: usize,
    last_finished: Vec<FinishedJob>,
    consecutive_failures: u32,
    failure_notified: bool,
    #[serde(skip)]
    checking: bool,
    #[serde(skip)]
    next_check_at: Option<String>,
}

impl Default for MonitorState {
    fn default() -> Self {
        Self {
            baseline_done: false,
            seen: Vec::new(),
            last_check_at: None,
            last_success_at: None,
            last_notified_at: None,
            last_result: "idle".to_string(),
            last_error: None,
            active_count: 0,
            last_finished: Vec::new(),
            consecutive_failures: 0,
            failure_notified: false,
            checking: false,
            next_check_at: None,
        }
    }
}

struct Shared {
    app: AppHandle,
    settings: Arc<Mutex<Settings>>,
    state: Mutex<MonitorState>,
    state_path: PathBuf,
    email_status: Mutex<EmailRuntime>,
}

#[derive(Default)]
struct EmailRuntime {
    last_sent_at: Option<String>,
    last_error: Option<String>,
}

enum Command {
    Wake { immediate: bool },
    CheckNow,
}

pub struct MonitorService {
    tx: mpsc::Sender<Command>,
    shared: Arc<Shared>,
}

impl MonitorService {
    pub fn start(app: AppHandle, settings: Arc<Mutex<Settings>>) -> Self {
        let state_path = Settings::config_path()
            .parent()
            .map(|parent| parent.join("monitor-state.json"))
            .unwrap_or_else(|| PathBuf::from("monitor-state.json"));
        let state = load_state(&state_path);
        let shared = Arc::new(Shared {
            app,
            settings,
            state: Mutex::new(state),
            state_path,
            email_status: Mutex::new(EmailRuntime::default()),
        });
        let (tx, rx) = mpsc::channel();
        let worker_shared = shared.clone();
        let _ = thread::Builder::new()
            .name("tyson-slurm-monitor".to_string())
            .spawn(move || worker_loop(worker_shared, rx));
        Self { tx, shared }
    }

    pub fn notify_config_changed(&self, immediate: bool) {
        let _ = self.tx.send(Command::Wake { immediate });
    }

    pub fn check_now(&self) -> Result<MonitorStatus, String> {
        {
            let mut state = self
                .shared
                .state
                .lock()
                .map_err(|_| "监控状态锁异常。".to_string())?;
            if state.checking {
                return Err("正在检查中，请稍候。".to_string());
            }
            state.checking = true;
        }
        if let Err(error) = self.tx.send(Command::CheckNow) {
            if let Ok(mut state) = self.shared.state.lock() {
                state.checking = false;
            }
            return Err(format!("无法触发定时检查：{error}"));
        }
        Ok(self.status())
    }

    pub fn status(&self) -> MonitorStatus {
        let settings = self
            .shared
            .settings
            .lock()
            .map(|settings| settings.monitor.clone())
            .unwrap_or_default();
        let state = self
            .shared
            .state
            .lock()
            .map(|state| state.clone())
            .unwrap_or_default();
        let email_status = self
            .shared
            .email_status
            .lock()
            .map(|status| (status.last_sent_at.clone(), status.last_error.clone()))
            .unwrap_or((None, None));
        MonitorStatus {
            enabled: settings.enabled,
            interval_minutes: settings.interval_minutes,
            nodes: settings.nodes,
            job_prefix: settings.job_prefix,
            checking: state.checking,
            last_check_at: state.last_check_at,
            next_check_at: state.next_check_at,
            last_result: state.last_result,
            last_error: state.last_error,
            active_count: state.active_count,
            last_notified_at: state.last_notified_at,
            last_finished: state.last_finished,
            baseline_done: state.baseline_done,
            last_email_at: email_status.0,
            last_email_error: email_status.1,
        }
    }
}

fn current_monitor_settings(shared: &Shared) -> MonitorSettings {
    shared
        .settings
        .lock()
        .map(|settings| settings.monitor.clone())
        .unwrap_or_default()
}

fn worker_loop(shared: Arc<Shared>, rx: mpsc::Receiver<Command>) {
    let initial_enabled = current_monitor_settings(&shared).enabled;
    let mut next_due = if initial_enabled {
        Some(Instant::now() + Duration::from_secs(3))
    } else {
        None
    };
    update_next_check(&shared, next_due);

    loop {
        if let Some(due) = next_due {
            let now = Instant::now();
            if now >= due {
                perform_check(&shared);
                let settings = current_monitor_settings(&shared);
                next_due = if settings.enabled {
                    Some(Instant::now() + Duration::from_secs(settings.interval_minutes as u64 * 60))
                } else {
                    None
                };
                update_next_check(&shared, next_due);
                continue;
            }
            match rx.recv_timeout(due.saturating_duration_since(now)) {
                Ok(Command::Wake { immediate }) => {
                    next_due = reschedule(&shared, immediate);
                    update_next_check(&shared, next_due);
                }
                Ok(Command::CheckNow) => {
                    perform_check(&shared);
                    let settings = current_monitor_settings(&shared);
                    next_due = if settings.enabled {
                        Some(
                            Instant::now()
                                + Duration::from_secs(settings.interval_minutes as u64 * 60),
                        )
                    } else {
                        None
                    };
                    update_next_check(&shared, next_due);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        } else {
            match rx.recv() {
                Ok(Command::Wake { immediate }) => {
                    next_due = reschedule(&shared, immediate);
                    update_next_check(&shared, next_due);
                }
                Ok(Command::CheckNow) => {
                    perform_check(&shared);
                    let settings = current_monitor_settings(&shared);
                    next_due = if settings.enabled {
                        Some(
                            Instant::now()
                                + Duration::from_secs(settings.interval_minutes as u64 * 60),
                        )
                    } else {
                        None
                    };
                    update_next_check(&shared, next_due);
                }
                Err(_) => break,
            }
        }
    }
}

fn reschedule(shared: &Shared, immediate: bool) -> Option<Instant> {
    let settings = current_monitor_settings(shared);
    if !settings.enabled {
        return None;
    }
    if immediate {
        Some(Instant::now())
    } else {
        Some(Instant::now() + Duration::from_secs(settings.interval_minutes as u64 * 60))
    }
}

fn update_next_check(shared: &Shared, next_due: Option<Instant>) {
    let next_text = next_due.map(|due| {
        let remaining = due.saturating_duration_since(Instant::now());
        let duration = chrono::Duration::from_std(remaining)
            .unwrap_or_else(|_| chrono::Duration::seconds(0));
        (Local::now() + duration).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    });
    if let Ok(mut state) = shared.state.lock() {
        state.next_check_at = next_text;
    }
}

fn perform_check(shared: &Arc<Shared>) {
    let now = Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    {
        let mut state = match shared.state.lock() {
            Ok(state) => state,
            Err(_) => return,
        };
        state.checking = true;
        state.last_check_at = Some(now.clone());
        state.last_error = None;
    }

    let settings = shared
        .settings
        .lock()
        .map(|settings| settings.clone())
        .unwrap_or_default();
    let monitor = settings.monitor.clone();
    let email_settings = settings.email.clone();
    let mut query_settings = settings;
    query_settings.nodes = monitor.nodes.clone();
    let result = slurm::fetch_snapshot(&query_settings, HistoryRange::Days7);

    match result {
        Ok(snapshot) => {
            let completed_at = Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let mut state = match shared.state.lock() {
                Ok(state) => state,
                Err(_) => return,
            };
            let app = shared.app.clone();
            process_jobs(&mut state, &monitor, &snapshot.jobs, &completed_at, |title, lines| {
                send_toast(&app, title, lines)
            });
            // 本轮确实发出了通知时，按关键词给配置的收件邮箱发任务结束邮件。
            let notified_now = state.last_notified_at.as_deref() == Some(completed_at.as_str());
            let finished = state.last_finished.clone();
            drop(state);
            if notified_now && email_settings.enabled {
                let to = email::parse_recipients(&email_settings.to);
                let matched: Vec<email::FinishedJobInfo> = finished
                    .iter()
                    .filter(|job| email_settings.matches_job(&job.job_name))
                    .map(|job| email::FinishedJobInfo {
                        job_id: job.job_id.clone(),
                        job_name: job.job_name.clone(),
                        state: job.state.clone(),
                        nodes: job.nodes.clone(),
                        exit_code: job.exit_code.clone(),
                        elapsed: job.elapsed.clone(),
                        end: job.end.clone(),
                    })
                    .collect();
                if !to.is_empty() && !matched.is_empty() {
                    let shared_for_mail = Arc::clone(shared);
                    std::thread::spawn(move || {
                        let result = email::send_finished_jobs(&email_settings, &to, &matched);
                        if let Ok(mut guard) = shared_for_mail.email_status.lock() {
                            match result {
                                Ok(()) => {
                                    guard.last_sent_at = Some(
                                        Local::now()
                                            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                                    );
                                    guard.last_error = None;
                                }
                                Err(error) => guard.last_error = Some(error),
                            }
                        }
                    });
                }
            }
            save_state(shared);
        }
        Err(error) => {
            let should_notify = {
                let mut state = match shared.state.lock() {
                    Ok(state) => state,
                    Err(_) => return,
                };
                state.last_result = "error".to_string();
                state.last_error = Some(error.clone());
                state.consecutive_failures = state.consecutive_failures.saturating_add(1);
                state.consecutive_failures >= 3 && !state.failure_notified
            };
            if should_notify {
                let lines = vec![
                    format!("已连续 3 次无法连接超算，将在下个间隔继续重试。"),
                    "打开 Tyson Slurm Viewer 可查看监控状态。".to_string(),
                ];
                if send_toast(&shared.app, "Tyson Slurm 监控查询失败", &lines).is_ok() {
                    if let Ok(mut state) = shared.state.lock() {
                        state.failure_notified = true;
                    }
                }
            }
            save_state(shared);
        }
    }

    if let Ok(mut state) = shared.state.lock() {
        state.checking = false;
    }
}

fn completion_key(job: &JobRow) -> String {
    format!(
        "{}|{}|{}|{}|{}",
        job.id,
        job.end,
        slurm::base_state(&job.state),
        job.exit_code,
        job.elapsed
    )
}

fn job_matches_monitor(job: &JobRow, monitor: &MonitorSettings) -> bool {
    let prefix = monitor.job_prefix.trim().to_lowercase();
    if !prefix.is_empty() && !job.name.to_lowercase().starts_with(&prefix) {
        return false;
    }
    monitor
        .nodes
        .iter()
        .any(|node| slurm::node_list_contains(&job.nodes, node))
}

fn prune_seen(state: &mut MonitorState, retention_days: u32) {
    let cutoff = Local::now().naive_local() - chrono::Duration::days(retention_days as i64);
    state.seen.retain(|record| {
        if record.notified_at.is_none() {
            return true;
        }
        match NaiveDateTime::parse_from_str(&record.end, "%Y-%m-%dT%H:%M:%S") {
            Ok(end) => end >= cutoff,
            Err(_) => true,
        }
    });
}

fn process_jobs<F>(
    state: &mut MonitorState,
    monitor: &MonitorSettings,
    jobs: &[JobRow],
    now: &str,
    notify: F,
) where
    F: Fn(&str, &[String]) -> Result<(), String>,
{
    state.active_count = jobs
        .iter()
        .filter(|job| job_matches_monitor(job, monitor) && slurm::state_rank(&job.state) == 0)
        .count();
    state.last_success_at = Some(now.to_string());
    state.consecutive_failures = 0;
    state.failure_notified = false;

    let terminal: Vec<&JobRow> = jobs
        .iter()
        .filter(|job| job_matches_monitor(job, monitor) && slurm::is_terminal_state(&job.state))
        .collect();

    if !state.baseline_done {
        state.seen.clear();
        let mut keys = std::collections::HashSet::new();
        for job in &terminal {
            let key = completion_key(job);
            if keys.insert(key.clone()) {
                state.seen.push(SeenRecord::new(
                    job,
                    key,
                    Some(now.to_string()),
                    true,
                ));
            }
        }
        state.baseline_done = true;
        state.last_result = "baseline".to_string();
        state.last_error = None;
        prune_seen(state, monitor.retention_days);
        return;
    }

    let mut index: BTreeMap<String, usize> = state
        .seen
        .iter()
        .enumerate()
        .map(|(position, record)| (record.key.clone(), position))
        .collect();
    let mut pending: Vec<&JobRow> = Vec::new();
    let mut pending_keys: Vec<String> = Vec::new();

    for job in &terminal {
        let key = completion_key(job);
        if let Some(position) = index.get(&key).copied() {
            if state.seen[position].notified_at.is_none() {
                pending.push(job);
                pending_keys.push(key);
            }
        } else {
            let position = state.seen.len();
            state
                .seen
                .push(SeenRecord::new(job, key.clone(), None, false));
            index.insert(key.clone(), position);
            pending.push(job);
            pending_keys.push(key);
        }
    }

    if pending.is_empty() {
        state.last_result = "success".to_string();
        state.last_error = None;
    } else {
        let (title, lines) = build_completion_notification(&pending);
        match notify(&title, &lines) {
            Ok(()) => {
                for key in &pending_keys {
                    if let Some(position) = index.get(key).copied() {
                        state.seen[position].notified_at = Some(now.to_string());
                    }
                }
                state.last_notified_at = Some(now.to_string());
                state.last_finished = pending
                    .iter()
                    .take(30)
                    .map(|job| FinishedJob::from(*job))
                    .collect();
                state.last_result = "success".to_string();
                state.last_error = None;
            }
            Err(error) => {
                state.last_result = "notify_error".to_string();
                state.last_error = Some(error);
            }
        }
    }
    prune_seen(state, monitor.retention_days);
}

fn build_completion_notification(records: &[&JobRow]) -> (String, Vec<String>) {
    let mut grouped: HashMap<String, Vec<&JobRow>> = HashMap::new();
    for job in records {
        let key = format!(
            "{}|{}|{}|{}",
            job.name,
            slurm::base_state(&job.state),
            job.exit_code,
            job.nodes
        );
        grouped.entry(key).or_default().push(job);
    }
    let mut groups: Vec<(String, Vec<&JobRow>)> = grouped.into_iter().collect();
    groups.sort_by(|a, b| {
        b.1.len()
            .cmp(&a.1.len())
            .then_with(|| a.0.cmp(&b.0))
    });

    let total = records.len();
    let title = format!("Tyson Slurm 作业结束（{total} 个）");
    let mut lines = Vec::new();
    if let Some((_, items)) = groups.first() {
        let first = items[0];
        let mut ids: Vec<String> = items.iter().map(|job| job.id.clone()).collect();
        ids.sort();
        ids.dedup();
        let id_text = if ids.len() <= 4 {
            ids.join(", ")
        } else {
            format!("{} ... {}（共 {} 个）", ids[0], ids[ids.len() - 1], ids.len())
        };
        let count_suffix = if items.len() > 1 {
            format!(" ×{}", items.len())
        } else {
            String::new()
        };
        lines.push(format!(
            "{}{} · {} · {} · exit {} · {} [{}]",
            first.name,
            count_suffix,
            first.nodes,
            slurm::base_state(&first.state),
            first.exit_code,
            first.elapsed,
            id_text
        ));
    }
    if groups.len() > 1 {
        lines.push(format!(
            "另有 {} 组结束，共 {} 个任务；打开 Tyson Slurm Viewer 查看详情。",
            groups.len() - 1,
            total
        ));
    } else {
        lines.push("打开 Tyson Slurm Viewer 可查看任务详情与日志。".to_string());
    }
    (title, lines)
}

fn send_toast(app: &AppHandle, title: &str, lines: &[String]) -> Result<(), String> {
    let _ = app;
    let mut toast = Toast::new(Toast::POWERSHELL_APP_ID)
        .title(title)
        .duration(ToastDuration::Long);
    if let Some(line) = lines.first() {
        toast = toast.text1(line);
    }
    if let Some(line) = lines.get(1) {
        toast = toast.text2(line);
    }
    toast
        .show()
        .map_err(|error| format!("Windows Toast 发送失败：{error}"))
}

pub fn send_test_notification() -> Result<(), String> {
    Toast::new(Toast::POWERSHELL_APP_ID)
        .title("Tyson Slurm 定时提醒测试")
        .text1("Rust 内置定时监控运行正常。")
        .text2("有新任务结束时会发送 Windows 通知。")
        .duration(ToastDuration::Long)
        .show()
        .map_err(|error| format!("Windows Toast 发送失败：{error}"))
}

fn load_state(path: &PathBuf) -> MonitorState {
    fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str::<MonitorState>(&text).ok())
        .unwrap_or_default()
}

fn save_state(shared: &Shared) {
    let snapshot = match shared.state.lock() {
        Ok(state) => state.clone(),
        Err(_) => return,
    };
    if let Some(parent) = shared.state_path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(text) = serde_json::to_string_pretty(&snapshot) {
        let tmp = shared.state_path.with_extension("json.tmp");
        if fs::write(&tmp, &text).is_ok() && fs::rename(&tmp, &shared.state_path).is_err() {
            let _ = fs::write(&shared.state_path, &text);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    fn job(id: &str, name: &str, state: &str, nodes: &str, end: &str) -> JobRow {
        JobRow {
            id: id.to_string(),
            name: name.to_string(),
            user: "tjfbb".to_string(),
            state: state.to_string(),
            partition: "L40-fbb".to_string(),
            nodes: nodes.to_string(),
            gpus: 1,
            cpus: 6,
            elapsed: "01:00:00".to_string(),
            time_limit: "04:00:00".to_string(),
            start: "2026-12-25T10:00:00".to_string(),
            end: end.to_string(),
            reason: String::new(),
            priority: String::new(),
            exit_code: "0:0".to_string(),
            work_dir: "/tmp/work".to_string(),
            submit_line: "sbatch a.sbatch".to_string(),
            source: slurm::JobSource::History,
        }
    }

    #[test]
    fn baseline_then_new_completion_is_notified_once() {
        let monitor = MonitorSettings::default();
        let old = job(
            "100_0",
            "tyson-demo",
            "COMPLETED",
            "gpu4039",
            "2026-12-25T11:00:00",
        );
        let mut state = MonitorState::default();
        let calls = Cell::new(0);
        process_jobs(
            &mut state,
            &monitor,
            &[old.clone()],
            "2026-12-25T12:00:00+08:00",
            |_, _| {
                calls.set(calls.get() + 1);
                Ok(())
            },
        );
        assert!(state.baseline_done);
        assert_eq!(calls.get(), 0);
        assert_eq!(state.last_result, "baseline");
        assert_eq!(state.seen.len(), 1);

        let new_job = job(
            "101_0",
            "tyson-demo",
            "FAILED",
            "gpu4038",
            "2026-12-25T12:05:00",
        );
        process_jobs(
            &mut state,
            &monitor,
            &[old.clone(), new_job.clone()],
            "2026-12-25T12:10:00+08:00",
            |title, lines| {
                calls.set(calls.get() + 1);
                assert!(title.contains("1 个"));
                assert!(lines[0].contains("101_0"));
                Ok(())
            },
        );
        assert_eq!(calls.get(), 1);
        assert_eq!(state.last_result, "success");
        assert_eq!(state.last_finished.len(), 1);

        process_jobs(
            &mut state,
            &monitor,
            &[old, new_job],
            "2026-12-25T12:20:00+08:00",
            |_, _| {
                calls.set(calls.get() + 1);
                Ok(())
            },
        );
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn failed_notification_is_retried() {
        let monitor = MonitorSettings::default();
        let mut state = MonitorState::default();
        state.baseline_done = true;
        let new_job = job(
            "202",
            "tyson-retry",
            "COMPLETED",
            "gpu4039",
            "2026-12-25T12:05:00",
        );
        process_jobs(
            &mut state,
            &monitor,
            std::slice::from_ref(&new_job),
            "2026-12-25T12:10:00+08:00",
            |_, _| Err("toast unavailable".to_string()),
        );
        assert_eq!(state.last_result, "notify_error");
        assert!(state.seen[0].notified_at.is_none());

        let calls = Cell::new(0);
        process_jobs(
            &mut state,
            &monitor,
            &[new_job],
            "2026-12-25T12:20:00+08:00",
            |_, _| {
                calls.set(calls.get() + 1);
                Ok(())
            },
        );
        assert_eq!(calls.get(), 1);
        assert_eq!(state.last_result, "success");
        assert!(state.seen[0].notified_at.is_some());
    }

    #[test]
    fn ignores_wrong_prefix_or_node() {
        let monitor = MonitorSettings::default();
        let wrong_prefix = job(
            "1",
            "other-job",
            "COMPLETED",
            "gpu4039",
            "2026-12-25T12:00:00",
        );
        let wrong_node = job(
            "2",
            "tyson-other",
            "COMPLETED",
            "gpu4037",
            "2026-12-25T12:00:00",
        );
        let mut state = MonitorState::default();
        process_jobs(
            &mut state,
            &monitor,
            &[wrong_prefix, wrong_node],
            "2026-12-25T12:10:00+08:00",
            |_, _| panic!("should not notify"),
        );
        assert_eq!(state.seen.len(), 0);
        assert_eq!(state.active_count, 0);
    }
}

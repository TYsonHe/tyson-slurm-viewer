//! 桌面版邮件提醒调度：与 Windows 通知（定时提醒）互相独立。
//!
//! 后台线程按“定时扫描”设置（间隔 / 每小时整点 / 每天 HH:MM）轮询：
//! 读取活跃任务（squeue）→ 与上一轮基线比较，消失的任务去 24h 快照（sacct）确认终态 →
//! 按关键词过滤 → 通过管理员/本机配置的发件邮箱（SMTP）发信。

use crate::config::{next_scan_at, Settings};
use crate::email;
use crate::slurm::{self, HistoryRange, JobRow};
use chrono::Local;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Default, Serialize)]
pub struct EmailRuntimeStatus {
    pub last_sent_at: Option<String>,
    pub last_error: Option<String>,
    pub last_scan_at: Option<String>,
    /// idle / baseline / success / notified / error
    pub last_result: String,
    /// 账号下运行中任务数
    pub active_total: usize,
    /// 命中关键词的运行中任务数
    pub active_matched: usize,
    /// 上次发信通知的任务
    pub last_finished: Vec<email::FinishedJobInfo>,
    /// 下一次扫描时间（RFC3339，本地时区）
    pub next_scan_at: Option<String>,
}

pub struct EmailService {
    status: Arc<Mutex<EmailRuntimeStatus>>,
    tx: mpsc::Sender<()>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct EmailStateFile {
    #[serde(default)]
    notified: Vec<String>,
    #[serde(default)]
    last_sent_at: Option<String>,
    #[serde(default)]
    last_scan_at: Option<String>,
    #[serde(default)]
    last_result: String,
    #[serde(default)]
    active_total: usize,
    #[serde(default)]
    active_matched: usize,
    #[serde(default)]
    last_finished: Vec<email::FinishedJobInfo>,
}

fn state_path() -> PathBuf {
    Settings::config_path()
        .parent()
        .map(|parent| parent.join("email-state.json"))
        .unwrap_or_else(|| PathBuf::from("email-state.json"))
}

fn load_state() -> EmailStateFile {
    fs::read_to_string(state_path())
        .ok()
        .and_then(|text| serde_json::from_str::<EmailStateFile>(&text).ok())
        .unwrap_or_default()
}

fn save_state(path: &std::path::Path, notified: &[String], status: &EmailRuntimeStatus) {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let state = EmailStateFile {
        notified: notified.to_vec(),
        last_sent_at: status.last_sent_at.clone(),
        last_scan_at: status.last_scan_at.clone(),
        last_result: status.last_result.clone(),
        active_total: status.active_total,
        active_matched: status.active_matched,
        last_finished: status.last_finished.clone(),
    };
    if let Ok(text) = serde_json::to_string_pretty(&state) {
        let _ = fs::write(path, text);
    }
}

/// 一次扫描的纯逻辑：找出“上一轮活跃、本轮消失、24h 快照里为终态、命中关键词且未通知过”的任务。
/// 返回 (通知去重键, 任务行)。
pub fn plan_scan(
    previous_active: &[JobRow],
    active: &[JobRow],
    recent: &[JobRow],
    keyword: &str,
    notified: &[String],
) -> Vec<(String, JobRow)> {
    if previous_active.is_empty() {
        return Vec::new();
    }
    let active_ids: HashSet<&str> = active.iter().map(|job| job.id.as_str()).collect();
    let keyword = keyword.trim().to_lowercase();
    let mut planned = Vec::new();
    for job in previous_active {
        if active_ids.contains(job.id.as_str()) {
            continue;
        }
        let Some(row) = recent
            .iter()
            .find(|row| row.id == job.id && slurm::is_terminal_state(&row.state))
        else {
            continue;
        };
        if !keyword.is_empty() && !row.name.to_lowercase().contains(&keyword) {
            continue;
        }
        let key = format!(
            "{}|{}|{}",
            row.id,
            row.end,
            slurm::base_state(&row.state)
        );
        if notified.contains(&key) || planned.iter().any(|(existing, _): &(String, JobRow)| existing == &key) {
            continue;
        }
        planned.push((key, row.clone()));
    }
    planned
}

impl EmailService {
    pub fn start(settings: Arc<Mutex<Settings>>) -> Self {
        let saved = load_state();
        let status = Arc::new(Mutex::new(EmailRuntimeStatus {
            last_sent_at: saved.last_sent_at,
            last_error: None,
            last_scan_at: saved.last_scan_at,
            last_result: saved.last_result,
            active_total: saved.active_total,
            active_matched: saved.active_matched,
            last_finished: saved.last_finished,
            next_scan_at: None,
        }));
        let (tx, rx) = mpsc::channel::<()>();
        let worker_status = Arc::clone(&status);
        let _ = std::thread::Builder::new()
            .name("tyson-slurm-email".to_string())
            .spawn(move || worker_loop(settings, worker_status, rx));
        Self { status, tx }
    }

    pub fn notify_config_changed(&self) {
        let _ = self.tx.send(());
    }

    pub fn status(&self) -> EmailRuntimeStatus {
        self.status.lock().map(|s| s.clone()).unwrap_or_default()
    }
}

fn worker_loop(
    settings: Arc<Mutex<Settings>>,
    status: Arc<Mutex<EmailRuntimeStatus>>,
    rx: mpsc::Receiver<()>,
) {
    let mut baseline: Vec<JobRow> = Vec::new();
    let mut notified: Vec<String> = load_state().notified;
    let mut next_due: Option<Instant> = None;
    loop {
        let email_settings = settings
            .lock()
            .map(|s| s.email.clone())
            .unwrap_or_default();
        let active = email_settings.enabled
            && email::smtp_ready(&email_settings)
            && !email::parse_recipients(&email_settings.to).is_empty();
        if !active {
            // 关闭邮件提醒：清空基线，重新开启时只建立新基线，不补发历史。
            baseline.clear();
            next_due = None;
            if let Ok(mut guard) = status.lock() {
                guard.next_scan_at = None;
            }
            if rx.recv().is_err() {
                break;
            }
            continue;
        }
        if next_due.is_none() {
            let now_local = Local::now();
            let due = next_scan_at(&email_settings.scan, now_local);
            if let Ok(mut guard) = status.lock() {
                guard.next_scan_at =
                    Some(due.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
            }
            next_due = Some(
                Instant::now()
                    + (due - now_local)
                        .to_std()
                        .unwrap_or(Duration::from_secs(1)),
            );
        }
        let due = next_due.unwrap_or_else(Instant::now);
        let now = Instant::now();
        if now >= due {
            let snapshot = settings.lock().map(|s| s.clone()).unwrap_or_default();
            scan_once(&snapshot, &status, &mut baseline, &mut notified);
            let after = Local::now();
            let next = next_scan_at(&email_settings.scan, after);
            if let Ok(mut guard) = status.lock() {
                guard.next_scan_at =
                    Some(next.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
            }
            next_due = Some(
                Instant::now()
                    + (next - after)
                        .to_std()
                        .unwrap_or(Duration::from_secs(1)),
            );
            continue;
        }
        match rx.recv_timeout(due.saturating_duration_since(now)) {
            Ok(()) => {
                next_due = None;
                if let Ok(mut guard) = status.lock() {
                    guard.next_scan_at = None;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
}

fn scan_once(
    settings: &Settings,
    status: &Arc<Mutex<EmailRuntimeStatus>>,
    baseline: &mut Vec<JobRow>,
    notified: &mut Vec<String>,
) {
    let path = state_path();
    scan_with(settings, status, baseline, notified, Some(&path), |range| {
        slurm::fetch_snapshot(settings, range)
    });
}

/// 可注入数据源的扫描实现（测试用假数据；生产用 SSH 快照）。
fn scan_with<F>(
    settings: &Settings,
    status: &Arc<Mutex<EmailRuntimeStatus>>,
    baseline: &mut Vec<JobRow>,
    notified: &mut Vec<String>,
    persist_path: Option<&std::path::Path>,
    fetch: F,
) where
    F: Fn(HistoryRange) -> Result<slurm::Snapshot, String>,
{
    let email_settings = settings.email.clone();
    let active = match fetch(HistoryRange::ActiveOnly) {
        Ok(snapshot) => snapshot.jobs,
        Err(error) => {
            if let Ok(mut guard) = status.lock() {
                guard.last_error = Some(format!("扫描活跃任务失败：{error}"));
                guard.last_result = "error".to_string();
                guard.last_scan_at = Some(
                    Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                );
            }
            return;
        }
    };
    let keyword_lc = email_settings.keyword.trim().to_lowercase();
    let active_total = active
        .iter()
        .filter(|job| slurm::state_rank(&job.state) == 0)
        .count();
    let active_matched = active
        .iter()
        .filter(|job| {
            slurm::state_rank(&job.state) == 0
                && (keyword_lc.is_empty() || job.name.to_lowercase().contains(&keyword_lc))
        })
        .count();
    {
        let mut guard = status.lock().unwrap_or_else(|e| e.into_inner());
        guard.last_scan_at = Some(
            Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        );
        guard.active_total = active_total;
        guard.active_matched = active_matched;
        guard.last_error = None;
        if guard.last_result.is_empty() || guard.last_result == "error" {
            guard.last_result = "success".to_string();
        }
    }
    let previous = std::mem::take(baseline);
    let mut next_baseline = active.clone();
    let mut sent_infos: Option<Vec<email::FinishedJobInfo>> = None;
    if previous.is_empty() {
        // 首次扫描只建立基线，不补发历史
        if let Ok(mut guard) = status.lock() {
            guard.last_result = "baseline".to_string();
        }
    } else {
        let active_ids: HashSet<&str> = active.iter().map(|job| job.id.as_str()).collect();
        let vanished: Vec<&JobRow> = previous
            .iter()
            .filter(|job| !active_ids.contains(job.id.as_str()))
            .collect();
        if !vanished.is_empty() {
            let recent = match fetch(HistoryRange::Hours24) {
                Ok(snapshot) => snapshot.jobs,
                Err(error) => {
                    if let Ok(mut guard) = status.lock() {
                        guard.last_error = Some(format!("查询结束记录失败：{error}"));
                        guard.last_result = "error".to_string();
                    }
                    // 保留旧基线，下次扫描重试
                    *baseline = previous;
                    return;
                }
            };
            let planned = plan_scan(&previous, &active, &recent, &email_settings.keyword, notified);
            if !planned.is_empty() {
                let infos: Vec<email::FinishedJobInfo> = planned
                    .iter()
                    .map(|(_, job)| email::FinishedJobInfo::from_row(job))
                    .collect();
                let recipients = email::parse_recipients(&email_settings.to);
                match email::send_finished_jobs(&email_settings, &recipients, &infos) {
                    Ok(()) => {
                        for (key, _) in &planned {
                            notified.push(key.clone());
                        }
                        if notified.len() > 300 {
                            let drop_count = notified.len() - 300;
                            notified.drain(0..drop_count);
                        }
                        sent_infos = Some(infos);
                        if let Ok(mut guard) = status.lock() {
                            guard.last_sent_at = Some(
                                Local::now()
                                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                            );
                            guard.last_error = None;
                            guard.last_result = "notified".to_string();
                            guard.last_finished = sent_infos.clone().unwrap_or_default();
                        }
                    }
                    Err(error) => {
                        if let Ok(mut guard) = status.lock() {
                            guard.last_error = Some(format!("邮件发送失败：{error}"));
                            guard.last_result = "error".to_string();
                        }
                        // 发送失败：保留旧基线 + 新活跃任务，下次扫描重试这些结束任务
                        let mut merged = previous.clone();
                        for job in &active {
                            if !merged.iter().any(|existing| existing.id == job.id) {
                                merged.push(job.clone());
                            }
                        }
                        next_baseline = merged;
                    }
                }
            }
        }
    }
    *baseline = next_baseline;
    if let Some(path) = persist_path {
        let snapshot = status.lock().map(|s| s.clone()).unwrap_or_default();
        save_state(path, notified, &snapshot);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slurm::JobSource;

    fn job(id: &str, name: &str, state: &str, end: &str) -> JobRow {
        JobRow {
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
            end: end.to_string(),
            reason: "None".to_string(),
            priority: "1".to_string(),
            exit_code: "0:0".to_string(),
            work_dir: String::new(),
            submit_line: String::new(),
            source: JobSource::History,
        }
    }

    #[test]
    fn plan_scan_picks_vanished_terminal_jobs() {
        let previous = vec![
            job("100", "tyson-a", "RUNNING", ""),
            job("101", "tyson-b", "RUNNING", ""),
            job("102", "lyb-c", "PENDING", ""),
        ];
        let active = vec![job("101", "tyson-b", "RUNNING", "")];
        let recent = vec![
            job("100", "tyson-a", "COMPLETED", "2026-12-29T09:00:00"),
            job("102", "lyb-c", "FAILED", "2026-12-29T09:01:00"),
            job("101", "tyson-b", "RUNNING", ""),
        ];
        let planned = plan_scan(&previous, &active, &recent, "", &[]);
        let ids: Vec<&str> = planned.iter().map(|(_, job)| job.id.as_str()).collect();
        assert_eq!(ids, vec!["100", "102"]);
        // 关键词过滤
        let planned = plan_scan(&previous, &active, &recent, "tyson", &[]);
        let ids: Vec<&str> = planned.iter().map(|(_, job)| job.id.as_str()).collect();
        assert_eq!(ids, vec!["100"]);
        // 已通知去重
        let notified = vec![planned[0].0.clone()];
        assert!(plan_scan(&previous, &active, &recent, "tyson", &notified).is_empty());
        // 首次扫描（无基线）不通知
        assert!(plan_scan(&[], &active, &recent, "", &[]).is_empty());
    }

    fn smtp_sink() -> (u16, Arc<Mutex<String>>) {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let captured = Arc::new(Mutex::new(String::new()));
        let sink = Arc::clone(&captured);
        std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut writer = stream;
            writer.write_all(b"220 localhost ESMTP\r\n").unwrap();
            let mut line = String::new();
            let mut in_data = false;
            loop {
                line.clear();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    break;
                }
                if in_data {
                    if line == ".\r\n" {
                        in_data = false;
                        writer.write_all(b"250 OK\r\n").unwrap();
                    } else {
                        sink.lock().unwrap().push_str(&line);
                    }
                    continue;
                }
                let upper = line.trim().to_uppercase();
                if upper.starts_with("EHLO") || upper.starts_with("HELO") {
                    writer.write_all(b"250 localhost\r\n").unwrap();
                } else if upper.starts_with("DATA") {
                    in_data = true;
                    writer.write_all(b"354 End data\r\n").unwrap();
                } else if upper.starts_with("QUIT") {
                    writer.write_all(b"221 Bye\r\n").unwrap();
                    break;
                } else {
                    writer.write_all(b"250 OK\r\n").unwrap();
                }
            }
        });
        (port, captured)
    }

    fn snapshot(jobs: Vec<JobRow>) -> slurm::Snapshot {
        slurm::Snapshot {
            nodes: Vec::new(),
            jobs,
            fetched_at: "09:00:00".to_string(),
        }
    }

    #[test]
    fn scan_with_detects_finish_sends_once_and_dedups() {
        let (port, captured) = smtp_sink();
        let mut settings = Settings::default();
        settings.email.enabled = true;
        settings.email.smtp_host = "127.0.0.1".to_string();
        settings.email.smtp_port = port;
        settings.email.smtp_security = "none".to_string();
        settings.email.from = "from@example.com".to_string();
        settings.email.to = "to@example.com".to_string();
        settings.email.keyword = String::new();
        settings.email.scan = "1m".to_string();

        let status = Arc::new(Mutex::new(EmailRuntimeStatus::default()));
        let mut baseline: Vec<JobRow> = Vec::new();
        let mut notified: Vec<String> = Vec::new();

        // 第一轮：只有 100、101 在跑 → 建立基线，不发信
        scan_with(
            &settings,
            &status,
            &mut baseline,
            &mut notified,
            None,
            |range| {
                Ok(match range {
                    HistoryRange::ActiveOnly => snapshot(vec![
                        job("100", "tyson-a", "RUNNING", ""),
                        job("101", "tyson-b", "RUNNING", ""),
                    ]),
                    _ => snapshot(vec![]),
                })
            },
        );
        assert_eq!(baseline.len(), 2);
        assert!(notified.is_empty());
        assert!(status.lock().unwrap().last_sent_at.is_none());

        // 第二轮：100 消失（24h 快照里 COMPLETED），101 仍在跑 → 发信并记录
        scan_with(
            &settings,
            &status,
            &mut baseline,
            &mut notified,
            None,
            |range| {
                Ok(match range {
                    HistoryRange::ActiveOnly => snapshot(vec![job("101", "tyson-b", "RUNNING", "")]),
                    HistoryRange::Hours24 => snapshot(vec![
                        job("100", "tyson-a", "COMPLETED", "2026-12-29T09:00:00"),
                        job("101", "tyson-b", "RUNNING", ""),
                    ]),
                    _ => snapshot(vec![]),
                })
            },
        );
        assert_eq!(notified.len(), 1);
        assert!(notified[0].starts_with("100|"));
        assert!(status.lock().unwrap().last_sent_at.is_some());
        std::thread::sleep(std::time::Duration::from_millis(300));
        let text = captured.lock().unwrap().clone();
        assert!(text.contains("Subject: =?UTF-8?B?"), "应收到邮件: {text}");
        assert!(!text.is_empty());

        // 第三轮：同一状态 → 不重复发送
        let sent_before = notified.len();
        scan_with(
            &settings,
            &status,
            &mut baseline,
            &mut notified,
            None,
            |range| {
                Ok(match range {
                    HistoryRange::ActiveOnly => snapshot(vec![job("101", "tyson-b", "RUNNING", "")]),
                    HistoryRange::Hours24 => snapshot(vec![
                        job("100", "tyson-a", "COMPLETED", "2026-12-29T09:00:00"),
                        job("101", "tyson-b", "RUNNING", ""),
                    ]),
                    _ => snapshot(vec![]),
                })
            },
        );
        assert_eq!(notified.len(), sent_before);
    }
}

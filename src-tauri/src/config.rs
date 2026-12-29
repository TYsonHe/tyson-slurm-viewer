use chrono::{Datelike, Local, TimeZone, Timelike};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub host: String,
    pub user: String,
    pub port: u16,
    pub identity: String,
    pub nodes: Vec<String>,
    pub job_prefix: String,
    pub log_lines: usize,
    pub auto_refresh_enabled: bool,
    pub auto_refresh_seconds: u32,
    /// 缓存保存位置；留空 = 默认位置（桌面：APPDATA\TysonSlurmViewer\cache；网页：数据目录/cache）。
    pub cache_dir: String,
    /// 每个快照范围保留的份数，最多 10 份。
    pub cache_keep: u32,
    /// 缓存目录空间上限（MB），超出后从最旧文件开始删除。
    pub cache_max_mb: u32,
    pub monitor: MonitorSettings,
    pub email: EmailSettings,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct MonitorSettings {
    pub enabled: bool,
    pub interval_minutes: u32,
    pub nodes: Vec<String>,
    pub job_prefix: String,
    pub lookback_days: u32,
    pub retention_days: u32,
}

impl Default for MonitorSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_minutes: 20,
            nodes: vec!["gpu4038".to_string(), "gpu4039".to_string()],
            job_prefix: "tyson".to_string(),
            lookback_days: 7,
            retention_days: 30,
        }
    }
}

impl MonitorSettings {
    pub fn normalize(&mut self) {
        let defaults = MonitorSettings::default();
        self.interval_minutes = self.interval_minutes.clamp(1, 1440);
        let mut nodes = Vec::new();
        for node in &self.nodes {
            let trimmed = node.trim();
            if !trimmed.is_empty()
                && trimmed
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
                && !nodes.iter().any(|existing: &String| existing == trimmed)
            {
                nodes.push(trimmed.to_string());
            }
        }
        if nodes.is_empty() {
            nodes = defaults.nodes;
        }
        self.nodes = nodes;
        self.job_prefix = self.job_prefix.trim().to_string();
        self.lookback_days = self.lookback_days.clamp(1, 30);
        self.retention_days = self.retention_days.clamp(1, 60);
    }
}

/// 定时扫描的解析结果：间隔 / 每天 HH:MM / 5 段 cron。
#[derive(Clone, Debug)]
pub enum ScanSchedule {
    Interval(Duration),
    Daily(u32, u32),
    Cron(CronSpec),
}

#[derive(Clone, Debug)]
pub struct CronSpec {
    pub minutes: Vec<u32>,
    pub hours: Vec<u32>,
    pub doms: Vec<u32>,
    pub months: Vec<u32>,
    pub dows: Vec<u32>,
    pub dom_any: bool,
    pub dow_any: bool,
}

/// 解析 "daily:HH:MM" 或 "HH:MM" 形式（24 小时制）。
pub fn daily_hhmm(value: &str) -> Option<(u32, u32)> {
    let rest = value.strip_prefix("daily:").unwrap_or(value);
    let (hour, minute) = rest.split_once(':')?;
    if hour.is_empty() || minute.is_empty() || hour.len() > 2 || minute.len() != 2 {
        return None;
    }
    let hour: u32 = hour.parse().ok()?;
    let minute: u32 = minute.parse().ok()?;
    if hour < 24 && minute < 60 {
        Some((hour, minute))
    } else {
        None
    }
}

fn parse_cron_field(text: &str, min: u32, max: u32, is_dow: bool) -> Option<Vec<u32>> {
    let mut values: Vec<u32> = Vec::new();
    for raw in text.split(',') {
        let part = raw.trim();
        if part.is_empty() {
            return None;
        }
        let (range_part, step) = match part.split_once('/') {
            Some((range, step_text)) => {
                let step: u32 = step_text.parse().ok()?;
                if step == 0 {
                    return None;
                }
                (range, Some(step))
            }
            None => (part, None),
        };
        let (start, end) = if range_part == "*" {
            (min, max)
        } else if let Some((a, b)) = range_part.split_once('-') {
            let a: u32 = a.parse().ok()?;
            let mut b: u32 = b.parse().ok()?;
            if is_dow && b == 7 {
                b = 6;
            }
            if a > b || a < min || b > max {
                return None;
            }
            (a, b)
        } else {
            let mut n: u32 = range_part.parse().ok()?;
            if is_dow && n == 7 {
                n = 0;
            }
            if n < min || n > max {
                return None;
            }
            (n, if step.is_some() { max } else { n })
        };
        let step = step.unwrap_or(1);
        let mut value = start;
        while value <= end {
            values.push(value);
            value += step;
        }
    }
    values.sort_unstable();
    values.dedup();
    if values.is_empty() {
        None
    } else {
        Some(values)
    }
}

/// 解析 5 段 cron：分 时 日 月 周（周 0=周日，支持 7 也当周日）。
/// 支持 `*`、`*/n`、`a-b`、`a-b/n`、`a,b,c`、`n`。
pub fn parse_cron(expr: &str) -> Option<CronSpec> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 5 {
        return None;
    }
    let minutes = parse_cron_field(fields[0], 0, 59, false)?;
    let hours = parse_cron_field(fields[1], 0, 23, false)?;
    let doms = parse_cron_field(fields[2], 1, 31, false)?;
    let months = parse_cron_field(fields[3], 1, 12, false)?;
    let dows = parse_cron_field(fields[4], 0, 6, true)?;
    Some(CronSpec {
        minutes,
        hours,
        doms,
        months,
        dows,
        dom_any: fields[2].trim() == "*",
        dow_any: fields[4].trim() == "*",
    })
}

/// 解析定时扫描设置：
/// - 间隔：`30s` / `1m` / `5m` / `2h` / `1d`（秒至少 10 秒）
/// - 每天：`HH:MM` 或 `daily:HH:MM`
/// - 每小时整点：`hourly`
/// - cron：`*/15 * * * *`、`0 8 * * 1-5` 等 5 段表达式
pub fn parse_scan(value: &str) -> Option<ScanSchedule> {
    let text = value.trim();
    if text.is_empty() {
        return None;
    }
    if text == "hourly" {
        return parse_cron("0 * * * *").map(ScanSchedule::Cron);
    }
    if let Some(unit) = text.chars().last() {
        let num = &text[..text.len() - unit.len_utf8()];
        if let Ok(amount) = num.parse::<u64>() {
            let duration = match unit {
                's' if amount >= 10 => Some(Duration::from_secs(amount)),
                'm' if amount >= 1 => Some(Duration::from_secs(amount * 60)),
                'h' if amount >= 1 => Some(Duration::from_secs(amount * 3600)),
                'd' if amount >= 1 => Some(Duration::from_secs(amount * 86400)),
                _ => None,
            };
            if let Some(duration) = duration {
                return Some(ScanSchedule::Interval(duration));
            }
        }
    }
    if let Some((hour, minute)) = daily_hhmm(text) {
        return Some(ScanSchedule::Daily(hour, minute));
    }
    parse_cron(text).map(ScanSchedule::Cron)
}

/// 定时扫描取值是否合法（预设 + 自定义间隔 / 每天 HH:MM / cron）。
pub fn valid_scan(value: &str) -> bool {
    parse_scan(value).is_some()
}

fn cron_day_matches(spec: &CronSpec, time: chrono::DateTime<Local>) -> bool {
    let dom_ok = spec.doms.contains(&time.day());
    let dow_ok = spec
        .dows
        .contains(&time.weekday().num_days_from_sunday());
    if spec.dom_any && spec.dow_any {
        true
    } else if spec.dom_any {
        dow_ok
    } else if spec.dow_any {
        dom_ok
    } else {
        dom_ok || dow_ok
    }
}

fn cron_matches(spec: &CronSpec, time: chrono::DateTime<Local>) -> bool {
    spec.minutes.contains(&time.minute())
        && spec.hours.contains(&time.hour())
        && spec.months.contains(&time.month())
        && cron_day_matches(spec, time)
}

/// 从下一分钟开始逐分钟查找下一个 cron 触发时刻，最多找 366 天。
fn next_cron_at(spec: &CronSpec, now: chrono::DateTime<Local>) -> Option<chrono::DateTime<Local>> {
    let mut time = now.with_second(0)?.with_nanosecond(0)? + chrono::Duration::minutes(1);
    let limit = now + chrono::Duration::days(366);
    while time <= limit {
        if cron_matches(spec, time) {
            return Some(time);
        }
        time += chrono::Duration::minutes(1);
    }
    None
}

/// 按“定时扫描”设置计算下一次扫描时间（本地时间）。
pub fn next_scan_at(scan: &str, now: chrono::DateTime<Local>) -> chrono::DateTime<Local> {
    match parse_scan(scan) {
        Some(ScanSchedule::Interval(duration)) => {
            now + chrono::Duration::from_std(duration).unwrap_or_else(|_| chrono::Duration::minutes(1))
        }
        Some(ScanSchedule::Daily(hour, minute)) => {
            if let Some(today) =
                Local.with_ymd_and_hms(now.year(), now.month(), now.day(), hour, minute, 0).single()
            {
                if today > now {
                    return today;
                }
            }
            let tomorrow = now.date_naive() + chrono::Duration::days(1);
            Local
                .with_ymd_and_hms(tomorrow.year(), tomorrow.month(), tomorrow.day(), hour, minute, 0)
                .single()
                .unwrap_or_else(|| now + chrono::Duration::hours(1))
        }
        Some(ScanSchedule::Cron(spec)) => {
            next_cron_at(&spec, now).unwrap_or_else(|| now + chrono::Duration::minutes(1))
        }
        None => now + chrono::Duration::minutes(1),
    }
}

/// 任务完成邮件提醒配置。网页版里 SMTP 部分是服务器全局配置，`to` / `keyword` 仅桌面版使用。
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct EmailSettings {
    pub enabled: bool,
    /// SMTP 服务器，例如 smtp.qq.com / smtp.163.com
    pub smtp_host: String,
    /// 465（SSL）、587（STARTTLS）、25（不加密）
    pub smtp_port: u16,
    /// 发件账号（邮箱地址）
    pub smtp_user: String,
    /// SMTP 授权码（不是邮箱登录密码）
    pub smtp_password: String,
    /// 发件人地址；留空 = smtp_user
    pub from: String,
    /// 传输安全：ssl / starttls / none
    pub smtp_security: String,
    /// 收件邮箱（桌面版；多个用逗号分隔）
    pub to: String,
    /// 只提醒任务名包含该关键词的任务；留空 = 全部
    pub keyword: String,
    /// 定时扫描：30s / 1m / 2m / 5m / 10m / 15m / 30m / hourly / daily:HH:MM
    pub scan: String,
    /// 只提醒这些节点上的任务（逗号分隔；留空 = 全部节点）
    pub nodes: String,
    /// 任务开始（PENDING→RUNNING 或新出现 RUNNING）时提醒
    pub notify_start: bool,
    /// 任务成功完成（COMPLETED）时提醒
    pub notify_success: bool,
    /// 任务失败 / 取消 / 超时等未成功结束时提醒
    pub notify_failure: bool,
    /// 群机器人：none / wecom / dingtalk / feishu
    pub webhook_kind: String,
    /// 群机器人 webhook 地址
    pub webhook_url: String,
    /// 是否启用群机器人
    pub webhook_enabled: bool,
}

impl Default for EmailSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            smtp_host: "smtp.qq.com".to_string(),
            smtp_port: 465,
            smtp_user: String::new(),
            smtp_password: String::new(),
            from: String::new(),
            smtp_security: "ssl".to_string(),
            to: String::new(),
            keyword: String::new(),
            scan: "1m".to_string(),
            nodes: String::new(),
            notify_start: false,
            notify_success: true,
            notify_failure: true,
            webhook_kind: "none".to_string(),
            webhook_url: String::new(),
            webhook_enabled: false,
        }
    }
}

impl EmailSettings {
    pub fn normalize(&mut self) {
        self.smtp_host = self.smtp_host.trim().to_string();
        if self.smtp_host.is_empty() {
            self.smtp_host = "smtp.qq.com".to_string();
        }
        if self.smtp_port == 0 {
            self.smtp_port = 465;
        }
        self.smtp_user = self.smtp_user.trim().to_string();
        self.from = self.from.trim().to_string();
        self.to = self.to.trim().to_string();
        self.keyword = self.keyword.trim().to_string();
        self.scan = self.scan.trim().to_string();
        if !valid_scan(&self.scan) {
            self.scan = "1m".to_string();
        }
        let security = self.smtp_security.trim().to_lowercase();
        self.smtp_security = if ["ssl", "starttls", "none"].contains(&security.as_str()) {
            security
        } else {
            "ssl".to_string()
        };
        self.nodes = self.nodes.trim().to_string();
        let webhook_kind = self.webhook_kind.trim().to_lowercase();
        self.webhook_kind = if ["none", "wecom", "dingtalk", "feishu"].contains(&webhook_kind.as_str()) {
            webhook_kind
        } else {
            "none".to_string()
        };
        self.webhook_url = self.webhook_url.trim().to_string();
    }

    /// 节点过滤：留空 = 全部节点；否则任务节点列表需命中其中之一。
    pub fn matches_nodes(&self, node_list: &str) -> bool {
        let wanted: Vec<String> = self
            .nodes
            .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
            .map(|item| item.trim().to_lowercase())
            .filter(|item| !item.is_empty())
            .collect();
        if wanted.is_empty() {
            return true;
        }
        let job_nodes = node_list.to_lowercase();
        wanted.iter().any(|node| {
            job_nodes
                .split(',')
                .any(|part| part.trim() == node.as_str())
        })
    }

    /// 任务是否满足全部过滤条件（关键词 + 节点）。
    pub fn matches_job_row(&self, job_name: &str, node_list: &str) -> bool {
        self.matches_job(job_name) && self.matches_nodes(node_list)
    }

    /// 发件人地址；未单独填写时使用发件账号。
    pub fn from_address(&self) -> String {
        if self.from.trim().is_empty() {
            self.smtp_user.clone()
        } else {
            self.from.clone()
        }
    }

    /// 任务名是否命中关键词（空关键词 = 全部命中）。
    pub fn matches_job(&self, job_name: &str) -> bool {
        let keyword = self.keyword.trim().to_lowercase();
        keyword.is_empty() || job_name.to_lowercase().contains(&keyword)
    }
}

impl Default for Settings {
    fn default() -> Self {
        let user_profile = std::env::var("USERPROFILE")
            .or_else(|_| std::env::var("HOME"))
            .unwrap_or_else(|_| ".".to_string());
        Self {
            host: "logina.tongji.edu.cn".to_string(),
            user: "tjfbb".to_string(),
            port: 10022,
            identity: format!("{user_profile}\\.ssh\\id_ed25519_tongji"),
            nodes: vec!["gpu4038".to_string(), "gpu4039".to_string()],
            job_prefix: String::new(),
            log_lines: 600,
            auto_refresh_enabled: false,
            auto_refresh_seconds: 30,
            cache_dir: String::new(),
            cache_keep: 10,
            cache_max_mb: 50,
            monitor: MonitorSettings::default(),
            email: EmailSettings::default(),
        }
    }
}

impl Settings {
    pub fn config_path() -> PathBuf {
        let base = std::env::var("APPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        base.join("TysonSlurmViewer").join("settings.json")
    }

    /// 默认缓存目录：与配置文件同级的 cache/。
    pub fn default_cache_dir() -> PathBuf {
        Self::config_path()
            .parent()
            .map(|parent| parent.join("cache"))
            .unwrap_or_else(|| PathBuf::from("cache"))
    }

    pub fn load() -> Self {
        let path = Self::config_path();
        let mut settings = fs::read_to_string(&path)
            .ok()
            .and_then(|text| serde_json::from_str::<Settings>(&text).ok())
            .unwrap_or_default();
        settings.normalize();
        settings
    }

    pub fn save(&self) -> Result<(), String> {
        let path = Self::config_path();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| format!("无法创建配置目录 {}：{e}", parent.display()))?;
        }
        let text = serde_json::to_string_pretty(self).map_err(|e| format!("配置序列化失败：{e}"))?;
        fs::write(&path, text).map_err(|e| format!("无法保存配置 {}：{e}", path.display()))
    }

    pub fn normalize(&mut self) {
        let defaults = Settings::default();
        self.host = self.host.trim().to_string();
        if self.host.is_empty() {
            self.host = defaults.host;
        }
        self.user = self.user.trim().to_string();
        if self.user.is_empty() {
            self.user = defaults.user;
        }
        if self.port == 0 {
            self.port = defaults.port;
        }
        self.identity = self.identity.trim().to_string();
        if self.identity.is_empty() {
            self.identity = defaults.identity;
        }

        let mut nodes = Vec::new();
        for node in &self.nodes {
            let trimmed = node.trim();
            if !trimmed.is_empty()
                && !nodes.iter().any(|existing: &String| existing == trimmed)
            {
                nodes.push(trimmed.to_string());
            }
        }
        if nodes.is_empty() {
            nodes = defaults.nodes;
        }
        self.nodes = nodes;
        self.job_prefix = self.job_prefix.trim().to_string();
        self.log_lines = self.log_lines.clamp(50, 5000);
        self.auto_refresh_seconds = self.auto_refresh_seconds.clamp(5, 3600);
        self.cache_dir = self.cache_dir.trim().to_string();
        self.cache_keep = self.cache_keep.clamp(1, 10);
        self.cache_max_mb = self.cache_max_mb.clamp(10, 500);
        self.monitor.normalize();
        self.email.normalize();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_prefix_means_all_jobs() {
        let settings = Settings::default();
        assert!(settings.job_prefix.is_empty());
        let mut custom = Settings::default();
        custom.job_prefix = "  tyson  ".to_string();
        custom.normalize();
        assert_eq!(custom.job_prefix, "tyson");
    }

    #[test]
    fn cache_settings_are_bounded() {
        let mut settings = Settings::default();
        assert_eq!(settings.cache_keep, 10);
        assert_eq!(settings.cache_max_mb, 50);
        settings.cache_keep = 99;
        settings.cache_max_mb = 5;
        settings.cache_dir = "  D:/tmp/cache  ".to_string();
        settings.normalize();
        assert_eq!(settings.cache_keep, 10);
        assert_eq!(settings.cache_max_mb, 10);
        assert_eq!(settings.cache_dir, "D:/tmp/cache");
    }

    #[test]
    fn email_settings_normalize_and_match() {
        let mut settings = Settings::default();
        assert!(!settings.email.enabled);
        assert_eq!(settings.email.from_address(), "");
        settings.email.smtp_host = "  ".to_string();
        settings.email.smtp_port = 0;
        settings.email.smtp_security = "bogus".to_string();
        settings.email.smtp_user = " me@qq.com ".to_string();
        settings.email.keyword = "  tyson ".to_string();
        settings.normalize();
        assert_eq!(settings.email.smtp_host, "smtp.qq.com");
        assert_eq!(settings.email.smtp_port, 465);
        assert_eq!(settings.email.smtp_security, "ssl");
        assert_eq!(settings.email.from_address(), "me@qq.com");
        assert!(settings.email.matches_job("tyson-rd-eval30"));
        assert!(!settings.email.matches_job("lyb-m564"));
        settings.email.keyword.clear();
        assert!(settings.email.matches_job("anything"));
        assert_eq!(settings.email.scan, "1m");
        settings.email.scan = "bogus".to_string();
        settings.normalize();
        assert_eq!(settings.email.scan, "1m");
        settings.email.scan = "daily:09:30".to_string();
        settings.normalize();
        assert_eq!(settings.email.scan, "daily:09:30");
        assert!(valid_scan("hourly"));
        assert!(valid_scan("30s"));
        // 节点过滤与事件默认值
        settings.email.nodes = " gpu4038 , gpu4039 ".to_string();
        settings.normalize();
        assert!(settings.email.matches_nodes("gpu4039"));
        assert!(settings.email.matches_nodes("gpu4038,gpu4039"));
        assert!(!settings.email.matches_nodes("gpu4001"));
        assert!(!settings.email.matches_nodes(""));
        settings.email.nodes.clear();
        assert!(settings.email.matches_nodes("anything"));
        assert!(!settings.email.notify_start);
        assert!(settings.email.notify_success);
        assert!(settings.email.notify_failure);
        settings.email.webhook_kind = "BOGUS".to_string();
        settings.normalize();
        assert_eq!(settings.email.webhook_kind, "none");
        assert!(!valid_scan("daily:25:00"));
        assert_eq!(daily_hhmm("daily:08:05"), Some((8, 5)));
        // 自定义间隔 / 每天 / cron
        assert!(valid_scan("45s"));
        assert!(valid_scan("3m"));
        assert!(valid_scan("2h"));
        assert!(valid_scan("1d"));
        assert!(valid_scan("07:30"));
        assert!(valid_scan("*/15 * * * *"));
        assert!(valid_scan("0 8 * * 1-5"));
        assert!(!valid_scan("5s"));
        assert!(!valid_scan("0 0 0 0 0"));
        assert!(!valid_scan("61 * * * *"));
        assert!(!valid_scan("*/0 * * * *"));
        let base = Local.with_ymd_and_hms(2026, 12, 29, 9, 7, 30).single().unwrap();
        assert_eq!(next_scan_at("45s", base), base + chrono::Duration::seconds(45));
        assert_eq!(next_scan_at("2h", base), base + chrono::Duration::hours(2));
        assert_eq!(
            next_scan_at("*/15 * * * *", base),
            Local.with_ymd_and_hms(2026, 12, 29, 9, 15, 0).single().unwrap()
        );
        assert_eq!(
            next_scan_at("0 8 * * *", base),
            Local.with_ymd_and_hms(2026, 12, 30, 8, 0, 0).single().unwrap()
        );
        assert_eq!(
            next_scan_at("30 9 * * 1-5", base),
            Local.with_ymd_and_hms(2026, 12, 29, 9, 30, 0).single().unwrap()
        );
        assert_eq!(
            next_scan_at("07:30", base),
            Local.with_ymd_and_hms(2026, 12, 30, 7, 30, 0).single().unwrap()
        );
    }
}

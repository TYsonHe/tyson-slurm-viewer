use crate::config::Settings;
use crate::slurm;
use chrono::{Duration, Local, NaiveDateTime};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UsageQuery {
    pub work_dir: String,
    pub days: u32,
    #[serde(default)]
    pub start: Option<String>,
    #[serde(default)]
    pub end: Option<String>,
    pub name_query: String,
    pub include_subdirs: bool,
    #[serde(default = "default_group_by")]
    pub group_by: String,
}

fn default_group_by() -> String {
    "both".to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UsageGroup {
    pub work_dir: String,
    pub job_name: String,
    pub job_count: usize,
    pub gpu_alloc_total: u64,
    pub gpu_hours: f64,
    pub peak_gpu: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UsageStats {
    pub work_dir: String,
    pub name_query: String,
    pub days: u32,
    pub range_mode: String,
    pub range_start: String,
    pub range_end: String,
    pub group_by: String,
    pub job_count: usize,
    pub gpu_alloc_total: u64,
    pub gpu_hours: f64,
    pub peak_gpu: u32,
    pub groups: Vec<UsageGroup>,
}

#[derive(Clone, Debug)]
struct UsageRecord {
    work_dir: String,
    job_name: String,
    gpus: u32,
    elapsed_seconds: f64,
    start: Option<NaiveDateTime>,
    end: Option<NaiveDateTime>,
}

#[derive(Clone, Debug)]
struct UsageRange {
    mode: String,
    start: NaiveDateTime,
    end: NaiveDateTime,
}

pub fn parse_elapsed_seconds(value: &str) -> Option<f64> {
    let text = value.trim();
    if text.is_empty() || matches!(text, "Unknown" | "None" | "N/A") {
        return None;
    }
    let (days, rest) = if let Some((days, rest)) = text.split_once('-') {
        (days.parse::<f64>().ok()?, rest)
    } else {
        (0.0, text)
    };
    let parts: Vec<&str> = rest.split(':').collect();
    if parts.len() != 3 {
        return None;
    }
    let hours = parts[0].parse::<f64>().ok()?;
    let minutes = parts[1].parse::<f64>().ok()?;
    let seconds = parts[2].parse::<f64>().ok()?;
    Some(days * 86400.0 + hours * 3600.0 + minutes * 60.0 + seconds)
}

fn parse_slurm_time(value: &str) -> Option<NaiveDateTime> {
    let text = value.trim();
    if text.is_empty() || matches!(text, "Unknown" | "None" | "N/A" | "(null)") {
        return None;
    }
    NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S").ok()
}

fn parse_custom_time(value: &str) -> Option<NaiveDateTime> {
    let text = value.trim();
    for format in [
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(parsed) = NaiveDateTime::parse_from_str(text, format) {
            return Some(parsed);
        }
    }
    None
}

fn resolve_usage_range(query: &UsageQuery, now: NaiveDateTime) -> Result<UsageRange, String> {
    let start_text = query.start.as_deref().map(str::trim).unwrap_or("");
    let end_text = query.end.as_deref().map(str::trim).unwrap_or("");
    if !start_text.is_empty() || !end_text.is_empty() {
        if start_text.is_empty() || end_text.is_empty() {
            return Err("自定义时间范围需要同时填写开始时间和结束时间。".to_string());
        }
        let start = parse_custom_time(start_text).ok_or_else(|| {
            "开始时间格式无效，请使用精确到秒的时间，例如 2026-12-27 10:00:00。".to_string()
        })?;
        let end = parse_custom_time(end_text).ok_or_else(|| {
            "结束时间格式无效，请使用精确到秒的时间，例如 2026-12-27 12:00:00。".to_string()
        })?;
        if end <= start {
            return Err("结束时间必须晚于开始时间。".to_string());
        }
        if end - start > Duration::days(90) {
            return Err("统计时间范围不能超过 90 天。".to_string());
        }
        return Ok(UsageRange {
            mode: "custom".to_string(),
            start,
            end,
        });
    }
    if query.days < 1 || query.days > 90 {
        return Err("统计时间范围必须在 1 到 90 天之间。".to_string());
    }
    Ok(UsageRange {
        mode: "quick".to_string(),
        start: now - Duration::days(query.days as i64),
        end: now,
    })
}

fn clip_records_to_range(
    records: &mut Vec<UsageRecord>,
    range_start: NaiveDateTime,
    range_end: NaiveDateTime,
    now: NaiveDateTime,
) {
    records.retain_mut(|record| {
        let Some(start) = record.start else {
            return false;
        };
        let raw_end = record.end.unwrap_or(now);
        let effective_start = start.max(range_start);
        let effective_end = raw_end.min(range_end);
        if effective_end <= effective_start {
            return false;
        }
        record.start = Some(effective_start);
        record.end = Some(effective_end);
        record.elapsed_seconds =
            (effective_end - effective_start).num_milliseconds() as f64 / 1000.0;
        true
    });
}

fn normalize_dir(value: &str) -> String {
    let trimmed = value.trim();
    if trimmed == "/" {
        return "/".to_string();
    }
    trimmed.trim_end_matches('/').to_string()
}

fn is_pending_like(state: &str) -> bool {
    matches!(
        slurm::base_state(state).as_str(),
        "PENDING" | "REQUEUED" | "REQUEUE_HOLD" | "REQUEUE_FED"
    )
}

fn parse_usage_records(text: &str, query: &UsageQuery) -> Vec<UsageRecord> {
    let lines: Vec<&str> = text.lines().filter(|line| !line.trim().is_empty()).collect();
    let Some(header_index) = lines.iter().position(|line| line.starts_with("JobID|JobName|State|")) else {
        return Vec::new();
    };
    let wanted_dir = normalize_dir(&query.work_dir);
    let name_query = query.name_query.trim().to_lowercase();
    let mut records = Vec::new();

    for line in lines.iter().skip(header_index + 1) {
        let parts: Vec<&str> = line.splitn(11, '|').collect();
        if parts.len() < 11 {
            continue;
        }
        let job_id = parts[0].trim();
        let job_name = parts[1].trim();
        let state = parts[2].trim();
        let work_dir = normalize_dir(parts[3]);
        let alloc_tres = parts[4];
        let elapsed = parts[5];
        let start_text = parts[6];
        let end_text = parts[7];

        if job_id.is_empty() || job_name.is_empty() || is_pending_like(state) {
            continue;
        }
        let gpus = slurm::gpu_count_from_alloc_tres(alloc_tres);
        if gpus == 0 {
            continue;
        }
        if !name_query.is_empty() && !job_name.to_lowercase().contains(&name_query) {
            continue;
        }
        let dir_matches = wanted_dir.is_empty()
            || work_dir == wanted_dir
            || (query.include_subdirs
                && work_dir.starts_with(&(format!("{wanted_dir}/"))));
        if !dir_matches {
            continue;
        }

        let elapsed_seconds = parse_elapsed_seconds(elapsed).unwrap_or(0.0);
        let start = parse_slurm_time(start_text);
        let mut end = parse_slurm_time(end_text);
        if end.is_none()
            && slurm::state_rank(state) != 0
            && start.is_some()
            && elapsed_seconds > 0.0
        {
            end = start.map(|value| {
                value + Duration::milliseconds((elapsed_seconds * 1000.0) as i64)
            });
        }

        records.push(UsageRecord {
            work_dir: work_dir.clone(),
            job_name: job_name.to_string(),
            gpus,
            elapsed_seconds,
            start,
            end,
        });
    }
    records
}

fn peak_gpu(records: &[UsageRecord], now: NaiveDateTime) -> u32 {
    let mut events: Vec<(NaiveDateTime, i64)> = Vec::new();
    for record in records {
        let Some(start) = record.start else {
            continue;
        };
        let end = record.end.unwrap_or(now);
        if end <= start {
            continue;
        }
        events.push((start, record.gpus as i64));
        events.push((end, -(record.gpus as i64)));
    }
    events.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let mut current = 0i64;
    let mut peak = 0i64;
    for (_, delta) in events {
        current += delta;
        if current > peak {
            peak = current;
        }
    }
    peak.max(0) as u32
}

fn aggregate_usage(
    records: Vec<UsageRecord>,
    query: &UsageQuery,
    range: &UsageRange,
    now: NaiveDateTime,
) -> UsageStats {
    let job_count = records.len();
    let gpu_alloc_total: u64 = records.iter().map(|record| record.gpus as u64).sum();
    let gpu_hours: f64 = records
        .iter()
        .map(|record| record.gpus as f64 * record.elapsed_seconds / 3600.0)
        .sum();
    let peak = peak_gpu(&records, now);

    let mode = query.group_by.as_str();
    let mut grouped: BTreeMap<(String, String), Vec<UsageRecord>> = BTreeMap::new();
    for record in &records {
        let key = match mode {
            "work_dir" => (record.work_dir.clone(), String::new()),
            "name" => (String::new(), record.job_name.clone()),
            _ => (record.work_dir.clone(), record.job_name.clone()),
        };
        grouped.entry(key).or_default().push(record.clone());
    }

    let mut groups: Vec<UsageGroup> = grouped
        .into_iter()
        .map(|((work_dir, job_name), items)| {
            let gpu_alloc_total: u64 = items.iter().map(|record| record.gpus as u64).sum();
            let gpu_hours: f64 = items
                .iter()
                .map(|record| record.gpus as f64 * record.elapsed_seconds / 3600.0)
                .sum();
            let peak_gpu = peak_gpu(&items, now);
            UsageGroup {
                work_dir,
                job_name,
                job_count: items.len(),
                gpu_alloc_total,
                gpu_hours,
                peak_gpu,
            }
        })
        .collect();
    groups.sort_by(|a, b| {
        b.gpu_hours
            .partial_cmp(&a.gpu_hours)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| b.gpu_alloc_total.cmp(&a.gpu_alloc_total))
            .then_with(|| a.work_dir.cmp(&b.work_dir))
            .then_with(|| a.job_name.cmp(&b.job_name))
    });

    UsageStats {
        work_dir: normalize_dir(&query.work_dir),
        name_query: query.name_query.clone(),
        days: query.days,
        range_mode: range.mode.clone(),
        range_start: range.start.format("%Y-%m-%d %H:%M:%S").to_string(),
        range_end: range.end.format("%Y-%m-%d %H:%M:%S").to_string(),
        group_by: mode.to_string(),
        job_count,
        gpu_alloc_total,
        gpu_hours,
        peak_gpu: peak,
        groups,
    }
}

fn normalize_query(query: UsageQuery) -> Result<UsageQuery, String> {
    let mut normalized = query;
    normalized.group_by = match normalized.group_by.trim().to_lowercase().as_str() {
        "work_dir" | "workdir" | "dir" => "work_dir",
        "name" | "prefix" | "job" => "name",
        _ => "both",
    }
    .to_string();
    normalized.name_query = normalized.name_query.trim().to_string();
    if normalized.group_by == "work_dir" {
        // 只按工作目录划分时，不使用任务名搜索。
        normalized.name_query.clear();
    }
    if normalized.group_by == "name" {
        // 只按任务名划分时，不使用工作目录。
        normalized.work_dir.clear();
    } else {
        let work_dir = normalize_dir(&normalized.work_dir);
        if work_dir.is_empty() || !work_dir.starts_with('/') {
            return Err("工作目录必须是绝对路径，例如 /share/home/tjfbb/...".to_string());
        }
        normalized.work_dir = work_dir;
    }
    Ok(normalized)
}

pub fn fetch_usage_stats(settings: &Settings, query: UsageQuery) -> Result<UsageStats, String> {
    let normalized = normalize_query(query)?;

    let now = Local::now().naive_local();
    let range = resolve_usage_range(&normalized, now)?;
    let remote = if range.mode == "custom" {
        format!(
            "sacct -u {} -S {} -X -P -o JobID,JobName,State,WorkDir,AllocTRES,Elapsed,Start,End,NodeList,Partition,ExitCode\n",
            slurm::shell_quote(&settings.user),
            range.start.format("%Y-%m-%dT%H:%M:%S")
        )
    } else {
        format!(
            "sacct -u {} -S now-{}days -X -P -o JobID,JobName,State,WorkDir,AllocTRES,Elapsed,Start,End,NodeList,Partition,ExitCode\n",
            slurm::shell_quote(&settings.user),
            normalized.days
        )
    };
    let text = slurm::run_ssh(settings, &remote)?;
    let mut records = parse_usage_records(&text, &normalized);
    clip_records_to_range(&mut records, range.start, range.end, now);
    Ok(aggregate_usage(records, &normalized, &range, now))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(
        work_dir: &str,
        name: &str,
        gpus: u32,
        hours: f64,
        start: &str,
        end: &str,
    ) -> UsageRecord {
        UsageRecord {
            work_dir: work_dir.to_string(),
            job_name: name.to_string(),
            gpus,
            elapsed_seconds: hours * 3600.0,
            start: parse_slurm_time(start),
            end: parse_slurm_time(end),
        }
    }

    #[test]
    fn parses_slurm_elapsed() {
        assert_eq!(parse_elapsed_seconds("01:30:00"), Some(5400.0));
        assert_eq!(parse_elapsed_seconds("2-03:04:05"), Some(183845.0));
    }

    #[test]
    fn aggregates_gpu_count_hours_peak_and_prefixes() {
        let query = UsageQuery {
            work_dir: "/share/work".to_string(),
            days: 7,
            start: None,
            end: None,
            name_query: String::new(),
            include_subdirs: true,
            group_by: "name".to_string(),
        };
        let records = vec![
            record("/share/work/a", "tyson-rd-a", 2, 1.0, "2026-12-27T10:00:00", "2026-12-27T11:00:00"),
            record("/share/work/a", "tyson-rd-a", 1, 1.0, "2026-12-27T10:30:00", "2026-12-27T11:30:00"),
            record("/share/work/b", "tyson-rd-b", 4, 2.0, "2026-12-27T11:00:00", "2026-12-27T13:00:00"),
        ];
        let now = NaiveDateTime::parse_from_str("2026-12-27T14:00:00", "%Y-%m-%dT%H:%M:%S").unwrap();
        let range = resolve_usage_range(&query, now).unwrap();
        let stats = aggregate_usage(records, &query, &range, now);
        assert_eq!(stats.job_count, 3);
        assert_eq!(stats.gpu_alloc_total, 7);
        assert!((stats.gpu_hours - 11.0).abs() < 1e-9);
        assert_eq!(stats.peak_gpu, 5);
        assert_eq!(stats.groups.len(), 2);
        assert_eq!(stats.groups[0].job_name, "tyson-rd-b");
        assert_eq!(stats.groups[0].gpu_hours, 8.0);
        assert_eq!(stats.groups[1].job_name, "tyson-rd-a");
        assert_eq!(stats.groups[1].gpu_alloc_total, 3);
        assert_eq!(stats.groups[1].peak_gpu, 3);
    }

    #[test]
    fn supports_work_dir_and_combined_grouping() {
        let make_query = |group_by: &str| UsageQuery {
            work_dir: "/share/work".to_string(),
            days: 7,
            start: None,
            end: None,
            name_query: String::new(),
            include_subdirs: true,
            group_by: group_by.to_string(),
        };
        let records = vec![
            record("/share/work/a", "tyson-rd-a", 1, 1.0, "2026-12-27T10:00:00", "2026-12-27T11:00:00"),
            record("/share/work/a", "tyson-rd-b", 1, 2.0, "2026-12-27T11:00:00", "2026-12-27T13:00:00"),
            record("/share/work/b", "tyson-rd-a", 2, 1.0, "2026-12-27T12:00:00", "2026-12-27T13:00:00"),
        ];
        let now = NaiveDateTime::parse_from_str("2026-12-27T14:00:00", "%Y-%m-%dT%H:%M:%S").unwrap();
        let range = resolve_usage_range(&make_query("work_dir"), now).unwrap();

        let by_dir = aggregate_usage(records.clone(), &make_query("work_dir"), &range, now);
        assert_eq!(by_dir.group_by, "work_dir");
        assert_eq!(by_dir.groups.len(), 2);
        let group_a = by_dir.groups.iter().find(|group| group.work_dir == "/share/work/a").unwrap();
        assert_eq!(group_a.job_count, 2);
        assert_eq!(group_a.job_name, "");
        assert_eq!(group_a.gpu_alloc_total, 2);
        assert!((group_a.gpu_hours - 3.0).abs() < 1e-9);
        assert_eq!(group_a.peak_gpu, 1);

        let both = aggregate_usage(records, &make_query("both"), &range, now);
        assert_eq!(both.group_by, "both");
        assert_eq!(both.groups.len(), 3);
        assert!(both
            .groups
            .iter()
            .any(|group| group.work_dir == "/share/work/a" && group.job_name == "tyson-rd-a"));
        assert!(both
            .groups
            .iter()
            .any(|group| group.work_dir == "/share/work/b" && group.job_name == "tyson-rd-a"));
    }

    #[test]
    fn supports_custom_time_range_with_second_precision() {
        assert_eq!(
            parse_custom_time("2026-12-27T10:00:05"),
            parse_slurm_time("2026-12-27T10:00:05")
        );
        assert!(parse_custom_time("2026-12-27T10:00").is_some());
        assert!(parse_custom_time("not-a-time").is_none());

        let query = UsageQuery {
            work_dir: "/share/work".to_string(),
            days: 7,
            start: Some("2026-12-27T10:00:00".to_string()),
            end: Some("2026-12-27T12:00:00".to_string()),
            name_query: String::new(),
            include_subdirs: true,
            group_by: "name".to_string(),
        };
        let now = NaiveDateTime::parse_from_str("2026-12-27T14:00:00", "%Y-%m-%dT%H:%M:%S").unwrap();
        let range = resolve_usage_range(&query, now).unwrap();
        assert_eq!(range.mode, "custom");

        let mut records = vec![
            record("/share/work/a", "tyson-rd-a", 2, 1.0, "2026-12-27T08:00:00", "2026-12-27T09:00:00"),
            record("/share/work/a", "tyson-rd-a", 2, 3.0, "2026-12-27T09:00:00", "2026-12-27T12:00:00"),
            record("/share/work/a", "tyson-rd-a", 1, 4.0, "2026-12-27T10:30:00", "2026-12-27T14:30:00"),
            record("/share/work/a", "tyson-rd-a", 4, 2.0, "2026-12-27T11:00:00", "2026-12-27T13:00:00"),
        ];
        clip_records_to_range(&mut records, range.start, range.end, now);
        assert_eq!(records.len(), 3);

        let stats = aggregate_usage(records, &query, &range, now);
        assert_eq!(stats.range_mode, "custom");
        assert_eq!(stats.range_start, "2026-12-27 10:00:00");
        assert_eq!(stats.range_end, "2026-12-27 12:00:00");
        assert_eq!(stats.job_count, 3);
        assert_eq!(stats.gpu_alloc_total, 7);
        assert!((stats.gpu_hours - 9.5).abs() < 1e-9);
        assert_eq!(stats.peak_gpu, 7);

        let invalid = UsageQuery {
            start: Some("2026-12-27T12:00:00".to_string()),
            end: Some("2026-12-27T10:00:00".to_string()),
            ..query
        };
        assert!(resolve_usage_range(&invalid, now).is_err());
    }

    #[test]
    fn normalize_query_scopes_fields_by_grouping_mode() {
        let make = |group_by: &str, work_dir: &str, name_query: &str| UsageQuery {
            work_dir: work_dir.to_string(),
            days: 7,
            start: None,
            end: None,
            name_query: name_query.to_string(),
            include_subdirs: true,
            group_by: group_by.to_string(),
        };

        let by_name = normalize_query(make("name", "/should/be/ignored", "tyson")).unwrap();
        assert_eq!(by_name.group_by, "name");
        assert_eq!(by_name.work_dir, "");
        assert_eq!(by_name.name_query, "tyson");
        assert!(normalize_query(make("name", "", "")).is_ok());

        let by_dir = normalize_query(make("work_dir", "/share/work/", "tyson")).unwrap();
        assert_eq!(by_dir.group_by, "work_dir");
        assert_eq!(by_dir.work_dir, "/share/work");
        assert_eq!(by_dir.name_query, "");

        let both = normalize_query(make("both", "/share/work", " tyson ")).unwrap();
        assert_eq!(both.work_dir, "/share/work");
        assert_eq!(both.name_query, "tyson");

        assert!(normalize_query(make("both", "", "tyson")).is_err());
        assert!(normalize_query(make("work_dir", "relative/path", "")).is_err());
    }

    #[test]
    fn name_grouping_uses_full_job_name_across_work_dirs() {
        let query = UsageQuery {
            work_dir: String::new(),
            days: 7,
            start: None,
            end: None,
            name_query: "tyson".to_string(),
            include_subdirs: true,
            group_by: "name".to_string(),
        };
        let records = vec![
            record("/share/work/a", "tyson-rd-q1utility-online", 1, 1.0, "2026-12-27T10:00:00", "2026-12-27T11:00:00"),
            record("/share/work/b", "tyson-rd-q1utility-online", 1, 2.0, "2026-12-27T10:30:00", "2026-12-27T12:30:00"),
            record("/share/work/b", "tyson-rd-q1utility-offline", 2, 1.0, "2026-12-27T12:00:00", "2026-12-27T13:00:00"),
        ];
        let now = NaiveDateTime::parse_from_str("2026-12-27T14:00:00", "%Y-%m-%dT%H:%M:%S").unwrap();
        let range = resolve_usage_range(&query, now).unwrap();
        let stats = aggregate_usage(records, &query, &range, now);
        assert_eq!(stats.work_dir, "");
        assert_eq!(stats.name_query, "tyson");
        assert_eq!(stats.groups.len(), 2);
        let online = stats
            .groups
            .iter()
            .find(|group| group.job_name == "tyson-rd-q1utility-online")
            .unwrap();
        assert_eq!(online.work_dir, "");
        assert_eq!(online.job_count, 2);
        assert_eq!(online.gpu_alloc_total, 2);
        assert!((online.gpu_hours - 3.0).abs() < 1e-9);
        assert_eq!(online.peak_gpu, 2);
        assert!(stats
            .groups
            .iter()
            .any(|group| group.job_name == "tyson-rd-q1utility-offline"));
    }

    #[test]
    fn name_query_matches_substring_case_insensitively() {
        let query = UsageQuery {
            work_dir: String::new(),
            days: 7,
            start: None,
            end: None,
            name_query: "Q1UTILITY".to_string(),
            include_subdirs: false,
            group_by: "name".to_string(),
        };
        let text = "JobID|JobName|State|WorkDir|AllocTRES|Elapsed|Start|End|NodeList|Partition|ExitCode\n\
1|tyson-rd-q1utility-online|COMPLETED|/share/a|billing=1,cpu=1,gres/gpu:l40=1,gres/gpu=1|01:00:00|2026-12-27T10:00:00|2026-12-27T11:00:00|gpu4038|L40-fbb|0:0\n\
2|tyson-rd-other|COMPLETED|/share/a|billing=1,cpu=1,gres/gpu:l40=1,gres/gpu=1|01:00:00|2026-12-27T10:00:00|2026-12-27T11:00:00|gpu4038|L40-fbb|0:0\n\
3|q1utility-tail|COMPLETED|/share/b|billing=1,cpu=1,gres/gpu:l40=1,gres/gpu=1|01:00:00|2026-12-27T10:00:00|2026-12-27T11:00:00|gpu4038|L40-fbb|0:0\n";
        let records = parse_usage_records(text, &query);
        assert_eq!(records.len(), 2);
        assert!(records
            .iter()
            .all(|record| record.job_name.to_lowercase().contains("q1utility")));
        assert!(records.iter().any(|record| record.job_name == "q1utility-tail"));
    }
}

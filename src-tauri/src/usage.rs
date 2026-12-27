use crate::config::Settings;
use crate::slurm;
use chrono::{Duration, Local, NaiveDateTime};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Deserialize)]
pub struct UsageQuery {
    pub work_dir: String,
    pub days: u32,
    #[serde(default)]
    pub start: Option<String>,
    #[serde(default)]
    pub end: Option<String>,
    pub name_prefix: String,
    pub group_prefix_segments: u32,
    pub include_subdirs: bool,
    #[serde(default = "default_group_by")]
    pub group_by: String,
}

fn default_group_by() -> String {
    "both".to_string()
}

#[derive(Clone, Debug, Serialize)]
pub struct UsageGroup {
    pub work_dir: String,
    pub prefix: String,
    pub job_count: usize,
    pub gpu_alloc_total: u64,
    pub gpu_hours: f64,
    pub peak_gpu: u32,
}

#[derive(Clone, Debug, Serialize)]
pub struct UsageStats {
    pub work_dir: String,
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

pub fn job_prefix(name: &str, segments: u32) -> String {
    let parts: Vec<&str> = name.split('-').filter(|part| !part.is_empty()).collect();
    if parts.is_empty() {
        return name.to_string();
    }
    let take = (segments.max(1) as usize).min(parts.len());
    parts[..take].join("-")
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
    let prefix_lower = query.name_prefix.trim().to_lowercase();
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
        if !prefix_lower.is_empty() && !job_name.to_lowercase().starts_with(&prefix_lower) {
            continue;
        }
        let dir_matches = work_dir == wanted_dir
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
        let prefix = job_prefix(&record.job_name, query.group_prefix_segments);
        let key = match mode {
            "work_dir" => (record.work_dir.clone(), String::new()),
            "name" => (String::new(), prefix),
            _ => (record.work_dir.clone(), prefix),
        };
        grouped.entry(key).or_default().push(record.clone());
    }

    let mut groups: Vec<UsageGroup> = grouped
        .into_iter()
        .map(|((work_dir, prefix), items)| {
            let gpu_alloc_total: u64 = items.iter().map(|record| record.gpus as u64).sum();
            let gpu_hours: f64 = items
                .iter()
                .map(|record| record.gpus as f64 * record.elapsed_seconds / 3600.0)
                .sum();
            let peak_gpu = peak_gpu(&items, now);
            UsageGroup {
                work_dir,
                prefix,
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
            .then_with(|| a.prefix.cmp(&b.prefix))
    });

    UsageStats {
        work_dir: normalize_dir(&query.work_dir),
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

pub fn fetch_usage_stats(settings: &Settings, query: UsageQuery) -> Result<UsageStats, String> {
    let work_dir = normalize_dir(&query.work_dir);
    if work_dir.is_empty() || !work_dir.starts_with('/') {
        return Err("工作目录必须是绝对路径，例如 /share/home/tjfbb/...".to_string());
    }
    let mut normalized = query;
    normalized.work_dir = work_dir;
    normalized.name_prefix = normalized.name_prefix.trim().to_string();
    normalized.group_prefix_segments = normalized.group_prefix_segments.clamp(1, 8);
    normalized.group_by = match normalized.group_by.trim().to_lowercase().as_str() {
        "work_dir" | "workdir" | "dir" => "work_dir",
        "name" | "prefix" | "job" => "name",
        _ => "both",
    }
    .to_string();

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
    fn parses_slurm_elapsed_and_prefix() {
        assert_eq!(parse_elapsed_seconds("01:30:00"), Some(5400.0));
        assert_eq!(parse_elapsed_seconds("2-03:04:05"), Some(183845.0));
        assert_eq!(job_prefix("tyson-rd-q1utility-online", 3), "tyson-rd-q1utility");
        assert_eq!(job_prefix("tyson-rd-q1utility-online", 2), "tyson-rd");
        assert_eq!(job_prefix("single", 3), "single");
    }

    #[test]
    fn aggregates_gpu_count_hours_peak_and_prefixes() {
        let query = UsageQuery {
            work_dir: "/share/work".to_string(),
            days: 7,
            start: None,
            end: None,
            name_prefix: String::new(),
            group_prefix_segments: 3,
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
        assert_eq!(stats.groups[0].prefix, "tyson-rd-b");
        assert_eq!(stats.groups[0].gpu_hours, 8.0);
        assert_eq!(stats.groups[1].prefix, "tyson-rd-a");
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
            name_prefix: String::new(),
            group_prefix_segments: 3,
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
        assert_eq!(group_a.prefix, "");
        assert_eq!(group_a.gpu_alloc_total, 2);
        assert!((group_a.gpu_hours - 3.0).abs() < 1e-9);
        assert_eq!(group_a.peak_gpu, 1);

        let both = aggregate_usage(records, &make_query("both"), &range, now);
        assert_eq!(both.group_by, "both");
        assert_eq!(both.groups.len(), 3);
        assert!(both
            .groups
            .iter()
            .any(|group| group.work_dir == "/share/work/a" && group.prefix == "tyson-rd-a"));
        assert!(both
            .groups
            .iter()
            .any(|group| group.work_dir == "/share/work/b" && group.prefix == "tyson-rd-a"));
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
            name_prefix: String::new(),
            group_prefix_segments: 3,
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
}

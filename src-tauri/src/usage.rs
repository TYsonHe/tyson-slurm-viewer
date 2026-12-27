use crate::config::Settings;
use crate::slurm;
use chrono::{Duration, Local, NaiveDateTime};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Deserialize)]
pub struct UsageQuery {
    pub work_dir: String,
    pub days: u32,
    pub name_prefix: String,
    pub group_prefix_segments: u32,
    pub include_subdirs: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct UsageGroup {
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
    pub job_count: usize,
    pub gpu_alloc_total: u64,
    pub gpu_hours: f64,
    pub peak_gpu: u32,
    pub groups: Vec<UsageGroup>,
}

#[derive(Clone, Debug)]
struct UsageRecord {
    job_name: String,
    gpus: u32,
    elapsed_seconds: f64,
    start: Option<NaiveDateTime>,
    end: Option<NaiveDateTime>,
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
    now: NaiveDateTime,
) -> UsageStats {
    let job_count = records.len();
    let gpu_alloc_total: u64 = records.iter().map(|record| record.gpus as u64).sum();
    let gpu_hours: f64 = records
        .iter()
        .map(|record| record.gpus as f64 * record.elapsed_seconds / 3600.0)
        .sum();
    let peak = peak_gpu(&records, now);

    let mut grouped: BTreeMap<String, Vec<UsageRecord>> = BTreeMap::new();
    for record in &records {
        let prefix = job_prefix(&record.job_name, query.group_prefix_segments);
        grouped.entry(prefix).or_default().push(record.clone());
    }

    let mut groups: Vec<UsageGroup> = grouped
        .into_iter()
        .map(|(prefix, items)| {
            let gpu_alloc_total: u64 = items.iter().map(|record| record.gpus as u64).sum();
            let gpu_hours: f64 = items
                .iter()
                .map(|record| record.gpus as f64 * record.elapsed_seconds / 3600.0)
                .sum();
            let peak_gpu = peak_gpu(&items, now);
            UsageGroup {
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
            .then_with(|| a.prefix.cmp(&b.prefix))
    });

    UsageStats {
        work_dir: normalize_dir(&query.work_dir),
        days: query.days,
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
    if query.days < 1 || query.days > 90 {
        return Err("统计时间范围必须在 1 到 90 天之间。".to_string());
    }
    let mut normalized = query;
    normalized.work_dir = work_dir;
    normalized.name_prefix = normalized.name_prefix.trim().to_string();
    normalized.group_prefix_segments = normalized.group_prefix_segments.clamp(1, 8);

    let remote = format!(
        "sacct -u {} -S now-{}days -X -P -o JobID,JobName,State,WorkDir,AllocTRES,Elapsed,Start,End,NodeList,Partition,ExitCode\n",
        slurm::shell_quote(&settings.user),
        normalized.days
    );
    let text = slurm::run_ssh(settings, &remote)?;
    let records = parse_usage_records(&text, &normalized);
    Ok(aggregate_usage(records, &normalized, Local::now().naive_local()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(
        _id: &str,
        name: &str,
        gpus: u32,
        hours: f64,
        start: &str,
        end: &str,
    ) -> UsageRecord {
        UsageRecord {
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
            name_prefix: String::new(),
            group_prefix_segments: 3,
            include_subdirs: true,
        };
        let records = vec![
            record("1", "tyson-rd-a", 2, 1.0, "2026-12-27T10:00:00", "2026-12-27T11:00:00"),
            record("2", "tyson-rd-a", 1, 1.0, "2026-12-27T10:30:00", "2026-12-27T11:30:00"),
            record("3", "tyson-rd-b", 4, 2.0, "2026-12-27T11:00:00", "2026-12-27T13:00:00"),
        ];
        let now = NaiveDateTime::parse_from_str("2026-12-27T14:00:00", "%Y-%m-%dT%H:%M:%S").unwrap();
        let stats = aggregate_usage(records, &query, now);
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
}

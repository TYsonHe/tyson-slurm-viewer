use crate::config::Settings;
use chrono::Local;
use serde::Serialize;
use std::collections::BTreeMap;
use std::process::Command;
use std::sync::{Mutex, OnceLock};

#[cfg(windows)]
use std::os::windows::process::CommandExt;

static SSH_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum HistoryRange {
    ActiveOnly,
    Hours24,
    Days7,
}

impl HistoryRange {
    fn sacct_start(self) -> Option<&'static str> {
        match self {
            Self::ActiveOnly => None,
            Self::Hours24 => Some("now-1days"),
            Self::Days7 => Some("now-7days"),
        }
    }

    pub fn from_key(key: &str) -> Self {
        match key {
            "active" => Self::ActiveOnly,
            "7d" => Self::Days7,
            _ => Self::Hours24,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum JobSource {
    Queue,
    History,
}

#[derive(Clone, Debug, Serialize)]
pub struct NodeInfo {
    pub name: String,
    pub state: String,
    pub cpu_alloc: u32,
    pub cpu_total: u32,
    pub gpu_alloc: u32,
    pub gpu_total: u32,
    pub mem_alloc: Option<u64>,
    pub mem_total: Option<u64>,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct JobRow {
    pub id: String,
    pub name: String,
    pub user: String,
    pub state: String,
    pub partition: String,
    pub nodes: String,
    pub gpus: u32,
    pub cpus: u32,
    pub elapsed: String,
    pub time_limit: String,
    pub start: String,
    pub end: String,
    pub reason: String,
    pub priority: String,
    pub exit_code: String,
    pub work_dir: String,
    pub submit_line: String,
    pub source: JobSource,
}

impl JobRow {
    pub fn state_base(&self) -> String {
        base_state(&self.state)
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct Snapshot {
    pub nodes: Vec<NodeInfo>,
    pub jobs: Vec<JobRow>,
    pub fetched_at: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct ClusterNode {
    pub name: String,
    pub partition: String,
    pub state: String,
    pub gres: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct JobDetails {
    pub job_id: String,
    pub raw: String,
    pub fields: BTreeMap<String, String>,
    pub stdout_path: String,
    pub stderr_path: String,
    pub stdin_path: String,
    pub work_dir: String,
    pub command: String,
    pub from_sacct: bool,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct JobBundle {
    pub details: JobDetails,
    pub stdout_log: Option<String>,
    pub stderr_log: Option<String>,
    pub log_errors: Vec<String>,
    pub candidates: Vec<String>,
    pub resolved_stdout_path: String,
    pub resolved_stderr_path: String,
}

pub fn base_state(state: &str) -> String {
    let trimmed = state.trim().trim_end_matches('+');
    trimmed
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_uppercase()
}

pub fn is_terminal_state(state: &str) -> bool {
    matches!(
        base_state(state).as_str(),
        "COMPLETED"
            | "FAILED"
            | "CANCELLED"
            | "TIMEOUT"
            | "OUT_OF_MEMORY"
            | "NODE_FAIL"
            | "PREEMPTED"
            | "BOOT_FAIL"
            | "DEADLINE"
            | "REVOKED"
            | "SPECIAL_EXIT"
    )
}

fn is_running_state(state: &str) -> bool {
    matches!(
        base_state(state).as_str(),
        "RUNNING"
            | "COMPLETING"
            | "CONFIGURING"
            | "STAGE_OUT"
            | "SIGNALING"
            | "SUSPENDED"
            | "RESIZING"
            | "STOPPED"
    )
}

pub fn state_rank(state: &str) -> u8 {
    if is_running_state(state) {
        0
    } else if base_state(state) == "PENDING" {
        1
    } else if is_terminal_state(state) {
        3
    } else {
        2
    }
}

pub fn validate_node_name(node: &str) -> bool {
    !node.is_empty()
        && node
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

pub fn validate_job_id(job_id: &str) -> bool {
    !job_id.is_empty() && job_id.chars().all(|c| c.is_ascii_digit() || c == '_')
}

pub fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[allow(dead_code)]
fn expand_host_token(token: &str) -> Vec<String> {
    if let (Some(left), Some(right)) = (token.find('['), token.find(']')) {
        if left < right {
            let prefix = &token[..left];
            let suffix = &token[right + 1..];
            let inner = &token[left + 1..right];
            if let Some((first, last)) = inner.split_once('-') {
                if let (Ok(first), Ok(last)) = (first.parse::<u32>(), last.parse::<u32>()) {
                    if first <= last && last - first <= 256 {
                        return (first..=last)
                            .map(|n| format!("{prefix}{n}{suffix}"))
                            .collect();
                    }
                }
            }
        }
    }
    vec![token.to_string()]
}

#[allow(dead_code)]
pub fn node_list_contains(node_list: &str, target: &str) -> bool {
    if node_list.trim().is_empty() {
        return false;
    }
    node_list
        .split(',')
        .flat_map(expand_host_token)
        .any(|node| node == target)
}

fn parse_kv(text: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for token in text.split_whitespace() {
        if let Some((key, value)) = token.split_once('=') {
            if !key.is_empty() {
                map.insert(key.to_string(), value.to_string());
            }
        }
    }
    map
}

fn parse_tres(text: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for part in text.split(',') {
        if let Some((key, value)) = part.split_once('=') {
            map.insert(key.trim().to_string(), value.trim().to_string());
        }
    }
    map
}

fn gpu_count_from_tres_map(map: &BTreeMap<String, String>) -> u32 {
    for key in ["gres/gpu:l40", "gres/gpu:a800", "gres/gpu"] {
        if let Some(value) = map.get(key) {
            if key == "gres/gpu" && map.keys().any(|k| k.starts_with("gres/gpu:")) {
                continue;
            }
            if let Ok(count) = value.parse::<u32>() {
                return count;
            }
        }
    }
    for (key, value) in map {
        if key.starts_with("gres/gpu") {
            if let Ok(count) = value.parse::<u32>() {
                return count;
            }
        }
    }
    0
}

pub fn gpu_count_from_alloc_tres(text: &str) -> u32 {
    gpu_count_from_tres_map(&parse_tres(text))
}

fn gpu_count_from_queue_tres(text: &str) -> u32 {
    for part in text.split(',') {
        if part.contains("gpu") {
            if let Some(last) = part.rsplit(':').next() {
                if let Ok(count) = last.parse::<u32>() {
                    return count;
                }
            }
        }
    }
    0
}

pub fn parse_squeue(text: &str) -> Vec<JobRow> {
    let mut rows = Vec::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.splitn(15, '|').collect();
        if parts.len() < 15 {
            continue;
        }
        rows.push(JobRow {
            id: parts[0].trim().to_string(),
            name: parts[1].trim().to_string(),
            user: parts[2].trim().to_string(),
            state: parts[3].trim().to_string(),
            partition: parts[4].trim().to_string(),
            nodes: parts[5].trim().to_string(),
            cpus: parts[7].trim().parse::<u32>().unwrap_or(0),
            gpus: gpu_count_from_queue_tres(parts[8]),
            elapsed: parts[9].trim().to_string(),
            time_limit: parts[10].trim().to_string(),
            start: parts[11].trim().to_string(),
            end: parts[12].trim().to_string(),
            reason: parts[13].trim().to_string(),
            priority: parts[14].trim().to_string(),
            exit_code: String::new(),
            work_dir: String::new(),
            submit_line: String::new(),
            source: JobSource::Queue,
        });
    }
    rows
}

pub fn parse_sacct(text: &str) -> Vec<JobRow> {
    let lines: Vec<&str> = text.lines().filter(|line| !line.trim().is_empty()).collect();
    let Some(header_index) = lines
        .iter()
        .position(|line| line.starts_with("JobID|JobName|State|"))
    else {
        return Vec::new();
    };

    let mut rows = Vec::new();
    for line in lines.iter().skip(header_index + 1) {
        let parts: Vec<&str> = line.splitn(12, '|').collect();
        if parts.len() < 12 {
            continue;
        }
        let tres = parse_tres(parts[5]);
        let cpus = tres
            .get("cpu")
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0);
        rows.push(JobRow {
            id: parts[0].trim().to_string(),
            name: parts[1].trim().to_string(),
            user: String::new(),
            state: parts[2].trim().to_string(),
            nodes: parts[3].trim().to_string(),
            partition: parts[4].trim().to_string(),
            cpus,
            gpus: gpu_count_from_tres_map(&tres),
            elapsed: parts[6].trim().to_string(),
            exit_code: parts[7].trim().to_string(),
            start: parts[8].trim().to_string(),
            end: parts[9].trim().to_string(),
            work_dir: parts[10].trim().to_string(),
            submit_line: parts[11].trim().to_string(),
            time_limit: String::new(),
            reason: String::new(),
            priority: String::new(),
            source: JobSource::History,
        });
    }
    rows
}

fn parse_node_block(text: &str, fallback_name: &str) -> Option<NodeInfo> {
    let map = parse_kv(text);
    if map.is_empty() {
        return None;
    }
    let name = map
        .get("NodeName")
        .cloned()
        .unwrap_or_else(|| fallback_name.to_string());
    let cfg_tres = parse_tres(map.get("CfgTRES").map(String::as_str).unwrap_or(""));
    let alloc_tres = parse_tres(map.get("AllocTRES").map(String::as_str).unwrap_or(""));
    let cpu_total = map
        .get("CPUTot")
        .and_then(|v| v.parse::<u32>().ok())
        .or_else(|| cfg_tres.get("cpu").and_then(|v| v.parse::<u32>().ok()))
        .unwrap_or(0);
    let cpu_alloc = map
        .get("CPUAlloc")
        .and_then(|v| v.parse::<u32>().ok())
        .or_else(|| alloc_tres.get("cpu").and_then(|v| v.parse::<u32>().ok()))
        .unwrap_or(0);
    Some(NodeInfo {
        name,
        state: map.get("State").cloned().unwrap_or_default(),
        cpu_alloc,
        cpu_total,
        gpu_alloc: gpu_count_from_tres_map(&alloc_tres),
        gpu_total: gpu_count_from_tres_map(&cfg_tres),
        mem_alloc: map.get("AllocMem").and_then(|v| v.parse::<u64>().ok()),
        mem_total: map.get("RealMemory").and_then(|v| v.parse::<u64>().ok()),
        reason: map.get("Reason").cloned().unwrap_or_default(),
    })
}

pub fn parse_nodes(text: &str) -> Vec<NodeInfo> {
    let mut nodes = Vec::new();
    let mut current_name: Option<String> = None;
    let mut buffer = String::new();
    for line in text.lines() {
        if let Some(name) = line.strip_prefix("@@NODE_BEGIN@@") {
            current_name = Some(name.trim().to_string());
            buffer.clear();
        } else if line.trim() == "@@NODE_END@@" {
            if let Some(name) = current_name.take() {
                if let Some(node) = parse_node_block(&buffer, &name) {
                    nodes.push(node);
                }
            }
            buffer.clear();
        } else if current_name.is_some() {
            buffer.push_str(line);
            buffer.push('\n');
        }
    }
    nodes
}

fn merge_jobs(queue: Vec<JobRow>, history: Vec<JobRow>) -> Vec<JobRow> {
    let mut history_map: BTreeMap<String, JobRow> = BTreeMap::new();
    for row in history {
        history_map.insert(row.id.clone(), row);
    }
    let mut merged = history_map.clone();
    for mut row in queue {
        if let Some(old) = history_map.get(&row.id) {
            if row.exit_code.is_empty() {
                row.exit_code = old.exit_code.clone();
            }
            if row.work_dir.is_empty() {
                row.work_dir = old.work_dir.clone();
            }
            if row.submit_line.is_empty() {
                row.submit_line = old.submit_line.clone();
            }
            if row.cpus == 0 {
                row.cpus = old.cpus;
            }
            if row.gpus == 0 {
                row.gpus = old.gpus;
            }
        }
        merged.insert(row.id.clone(), row);
    }
    let mut rows: Vec<JobRow> = merged.into_values().collect();
    rows.sort_by(|a, b| {
        state_rank(&a.state)
            .cmp(&state_rank(&b.state))
            .then_with(|| b.id.cmp(&a.id))
    });
    rows
}

fn block_between<'a>(text: &'a str, begin: &str, end: &str) -> Option<&'a str> {
    let start = text.find(begin)? + begin.len();
    let after = &text[start..];
    let after = after
        .strip_prefix("\r\n")
        .or_else(|| after.strip_prefix('\n'))
        .unwrap_or(after);
    let finish = after.find(end)?;
    Some(&after[..finish])
}

fn ssh_program() -> String {
    if let Ok(windir) = std::env::var("WINDIR") {
        let path = std::path::Path::new(&windir)
            .join("System32")
            .join("OpenSSH")
            .join("ssh.exe");
        if path.exists() {
            return path.to_string_lossy().into_owned();
        }
    }
    "ssh".to_string()
}

fn hidden_command(program: &str) -> Command {
    let mut command = Command::new(program);
    #[cfg(windows)]
    command.creation_flags(0x0800_0000);
    command
}

pub fn run_ssh(settings: &Settings, remote_command: &str) -> Result<String, String> {
    let _ssh_guard = SSH_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if settings.host.trim().is_empty() || settings.user.trim().is_empty() {
        return Err("SSH 主机或用户名不能为空。".to_string());
    }
    if settings.identity.trim().is_empty() {
        return Err("SSH 私钥路径不能为空。".to_string());
    }
    let destination = format!("{}@{}", settings.user, settings.host);
    let output = hidden_command(&ssh_program())
        .args([
            "-T",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=12",
            "-o",
            "ServerAliveInterval=15",
            "-o",
            "ServerAliveCountMax=2",
            "-o",
            "ConnectionAttempts=1",
            "-o",
            "LogLevel=ERROR",
            "-p",
            &settings.port.to_string(),
            "-i",
            &settings.identity,
            &destination,
            remote_command,
        ])
        .output()
        .map_err(|e| format!("无法启动 ssh：{e}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        return Err(format!("SSH 查询失败（{}）：{}", output.status, detail));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

pub fn fetch_snapshot(settings: &Settings, range: HistoryRange) -> Result<Snapshot, String> {
    let mut remote = String::new();
    remote.push_str("printf '@@QUEUE_BEGIN@@\\n'\n");
    remote.push_str(&format!(
        "squeue -u {} -h -r -o '%i|%j|%u|%T|%P|%N|%D|%C|%b|%M|%l|%S|%E|%R|%Q' || exit 21\n",
        shell_quote(&settings.user)
    ));
    remote.push_str("printf '@@QUEUE_END@@\\n'\n");
    remote.push_str("for n in");
    for node in &settings.nodes {
        remote.push_str(&format!(" {}", shell_quote(node)));
    }
    remote.push_str(
        "; do printf '@@NODE_BEGIN@@%s\\n' \"$n\"; scontrol show node \"$n\" 2>&1; printf '@@NODE_END@@\\n'; done\n",
    );
    if let Some(start) = range.sacct_start() {
        remote.push_str("printf '@@SACCT_BEGIN@@\\n'\n");
        remote.push_str(&format!(
            "sacct -u {} -S {} -X -P -o JobID,JobName,State,NodeList,Partition,AllocTRES,Elapsed,ExitCode,Start,End,WorkDir,SubmitLine || exit 22\n",
            shell_quote(&settings.user),
            start
        ));
        remote.push_str("printf '@@SACCT_END@@\\n'\n");
    }

    let text = run_ssh(settings, &remote)?;
    let queue_text = block_between(&text, "@@QUEUE_BEGIN@@", "@@QUEUE_END@@")
        .ok_or_else(|| "squeue 输出格式异常。".to_string())?;
    let queue = parse_squeue(queue_text);
    let nodes = parse_nodes(&text);
    let history = if range.sacct_start().is_some() {
        let sacct_text = block_between(&text, "@@SACCT_BEGIN@@", "@@SACCT_END@@")
            .ok_or_else(|| "sacct 输出格式异常。".to_string())?;
        parse_sacct(sacct_text)
    } else {
        Vec::new()
    };
    let jobs = merge_jobs(queue, history);
    Ok(Snapshot {
        nodes,
        jobs,
        fetched_at: Local::now().format("%H:%M:%S").to_string(),
    })
}

pub fn fetch_available_nodes(settings: &Settings) -> Result<Vec<ClusterNode>, String> {
    let remote = "sinfo -N -h -o '%N|%P|%t|%G'";
    let text = run_ssh(settings, remote)?;
    let mut nodes: BTreeMap<String, ClusterNode> = BTreeMap::new();
    for line in text.lines() {
        let parts: Vec<&str> = line.splitn(4, '|').collect();
        if parts.len() < 4 {
            continue;
        }
        let name = parts[0].trim();
        let gres = parts[3].trim();
        if name.is_empty() || !gres.to_lowercase().contains("gpu") {
            continue;
        }
        nodes
            .entry(name.to_string())
            .or_insert_with(|| ClusterNode {
                name: name.to_string(),
                partition: parts[1].trim().to_string(),
                state: parts[2].trim().to_string(),
                gres: gres.to_string(),
            });
    }
    Ok(nodes.into_values().collect())
}

fn parse_job_details(text: &str, requested_id: &str) -> Result<JobDetails, String> {
    if let Some(marker) = text.find("@@SACCT@@") {
        let block = &text[marker + "@@SACCT@@".len()..];
        let lines: Vec<&str> = block
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        let Some(header_index) = lines.iter().position(|line| line.starts_with("JobID|JobName|")) else {
            return Err("未找到该任务的历史会计记录。".to_string());
        };
        let headers: Vec<&str> = lines[header_index].split('|').collect();
        let Some(data_line) = lines.get(header_index + 1) else {
            return Err("未找到该任务的历史会计记录。".to_string());
        };
        let values: Vec<&str> = data_line.splitn(headers.len(), '|').collect();
        if values.len() < headers.len() {
            return Err("sacct 详情字段不完整。".to_string());
        }
        let mut fields = BTreeMap::new();
        for (key, value) in headers.iter().zip(values.iter()) {
            fields.insert((*key).to_string(), (*value).trim().to_string());
        }
        return Ok(JobDetails {
            job_id: requested_id.to_string(),
            raw: block.trim().to_string(),
            work_dir: fields.get("WorkDir").cloned().unwrap_or_default(),
            command: fields.get("SubmitLine").cloned().unwrap_or_default(),
            fields,
            stdout_path: String::new(),
            stderr_path: String::new(),
            stdin_path: String::new(),
            from_sacct: true,
        });
    }

    let raw = text
        .strip_prefix("@@SCONTROL@@")
        .unwrap_or(text)
        .trim()
        .to_string();
    if raw.is_empty() {
        return Err("未找到该任务的 Slurm 详情。".to_string());
    }
    let fields = parse_kv(&raw);
    if fields.is_empty() {
        return Err("无法解析 Slurm 详情输出。".to_string());
    }
    Ok(JobDetails {
        job_id: requested_id.to_string(),
        raw,
        stdout_path: fields.get("StdOut").cloned().unwrap_or_default(),
        stderr_path: fields.get("StdErr").cloned().unwrap_or_default(),
        stdin_path: fields.get("StdIn").cloned().unwrap_or_default(),
        work_dir: fields.get("WorkDir").cloned().unwrap_or_default(),
        command: fields.get("Command").cloned().unwrap_or_default(),
        fields,
        from_sacct: false,
    })
}

pub fn fetch_log_tail(settings: &Settings, path: &str, lines: usize) -> Result<String, String> {
    if path.trim().is_empty() {
        return Err("日志路径为空。".to_string());
    }
    let lines = lines.clamp(50, 5000);
    let remote = format!("tail -n {} -- {}", lines, shell_quote(path));
    run_ssh(settings, &remote)
}

pub fn find_log_candidates(
    settings: &Settings,
    work_dir: &str,
    job_id: &str,
) -> Result<Vec<String>, String> {
    if !work_dir.starts_with('/') {
        return Err("工作目录不是绝对路径，无法查找日志。".to_string());
    }
    if !validate_job_id(job_id) {
        return Err("任务号格式异常。".to_string());
    }
    let mut expression = format!("-name {}", shell_quote(&format!("*{job_id}*")));
    if let Some((master, task)) = job_id.split_once('_') {
        expression.push_str(&format!(
            " -o -name {}",
            shell_quote(&format!("*{master}*_{task}*"))
        ));
    }
    let remote = format!(
        "test -d {dir} || {{ echo '工作目录不存在' >&2; exit 4; }}\nfind {dir} -maxdepth 1 -type f \\( {expr} \\) -printf '%T@|%p\\n' 2>/dev/null | sort -nr | head -20 | cut -d'|' -f2-\n",
        dir = shell_quote(work_dir),
        expr = expression
    );
    let output = run_ssh(settings, &remote)?;
    Ok(output
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToString::to_string)
        .collect())
}

pub fn fetch_job_details(settings: &Settings, job_id: &str) -> Result<JobDetails, String> {
    if !validate_job_id(job_id) {
        return Err("任务号格式异常。".to_string());
    }
    let quoted_id = shell_quote(job_id);
    let remote = format!(
        "printf '@@SCONTROL@@\\n'\nif ! scontrol show job {quoted_id} 2>/dev/null; then\n  printf '@@SACCT@@\\n'\n  sacct -j {quoted_id} -X -P -o JobID,JobName,State,ExitCode,Elapsed,Start,End,NodeList,Partition,AllocTRES,WorkDir,SubmitLine\nfi\n"
    );
    let text = run_ssh(settings, &remote)?;
    parse_job_details(&text, job_id)
}

pub fn fetch_job_bundle(settings: &Settings, job_id: &str) -> Result<JobBundle, String> {
    let details = fetch_job_details(settings, job_id)?;
    let mut bundle = JobBundle {
        details: details.clone(),
        ..JobBundle::default()
    };

    if !details.stdout_path.is_empty() {
        bundle.resolved_stdout_path = details.stdout_path.clone();
        match fetch_log_tail(settings, &details.stdout_path, settings.log_lines) {
            Ok(log) => bundle.stdout_log = Some(log),
            Err(error) => bundle
                .log_errors
                .push(format!("读取标准输出日志失败：{error}")),
        }
    }
    if !details.stderr_path.is_empty() && details.stderr_path != details.stdout_path {
        bundle.resolved_stderr_path = details.stderr_path.clone();
        match fetch_log_tail(settings, &details.stderr_path, settings.log_lines) {
            Ok(log) => bundle.stderr_log = Some(log),
            Err(error) => bundle
                .log_errors
                .push(format!("读取错误日志失败：{error}")),
        }
    }

    if bundle.stdout_log.is_none() && !details.work_dir.is_empty() {
        match find_log_candidates(settings, &details.work_dir, job_id) {
            Ok(candidates) => {
                bundle.candidates = candidates;
                if let Some(first) = bundle.candidates.first().cloned() {
                    bundle.resolved_stdout_path = first.clone();
                    match fetch_log_tail(settings, &first, settings.log_lines) {
                        Ok(log) => bundle.stdout_log = Some(log),
                        Err(error) => bundle
                            .log_errors
                            .push(format!("读取候选日志失败：{error}")),
                    }
                }
            }
            Err(error) => bundle
                .log_errors
                .push(format!("查找历史日志失败：{error}")),
        }
    }
    Ok(bundle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_squeue_fields() {
        let line = "5006470_0|tyson-rd-q1utility-online|tjfbb|RUNNING|L40-fbb|gpu4039|1|6|gres:gpu:l40:1|5:04|4:00:00|2026-12-25T13:13:47|(null)|gpu4039|595115";
        let jobs = parse_squeue(line);
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].id, "5006470_0");
        assert_eq!(jobs[0].name, "tyson-rd-q1utility-online");
        assert_eq!(jobs[0].state, "RUNNING");
        assert_eq!(jobs[0].nodes, "gpu4039");
        assert_eq!(jobs[0].cpus, 6);
        assert_eq!(jobs[0].gpus, 1);
    }

    #[test]
    fn parses_sacct_and_merge() {
        let queue = parse_squeue("100_0|tyson-a|tjfbb|RUNNING|L40-fbb|gpu4039|1|6|gres:gpu:l40:1|5:04|4:00:00|2026-12-25T13:13:47|(null)|gpu4039|1");
        let history = parse_sacct(
            "JobID|JobName|State|NodeList|Partition|AllocTRES|Elapsed|ExitCode|Start|End|WorkDir|SubmitLine\n\
             100_0|tyson-a|RUNNING|gpu4039|L40-fbb|billing=6,cpu=6,gres/gpu:l40=1,gres/gpu=1|00:05:04|0:0|2026-12-25T13:13:47|Unknown|/tmp/work|sbatch a.sbatch\n\
             99|tyson-b|FAILED|gpu4038|L40-fbb|billing=6,cpu=6,gres/gpu:l40=1,gres/gpu=1|00:00:03|1:0|2026-12-25T12:00:00|2026-12-25T12:00:03|/tmp/work|sbatch b.sbatch",
        );
        assert_eq!(history.len(), 2);
        assert_eq!(history[1].exit_code, "1:0");
        let merged = merge_jobs(queue, history);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].id, "100_0");
        assert_eq!(merged[0].work_dir, "/tmp/work");
        assert_eq!(merged[1].state, "FAILED");
    }

    #[test]
    fn parses_node_info_and_hostlist() {
        let text = "@@NODE_BEGIN@@gpu4039\nNodeName=gpu4039 Arch=x86_64 CPUAlloc=18 CPUTot=56 State=MIXED RealMemory=1031000 AllocMem=650816 CfgTRES=cpu=56,mem=1031000M,gres/gpu=8,gres/gpu:l40=8 AllocTRES=cpu=18,mem=650816M,gres/gpu=8,gres/gpu:l40=8 Reason=none\n@@NODE_END@@\n";
        let nodes = parse_nodes(text);
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].name, "gpu4039");
        assert_eq!(nodes[0].gpu_alloc, 8);
        assert_eq!(nodes[0].gpu_total, 8);
        assert_eq!(nodes[0].cpu_alloc, 18);
        assert!(node_list_contains("gpu[4038-4039]", "gpu4038"));
        assert!(!node_list_contains("gpu4037", "gpu4038"));
    }

    #[test]
    fn parses_scontrol_and_sacct_details() {
        let scontrol = "@@SCONTROL@@\nJobId=5006539 ArrayJobId=5006470 ArrayTaskId=0 JobName=tyson-rd-q1utility-online JobState=RUNNING NodeList=gpu4039 WorkDir=/share/work Command=/share/work/run.sbatch StdOut=/share/work/a.log StdErr=/share/work/a.log StdIn=/dev/null\n";
        let details = parse_job_details(scontrol, "5006470_0").unwrap();
        assert!(!details.from_sacct);
        assert_eq!(details.stdout_path, "/share/work/a.log");
        assert_eq!(details.work_dir, "/share/work");
        let sacct = "@@SCONTROL@@\n@@SACCT@@\nJobID|JobName|State|ExitCode|Elapsed|Start|End|NodeList|Partition|AllocTRES|WorkDir|SubmitLine\n4982769_1|tyson-rd-q2svel|COMPLETED|0:0|01:00:00|2026-12-25T12:00:00|2026-12-25T13:00:00|gpu4039|L40-fbb|billing=6,cpu=6|/share/work|sbatch q.sbatch\n";
        let details = parse_job_details(sacct, "4982769_1").unwrap();
        assert!(details.from_sacct);
        assert_eq!(details.command, "sbatch q.sbatch");
        assert_eq!(details.work_dir, "/share/work");
    }

    #[test]
    fn quotes_shell_arguments() {
        assert_eq!(shell_quote("/tmp/a b.log"), "'/tmp/a b.log'");
        assert_eq!(shell_quote("it's.log"), "'it'\\''s.log'");
        assert!(validate_job_id("5006470_0"));
        assert!(!validate_job_id("5006470;rm"));
        assert!(validate_node_name("gpu4038"));
        assert!(!validate_node_name("gpu4038;rm"));
    }
}

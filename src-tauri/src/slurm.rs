use crate::config::Settings;
use chrono::{Local, NaiveDateTime, TimeZone};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(windows)]
use std::os::windows::process::CommandExt;

/// 进程级“最近一次成功的登录节点覆盖”：key 为 user@host:port，value 为覆盖 IP（None = 直连域名）。
static LAST_GOOD_LOGIN: OnceLock<Mutex<BTreeMap<String, Option<String>>>> = OnceLock::new();

/// 单次 SSH 尝试的整体超时（秒）。实测快节点命令 ≤3s，慢节点 24s+，8s 足以让超时把慢节点切走。
const SSH_ATTEMPT_TIMEOUT_SECS: u64 = 8;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobSource {
    Queue,
    History,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeInfo {
    pub name: String,
    pub state: String,
    pub cpu_alloc: u32,
    pub cpu_total: u32,
    pub gpu_alloc: u32,
    pub gpu_total: u32,
    pub mem_alloc: Option<u64>,
    pub mem_total: Option<u64>,
    /// 节点 CPU 负载（CPULoad）
    #[serde(default)]
    pub cpu_load: Option<f64>,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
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
    /// QOS（排队任务用于排队分析）
    #[serde(default)]
    pub qos: String,
    /// Slurm 计费账号（排队任务用于排队分析）
    #[serde(default)]
    pub account: String,
    pub source: JobSource,
}

impl JobRow {
    pub fn state_base(&self) -> String {
        base_state(&self.state)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Snapshot {
    pub nodes: Vec<NodeInfo>,
    pub jobs: Vec<JobRow>,
    pub fetched_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ClusterNode {
    pub name: String,
    pub partition: String,
    pub state: String,
    pub gres: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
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

/// 日志预览行数：bundle 里只带每份日志的最后 20 行，完整日志按需再拉。
pub const LOG_PREVIEW_LINES: usize = 20;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JobBundle {
    pub details: JobDetails,
    /// 最后 20 行预览；完整日志用 fetch_log_tail 按需读取。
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
        let parts: Vec<&str> = line.splitn(17, '|').collect();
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
            qos: parts.get(15).map(|v| v.trim().to_string()).unwrap_or_default(),
            account: parts.get(16).map(|v| v.trim().to_string()).unwrap_or_default(),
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
            qos: String::new(),
            account: String::new(),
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
        cpu_load: map.get("CPULoad").and_then(|v| v.parse::<f64>().ok()),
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

fn login_host_key(user: &str, host: &str, port: u16) -> String {
    format!("{user}@{host}:{port}")
}

/// 解析候选登录节点（Some(ip) = 用 -o HostName= 覆盖，None = 直连域名）。
/// 顺序：最近成功节点 → 环境变量 / 内置默认 → 直连域名兜底。
fn build_login_candidates(
    host: &str,
    env_hosts: Option<&str>,
    last_good: Option<&str>,
) -> Vec<Option<String>> {
    let valid_host = |item: &str| {
        !item.is_empty()
            && item
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | ':' | '-'))
    };
    let mut overrides: Vec<String> = env_hosts
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|item| valid_host(item))
        .map(ToString::to_string)
        .collect();
    if overrides.is_empty() && host == "logina.tongji.edu.cn" {
        // 同济超算 logina 是 DNS 轮询的 4 个登录节点，实测 logina01（.10）慢到 24–40s，
        // 按实测速度排默认顺序：logina03 → logina02 → logina04 → logina01。
        overrides = ["192.168.215.15", "192.168.215.14", "192.168.215.19", "192.168.215.10"]
            .iter()
            .map(ToString::to_string)
            .collect();
    }
    let mut list: Vec<Option<String>> = Vec::new();
    if let Some(last) = last_good {
        if overrides.iter().any(|ip| ip == last) {
            list.push(Some(last.to_string()));
        }
    }
    for ip in overrides {
        if list.iter().any(|item| item.as_deref() == Some(ip.as_str())) {
            continue;
        }
        list.push(Some(ip));
    }
    list.push(None);
    list
}

fn parse_timeout_secs(text: Option<&str>) -> u64 {
    text.and_then(|text| text.trim().parse::<u64>().ok())
        .map(|secs| secs.clamp(2, 120))
        .unwrap_or(SSH_ATTEMPT_TIMEOUT_SECS)
}

fn ssh_attempt_timeout() -> Duration {
    let text = std::env::var("TYSON_SLURM_VIEWER_SSH_TIMEOUT_SECS").ok();
    Duration::from_secs(parse_timeout_secs(text.as_deref()))
}

#[derive(Debug)]
struct ProcessOutput {
    success: bool,
    status: String,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

/// 启动子进程并等待其结束；超时则杀掉，避免慢登录节点把请求堵死。
fn run_with_timeout(mut command: Command, timeout: Duration) -> Result<ProcessOutput, String> {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("无法启动 ssh：{e}"))?;
    let out_pipe = child.stdout.take();
    let err_pipe = child.stderr.take();
    let out_thread = thread::spawn(move || {
        let mut buffer = Vec::new();
        if let Some(mut pipe) = out_pipe {
            let _ = pipe.read_to_end(&mut buffer);
        }
        buffer
    });
    let err_thread = thread::spawn(move || {
        let mut buffer = Vec::new();
        if let Some(mut pipe) = err_pipe {
            let _ = pipe.read_to_end(&mut buffer);
        }
        buffer
    });
    let deadline = Instant::now() + timeout;
    let (success, status) = loop {
        match child.try_wait() {
            Ok(Some(status)) => break (status.success(), status.to_string()),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    // 不 join 读线程：若有子进程遗留的句柄握着管道，join 会等到它们退出，
                    // 超时返回必须立即完成。读线程会在管道关闭后自行结束。
                    return Err(format!("SSH 查询超时（{}s）", timeout.as_secs()));
                }
                thread::sleep(Duration::from_millis(50));
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("等待 ssh 结束失败：{error}"));
            }
        }
    };
    Ok(ProcessOutput {
        success,
        status,
        stdout: out_thread.join().unwrap_or_default(),
        stderr: err_thread.join().unwrap_or_default(),
    })
}

fn run_ssh_attempt(
    settings: &Settings,
    destination: &str,
    remote_command: &str,
    login_override: Option<&str>,
    timeout: Duration,
) -> Result<String, String> {
    let mut command = hidden_command(&ssh_program());
    let insecure = std::env::var("TYSON_SLURM_VIEWER_INSECURE_HOSTKEY").ok().as_deref() == Some("1");
    if insecure {
        // 网页版容器内 OpenSSH 较新但登录节点指纹不固定，显式设置该环境变量时才关闭指纹校验。
        command.args([
            "-o",
            "StrictHostKeyChecking=no",
            "-o",
            "UserKnownHostsFile=/dev/null",
        ]);
    } else if login_override.is_some() {
        // 按 IP 覆盖连接时 known_hosts 里没有该 IP 的指纹；accept-new 记录新指纹后照常校验。
        command.args(["-o", "StrictHostKeyChecking=accept-new"]);
    }
    if let Some(host) = login_override {
        command.args(["-o", &format!("HostName={host}")]);
    }
    command.args([
        "-T",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=6",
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
        destination,
        remote_command,
    ]);
    let output = run_with_timeout(command, timeout)?;
    if !output.success {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        return Err(format!("SSH 查询失败（{}）：{}", output.status, detail));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

pub fn run_ssh(settings: &Settings, remote_command: &str) -> Result<String, String> {
    if settings.host.trim().is_empty() || settings.user.trim().is_empty() {
        return Err("SSH 主机或用户名不能为空。".to_string());
    }
    if settings.identity.trim().is_empty() {
        return Err("SSH 私钥路径不能为空。".to_string());
    }
    let user = settings.user.trim();
    let host = settings.host.trim();
    let destination = format!("{user}@{host}");
    let key = login_host_key(user, host, settings.port);
    let last_good = LAST_GOOD_LOGIN
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .map(|map| map.get(&key).cloned().flatten())
        .unwrap_or(None);
    let env_hosts = std::env::var("TYSON_SLURM_VIEWER_LOGIN_HOSTS").ok();
    let candidates = build_login_candidates(host, env_hosts.as_deref(), last_good.as_deref());
    let timeout = ssh_attempt_timeout();
    let mut errors: Vec<String> = Vec::new();
    for candidate in candidates {
        let label = candidate.clone().unwrap_or_else(|| host.to_string());
        match run_ssh_attempt(settings, &destination, remote_command, candidate.as_deref(), timeout) {
            Ok(stdout) => {
                if let Ok(mut map) = LAST_GOOD_LOGIN.get_or_init(|| Mutex::new(BTreeMap::new())).lock() {
                    map.insert(key, candidate);
                }
                return Ok(stdout);
            }
            Err(error) => errors.push(format!("{label}：{error}")),
        }
    }
    Err(format!("SSH 查询失败：{}", errors.join("；")))
}

pub fn fetch_snapshot(settings: &Settings, range: HistoryRange) -> Result<Snapshot, String> {
    let mut remote = String::new();
    remote.push_str("printf '@@QUEUE_BEGIN@@\\n'\n");
    remote.push_str(&format!(
        "squeue -u {} -h -r -o '%i|%j|%u|%T|%P|%N|%D|%C|%b|%M|%l|%S|%E|%R|%Q|%q|%a' || exit 21\n",
        shell_quote(&settings.user)
    ));
    remote.push_str("printf '@@QUEUE_END@@\\n'\n");
    // 排队任务的预计开始时间（squeue --start 只输出 pending 任务）
    remote.push_str("printf '@@START_BEGIN@@\\n'\n");
    remote.push_str(&format!(
        "squeue -u {} --start -h -o '%i|%S' 2>/dev/null || true\n",
        shell_quote(&settings.user)
    ));
    remote.push_str("printf '@@START_END@@\\n'\n");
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
    let mut queue = parse_squeue(queue_text);
    // 把 pending 任务的预计开始时间合并进 start 字段（原 %S 对 pending 通常为 N/A）
    if let Some(start_text) = block_between(&text, "@@START_BEGIN@@", "@@START_END@@") {
        let mut estimates: BTreeMap<String, String> = BTreeMap::new();
        for line in start_text.lines() {
            if let Some((id, start)) = line.trim().split_once('|') {
                let start = start.trim();
                if !start.is_empty() && start != "N/A" && start != "Unknown" {
                    estimates.insert(id.trim().to_string(), start.to_string());
                }
            }
        }
        for job in queue.iter_mut() {
            if state_rank(&job.state) == 1 {
                if let Some(estimate) = estimates.get(&job.id) {
                    job.start = estimate.clone();
                }
            }
        }
    }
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
    let lines = lines.clamp(1, 5000);
    let remote = format!("tail -n {} -- {}", lines, shell_quote(path));
    run_ssh(settings, &remote)
}

/// 日志跟随（增量拉取）结果：自 since_line 之后新增的内容与当前总行数。
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogFollow {
    pub added: String,
    pub total_lines: usize,
}

fn parse_log_follow(output: &str) -> Result<LogFollow, String> {
    let (head, rest) = match output.split_once('\n') {
        Some((head, rest)) => (head, rest.to_string()),
        None => (output, String::new()),
    };
    let total = head
        .trim()
        .strip_prefix("@@FOLLOW@@")
        .and_then(|text| text.strip_suffix('|'))
        .and_then(|text| text.parse::<usize>().ok())
        .ok_or_else(|| "日志跟随输出异常。".to_string())?;
    Ok(LogFollow {
        added: rest,
        total_lines: total,
    })
}

/// 增量读取日志：只取 since_line 之后新增的行（尾部按字节截断），返回当前总行数。
/// since_line 为 None 时只返回总行数（用于定位跟随起点）。
pub fn fetch_log_follow(
    settings: &Settings,
    path: &str,
    since_line: Option<usize>,
) -> Result<LogFollow, String> {
    if path.trim().is_empty() {
        return Err("日志路径为空。".to_string());
    }
    let quoted = shell_quote(path);
    let tail_cmd = match since_line {
        Some(since) => format!(
            "if [ {since} -lt \"$total\" ]; then tail -n +{from} {quoted} | tail -c 262144; fi\n",
            since = since,
            from = since + 1,
        ),
        None => String::new(),
    };
    let remote = format!(
        "test -f {quoted} || {{ echo '@@FOLLOW@@-1|'; exit 3; }}\n\
         total=$(wc -l < {quoted})\n\
         echo \"@@FOLLOW@@$total|\"\n\
         {tail_cmd}",
    );
    let output = run_ssh(settings, &remote)?;
    parse_log_follow(&output)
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

/// 取任务详情 + 日志尾部预览（每份日志最后 20 行）+ 候选文件，供缓存预取与快速展示。
pub fn fetch_job_bundle(settings: &Settings, job_id: &str) -> Result<JobBundle, String> {
    let details = fetch_job_details(settings, job_id)?;
    let mut bundle = JobBundle {
        details: details.clone(),
        ..JobBundle::default()
    };

    if !details.stdout_path.is_empty() {
        bundle.resolved_stdout_path = details.stdout_path.clone();
        match fetch_log_tail(settings, &details.stdout_path, LOG_PREVIEW_LINES) {
            Ok(log) => bundle.stdout_log = Some(log),
            Err(error) => bundle
                .log_errors
                .push(format!("读取标准输出日志失败：{error}")),
        }
    }
    if !details.stderr_path.is_empty() && details.stderr_path != details.stdout_path {
        bundle.resolved_stderr_path = details.stderr_path.clone();
        match fetch_log_tail(settings, &details.stderr_path, LOG_PREVIEW_LINES) {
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
                    match fetch_log_tail(settings, &first, LOG_PREVIEW_LINES) {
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

/// 历史统计的按日数据
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DailyStat {
    pub date: String,
    pub jobs: u32,
    pub completed: u32,
    pub failed: u32,
    pub gpu_hours: f64,
    pub wait_sum_secs: u64,
    pub wait_count: u32,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FailureReason {
    pub label: String,
    pub count: u32,
}

/// 历史任务统计（成功率、用时、排队等待、失败原因、按日趋势）
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HistoryStats {
    pub days: u32,
    pub total: u32,
    pub completed: u32,
    pub failed: u32,
    pub running: u32,
    pub pending: u32,
    pub success_rate: f64,
    pub avg_elapsed_secs: f64,
    pub max_elapsed_secs: u64,
    pub avg_wait_secs: f64,
    pub max_wait_secs: u64,
    pub gpu_hours: f64,
    pub failure_reasons: Vec<FailureReason>,
    pub daily: Vec<DailyStat>,
    pub generated_at: String,
}

fn parse_slurm_datetime(text: &str) -> Option<chrono::DateTime<Local>> {
    let trimmed = text.trim();
    if trimmed.is_empty()
        || ["Unknown", "N/A", "None", "(null)", "Unknown"].contains(&trimmed)
    {
        return None;
    }
    let naive = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%dT%H:%M:%S").ok()?;
    Local.from_local_datetime(&naive).single()
}

/// 解析 Slurm 时长：[D-]HH:MM:SS / MM:SS → 秒。
pub fn parse_elapsed_secs(text: &str) -> u64 {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed == "N/A" {
        return 0;
    }
    let (days, rest) = match trimmed.split_once('-') {
        Some((d, r)) => (d.parse::<u64>().unwrap_or(0), r),
        None => (0, trimmed),
    };
    let parts: Vec<u64> = rest.split(':').filter_map(|p| p.parse::<u64>().ok()).collect();
    let (hours, minutes, seconds) = match parts.len() {
        3 => (parts[0], parts[1], parts[2]),
        2 => (0, parts[0], parts[1]),
        1 => (0, 0, parts[0]),
        _ => return 0,
    };
    days * 86400 + hours * 3600 + minutes * 60 + seconds
}

fn build_history_stats(sacct_text: &str, days: u32, now: chrono::DateTime<Local>) -> HistoryStats {
    let mut stats = HistoryStats {
        days,
        generated_at: now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        ..Default::default()
    };
    let lines: Vec<&str> = sacct_text.lines().filter(|line| !line.trim().is_empty()).collect();
    let header_index = lines
        .iter()
        .position(|line| line.starts_with("JobID|"))
        .unwrap_or(0);
    let mut failure_map: BTreeMap<String, u32> = BTreeMap::new();
    let mut daily_map: BTreeMap<String, DailyStat> = BTreeMap::new();
    let mut elapsed_sum: u64 = 0;
    let mut elapsed_count: u64 = 0;
    let mut wait_sum: u64 = 0;
    let mut wait_count: u64 = 0;

    for line in lines.iter().skip(header_index + 1) {
        let parts: Vec<&str> = line.split('|').collect();
        if parts.len() < 12 {
            continue;
        }
        let id = parts[0].trim();
        if id.is_empty() || id.contains('.') {
            continue;
        }
        let state = base_state(parts[2]);
        let elapsed = parse_elapsed_secs(parts[3]);
        let start = parse_slurm_datetime(parts[4]);
        let submit = parse_slurm_datetime(parts[6]);
        let eligible = parse_slurm_datetime(parts[7]);
        let exit_code = parts[8].trim();
        let gpus = gpu_count_from_alloc_tres(parts[9]);
        let rank = state_rank(&state);
        let terminal = is_terminal_state(&state);
        let completed = state == "COMPLETED";
        let failed = terminal && !completed;

        stats.total += 1;
        if completed {
            stats.completed += 1;
        }
        if failed {
            stats.failed += 1;
            let label = if exit_code.is_empty() || exit_code == "0:0" {
                state.clone()
            } else {
                format!("{state} · exit {exit_code}")
            };
            *failure_map.entry(label).or_insert(0) += 1;
        }
        if rank == 0 {
            stats.running += 1;
        }
        if rank == 1 {
            stats.pending += 1;
        }
        if terminal {
            elapsed_sum += elapsed;
            elapsed_count += 1;
            if elapsed > stats.max_elapsed_secs {
                stats.max_elapsed_secs = elapsed;
            }
            stats.gpu_hours += gpus as f64 * elapsed as f64 / 3600.0;
        }
        if let Some(start_dt) = start {
            let wait = eligible
                .or(submit)
                .map(|base| (start_dt - base).num_seconds())
                .filter(|value| *value >= 0);
            if let Some(wait_secs) = wait {
                wait_sum += wait_secs as u64;
                wait_count += 1;
                if wait_secs as u64 > stats.max_wait_secs {
                    stats.max_wait_secs = wait_secs as u64;
                }
            }
            let date = start_dt.format("%Y-%m-%d").to_string();
            let day = daily_map.entry(date.clone()).or_insert_with(|| DailyStat {
                date,
                ..Default::default()
            });
            day.jobs += 1;
            if completed {
                day.completed += 1;
            }
            if failed {
                day.failed += 1;
            }
            if terminal {
                day.gpu_hours += gpus as f64 * elapsed as f64 / 3600.0;
            }
            if let Some(wait_secs) = wait {
                day.wait_sum_secs += wait_secs as u64;
                day.wait_count += 1;
            }
        }
    }

    stats.success_rate = if stats.completed + stats.failed > 0 {
        stats.completed as f64 / (stats.completed + stats.failed) as f64
    } else {
        0.0
    };
    stats.avg_elapsed_secs = if elapsed_count > 0 {
        elapsed_sum as f64 / elapsed_count as f64
    } else {
        0.0
    };
    stats.avg_wait_secs = if wait_count > 0 {
        wait_sum as f64 / wait_count as f64
    } else {
        0.0
    };
    let mut failures: Vec<FailureReason> = failure_map
        .into_iter()
        .map(|(label, count)| FailureReason { label, count })
        .collect();
    failures.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.label.cmp(&b.label)));
    failures.truncate(6);
    stats.failure_reasons = failures;
    stats.daily = daily_map.into_values().collect();
    stats.daily.sort_by(|a, b| a.date.cmp(&b.date));
    stats
}

/// 查询最近 days 天的任务统计（单次 sacct 查询）。
pub fn fetch_history_stats(settings: &Settings, days: u32) -> Result<HistoryStats, String> {
    let days = days.clamp(1, 90);
    let now = Local::now();
    let start = (now - chrono::Duration::days(days as i64))
        .format("%Y-%m-%dT%H:%M:%S")
        .to_string();
    let remote = format!(
        "sacct -u {} -S {} -X -P -o JobID,JobName,State,Elapsed,Start,End,Submit,Eligible,ExitCode,AllocTRES,NodeList,Partition 2>/dev/null",
        shell_quote(&settings.user),
        shell_quote(&start)
    );
    let text = run_ssh(settings, &remote)?;
    Ok(build_history_stats(&text, days, now))
}

/// 把统计结果合并进本地按日历史文件（数据目录），并回填 stats.daily 为连续日期序列。
pub fn merge_daily_history(path: &std::path::Path, stats: &mut HistoryStats, now: chrono::DateTime<Local>) {
    let mut stored: BTreeMap<String, DailyStat> = std::fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default();
    for day in &stats.daily {
        stored.insert(day.date.clone(), day.clone());
    }
    // 只保留最近 90 天
    let cutoff = (now.date_naive() - chrono::Duration::days(90)).format("%Y-%m-%d").to_string();
    stored.retain(|date, _| date.as_str() >= cutoff.as_str());
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(text) = serde_json::to_string_pretty(&stored) {
        let _ = std::fs::write(path, text);
    }
    let start_date = now.date_naive() - chrono::Duration::days(stats.days.saturating_sub(1) as i64);
    let mut daily: Vec<DailyStat> = Vec::new();
    let mut cursor = start_date;
    while cursor <= now.date_naive() {
        let date = cursor.format("%Y-%m-%d").to_string();
        daily.push(stored.get(&date).cloned().unwrap_or(DailyStat {
            date,
            ..Default::default()
        }));
        cursor += chrono::Duration::days(1);
    }
    stats.daily = daily;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_squeue_fields() {
        let line = "5006470_0|tyson-rd-q1utility-online|tjfbb|RUNNING|L40-fbb|gpu4039|1|6|gres:gpu:l40:1|5:04|4:00:00|2026-12-25T13:13:47|(null)|gpu4039|595115|l40-16_intel-96|p_ptjfbb";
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
        let queue = parse_squeue("100_0|tyson-a|tjfbb|RUNNING|L40-fbb|gpu4039|1|6|gres:gpu:l40:1|5:04|4:00:00|2026-12-25T13:13:47|(null)|gpu4039|1|normal|p_ptjfbb");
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
        assert_eq!(nodes[0].mem_alloc, Some(650816));
        assert_eq!(nodes[0].mem_total, Some(1031000));
    }

    #[test]
    fn builds_history_stats_from_sacct() {
        let sample = "JobID|JobName|State|Elapsed|Start|End|Submit|Eligible|ExitCode|AllocTRES|NodeList|Partition\n\
100|tyson-a|COMPLETED|01:00:00|2026-12-28T10:00:00|2026-12-28T11:00:00|2026-12-28T09:00:00|2026-12-28T09:30:00|0:0|billing=2,cpu=2,gres/gpu:l40=1,gres/gpu=1|gpu4039|L40-fbb\n\
101|tyson-b|FAILED|00:10:00|2026-12-28T12:00:00|2026-12-28T12:10:00|2026-12-28T11:50:00|2026-12-28T11:50:00|1:0|billing=2,cpu=2,gres/gpu:l40=1,gres/gpu=1|gpu4039|L40-fbb\n\
102|tyson-c|CANCELLED|00:00:05|2026-12-29T08:00:00|2026-12-29T08:00:05|2026-12-29T07:59:00|2026-12-29T07:59:00|0:15|billing=2,cpu=2,gres/gpu:l40=1,gres/gpu=1|gpu4039|L40-fbb\n\
103|tyson-d|RUNNING|00:30:00|2026-12-29T09:00:00|Unknown|2026-12-29T08:50:00|2026-12-29T08:50:00|0:0|billing=2,cpu=2,gres/gpu:l40=1,gres/gpu=1|gpu4039|L40-fbb\n";
        let now = Local.with_ymd_and_hms(2026, 12, 29, 12, 0, 0).single().unwrap();
        let stats = build_history_stats(sample, 7, now);
        assert_eq!(stats.total, 4);
        assert_eq!(stats.completed, 1);
        assert_eq!(stats.failed, 2); // FAILED + CANCELLED
        assert_eq!(stats.running, 1);
        assert_eq!(stats.success_rate, 1.0 / 3.0);
        // 用时：3600 + 600 + 5 → 平均 1401.67 秒；最长 3600
        assert!((stats.avg_elapsed_secs - (3600.0 + 600.0 + 5.0) / 3.0).abs() < 0.01);
        assert_eq!(stats.max_elapsed_secs, 3600);
        // 等待：1800 + 600 + 60 + 600（Running 也计入，Eligible→Start）→ 平均 765 秒，最长 1800
        assert!((stats.avg_wait_secs - 765.0).abs() < 0.01);
        assert_eq!(stats.max_wait_secs, 1800);
        // GPU 卡时：1h + 10min + 5s
        assert!((stats.gpu_hours - (1.0 + 10.0 / 60.0 + 5.0 / 3600.0)).abs() < 0.001);
        assert_eq!(stats.failure_reasons.len(), 2);
        let labels: Vec<&str> = stats.failure_reasons.iter().map(|item| item.label.as_str()).collect();
        assert!(labels.contains(&"FAILED · exit 1:0"));
        assert!(labels.contains(&"CANCELLED · exit 0:15"));
        assert_eq!(stats.daily.len(), 2);
        assert_eq!(stats.daily[0].date, "2026-12-28");
        assert_eq!(stats.daily[0].jobs, 2);
        assert_eq!(stats.daily[0].completed, 1);
        assert_eq!(stats.daily[0].failed, 1);
    }

    #[test]
    fn parses_elapsed_and_merges_daily_history() {
        assert_eq!(parse_elapsed_secs("01:02:03"), 3723);
        assert_eq!(parse_elapsed_secs("1-02:03:04"), 93784);
        assert_eq!(parse_elapsed_secs("05:06"), 306);
        assert_eq!(parse_elapsed_secs(""), 0);
        let dir = std::env::temp_dir().join(format!("tyson-stats-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let file = dir.join("stats-daily.json");
        let now = Local.with_ymd_and_hms(2026, 12, 29, 12, 0, 0).single().unwrap();
        let mut stats = HistoryStats {
            days: 3,
            daily: vec![DailyStat { date: "2026-12-29".to_string(), jobs: 5, completed: 4, failed: 1, gpu_hours: 2.5, wait_sum_secs: 100, wait_count: 2 }],
            ..Default::default()
        };
        merge_daily_history(&file, &mut stats, now);
        assert_eq!(stats.daily.len(), 3);
        assert_eq!(stats.daily[2].date, "2026-12-29");
        assert_eq!(stats.daily[2].jobs, 5);
        assert_eq!(stats.daily[0].jobs, 0);
        let _ = std::fs::remove_dir_all(&dir);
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

    #[test]
    fn orders_login_candidates_with_fast_nodes_first() {
        // 内置默认：logina03（.15）最快，logina01（.10）最慢，直连域名兜底。
        let list = build_login_candidates("logina.tongji.edu.cn", None, None);
        assert_eq!(list.len(), 5);
        assert_eq!(list[0].as_deref(), Some("192.168.215.15"));
        assert_eq!(list[3].as_deref(), Some("192.168.215.10"));
        assert_eq!(list[4], None);

        // 最近成功节点排到最前。
        let list = build_login_candidates("logina.tongji.edu.cn", None, Some("192.168.215.19"));
        assert_eq!(list[0].as_deref(), Some("192.168.215.19"));
        assert_eq!(list[1].as_deref(), Some("192.168.215.15"));

        // 环境变量覆盖内置顺序。
        let list = build_login_candidates("example.com", Some("10.0.0.2, 10.0.0.3"), None);
        assert_eq!(
            list,
            vec![
                Some("10.0.0.2".to_string()),
                Some("10.0.0.3".to_string()),
                None
            ]
        );

        // 未知主机且无环境变量时只直连；非法字符的候选被过滤。
        assert_eq!(build_login_candidates("example.com", None, None), vec![None]);
        assert_eq!(
            build_login_candidates("example.com", Some("10.0.0.2;rm -rf"), None),
            vec![None]
        );
    }

    #[test]
    fn parses_ssh_timeout_setting() {
        assert_eq!(parse_timeout_secs(None), SSH_ATTEMPT_TIMEOUT_SECS);
        assert_eq!(parse_timeout_secs(Some("3")), 3);
        assert_eq!(parse_timeout_secs(Some("9999")), 120);
        assert_eq!(parse_timeout_secs(Some("1")), 2);
        assert_eq!(parse_timeout_secs(Some("abc")), SSH_ATTEMPT_TIMEOUT_SECS);
    }

    #[test]
    fn parses_log_follow_output() {
        let follow = parse_log_follow("@@FOLLOW@@120|\nline a\nline b\n").unwrap();
        assert_eq!(follow.total_lines, 120);
        assert_eq!(follow.added, "line a\nline b\n");
        let empty = parse_log_follow("@@FOLLOW@@5|").unwrap();
        assert_eq!(empty.total_lines, 5);
        assert_eq!(empty.added, "");
        assert!(parse_log_follow("garbage").is_err());
    }

    #[test]
    fn run_with_timeout_kills_hung_process_and_collects_output() {
        #[cfg(windows)]
        let mut quick = {
            let mut command = Command::new("cmd");
            command.args(["/C", "echo hello"]);
            command
        };
        #[cfg(unix)]
        let mut quick = {
            let mut command = Command::new("sh");
            command.args(["-c", "echo hello"]);
            command
        };
        let output = run_with_timeout(quick, Duration::from_secs(5)).unwrap();
        assert!(output.success);
        assert!(String::from_utf8_lossy(&output.stdout).contains("hello"));

        #[cfg(windows)]
        let mut hung = {
            let mut command = Command::new("cmd");
            command.args(["/C", "ping -n 30 127.0.0.1 > nul"]);
            command
        };
        #[cfg(unix)]
        let mut hung = {
            let mut command = Command::new("sleep");
            command.args(["30"]);
            command
        };
        let started = Instant::now();
        let result = run_with_timeout(hung, Duration::from_millis(500));
        assert!(result.unwrap_err().contains("超时"));
        // 超时后立即杀掉，不应等满子进程的 30 秒。
        assert!(started.elapsed() < Duration::from_secs(10));
    }
}

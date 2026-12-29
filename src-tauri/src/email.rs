//! 任务完成邮件提醒：通过系统 curl 走 SMTP 发信。
//!
//! - Windows 10/11 自带 curl.exe，网页版容器里 apk 安装 curl，因此桌面端与网页端共用这一份实现。
//! - SMTP 账号/授权码通过 curl `--config -` 从标准输入传入，不出现在命令行参数或进程列表里。
//! - 不引入 TLS 依赖，musl 交叉编译不受影响。

use crate::config::EmailSettings;
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::process::{Command, Stdio};

/// 任务结束信息（桌面监控与网页版共用）。
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FinishedJobInfo {
    pub job_id: String,
    pub job_name: String,
    pub state: String,
    pub nodes: String,
    pub exit_code: String,
    pub elapsed: String,
    pub end: String,
    #[serde(default)]
    pub gpus: u32,
}

impl FinishedJobInfo {
    pub fn from_row(job: &crate::slurm::JobRow) -> Self {
        Self {
            job_id: job.id.clone(),
            job_name: job.name.clone(),
            state: crate::slurm::base_state(&job.state),
            nodes: job.nodes.clone(),
            exit_code: job.exit_code.clone(),
            elapsed: job.elapsed.clone(),
            end: job.end.clone(),
            gpus: job.gpus,
        }
    }
}

/// 解析收件人列表：支持逗号、分号、空白分隔。
pub fn parse_recipients(text: &str) -> Vec<String> {
    text.split(|c: char| c == ',' || c == ';' || c.is_whitespace())
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(ToString::to_string)
        .collect()
}

/// 发件邮箱是否已配置可用（SSL/STARTTLS 需要账号与授权码；none 只要求服务器）。
pub fn smtp_ready(settings: &EmailSettings) -> bool {
    if settings.smtp_host.trim().is_empty() {
        return false;
    }
    match settings.smtp_security.as_str() {
        "ssl" | "starttls" => {
            !settings.smtp_user.trim().is_empty() && !settings.smtp_password.is_empty()
        }
        _ => true,
    }
}

/// 简单邮箱格式校验（够用即可：有且只有一个 @，域名带点，无空白）。
pub fn is_valid_email(text: &str) -> bool {
    let text = text.trim();
    if text.is_empty() || text.len() > 254 || text.chars().any(char::is_whitespace) {
        return false;
    }
    let mut parts = text.split('@');
    let (Some(local), Some(domain), None) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    !local.is_empty()
        && domain.contains('.')
        && !domain.starts_with('.')
        && !domain.ends_with('.')
        && !domain.contains("..")
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity((input.len() + 2) / 3 * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((triple >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(triple & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn wrap_base64(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + text.len() / 60);
    for chunk in text.as_bytes().chunks(76) {
        out.push_str(std::str::from_utf8(chunk).unwrap_or(""));
        out.push_str("\r\n");
    }
    out
}

/// 构造 RFC 5322 纯文本邮件（UTF-8 正文 base64，主题 RFC 2047 编码）。
fn build_message(from: &str, to: &[String], subject: &str, body: &str) -> String {
    let subject_b64 = base64_encode(subject.as_bytes());
    let body_b64 = wrap_base64(&base64_encode(body.as_bytes()));
    format!(
        "From: {from}\r\nTo: {to}\r\nSubject: =?UTF-8?B?{subject_b64}?=\r\nDate: {date}\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\nContent-Transfer-Encoding: base64\r\n\r\n{body_b64}",
        from = from,
        to = to.join(", "),
        subject_b64 = subject_b64,
        date = chrono::Local::now().to_rfc2822(),
        body_b64 = body_b64,
    )
}

fn curl_quote(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

/// 发送一封邮件。`to` 为收件人地址列表。
pub fn send_mail(settings: &EmailSettings, to: &[String], subject: &str, body: &str) -> Result<(), String> {
    let host = settings.smtp_host.trim();
    if host.is_empty() {
        return Err("未配置 SMTP 服务器。".to_string());
    }
    let from = settings.from_address();
    if from.trim().is_empty() {
        return Err("未配置发件人地址。".to_string());
    }
    let recipients: Vec<String> = to
        .iter()
        .map(|item| item.trim().to_string())
        .filter(|item| !item.is_empty())
        .collect();
    if recipients.is_empty() {
        return Err("没有收件人邮箱。".to_string());
    }
    if settings.smtp_security == "ssl" || settings.smtp_security == "starttls" {
        if settings.smtp_user.trim().is_empty() || settings.smtp_password.is_empty() {
            return Err("SMTP 发件账号或授权码未填写。".to_string());
        }
    }

    let message = build_message(&from, &recipients, subject, body);
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let temp_path = std::env::temp_dir().join(format!(
        "tyson-mail-{}-{stamp}.eml",
        std::process::id()
    ));
    std::fs::write(&temp_path, message.as_bytes())
        .map_err(|e| format!("无法写入临时邮件文件：{e}"))?;

    let port = if settings.smtp_port == 0 { 465 } else { settings.smtp_port };
    let scheme = match settings.smtp_security.as_str() {
        "starttls" | "none" => "smtp",
        _ => "smtps",
    };
    let mut config = String::new();
    config.push_str(&format!("url = {}\n", curl_quote(&format!("{scheme}://{host}:{port}"))));
    if !settings.smtp_user.trim().is_empty() {
        config.push_str(&format!(
            "user = {}\n",
            curl_quote(&format!("{}:{}", settings.smtp_user.trim(), settings.smtp_password))
        ));
    }
    config.push_str(&format!("mail-from = {}\n", curl_quote(&from)));
    for recipient in &recipients {
        config.push_str(&format!("mail-rcpt = {}\n", curl_quote(recipient)));
    }
    config.push_str(&format!(
        "upload-file = {}\n",
        curl_quote(&temp_path.to_string_lossy())
    ));

    #[cfg(windows)]
    let program = "curl.exe";
    #[cfg(not(windows))]
    let program = "curl";

    let mut command = Command::new(program);
    command.args(["-sS", "--max-time", "25", "--config", "-"]);
    if settings.smtp_security == "starttls" {
        command.arg("--ssl-reqd");
    }
    let result = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            if let Some(mut stdin) = child.stdin.take() {
                stdin.write_all(config.as_bytes())?;
            }
            child.wait_with_output()
        });

    let _ = std::fs::remove_file(&temp_path);

    match result {
        Ok(output) => {
            if output.status.success() {
                Ok(())
            } else {
                let stderr = String::from_utf8_lossy(&output.stderr);
                let stdout = String::from_utf8_lossy(&output.stdout);
                let detail = if stderr.trim().is_empty() {
                    stdout.trim().to_string()
                } else {
                    stderr.trim().to_string()
                };
                Err(format!(
                    "邮件发送失败（curl {}）：{}",
                    output.status,
                    detail.chars().take(300).collect::<String>()
                ))
            }
        }
        Err(error) => Err(format!(
            "无法调用 curl 发送邮件：{error}。Windows 10/11 自带 curl，网页版容器需要安装 curl。"
        )),
    }
}

/// 发送任务结束通知（一封邮件汇总本批所有任务）。
pub fn send_finished_jobs(
    settings: &EmailSettings,
    to: &[String],
    jobs: &[FinishedJobInfo],
) -> Result<(), String> {
    if jobs.is_empty() {
        return Ok(());
    }
    let failed = jobs
        .iter()
        .filter(|job| job.state != "COMPLETED")
        .count();
    let subject = if failed == 0 {
        format!("Tyson Slurm：任务完成（{} 个）", jobs.len())
    } else if failed == jobs.len() {
        format!("Tyson Slurm：任务结束（{} 个，均未成功）", jobs.len())
    } else {
        format!("Tyson Slurm：任务结束（{} 个，{} 个未成功）", jobs.len(), failed)
    };
    let mut body = String::new();
    body.push_str("以下任务已结束：\r\n\r\n");
    for job in jobs {
        body.push_str(&format!(
            "· {} (#{}) — {} · 节点 {} · 退出码 {} · 用时 {} · 结束 {}\r\n",
            job.job_name, job.job_id, job.state, job.nodes, job.exit_code, job.elapsed, job.end
        ));
    }
    body.push_str("\r\n—— Tyson Slurm Viewer 自动提醒\r\n");
    send_mail(settings, to, &subject, &body)
}

/// 发送任务开始通知（PENDING→RUNNING 或新出现运行中的任务）。
pub fn send_started_jobs(
    settings: &EmailSettings,
    to: &[String],
    jobs: &[FinishedJobInfo],
) -> Result<(), String> {
    if jobs.is_empty() {
        return Ok(());
    }
    let subject = format!("Tyson Slurm：任务开始（{} 个）", jobs.len());
    let mut body = String::new();
    body.push_str("以下任务已开始运行：\r\n\r\n");
    for job in jobs {
        body.push_str(&format!(
            "· {} (#{}) — {} · 节点 {} · {} GPU\r\n",
            job.job_name, job.job_id, job.state, job.nodes, job.gpus
        ));
    }
    body.push_str("\r\n—— Tyson Slurm Viewer 自动提醒\r\n");
    send_mail(settings, to, &subject, &body)
}

/// 发送测试邮件。
pub fn send_test(settings: &EmailSettings, to: &[String]) -> Result<(), String> {
    let subject = "Tyson Slurm 邮件提醒测试";
    let body = "这是一封测试邮件：Tyson Slurm Viewer 的邮件提醒配置可用。\r\n任务结束时会自动发送通知。\r\n\r\n—— Tyson Slurm Viewer\r\n";
    send_mail(settings, to, subject, body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    /// 极简 SMTP 接收端：仅用于验证 curl 的投递流程与邮件内容。
    fn smtp_sink() -> (u16, Arc<Mutex<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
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
                } else if upper.starts_with("MAIL FROM") || upper.starts_with("RCPT TO") {
                    writer.write_all(b"250 OK\r\n").unwrap();
                } else if upper.starts_with("DATA") {
                    in_data = true;
                    writer.write_all(b"354 End data with <CR><LF>.<CR><LF>\r\n").unwrap();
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

    #[test]
    fn base64_matches_known_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode("任务".as_bytes()), "5Lu75Yqh");
    }

    #[test]
    fn validates_email_addresses() {
        assert!(is_valid_email("you@qq.com"));
        assert!(is_valid_email("a.b+c@sub.example.com"));
        assert!(!is_valid_email(""));
        assert!(!is_valid_email("no-at-sign"));
        assert!(!is_valid_email("a@b"));
        assert!(!is_valid_email("a b@c.com"));
        assert!(!is_valid_email("a@@b.com"));
        assert_eq!(parse_recipients("a@b.com, c@d.com; e@f.com"), vec!["a@b.com", "c@d.com", "e@f.com"]);
    }

    #[test]
    fn sends_mail_through_curl() {
        let (port, captured) = smtp_sink();
        let settings = EmailSettings {
            enabled: true,
            smtp_host: "127.0.0.1".to_string(),
            smtp_port: port,
            smtp_user: String::new(),
            smtp_password: String::new(),
            from: "from@example.com".to_string(),
            smtp_security: "none".to_string(),
            to: "to@example.com".to_string(),
            keyword: String::new(),
            scan: "1m".to_string(),
            nodes: String::new(),
            notify_start: false,
            notify_success: true,
            notify_failure: true,
            webhook_kind: "none".to_string(),
            webhook_url: String::new(),
            webhook_enabled: false,
        };
        send_mail(
            &settings,
            &["to@example.com".to_string()],
            "测试主题",
            "任务完成：tyson-rd-eval30 (#123)",
        )
        .expect("curl 应能完成 SMTP 投递");
        // 等待接收线程把 DATA 写完
        std::thread::sleep(std::time::Duration::from_millis(200));
        let text = captured.lock().unwrap().clone();
        assert!(text.contains("Subject: =?UTF-8?B?"), "主题应做 RFC 2047 编码: {text}");
        assert!(text.contains("Content-Transfer-Encoding: base64"));
        assert!(text.contains("From: from@example.com"));
        assert!(text.contains("To: to@example.com"));
    }
}

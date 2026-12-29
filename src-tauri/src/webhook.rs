//! 群机器人 Webhook 通知：企业微信 / 钉钉 / 飞书。
//!
//! 通过系统 curl 发送 JSON POST（Windows 10+ 与 Alpine 容器均自带/已装 curl）。
//! 只允许三家的官方 https 域名，避免被当成任意 URL 的 SSRF 跳板。

use serde_json::json;
use std::io::Write;
use std::process::{Command, Stdio};

pub fn valid_kind(kind: &str) -> bool {
    matches!(kind, "wecom" | "dingtalk" | "feishu")
}

/// 只允许三家官方域名且必须是 https。
pub fn host_allowed(kind: &str, url: &str) -> bool {
    let trimmed = url.trim();
    if !trimmed.starts_with("https://") {
        return false;
    }
    let rest = trimmed.trim_start_matches("https://");
    let host = rest.split(['/', '?', '#']).next().unwrap_or("");
    match kind {
        "wecom" => host == "qyapi.weixin.qq.com",
        "dingtalk" => host == "oapi.dingtalk.com",
        "feishu" => host == "open.feishu.cn",
        _ => false,
    }
}

/// 按机器人类型构造 JSON 载荷。
pub fn build_payload(kind: &str, title: &str, lines: &[String]) -> String {
    let mut text = String::new();
    if !title.trim().is_empty() {
        text.push_str(title.trim());
        text.push('\n');
    }
    for line in lines {
        text.push_str(line);
        text.push('\n');
    }
    let text = text.trim_end().to_string();
    match kind {
        "wecom" | "dingtalk" => json!({ "msgtype": "text", "text": { "content": text } }).to_string(),
        "feishu" => json!({ "msg_type": "text", "content": { "text": text } }).to_string(),
        _ => json!({ "text": text }).to_string(),
    }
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

/// 发送 JSON POST（不做域名限制，供内部与测试使用）。
pub fn post_json(url: &str, payload: &str) -> Result<(), String> {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let temp = std::env::temp_dir().join(format!(
        "tyson-webhook-{}-{stamp}.json",
        std::process::id()
    ));
    std::fs::write(&temp, payload.as_bytes()).map_err(|e| format!("无法写入临时文件：{e}"))?;
    let config = format!(
        "url = {}\nheader = \"Content-Type: application/json\"\n",
        curl_quote(url.trim())
    );
    #[cfg(windows)]
    let program = "curl.exe";
    #[cfg(not(windows))]
    let program = "curl";
    let data_arg = format!("@{}", temp.to_string_lossy());
    let result = Command::new(program)
        .args(["-sS", "--max-time", "15", "--data-binary", &data_arg, "--config", "-"])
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
    let _ = std::fs::remove_file(&temp);
    match result {
        Ok(output) => {
            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                return Err(format!(
                    "webhook 请求失败（curl {}）：{}",
                    output.status,
                    stderr.trim().chars().take(200).collect::<String>()
                ));
            }
            // 企业微信/钉钉返回 errcode，飞书返回 code；非 0 视为失败
            let stdout = String::from_utf8_lossy(&output.stdout);
            if let Ok(value) = serde_json::from_str::<serde_json::Value>(&stdout) {
                let errcode = value.get("errcode").and_then(|v| v.as_i64()).unwrap_or(0);
                if errcode != 0 {
                    return Err(format!(
                        "webhook 返回错误：{}",
                        value.get("errmsg").and_then(|v| v.as_str()).unwrap_or("未知错误")
                    ));
                }
                let code = value.get("code").and_then(|v| v.as_i64()).unwrap_or(0);
                if code != 0 {
                    return Err(format!(
                        "webhook 返回错误：{}",
                        value.get("msg").and_then(|v| v.as_str()).unwrap_or("未知错误")
                    ));
                }
            }
            Ok(())
        }
        Err(error) => Err(format!("无法调用 curl 发送 webhook：{error}")),
    }
}

/// 发送群机器人通知（校验类型与官方域名）。
pub fn send_webhook(kind: &str, url: &str, title: &str, lines: &[String]) -> Result<(), String> {
    let kind = kind.trim().to_lowercase();
    if !valid_kind(&kind) {
        return Err("群机器人类型不支持（只支持企业微信 / 钉钉 / 飞书）。".to_string());
    }
    if !host_allowed(&kind, url) {
        return Err(
            "webhook 地址必须是官方 https 域名（企业微信 qyapi.weixin.qq.com / 钉钉 oapi.dingtalk.com / 飞书 open.feishu.cn）。"
                .to_string(),
        );
    }
    let payload = build_payload(&kind, title, lines);
    post_json(url, &payload)
}

/// 发送测试消息。
pub fn send_test(kind: &str, url: &str) -> Result<(), String> {
    let lines = vec![
        "群机器人通知配置可用。".to_string(),
        "任务开始 / 成功 / 失败时会按你的设置推送。".to_string(),
    ];
    send_webhook(kind, url, "Tyson Slurm 通知测试", &lines)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    #[test]
    fn builds_payloads_per_kind() {
        let lines = vec!["任务 A 已完成".to_string(), "任务 B 失败".to_string()];
        let wecom = build_payload("wecom", "Tyson Slurm", &lines);
        assert!(wecom.contains("\"msgtype\":\"text\""));
        assert!(wecom.contains("Tyson Slurm\\n任务 A 已完成\\n任务 B 失败"));
        let ding = build_payload("dingtalk", "Tyson Slurm", &lines);
        assert_eq!(ding, wecom);
        let feishu = build_payload("feishu", "Tyson Slurm", &lines);
        assert!(feishu.contains("\"msg_type\":\"text\""));
        assert!(feishu.contains("\"text\":\"Tyson Slurm\\n任务 A 已完成\\n任务 B 失败\""));
    }

    #[test]
    fn only_allows_official_https_hosts() {
        assert!(host_allowed("wecom", "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=abc"));
        assert!(host_allowed("dingtalk", "https://oapi.dingtalk.com/robot/send?access_token=abc"));
        assert!(host_allowed("feishu", "https://open.feishu.cn/open-apis/bot/v2/hook/abc"));
        assert!(!host_allowed("wecom", "http://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=abc"));
        assert!(!host_allowed("wecom", "https://evil.example.com/hook"));
        assert!(!host_allowed("wecom", "https://qyapi.weixin.qq.com.evil.com/hook"));
        assert!(!host_allowed("unknown", "https://qyapi.weixin.qq.com/x"));
    }

    #[test]
    fn posts_json_to_local_sink() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut content_length = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    break;
                }
                let lower = line.to_lowercase();
                if let Some(rest) = lower.strip_prefix("content-length:") {
                    content_length = rest.trim().parse().unwrap_or(0);
                }
                if line == "\r\n" || line == "\n" {
                    break;
                }
            }
            let mut body = vec![0u8; content_length];
            let _ = reader.read_exact(&mut body);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{\"errcode\":0}");
            String::from_utf8_lossy(&body).to_string()
        });
        let payload = build_payload("wecom", "标题", &["第一行".to_string()]);
        post_json(&format!("http://127.0.0.1:{port}/hook"), &payload).unwrap();
        let received = handle.join().unwrap();
        assert!(received.contains("\"msgtype\":\"text\""));
        assert!(received.contains("第一行"));
    }
}

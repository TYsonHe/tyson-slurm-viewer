use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;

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
}

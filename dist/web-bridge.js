/*
 * Tyson Slurm Viewer Web bridge
 * 把桌面版使用的 Tauri invoke 命令映射到同源 HTTP API `/api/invoke`。
 * 在 Tauri 桌面应用中 window.__TAURI__.core 已存在，本脚本不做任何事。
 */
(() => {
  "use strict";

  if (window.__TAURI__ && window.__TAURI__.core && typeof window.__TAURI__.core.invoke === "function") {
    return;
  }

  const REQUEST_TIMEOUT_MS = 30000;

  // —— 设置分层：UI 偏好按浏览器保存（localStorage），SSH / 缓存 / 监控保持服务器全局 ——
  // 这样每个人在自己的机器上选自己的节点、刷新间隔，互不覆盖。
  const LOCAL_SETTINGS_KEY = "tyson-web-settings-v1";
  const LOCAL_SETTING_KEYS = [
    "nodes",
    "log_lines",
    "auto_refresh_enabled",
    "auto_refresh_seconds",
    "job_prefix",
  ];
  const DEFAULT_LOCAL_SETTINGS = {
    nodes: ["gpu4038", "gpu4039"],
    log_lines: 600,
    auto_refresh_enabled: false,
    auto_refresh_seconds: 30,
    job_prefix: "",
  };
  // 邮件提醒里“我的收件邮箱 / 关键词”按浏览器保存；SMTP 服务器配置是服务器全局的。
  const EMAIL_LOCAL_KEYS = ["to", "keyword"];
  const EMAIL_GLOBAL_KEYS = [
    "enabled",
    "smtp_host",
    "smtp_port",
    "smtp_security",
    "smtp_user",
    "smtp_password",
    "from",
  ];

  function loadLocalSettings() {
    try {
      return JSON.parse(localStorage.getItem(LOCAL_SETTINGS_KEY) || "{}") || {};
    } catch (_error) {
      return {};
    }
  }

  function saveLocalSettings(settings) {
    const local = {};
    for (const key of LOCAL_SETTING_KEYS) {
      if (settings[key] !== undefined) local[key] = settings[key];
    }
    if (settings.email) {
      local.email = {};
      for (const key of EMAIL_LOCAL_KEYS) {
        local.email[key] = settings.email[key] || "";
      }
    }
    try {
      localStorage.setItem(LOCAL_SETTINGS_KEY, JSON.stringify(local));
    } catch (_error) {
      /* 隐私模式等场景下 localStorage 不可用时静默降级为仅本次会话生效 */
    }
  }

  async function serverInvoke(cmd, args = {}) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
    try {
      const response = await fetch("/api/invoke", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ cmd, args: args || {} }),
        cache: "no-store",
        signal: controller.signal,
      });
      const text = await response.text();
      let payload;
      try {
        payload = JSON.parse(text);
      } catch (_error) {
        throw new Error(`服务返回格式异常（HTTP ${response.status}）：${text.slice(0, 160)}`);
      }
      if (!response.ok || !payload.ok) {
        throw new Error(payload.error || `请求失败（HTTP ${response.status}）`);
      }
      return payload.data;
    } catch (error) {
      if (error && error.name === "AbortError") {
        throw new Error("请求已取消：超过 30 秒未返回，请重试。");
      }
      throw error;
    } finally {
      clearTimeout(timer);
    }
  }

  async function invoke(cmd, args = {}) {
    if (cmd === "get_settings") {
      const base = await serverInvoke("get_settings");
      const local = loadLocalSettings();
      const localEmail = local.email || {};
      // 服务器值作底，统一默认次之（新机器默认看 gpu4038+gpu4039），本机偏好最优先。
      return {
        ...base,
        ...DEFAULT_LOCAL_SETTINGS,
        ...local,
        email: { ...(base.email || {}), to: "", keyword: "", ...localEmail },
      };
    }
    if (cmd === "save_settings") {
      const incoming = (args && args.settings) || {};
      const previousEmail = (loadLocalSettings().email) || {};
      const incomingEmail = incoming.email || {};
      saveLocalSettings(incoming);
      // 服务器只接收全局字段；UI 偏好不下发，避免一个人的设置覆盖其他人。
      const base = await serverInvoke("get_settings");
      const serverSettings = { ...base };
      for (const key of ["host", "user", "port", "identity", "cache_dir", "cache_keep", "cache_max_mb", "monitor"]) {
        if (incoming[key] !== undefined) serverSettings[key] = incoming[key];
      }
      const serverEmail = { ...(base.email || {}) };
      for (const key of EMAIL_GLOBAL_KEYS) {
        if (incomingEmail[key] !== undefined) serverEmail[key] = incomingEmail[key];
      }
      serverEmail.has_password =
        Boolean(incomingEmail.smtp_password) || Boolean(serverEmail.has_password);
      serverSettings.email = serverEmail;
      await serverInvoke("save_settings", { settings: serverSettings });
      // 订阅同步：网页版由服务器按订阅发信（浏览器关闭也能收到）。
      try {
        const previousTo = (previousEmail.to || "").trim();
        const previousKeyword = previousEmail.keyword || "";
        const nextTo = (incomingEmail.to || "").trim();
        const nextKeyword = incomingEmail.keyword || "";
        if (previousTo && (previousTo !== nextTo || previousKeyword !== nextKeyword)) {
          await serverInvoke("remove_email_subscription", {
            email: previousTo,
            keyword: previousKeyword,
          });
        }
        if (incomingEmail.enabled && nextTo) {
          await serverInvoke("save_email_subscription", {
            email: nextTo,
            keyword: nextKeyword,
          });
        } else if (nextTo) {
          await serverInvoke("remove_email_subscription", {
            email: nextTo,
            keyword: nextKeyword,
          });
        }
      } catch (_error) {
        /* 订阅同步失败不阻塞设置保存，邮件状态里会显示错误 */
      }
      const mergedLocal = loadLocalSettings();
      return {
        ...serverSettings,
        ...DEFAULT_LOCAL_SETTINGS,
        ...mergedLocal,
        email: {
          ...(serverSettings.email || {}),
          to: "",
          keyword: "",
          ...(mergedLocal.email || {}),
        },
      };
    }
    return serverInvoke(cmd, args);
  }

  window.__TAURI__ = { core: { invoke } };
  window.__TYSON_WEB__ = true;

  function applyWebTweaks() {
    const style = document.createElement("style");
    style.textContent = [
      '.settings-tab[data-settings-tab="scheduler"],',
      '.settings-panel[data-settings-panel="scheduler"] { display: none !important; }',
      ".settings-panel[data-settings-panel=\"connection\"] input:disabled { opacity: 0.65; cursor: not-allowed; }",
      ".web-badge { display:inline-block; margin-left:8px; padding:1px 7px; border-radius:999px; font-size:11px; font-weight:600; letter-spacing:.04em; color:#9fe3ff; background:rgba(56,189,248,.14); border:1px solid rgba(56,189,248,.32); vertical-align:middle; }",
    ].join("\n");
    document.head.appendChild(style);

    const subtitle = document.querySelector(".brand p");
    if (subtitle) {
      subtitle.textContent = "同济 L40 节点与任务查看器 · 网页版";
    }
    const heading = document.querySelector(".brand h1");
    if (heading && !heading.querySelector(".web-badge")) {
      const badge = document.createElement("span");
      badge.className = "web-badge";
      badge.textContent = "WEB";
      heading.appendChild(badge);
    }

    ["setting-host", "setting-user", "setting-port", "setting-identity"].forEach((id) => {
      const input = document.getElementById(id);
      if (input) {
        input.disabled = true;
        input.title = "网页版由服务器固定配置，不能在页面修改";
      }
    });
    const connectionPanel = document.querySelector('.settings-panel[data-settings-panel="connection"]');
    if (connectionPanel) {
      const title = connectionPanel.querySelector("h3");
      if (title) title.textContent = "SSH 连接（网页版固定）";
      const desc = connectionPanel.querySelector(".panel-desc");
      if (desc) {
        desc.textContent = "网页版通过服务器上的 OpenSSH 密钥只读查询同济超算；主机、用户、端口、私钥路径由服务器配置固定。";
      }
    }
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", applyWebTweaks);
  } else {
    applyWebTweaks();
  }
})();

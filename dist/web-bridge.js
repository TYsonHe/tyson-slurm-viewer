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

  async function invoke(cmd, args = {}) {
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

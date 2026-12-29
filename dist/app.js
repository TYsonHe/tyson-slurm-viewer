(() => {
  "use strict";

  const ALL_NODES = "全部节点";
  // 超过这个行数就启用窗口化渲染（虚拟滚动）。
  const VIRTUAL_ROW_THRESHOLD = 60;
  const RUNNING_STATES = new Set([
    "RUNNING",
    "COMPLETING",
    "CONFIGURING",
    "STAGE_OUT",
    "SIGNALING",
    "SUSPENDED",
    "RESIZING",
    "STOPPED",
  ]);
  const TERMINAL_STATES = new Set([
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "TIMEOUT",
    "OUT_OF_MEMORY",
    "NODE_FAIL",
    "PREEMPTED",
    "BOOT_FAIL",
    "DEADLINE",
    "REVOKED",
    "SPECIAL_EXIT",
  ]);
  const DEFAULT_SETTINGS = {
    host: "logina.tongji.edu.cn",
    user: "tjfbb",
    port: 10022,
    identity: "",
    nodes: ["gpu4038", "gpu4039"],
    job_prefix: "",
    log_lines: 600,
    auto_refresh_enabled: false,
    auto_refresh_seconds: 30,
    cache_dir: "",
    cache_keep: 10,
    cache_max_mb: 50,
    email: {
      enabled: false,
      smtp_host: "smtp.qq.com",
      smtp_port: 465,
      smtp_user: "",
      smtp_password: "",
      from: "",
      smtp_security: "ssl",
      to: "",
      keyword: "",
      scan: "1m",
    },
    monitor: {
      enabled: true,
      interval_minutes: 20,
      nodes: ["gpu4038", "gpu4039"],
      job_prefix: "tyson",
      lookback_days: 7,
      retention_days: 30,
    },
  };

  const state = {
    settings: null,
    snapshot: { nodes: [], jobs: [], fetched_at: "" },
    snapshotHash: "",
    selectedId: null,
    timelineSpan: 0,
    details: null,
    stdoutLog: null,
    stderrLog: null,
    logErrors: [],
    candidates: [],
    resolvedStdoutPath: "",
    resolvedStderrPath: "",
    logTab: "output",
    nodeFilter: ALL_NODES,
    stateFilter: "all",
    historyRange: "active",
    autoRefresh: false,
    loadingSnapshot: false,
    loadingDetail: false,
    loadingLogs: false,
    loadingCandidate: false,
    logsLoaded: false,
    logsFull: false,
    logFollow: null,
    error: "",
    detailError: "",
  };

  let invoke = null;
  let snapshotSeq = 0;
  let detailSeq = 0;
  let logSeq = 0;
  let candidateSeq = 0;
  let toastTimer = null;
  let schedulerStatus = null;
  let schedulerLoading = false;
  let schedulerActionPending = false;
  let schedulerError = "";
  let schedulerDraftDirty = false;
  let schedulerSelectedNodes = new Set();
  let schedulerNodeQuery = "";
  let settingsSelectedNodes = new Set();
  let settingsNodeQuery = "";
  let availableNodes = [];
  let availableNodesLoading = false;
  let availableNodesError = "";
  let currentSettingsTab = "connection";
  let lastAutoRefreshAt = 0;
  let jobsRowHeight = 0;
  // 邮件提醒定时扫描（cron 风格的可选列表）：间隔或每天固定时刻。
  const EMAIL_SCAN_OPTIONS = [
    { value: "30s", label: "每 30 秒" },
    { value: "1m", label: "每 1 分钟" },
    { value: "2m", label: "每 2 分钟" },
    { value: "5m", label: "每 5 分钟" },
    { value: "10m", label: "每 10 分钟" },
    { value: "15m", label: "每 15 分钟" },
    { value: "30m", label: "每 30 分钟" },
    { value: "hourly", label: "每小时整点" },
    { value: "daily:08:00", label: "每天 08:00" },
    { value: "daily:09:00", label: "每天 09:00" },
    { value: "daily:12:00", label: "每天 12:00" },
    { value: "daily:18:00", label: "每天 18:00" },
    { value: "daily:20:00", label: "每天 20:00" },
    { value: "daily:22:00", label: "每天 22:00" },
    { value: "custom", label: "自定义…" },
  ];
  let emailNextScanAt = 0;
  let emailScanRunning = false;
  let emailScanStatus = "";
  let emailServerStatusText = "";
  let emailStatusData = null;
  let logSearch = "";
  let logSearchIndex = 0;
  let logSearchCount = 0;
  let logSearchTimer = 0;
  let statsLoading = false;
  let usageResult = null;
  let usageLoading = false;
  let usageError = "";
  const usageQuery = {
    work_dir: "",
    days: 7,
    time_mode: "quick",
    start: "",
    end: "",
    name_query: "",
    include_subdirs: true,
    group_by: "both",
  };

  const $id = (id) => document.getElementById(id);
  const els = {};

  function cacheElements() {
    Object.assign(els, {
      autoRefresh: $id("auto-refresh"),
      autoRefreshLabel: $id("auto-refresh-label"),
      refreshBtn: $id("refresh-btn"),
      usageBtn: $id("usage-btn"),
      settingsBtn: $id("settings-btn"),
      schedulerDot: $id("scheduler-dot"),
      nodeFilter: $id("node-filter"),
      prefixFilter: $id("prefix-filter"),
      stateFilter: $id("state-filter"),
      historyFilter: $id("history-filter"),
      statusDot: $id("status-dot"),
      statusText: $id("status-text"),
      errorBanner: $id("error-banner"),
      nodeCards: $id("node-cards"),
      jobCounts: $id("job-counts"),
      nodeHint: $id("node-hint"),
      jobsBody: $id("jobs-body"),
      tableWrap: $id("table-wrap"),
      emptyState: $id("empty-state"),
      detailEmpty: $id("detail-empty"),
      detailContent: $id("detail-content"),
      detailHeader: $id("detail-header"),
      detailMeta: $id("detail-meta"),
      detailTabs: $id("detail-tabs"),
      logSection: $id("log-section"),
      settingsModal: $id("settings-modal"),
      settingsError: $id("settings-error"),
      settingsNav: $id("settings-nav"),
      settingAutoRefresh: $id("setting-auto-refresh"),
      settingAutoRefreshSeconds: $id("setting-auto-refresh-seconds"),
      settingCacheDir: $id("setting-cache-dir"),
      settingCacheDirPick: $id("setting-cache-dir-pick"),
      settingCacheKeep: $id("setting-cache-keep"),
      settingCacheMaxMb: $id("setting-cache-max-mb"),
      emailEnabled: $id("setting-email-enabled"),
      emailHost: $id("setting-email-host"),
      emailPort: $id("setting-email-port"),
      emailSecurity: $id("setting-email-security"),
      emailUser: $id("setting-email-user"),
      emailPassword: $id("setting-email-password"),
      emailFrom: $id("setting-email-from"),
      emailTo: $id("setting-email-to"),
      emailKeyword: $id("setting-email-keyword"),
      emailTest: $id("setting-email-test"),
      emailStatus: $id("setting-email-status"),
      emailStatusCard: $id("setting-email-status-card"),
      emailEnabledLabel: $id("setting-email-enabled-label"),
      emailScan: $id("setting-email-scan"),
      emailScanCustom: $id("setting-email-scan-custom"),
      emailScanLabel: $id("setting-email-scan-label"),
      emailAdmin: $id("setting-email-admin"),
      emailAdminTitle: $id("setting-email-admin-title"),
      emailAdminHint: $id("setting-email-admin-hint"),
      emailHint: $id("setting-email-hint"),
      emailNodes: $id("setting-email-nodes"),
      emailNotifyStart: $id("setting-email-notify-start"),
      emailNotifySuccess: $id("setting-email-notify-success"),
      emailNotifyFailure: $id("setting-email-notify-failure"),
      webhookKind: $id("setting-webhook-kind"),
      webhookUrl: $id("setting-webhook-url"),
      webhookTest: $id("setting-webhook-test"),
      webhookStatus: $id("setting-webhook-status"),
      pendingPanel: $id("pending-panel"),
      statsBtn: $id("stats-btn"),
      statsModal: $id("stats-modal"),
      statsClose: $id("stats-close"),
      statsDays: $id("stats-days"),
      statsRun: $id("stats-run"),
      statsLoading: $id("stats-loading"),
      statsError: $id("stats-error"),
      statsResult: $id("stats-result"),
      schedulerStatusCard: $id("scheduler-status-card"),
      schedulerInterval: $id("scheduler-interval"),
      schedulerRefresh: $id("scheduler-refresh"),
      schedulerToggle: $id("scheduler-toggle"),
      schedulerRun: $id("scheduler-run"),
      schedulerTest: $id("scheduler-test"),
      schedulerError: $id("scheduler-error"),
      schedulerPrefix: $id("scheduler-prefix"),
      schedulerNodeSearch: $id("scheduler-node-search"),
      schedulerNodeSummary: $id("scheduler-node-summary"),
      schedulerNodeList: $id("scheduler-node-list"),
      settingNodeSearch: $id("setting-node-search"),
      settingNodeSummary: $id("setting-node-summary"),
      settingNodeList: $id("setting-node-list"),
      usageModal: $id("usage-modal"),
      usageClose: $id("usage-close"),
      usageWorkdir: $id("usage-workdir"),
      usageDays: $id("usage-days"),
      usageCustomRange: $id("usage-custom-range"),
      usageStart: $id("usage-start"),
      usageEnd: $id("usage-end"),
      usageGroupBy: $id("usage-group-by"),
      usageNameQuery: $id("usage-name-query"),
      usageSubdirs: $id("usage-subdirs"),
      usageRun: $id("usage-run"),
      usageUseCurrent: $id("usage-use-current"),
      usageLoading: $id("usage-loading"),
      usageError: $id("usage-error"),
      usageResult: $id("usage-result"),
      toast: $id("toast"),
      detailPane: $id("detail-pane"),
    });
  }

  function errText(error) {
    if (typeof error === "string") return error;
    if (error && typeof error.message === "string") return error.message;
    try {
      return JSON.stringify(error);
    } catch (_) {
      return String(error);
    }
  }

  function make(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }

  function clear(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
  }

  function baseState(value) {
    const trimmed = String(value || "").trim().replace(/\+$/, "");
    return (trimmed.split(/\s+/)[0] || "").toUpperCase();
  }

  function isTerminalState(value) {
    return TERMINAL_STATES.has(baseState(value));
  }

  function stateRank(value) {
    const base = baseState(value);
    if (RUNNING_STATES.has(base)) return 0;
    if (base === "PENDING") return 1;
    if (TERMINAL_STATES.has(base)) return 3;
    return 2;
  }

  function stateMatches(value, filter) {
    const base = baseState(value);
    switch (filter) {
      case "running":
        return stateRank(value) === 0;
      case "pending":
        return stateRank(value) === 1;
      case "completed":
        return base === "COMPLETED";
      case "failed":
        return TERMINAL_STATES.has(base) && base !== "COMPLETED";
      default:
        return true;
    }
  }

  function stateClass(value) {
    const base = baseState(value);
    if (RUNNING_STATES.has(base)) return "state-running";
    if (base === "PENDING") return "state-pending";
    if (base === "COMPLETED") return "state-completed";
    if (["CANCELLED", "PREEMPTED", "REVOKED"].includes(base)) return "state-cancelled";
    if (TERMINAL_STATES.has(base)) return "state-failed";
    return "state-neutral";
  }

  function nodeStateClass(value) {
    const upper = String(value || "").toUpperCase();
    if (/(DOWN|DRAIN|FAIL)/.test(upper)) return "state-error";
    if (upper.includes("IDLE")) return "state-ok";
    if (/(MIX|ALLOC)/.test(upper)) return "state-warn";
    return "state-neutral";
  }

  function nodeListContains(nodeList, target) {
    if (!nodeList) return false;
    for (const rawPart of String(nodeList).split(",")) {
      const token = rawPart.trim();
      if (!token) continue;
      const range = token.match(/^([^[]+)\[(\d+)-(\d+)\](.*)$/);
      if (range) {
        const first = Number(range[2]);
        const last = Number(range[3]);
        if (Number.isFinite(first) && Number.isFinite(last) && last - first <= 256) {
          for (let n = first; n <= last; n += 1) {
            if (`${range[1]}${n}${range[4]}` === target) return true;
          }
          continue;
        }
      }
      if (token === target) return true;
    }
    return false;
  }

  function compactTime(value) {
    const trimmed = String(value || "").trim();
    if (!trimmed || ["N/A", "Unknown", "(null)", "None"].includes(trimmed)) {
      return trimmed;
    }
    if (trimmed.length >= 16 && trimmed.includes("T")) {
      return trimmed.slice(5, 16).replace("T", " ");
    }
    return trimmed;
  }

  function fileName(path) {
    const text = String(path || "");
    const index = text.lastIndexOf("/");
    return index >= 0 ? text.slice(index + 1) : text;
  }

  function filteredJobs() {
    const jobs = (state.snapshot && state.snapshot.jobs) || [];
    const nameQuery = String((state.settings && state.settings.job_prefix) || "")
      .trim()
      .toLowerCase();
    return jobs.filter((job) => {
      if (nameQuery && !String(job.name || "").toLowerCase().includes(nameQuery)) {
        return false;
      }
      if (
        state.nodeFilter !== ALL_NODES &&
        !nodeListContains(job.nodes || "", state.nodeFilter)
      ) {
        return false;
      }
      return stateMatches(job.state || "", state.stateFilter);
    });
  }

  function renderNodeCards() {
    clear(els.nodeCards);
    if (!state.settings) {
      els.nodeCards.append(make("div", "node-card muted", "正在读取配置…"));
      return;
    }
    // 快照包含全部 GPU 节点；“节点展示”设置决定概览里看哪几台（各端独立）。
    // 所选为空时回退默认两台，绝不把全部节点渲进概览。
    const FALLBACK_NODES = ["gpu4038", "gpu4039"];
    const selected =
      Array.isArray(state.settings.nodes) && state.settings.nodes.length
        ? state.settings.nodes
        : FALLBACK_NODES;
    const nodes = ((state.snapshot && state.snapshot.nodes) || []).filter((node) =>
      selected.includes(node.name),
    );
    if (!nodes.length) {
      els.nodeCards.append(make("div", "node-card muted", "未获取到节点状态。"));
      return;
    }
    for (const node of nodes) {
      const card = make("div", "node-card");
      const head = make("div", "node-head");
      head.append(
        make("div", "node-name", node.name || "-"),
        make("div", `node-state ${nodeStateClass(node.state)}`, node.state || "UNKNOWN"),
      );
      card.append(head);

      const metrics = make("div", "node-metrics");
      const gpu = make("span");
      gpu.append(
        document.createTextNode("GPU "),
        make("strong", "", `${node.gpu_alloc || 0}/${node.gpu_total || 0}`),
      );
      const cpu = make("span");
      cpu.append(
        document.createTextNode("CPU "),
        make("strong", "", `${node.cpu_alloc || 0}/${node.cpu_total || 0}`),
      );
      metrics.append(gpu, cpu);
      if (node.cpu_load !== undefined && node.cpu_load !== null) {
        const load = make("span");
        load.append(
          document.createTextNode("负载 "),
          make("strong", "", Number(node.cpu_load).toFixed(1)),
        );
        metrics.append(load);
      }
      card.append(metrics);

      const progress = make("div", "progress");
      const bar = make("div", "progress-bar");
      const ratio = node.gpu_total > 0 ? node.gpu_alloc / node.gpu_total : 0;
      bar.style.width = `${Math.max(0, Math.min(100, ratio * 100))}%`;
      progress.append(bar);
      card.append(progress);

      // 内存使用（AllocMem / RealMemory，单位 MB）
      if (node.mem_total) {
        const used = Number(node.mem_alloc) || 0;
        const total = Number(node.mem_total) || 0;
        const memPct = total > 0 ? Math.min(100, (used / total) * 100) : 0;
        const memRow = make("div", "node-mem-row");
        memRow.append(
          document.createTextNode("内存 "),
          make("strong", "", `${Math.round(used / 1024)} / ${Math.round(total / 1024)} GB`),
          document.createTextNode(`（${memPct.toFixed(0)}%）`),
        );
        card.append(memRow);
        const memProgress = make("div", "progress progress-mem");
        const memBar = make("div", "progress-bar progress-mem-bar");
        memBar.style.width = `${memPct}%`;
        memProgress.append(memBar);
        card.append(memProgress);
      }

      if (
        node.reason &&
        !["none", "(null)"].includes(String(node.reason).toLowerCase())
      ) {
        card.append(make("div", "node-reason", `原因：${node.reason}`));
      }
      els.nodeCards.append(card);
    }
  }

  // 排队中任务面板：原因、优先级、QOS、账号、预计开始（squeue --start）
  function renderPendingPanel() {
    if (!els.pendingPanel) return;
    const pending = filteredJobs().filter((job) => stateRank(job.state) === 1);
    clear(els.pendingPanel);
    if (!pending.length) {
      els.pendingPanel.classList.add("hidden");
      return;
    }
    els.pendingPanel.classList.remove("hidden");
    const head = make("div", "pending-head");
    head.append(
      make("span", "pending-title", `排队中 ${pending.length} 个`),
      make("span", "pending-hint", "点击查看详情"),
    );
    els.pendingPanel.append(head);
    const list = make("div", "pending-list");
    for (const job of pending.slice(0, 12)) {
      const item = make("button", "pending-item");
      item.type = "button";
      item.dataset.jobId = job.id;
      item.title = `${job.name || ""} #${job.id || ""}`;
      const line1 = make("div", "pending-line1");
      line1.append(
        make("span", "pending-name", job.name || job.id || "-"),
        make("span", "pending-id", `#${job.id || "-"}`),
      );
      const parts = [];
      if (job.priority) parts.push(`优先级 ${job.priority}`);
      if (job.qos) parts.push(`QOS ${job.qos}`);
      if (job.account) parts.push(`账号 ${job.account}`);
      if (job.reason && !["none", "(null)"].includes(String(job.reason).toLowerCase())) {
        parts.push(`原因 ${job.reason}`);
      }
      if (job.start && !["N/A", "Unknown", ""].includes(String(job.start))) {
        parts.push(`预计开始 ${String(job.start).replace("T", " ").slice(5, 16)}`);
      }
      const line2 = make("div", "pending-line2", parts.join(" · "));
      item.append(line1, line2);
      list.append(item);
    }
    if (pending.length > 12) {
      list.append(make("div", "pending-more", `另有 ${pending.length - 12} 个…`));
    }
    els.pendingPanel.append(list);
  }

  function renderJobsTable() {
    const rows = filteredJobs();
    const running = rows.filter((job) => stateRank(job.state) === 0).length;
    const pending = rows.filter((job) => stateRank(job.state) === 1).length;
    const ended = rows.filter((job) => isTerminalState(job.state)).length;
    els.jobCounts.textContent = `运行 ${running} · 排队 ${pending} · 已结束 ${ended}`;
    els.nodeHint.classList.toggle("hidden", state.nodeFilter === ALL_NODES);

    // 滚动位置必须在清空表格前读取：布局属性读取会强制同步布局，
    // 清空后表格塌缩、scrollTop 被浏览器夹为 0，窗口化渲染会永远停在第一屏。
    const scrollTop = els.tableWrap.scrollTop || 0;
    const viewport = els.tableWrap.clientHeight || 600;

    clear(els.jobsBody);
    if (rows.length <= VIRTUAL_ROW_THRESHOLD) {
      for (const job of rows) els.jobsBody.append(buildJobRow(job));
      els.emptyState.classList.toggle("hidden", rows.length > 0);
      return;
    }
    // 大列表：只渲染可视窗口附近的行，上下用占位行撑住滚动高度。
    const rowHeight = jobsRowHeight || 44;
    const visible = Math.ceil(viewport / rowHeight) + 10;
    const start = Math.max(0, Math.floor(scrollTop / rowHeight) - 5);
    const end = Math.min(rows.length, start + visible);
    if (start > 0) els.jobsBody.append(makeJobSpacer(start * rowHeight));
    for (const job of rows.slice(start, end)) els.jobsBody.append(buildJobRow(job));
    if (end < rows.length) els.jobsBody.append(makeJobSpacer((rows.length - end) * rowHeight));
    // 重建过程会被浏览器夹紧滚动位置，显式恢复保持视口不跳。
    if (els.tableWrap.scrollTop !== scrollTop) els.tableWrap.scrollTop = scrollTop;
    const firstRow = els.jobsBody.querySelector("tr:not(.virtual-spacer)");
    if (firstRow && firstRow.offsetHeight) jobsRowHeight = firstRow.offsetHeight;
    els.emptyState.classList.toggle("hidden", rows.length > 0);
  }

  function buildJobRow(job) {
    const tr = document.createElement("tr");
    tr.dataset.jobId = job.id;
    if (job.id === state.selectedId) tr.classList.add("selected");
    tr.title = `${job.name || ""}  ·  ${job.state || ""}`;

    const stateCell = document.createElement("td");
    stateCell.append(
      make("span", `state-badge ${stateClass(job.state)}`, baseState(job.state)),
    );
    tr.append(stateCell);

    tr.append(make("td", "mono", job.id || "-"));
    tr.append(make("td", "job-name", job.name || "-"));
    tr.append(make("td", job.nodes ? "" : "muted-cell", job.nodes || "待分配"));
    tr.append(make("td", "", job.gpus > 0 ? String(job.gpus) : "-"));
    tr.append(make("td", "", job.elapsed || "-"));
    tr.append(make("td", "", compactTime(job.start) || "-"));
    return tr;
  }

  function makeJobSpacer(height) {
    const tr = document.createElement("tr");
    tr.className = "virtual-spacer";
    const td = document.createElement("td");
    td.colSpan = 7;
    td.style.height = `${Math.max(0, height)}px`;
    td.style.padding = "0";
    td.style.border = "none";
    tr.append(td);
    return tr;
  }

  function updateTabs() {
    document.querySelectorAll(".tab-btn").forEach((button) => {
      button.classList.toggle("active", button.dataset.tab === state.logTab);
    });
  }

  function renderDetailHeader(row) {
    clear(els.detailHeader);
    const titleRow = make("div", "detail-title-row");
    const left = make("div");
    left.append(
      make("h2", "detail-name", row.name || "(未命名任务)"),
      make("div", "detail-id", `#${row.id || "-"}`),
    );
    titleRow.append(left);
    if (state.loadingDetail || state.loadingLogs || state.loadingCandidate) {
      const loading = make("span", "detail-loading");
      loading.append(make("span", "spinner"), document.createTextNode("读取中…"));
      titleRow.append(loading);
    }
    const copyScancel = make("button", "btn detail-copy-btn", "复制 scancel");
    copyScancel.type = "button";
    copyScancel.dataset.action = "copy-scancel";
    copyScancel.title = `复制 scancel ${row.id || ""} 命令（不会执行）`;
    titleRow.append(copyScancel);
    const copyScontrol = make("button", "btn detail-copy-btn", "复制 scontrol");
    copyScontrol.type = "button";
    copyScontrol.dataset.action = "copy-scontrol";
    copyScontrol.title = `复制 scontrol show job ${row.id || ""} 命令`;
    titleRow.append(copyScontrol);
    const closeButton = make("button", "btn detail-close-btn", "× 返回时间轴");
    closeButton.type = "button";
    closeButton.dataset.action = "deselect-job";
    closeButton.title = "取消选择，回到运行时间轴（Esc）";
    titleRow.append(closeButton);
    els.detailHeader.append(titleRow);

    const stateRow = make("div", "detail-state-row");
    stateRow.append(
      make("span", `state-badge ${stateClass(row.state)}`, baseState(row.state)),
      make("span", "", `${row.partition || "-"} · ${row.nodes || "待分配节点"}`),
    );
    if (row.gpus > 0) stateRow.append(make("span", "", `${row.gpus} GPU`));
    els.detailHeader.append(stateRow);

    if (state.detailError) {
      const error = make("div", "detail-error");
      error.append(make("span", "", state.detailError));
      const retry = make("button", "btn", "重试读取");
      retry.dataset.action = "refresh-logs";
      error.append(retry);
      els.detailHeader.append(error);
    }
  }

  function renderDetailMeta(row) {
    clear(els.detailMeta);
    const details = state.details;
    if (!details) {
      if (state.loadingDetail) {
        els.detailMeta.append(
          make("div", "meta-label", "详情"),
          make("div", "meta-value", "正在读取 Slurm 详情…"),
        );
      } else {
        els.detailMeta.append(
          make("div", "meta-label", "详情"),
          make("div", "meta-value", "尚无任务详情。"),
        );
      }
      return;
    }

    const fields = details.fields || {};
    const pick = (...keys) => {
      for (const key of keys) {
        const value = fields[key];
        if (value !== undefined && value !== null && String(value).trim() !== "") {
          return String(value);
        }
      }
      return "";
    };
    const add = (label, value, mono = false) => {
      if (value === undefined || value === null || String(value).trim() === "") return;
      els.detailMeta.append(make("div", "meta-label", label));
      els.detailMeta.append(make("div", `meta-value${mono ? " mono" : ""}`, value));
    };

    add("状态", pick("JobState", "State") || row.state || "-");
    add(
      "节点 / 分区",
      `${pick("NodeList") || row.nodes || "待分配"}  ·  ${pick("Partition") || row.partition || "-"}`,
    );
    add("CPU / GPU", `${pick("NumCPUs") || row.cpus || "-"} CPU  ·  ${row.gpus || 0} GPU`);
    const elapsed = pick("RunTime", "Elapsed") || row.elapsed || "-";
    const limit = pick("TimeLimit") || row.time_limit || "";
    add("用时 / 时限", limit && limit !== "N/A" ? `${elapsed} / ${limit}` : elapsed);
    add(
      "开始 / 结束",
      `${pick("StartTime") || row.start || "-"}  →  ${pick("EndTime") || row.end || "-"}`,
    );
    add("退出码", pick("ExitCode") || row.exit_code || "");
    const workDir = details.work_dir || pick("WorkDir");
    add("工作目录", workDir, true);
    const command = details.command || pick("Command", "SubmitLine");
    add("提交脚本 / 命令", command, true);
  }

  function renderLogSection(row) {
    clear(els.logSection);
    const details = state.details;
    if (!details) {
      const message = state.loadingDetail
        ? "正在读取任务详情…"
        : state.detailError
          ? "详情读取失败，可点击上方“重试读取”。"
          : "尚无任务详情。";
      els.logSection.append(make("div", "log-placeholder", message));
      return;
    }

    if (state.logTab === "raw") {
      els.logSection.append(
        make(
          "div",
          "log-note",
          details.from_sacct
            ? "来源：sacct（历史记录；超过 Slurm 5 分钟保留期时无法取得 StdOut/StdErr）"
            : "来源：scontrol show job",
        ),
      );
      const pre = make("pre", "log-content", details.raw || "");
      els.logSection.append(pre);
      pre.scrollTop = 0;
      return;
    }

    const isError = state.logTab === "error";
    const stdoutPath = state.resolvedStdoutPath || details.stdout_path || "";
    const stderrPath = state.resolvedStderrPath || details.stderr_path || "";
    const sameFile = Boolean(stderrPath && stderrPath === stdoutPath);
    const path = isError ? stderrPath : stdoutPath;

    const toolbar = make("div", "log-toolbar");
    const pathWrap = make("div", "log-path-wrap");
    pathWrap.append(make("span", "", "日志路径"));
    pathWrap.append(
      make(
        "span",
        "log-path",
        path || (isError ? "未找到 StdErr 路径" : "未找到 StdOut 路径"),
      ),
    );
    toolbar.append(pathWrap);
    const refreshButton = make(
      "button",
      "btn",
      state.logsLoaded ? "刷新日志" : "加载日志",
    );
    refreshButton.dataset.action = "refresh-logs";
    refreshButton.disabled = state.loadingDetail || state.loadingLogs;
    toolbar.append(refreshButton);
    if (state.logsLoaded && !state.logsFull && path) {
      const fullButton = make("button", "btn", "加载完整日志");
      fullButton.dataset.action = "load-full-logs";
      fullButton.disabled = state.loadingDetail || state.loadingLogs;
      fullButton.title = `按需读取最后 ${((state.settings && state.settings.log_lines) || 600)} 行`;
      toolbar.append(fullButton);
    }
    if (!isError && path) {
      const followOn = Boolean(
        state.logFollow && state.logFollow.timer && state.logFollow.path === path,
      );
      const followButton = make(
        "button",
        `btn${followOn ? " btn-primary" : ""}`,
        followOn ? "停止跟随" : "跟随",
      );
      followButton.dataset.action = "follow-logs";
      followButton.disabled = state.loadingDetail || state.loadingLogs;
      followButton.title = "每 2 秒增量拉取新增日志";
      toolbar.append(followButton);
    }
    if (state.loadingDetail || state.loadingLogs || state.loadingCandidate) {
      const loading = make("span", "detail-loading");
      loading.append(make("span", "spinner"), document.createTextNode("读取中…"));
      toolbar.append(loading);
    }
    // 日志搜索 / 下载 / 复制路径
    const searchWrap = make("div", "log-search");
    const searchInput = make("input", "log-search-input");
    searchInput.type = "search";
    searchInput.placeholder = "搜索日志…";
    searchInput.value = logSearch;
    const countEl = make("span", "log-search-count", "");
    const prevBtn = make("button", "btn btn-mini", "↑");
    prevBtn.title = "上一个匹配";
    const nextBtn = make("button", "btn btn-mini", "↓");
    nextBtn.title = "下一个匹配";
    const clearSearch = make("button", "btn btn-mini", "清除");
    searchInput.addEventListener("input", () => {
      logSearch = searchInput.value;
      logSearchIndex = 0;
      clearTimeout(logSearchTimer);
      logSearchTimer = setTimeout(() => refreshLogHighlight(), 180);
    });
    searchInput.addEventListener("keydown", (event) => {
      if (event.key === "Enter") {
        event.preventDefault();
        stepLogSearch(event.shiftKey ? -1 : 1);
      }
    });
    prevBtn.addEventListener("click", () => stepLogSearch(-1));
    nextBtn.addEventListener("click", () => stepLogSearch(1));
    clearSearch.addEventListener("click", () => {
      logSearch = "";
      logSearchIndex = 0;
      renderLogSection(row);
    });
    searchWrap.append(searchInput, countEl, prevBtn, nextBtn, clearSearch);
    toolbar.append(searchWrap);
    if (path) {
      const downloadBtn = make("button", "btn", "下载日志");
      downloadBtn.dataset.action = "download-log";
      toolbar.append(downloadBtn);
      const copyPathBtn = make("button", "btn", "复制路径");
      copyPathBtn.dataset.action = "copy-log-path";
      toolbar.append(copyPathBtn);
    }
    els.logSection.append(toolbar);

    if (!state.logsLoaded) {
      els.logSection.append(
        make(
          "div",
          "log-placeholder",
          state.loadingLogs
            ? "正在读取日志…"
            : "日志尚未加载，点击“加载日志”读取 StdOut / StdErr。",
        ),
      );
      return;
    }

    if (!isError && state.candidates.length) {
      const list = make("div", "candidate-list");
      list.append(make("span", "candidate-label", "候选日志文件"));
      state.candidates.forEach((candidate, index) => {
        const chip = make(
          "button",
          `chip${candidate === state.resolvedStdoutPath ? " active" : ""}`,
          fileName(candidate),
        );
        chip.dataset.candidateIndex = String(index);
        chip.title = candidate;
        list.append(chip);
      });
      els.logSection.append(list);
    }
    for (const warning of state.logErrors) {
      els.logSection.append(make("div", "log-warning", warning));
    }

    const appendLog = (text) => {
      if (state.logsLoaded && !state.logsFull) {
        els.logSection.append(
          make("div", "log-note", "预览：仅显示最后 20 行，点「加载完整日志」读取更多。"),
        );
      }
      const raw = String(text).trim() === "" ? "(日志为空)" : String(text);
      const pre = make("pre", "log-content");
      pre.dataset.raw = raw;
      els.logSection.append(pre);
      fillLogPre(pre, raw);
      updateLogSearchCount();
      requestAnimationFrame(() => {
        const mark = pre.querySelector("mark.log-mark.current");
        if (mark) mark.scrollIntoView({ block: "center" });
        else pre.scrollTop = pre.scrollHeight;
      });
    };

    if (isError && sameFile) {
      els.logSection.append(
        make(
          "div",
          "log-note",
          "StdErr 与 StdOut 指向同一个文件，内容与“输出日志”相同。",
        ),
      );
      if (state.stdoutLog !== null && state.stdoutLog !== undefined) {
        appendLog(state.stdoutLog);
      } else {
        els.logSection.append(make("div", "log-placeholder", "没有读取到日志内容。"));
      }
      return;
    }

    const log = isError ? state.stderrLog : state.stdoutLog;
    if (log !== null && log !== undefined) {
      appendLog(log);
    } else if (state.loadingLogs || state.loadingCandidate) {
      els.logSection.append(make("div", "log-placeholder", "正在读取日志…"));
    } else if (isError) {
      els.logSection.append(
        make("div", "log-placeholder", "没有单独的错误日志，或日志尚未读取。"),
      );
    } else if (!path) {
      els.logSection.append(
        make(
          "div",
          "log-placeholder",
          "该任务可能已超过 Slurm 的 5 分钟详情保留期，且未在工作目录找到日志。",
        ),
      );
    } else {
      els.logSection.append(make("div", "log-placeholder", "尚未读取到日志内容。"));
    }
  }

  // —— 空状态：运行时间轴 ——
  const TIMELINE_SPANS = [
    { value: 0, label: "自适应" },
    { value: 6, label: "6 小时" },
    { value: 12, label: "12 小时" },
    { value: 24, label: "24 小时" },
  ];

  function parseTimeMs(text) {
    const value = String(text || "").trim();
    if (!value || ["N/A", "(null)", "Unknown", "None"].includes(value)) return null;
    const ms = Date.parse(value);
    return Number.isFinite(ms) ? ms : null;
  }

  // Slurm 时限格式：[D-]HH:MM:SS 或 MM:SS → 毫秒；无法解析返回 null。
  function parseLimitMs(text) {
    const value = String(text || "").trim();
    if (!value || /unlimited|infinite|n\/a/i.test(value)) return null;
    const match = value.match(/^(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+)$/);
    if (!match) return null;
    const days = Number(match[1] || 0);
    const hours = Number(match[2] || 0);
    const minutes = Number(match[3]);
    const seconds = Number(match[4]);
    return ((days * 24 + hours) * 60 + minutes) * 60 * 1000 + seconds * 1000;
  }

  function formatClock(ms) {
    const date = new Date(ms);
    return `${pad2(date.getHours())}:${pad2(date.getMinutes())}`;
  }

  function formatDayClock(ms) {
    const date = new Date(ms);
    return `${pad2(date.getMonth() + 1)}-${pad2(date.getDate())} ${pad2(date.getHours())}:${pad2(date.getMinutes())}`;
  }

  function timelineWindow(jobs, now, spanHours) {
    if (spanHours > 0) {
      const half = (spanHours * 3600 * 1000) / 2;
      return { start: now - half, end: now + half };
    }
    // 自适应：从最早开始 → 最晚的预计结束（开始 + 时限）；未来很长时由 makeTimelineScale 做对数压缩。
    let minStart = now;
    let maxEnd = now;
    let hasRunning = false;
    for (const job of jobs) {
      if (stateRank(job.state) !== 0) continue;
      const start = parseTimeMs(job.start);
      if (start === null || start > now) continue;
      minStart = Math.min(minStart, start);
      const limit = parseLimitMs(job.time_limit);
      if (limit) maxEnd = Math.max(maxEnd, start + limit);
      hasRunning = true;
    }
    if (!hasRunning) {
      return { start: now - 3 * 3600 * 1000, end: now + 3 * 3600 * 1000 };
    }
    const pad = Math.max(15 * 60 * 1000, (maxEnd - minStart) * 0.04);
    let start = minStart - pad;
    let end = Math.max(maxEnd, now) + pad;
    const maxSpan = 14 * 24 * 3600 * 1000;
    if (end - start > maxSpan) {
      start = now - Math.min(now - start, maxSpan * 0.4);
      end = start + maxSpan;
    }
    return { start, end };
  }

  // 时间 → 横向位置（0..1）。跨度大时以“现在”为中心做对称对数压缩：
  // 越靠近现在越放大（刚启动十几分钟的任务也看得清），越远越压缩（7 天后的结束时间也能看到）。
  function makeTimelineScale(start, now, end) {
    const span = Math.max(1, end - start);
    const pastSpan = Math.max(1, now - start);
    const futureSpan = Math.max(1, end - now);
    const compressed = span > 24 * 3600 * 1000 || futureSpan > pastSpan * 2;
    if (!compressed) {
      return {
        compressed: false,
        x: (ms) => Math.max(0, Math.min(1, (ms - start) / span)),
        t: (fraction) => start + fraction * span,
      };
    }
    // c：靠近“现在”的放大尺度（固定 10 分钟：15 分钟前启动的任务也占约 7% 宽度）。
    const c = 10 * 60 * 1000;
    const A = Math.log1p(pastSpan / c);
    const B = Math.log1p(futureSpan / c);
    const total = A + B;
    const xNow = A / total;
    return {
      compressed: true,
      x: (ms) => {
        if (ms <= now) {
          const d = Math.max(0, now - ms);
          return Math.max(0, (A - Math.log1p(d / c)) / total);
        }
        const d = Math.max(0, ms - now);
        return Math.min(1, (A + Math.log1p(d / c)) / total);
      },
      t: (fraction) => {
        const f = Math.max(0, Math.min(1, fraction));
        if (f <= xNow) {
          const L = Math.max(0, A - f * total);
          return now - c * Math.expm1(L);
        }
        const L = Math.max(0, f * total - A);
        return now + c * Math.expm1(L);
      },
    };
  }

  function renderTimeline() {
    clear(els.detailEmpty);
    const jobs = filteredJobs();
    const now = Date.now();
    const spanHours = state.timelineSpan || 0;
    const windowRange = timelineWindow(jobs, now, spanHours);
    const start = windowRange.start;
    const end = windowRange.end;
    const span = Math.max(1, end - start);
    const scale = makeTimelineScale(start, now, end);
    const pct = (ms) => scale.x(ms) * 100;

    const wrap = make("div", "timeline");
    const head = make("div", "timeline-head");
    const titleWrap = make("div", "timeline-title-wrap");
    titleWrap.append(make("div", "timeline-title", "运行时间轴"));
    titleWrap.append(
      make(
        "div",
        "timeline-sub",
        `现在 ${formatDayClock(now)} · 窗口 ${formatDayClock(start)} → ${formatDayClock(end)}${scale.compressed ? " · 近处放大、远处压缩（对数刻度）" : ""}`,
      ),
    );
    head.append(titleWrap);
    const controls = make("div", "timeline-controls");
    for (const option of TIMELINE_SPANS) {
      const button = make(
        "button",
        `timeline-span-btn${spanHours === option.value ? " active" : ""}`,
        option.label,
      );
      button.type = "button";
      button.dataset.timelineSpan = String(option.value);
      controls.append(button);
    }
    head.append(controls);
    wrap.append(head);

    const axis = make("div", "timeline-axis");
    axis.append(make("div", "timeline-axis-label", "运行中的任务"));
    const axisTrack = make("div", "timeline-axis-track");
    // 刻度位置均分（压缩模式下对应非均匀时间），标签不会互相挤压。
    const tickCount = 6;
    const tickLabel = span <= 12 * 3600 * 1000 ? formatClock : formatDayClock;
    for (let index = 0; index < tickCount; index += 1) {
      const fraction = (index + 0.5) / tickCount;
      const tickMs = scale.t(fraction);
      const tickEl = make("div", "timeline-tick", tickLabel(tickMs));
      tickEl.style.left = `${fraction * 100}%`;
      tickEl.title = formatDayClock(tickMs);
      axisTrack.append(tickEl);
    }
    const nowLabel = make("div", "timeline-now-label", `现在 ${formatClock(now)}`);
    nowLabel.style.left = `${pct(now)}%`;
    axisTrack.append(nowLabel);
    axis.append(axisTrack);
    wrap.append(axis);

    const running = [];
    const pending = [];
    for (const job of jobs) {
      if (stateRank(job.state) === 1) {
        pending.push(job);
      } else if (stateRank(job.state) === 0) {
        running.push(job);
      }
    }
    running.sort((a, b) => {
      const na = String(a.nodes || "").localeCompare(String(b.nodes || ""));
      if (na !== 0) return na;
      return (parseTimeMs(a.start) || 0) - (parseTimeMs(b.start) || 0);
    });

    const body = make("div", "timeline-body");
    let drawn = 0;
    for (const job of running) {
      const startMs = parseTimeMs(job.start);
      if (startMs === null) continue;
      const limit = parseLimitMs(job.time_limit);
      const limitEnd = limit ? startMs + limit : null;
      const planEnd = limitEnd !== null && limitEnd > now ? limitEnd : null;
      const solidEnd = Math.min(now, end);
      const solidStart = Math.max(startMs, start);
      const row = make("div", "timeline-row");
      const label = make("div", "timeline-row-label");
      label.append(make("div", "timeline-row-name", job.name || job.id || "-"));
      label.append(
        make(
          "div",
          "timeline-row-meta",
          `#${job.id || "-"} · ${job.nodes || "待分配"} · ${job.gpus || 0} GPU`,
        ),
      );
      label.append(
        make(
          "div",
          "timeline-row-time",
          `已用 ${job.elapsed || "-"}${limitEnd !== null ? " · 预计结束 " + formatDayClock(limitEnd) : ""}`,
        ),
      );
      row.append(label);
      const track = make("div", "timeline-track");
      if (solidEnd > solidStart) {
        const bar = make("button", `timeline-bar ${stateClass(job.state)}`);
        bar.type = "button";
        bar.dataset.jobId = job.id;
        const left = pct(solidStart);
        // 右端不超过“现在”红线；很短的条用最小宽度并从红线向左补齐，避免越过红线。
        const right = Math.min(pct(solidEnd), pct(now));
        const width = Math.max(0.6, right - left);
        bar.style.left = `${Math.max(0, right - width)}%`;
        bar.style.width = `${width}%`;
        bar.title = `${job.name || ""} #${job.id || ""}\n状态 ${job.state || "-"} · ${job.nodes || "待分配"} · ${job.gpus || 0} GPU\n开始 ${job.start || "-"} · 已用 ${job.elapsed || "-"}${job.time_limit ? " / 时限 " + job.time_limit : ""}${limitEnd !== null ? "\n预计结束 " + formatDayClock(limitEnd) : ""}`;
        bar.append(make("span", "timeline-bar-text", job.name || job.id || "-"));
        track.append(bar);
      }
      if (planEnd !== null) {
        const planStart = Math.max(now, start);
        const planStop = Math.min(planEnd, end);
        if (planStop > planStart) {
          const plan = make("div", "timeline-bar-plan");
          const left = pct(planStart);
          const right = pct(planStop);
          plan.style.left = `${left}%`;
          plan.style.width = `${Math.max(0.6, right - left)}%`;
          plan.title = `预计运行到 ${formatDayClock(planEnd)}（时限 ${job.time_limit}）`;
          track.append(plan);
        }
      }
      const nowLine = make("div", "timeline-now");
      nowLine.style.left = `${pct(now)}%`;
      track.append(nowLine);
      row.append(track);
      body.append(row);
      drawn += 1;
    }
    wrap.append(body);

    if (drawn === 0) {
      wrap.append(
        make(
          "div",
          "timeline-empty",
          pending.length
            ? "当前没有运行中的任务，下面这些任务正在排队。"
            : "当前筛选条件下没有运行中的任务。",
        ),
      );
    }

    if (pending.length) {
      const queue = make("div", "timeline-queue");
      queue.append(make("div", "timeline-queue-title", `排队中 ${pending.length} 个`));
      const chips = make("div", "timeline-chips");
      for (const job of pending.slice(0, 20)) {
        const chip = make("button", "timeline-chip");
        chip.type = "button";
        chip.dataset.jobId = job.id;
        chip.title = `查看 ${job.name || ""} #${job.id || ""}`;
        chip.append(
          make("span", "timeline-chip-name", job.name || job.id || "-"),
          make(
            "span",
            "timeline-chip-meta",
            `#${job.id || "-"} · ${job.gpus || 0} GPU${job.reason ? " · " + job.reason : ""}`,
          ),
        );
        chips.append(chip);
      }
      if (pending.length > 20) {
        chips.append(make("span", "timeline-chip-more", `另有 ${pending.length - 20} 个…`));
      }
      queue.append(chips);
      wrap.append(queue);
    }

    els.detailEmpty.append(wrap);
  }

  async function copyText(text) {
    try {
      if (navigator.clipboard && navigator.clipboard.writeText) {
        await navigator.clipboard.writeText(text);
        return true;
      }
    } catch (_error) {
      /* 回退到 execCommand */
    }
    try {
      const area = document.createElement("textarea");
      area.value = text;
      area.style.position = "fixed";
      area.style.opacity = "0";
      document.body.appendChild(area);
      area.select();
      const ok = document.execCommand("copy");
      area.remove();
      return ok;
    } catch (_error) {
      return false;
    }
  }

  async function downloadCurrentLog() {
    const isErrorTab = state.logTab === "error";
    const text = isErrorTab ? state.stderrLog : state.stdoutLog;
    if (text === null || text === undefined) {
      toast("没有可下载的日志");
      return;
    }
    const logPath = isErrorTab
      ? state.resolvedStderrPath || (state.details && state.details.stderr_path) || ""
      : state.resolvedStdoutPath || (state.details && state.details.stdout_path) || "";
    const name = logPath ? fileName(logPath) : `job-${state.selectedId || "log"}.log`;
    if (!window.__TYSON_WEB__ && invoke) {
      // 桌面版：系统“另存为”对话框
      try {
        const saved = await invoke("save_log_file", { fileName: name, content: String(text) });
        if (saved) toast(`已保存：${saved}`);
      } catch (error) {
        toast(`保存失败：${errText(error)}`);
      }
      return;
    }
    try {
      const blob = new Blob([String(text)], { type: "text/plain;charset=utf-8" });
      const url = URL.createObjectURL(blob);
      const link = document.createElement("a");
      link.href = url;
      link.download = name || "log.txt";
      document.body.appendChild(link);
      link.click();
      link.remove();
      setTimeout(() => URL.revokeObjectURL(url), 2000);
      toast(`已开始下载 ${name}`);
    } catch (error) {
      toast(`下载失败：${errText(error)}`);
    }
  }

  function fillLogPre(pre, raw) {
    const query = String(logSearch || "").trim();
    clear(pre);
    logSearchCount = 0;
    if (!query) {
      pre.textContent = raw;
      return;
    }
    const lowerRaw = raw.toLowerCase();
    const lowerQuery = query.toLowerCase();
    let cursor = 0;
    let count = 0;
    while (cursor <= raw.length) {
      const found = lowerRaw.indexOf(lowerQuery, cursor);
      if (found === -1) break;
      if (found > cursor) pre.append(document.createTextNode(raw.slice(cursor, found)));
      const mark = make("mark", "log-mark", raw.slice(found, found + query.length));
      if (count === logSearchIndex) mark.classList.add("current");
      pre.append(mark);
      count += 1;
      cursor = found + query.length;
    }
    if (cursor < raw.length) pre.append(document.createTextNode(raw.slice(cursor)));
    logSearchCount = count;
  }

  function updateLogSearchCount() {
    const countEl = els.logSection.querySelector(".log-search-count");
    if (!countEl) return;
    if (!String(logSearch || "").trim()) {
      countEl.textContent = "";
      return;
    }
    const total = logSearchCount || 0;
    const current = total ? Math.min(logSearchIndex, total - 1) + 1 : 0;
    countEl.textContent = `${current}/${total}`;
  }

  function refreshLogHighlight() {
    const pre = els.logSection.querySelector("pre.log-content");
    if (!pre || pre.dataset.raw === undefined) {
      updateLogSearchCount();
      return;
    }
    fillLogPre(pre, pre.dataset.raw);
    updateLogSearchCount();
    const mark = pre.querySelector("mark.log-mark.current");
    if (mark) mark.scrollIntoView({ block: "center" });
  }

  function stepLogSearch(direction) {
    const total = logSearchCount || 0;
    if (!total) return;
    logSearchIndex = (logSearchIndex + direction + total) % total;
    refreshLogHighlight();
  }

  // —— 任务统计（成功率 / 用时 / 排队等待 / 失败原因 / 按日趋势） ——
  function formatDuration(secs) {
    const total = Math.max(0, Math.round(Number(secs) || 0));
    if (total < 60) return `${total} 秒`;
    const hours = Math.floor(total / 3600);
    const minutes = Math.floor((total % 3600) / 60);
    const seconds = total % 60;
    if (hours > 0) return `${hours} 小时 ${minutes} 分`;
    return `${minutes} 分 ${seconds} 秒`;
  }

  function renderStats(stats) {
    clear(els.statsResult);
    if (!stats) {
      els.statsResult.append(make("div", "usage-empty", "暂无统计数据。"));
      return;
    }
    const cards = make("div", "stats-cards");
    const card = (label, value, hint) => {
      const box = make("div", "stats-card");
      box.append(
        make("div", "stats-card-label", label),
        make("div", "stats-card-value", value),
      );
      if (hint) box.append(make("div", "stats-card-hint", hint));
      cards.append(box);
    };
    card(
      "任务总数",
      String(stats.total || 0),
      `成功 ${stats.completed || 0} · 未成功 ${stats.failed || 0} · 运行 ${stats.running || 0} · 排队 ${stats.pending || 0}`,
    );
    card(
      "成功率",
      `${((Number(stats.success_rate) || 0) * 100).toFixed(1)}%`,
      "成功 / (成功 + 未成功)",
    );
    card(
      "平均用时",
      formatDuration(stats.avg_elapsed_secs),
      `最长 ${formatDuration(stats.max_elapsed_secs)}`,
    );
    card(
      "平均排队等待",
      formatDuration(stats.avg_wait_secs),
      `最长 ${formatDuration(stats.max_wait_secs)}（Eligible→Start）`,
    );
    card("GPU 卡时", `${(Number(stats.gpu_hours) || 0).toFixed(1)}`, "已结束任务");
    els.statsResult.append(cards);

    const failures = Array.isArray(stats.failure_reasons) ? stats.failure_reasons : [];
    const failBox = make("div", "stats-section");
    failBox.append(make("div", "stats-section-title", "失败原因 Top"));
    if (failures.length) {
      const list = make("div", "stats-fail-list");
      for (const item of failures) {
        const row = make("div", "stats-fail-row");
        row.append(
          make("span", "stats-fail-label", item.label || "-"),
          make("span", "stats-fail-count", `${item.count} 次`),
        );
        list.append(row);
      }
      failBox.append(list);
    } else {
      failBox.append(make("div", "usage-empty", "该时间范围内没有失败任务。"));
    }
    els.statsResult.append(failBox);

    const daily = Array.isArray(stats.daily) ? stats.daily : [];
    const trendBox = make("div", "stats-section");
    trendBox.append(make("div", "stats-section-title", "按日趋势"));
    if (daily.length) {
      const maxJobs = Math.max(1, ...daily.map((day) => Number(day.jobs) || 0));
      for (const day of daily) {
        const jobs = Number(day.jobs) || 0;
        const row = make("div", "stats-day-row");
        const label = make("span", "stats-day-date", String(day.date || "").slice(5));
        const track = make("div", "stats-day-track");
        const bar = make("div", "stats-day-bar");
        bar.style.width = `${Math.max(2, (jobs / maxJobs) * 100)}%`;
        const meta = make(
          "span",
          "stats-day-meta",
          `${jobs} 个 · 成功 ${day.completed || 0} · 失败 ${day.failed || 0} · ${(Number(day.gpu_hours) || 0).toFixed(1)} 卡时`,
        );
        track.append(bar, meta);
        row.append(label, track);
        row.title = `${day.date} · 任务 ${jobs} · 成功 ${day.completed || 0} · 失败 ${day.failed || 0} · GPU 卡时 ${(Number(day.gpu_hours) || 0).toFixed(2)}`;
        trendBox.append(row);
      }
    } else {
      trendBox.append(make("div", "usage-empty", "暂无按日数据。"));
    }
    els.statsResult.append(trendBox);
  }

  async function loadStats(force = false) {
    if (!invoke || statsLoading) return;
    statsLoading = true;
    els.statsError.classList.add("hidden");
    els.statsLoading.classList.remove("hidden");
    els.statsRun.disabled = true;
    try {
      const days = Number(els.statsDays.value) || 7;
      const stats = await invoke("fetch_history_stats", { days, force });
      renderStats(stats);
    } catch (error) {
      els.statsError.textContent = errText(error);
      els.statsError.classList.remove("hidden");
      clear(els.statsResult);
    } finally {
      statsLoading = false;
      els.statsLoading.classList.add("hidden");
      els.statsRun.disabled = false;
    }
  }

  function openStats() {
    els.statsModal.classList.remove("hidden");
    loadStats(false);
  }

  function closeStats() {
    els.statsModal.classList.add("hidden");
  }

  function renderDetail() {
    const row =
      ((state.snapshot && state.snapshot.jobs) || []).find(
        (job) => job.id === state.selectedId,
      ) || null;
    if (!row) {
      els.detailContent.classList.add("hidden");
      els.detailEmpty.classList.remove("hidden");
      renderTimeline();
      return;
    }
    els.detailEmpty.classList.add("hidden");
    els.detailContent.classList.remove("hidden");
    renderDetailHeader(row);
    renderDetailMeta(row);
    updateTabs();
    renderLogSection(row);
  }

  function renderStatus() {
    els.autoRefresh.checked = state.autoRefresh;
    els.refreshBtn.disabled = state.loadingSnapshot;
    els.refreshBtn.textContent = state.loadingSnapshot ? "刷新中…" : "刷新";
    els.statusDot.className = "status-dot";
    if (state.error) {
      els.statusDot.classList.add("error");
      els.statusText.textContent = "查询失败";
    } else if (state.loadingSnapshot) {
      els.statusDot.classList.add("busy");
      els.statusText.textContent = "正在查询 Slurm…";
    } else if (state.snapshot && state.snapshot.fetched_at) {
      els.statusDot.classList.add("ok");
      els.statusText.textContent = `最近刷新 ${state.snapshot.fetched_at} · 共 ${state.snapshot.jobs.length} 条任务记录`;
    } else {
      els.statusDot.classList.add("busy");
      els.statusText.textContent = "正在连接…";
    }
  }

  function renderError() {
    if (state.error) {
      els.errorBanner.textContent = `查询失败：${state.error}`;
      els.errorBanner.classList.remove("hidden");
    } else {
      els.errorBanner.classList.add("hidden");
    }
  }

  function renderAll() {
    renderNodeCards();
    renderPendingPanel();
    renderJobsTable();
    renderDetail();
    renderStatus();
    renderError();
  }

  function populateNodeFilter() {
    const nodes = [ALL_NODES, ...candidateNodeNames()];
    clear(els.nodeFilter);
    for (const node of nodes) {
      const option = document.createElement("option");
      option.value = node;
      option.textContent = node;
      els.nodeFilter.append(option);
    }
    if (!nodes.includes(state.nodeFilter)) state.nodeFilter = ALL_NODES;
    els.nodeFilter.value = state.nodeFilter;
  }

  function updateAutoRefreshLabel() {
    const seconds =
      (state.settings && state.settings.auto_refresh_seconds) ||
      DEFAULT_SETTINGS.auto_refresh_seconds;
    els.autoRefreshLabel.textContent = `自动刷新 ${seconds}s`;
  }

  function applySettingsToControls() {
    const settings = state.settings || DEFAULT_SETTINGS;
    els.prefixFilter.value = settings.job_prefix || "";
    state.autoRefresh = Boolean(settings.auto_refresh_enabled);
    els.autoRefresh.checked = state.autoRefresh;
    updateAutoRefreshLabel();
    els.stateFilter.value = state.stateFilter;
    els.historyFilter.value = state.historyRange;
    populateNodeFilter();
  }

  async function refreshSnapshot({ refreshDetails = false, force = false } = {}) {
    if (!invoke || state.loadingSnapshot) return;
    const seq = ++snapshotSeq;
    state.loadingSnapshot = true;
    state.error = "";
    renderStatus();
    renderError();
    try {
      const snapshot = await invoke("fetch_snapshot", {
        range: state.historyRange,
        force,
        since: force ? "" : state.snapshotHash || "",
      });
      if (seq !== snapshotSeq) return;
      if (!snapshot) {
        // 内容没变化：保留现有列表，不重新渲染（增量传输）。
        state.loadingSnapshot = false;
        renderStatus();
        return;
      }
      state.snapshot = snapshot;
      state.snapshotHash = snapshot._hash || "";
      state.loadingSnapshot = false;
      renderAll();
      await syncSelection({ forceDetails: refreshDetails });
      writeUrlState();
    } catch (error) {
      if (seq !== snapshotSeq) return;
      state.error = errText(error);
    } finally {
      if (seq === snapshotSeq) {
        state.loadingSnapshot = false;
        renderStatus();
        renderError();
      }
    }
  }

  async function syncSelection({ forceDetails = false } = {}) {
    const rows = filteredJobs();
    // 不再自动选中第一行：未选择时右侧显示运行时间轴，只有点击任务或深链才进入详情。
    if (state.selectedId) {
      if (rows.some((job) => job.id === state.selectedId)) {
        if (forceDetails) {
          await loadDetails(state.selectedId, { clear: false });
        } else if (!state.details && !state.loadingDetail && !state.detailError) {
          await loadDetails(state.selectedId, { clear: true });
        }
        return;
      }
      // 选中的任务已不在当前结果里（结束或筛选变化）：回到空状态时间轴。
      deselectJob();
    }
  }

  function deselectJob() {
    if (!state.selectedId && !state.details) return;
    stopLogFollow();
    detailSeq += 1;
    logSeq += 1;
    candidateSeq += 1;
    state.selectedId = null;
    state.details = null;
    state.stdoutLog = null;
    state.stderrLog = null;
    state.candidates = [];
    state.logErrors = [];
    state.resolvedStdoutPath = "";
    state.resolvedStderrPath = "";
    state.loadingDetail = false;
    state.loadingLogs = false;
    state.loadingCandidate = false;
    state.logsLoaded = false;
    state.logsFull = false;
    state.detailError = "";
    state.logTab = "output";
    renderAll();
    writeUrlState();
  }

  async function loadDetails(jobId, { clear = true } = {}) {
    if (!invoke || !jobId) return;
    stopLogFollow();
    const seq = ++detailSeq;
    logSeq += 1;
    state.selectedId = jobId;
    state.loadingDetail = true;
    state.loadingLogs = false;
    state.detailError = "";
    if (clear) {
      state.details = null;
      state.stdoutLog = null;
      state.stderrLog = null;
      state.logErrors = [];
      state.candidates = [];
      state.resolvedStdoutPath = "";
      state.resolvedStderrPath = "";
      state.logsLoaded = false;
      state.logsFull = false;
      state.logTab = "output";
    }
    renderAll();
    try {
      const details = await invoke("fetch_job_details", { jobId });
      if (seq !== detailSeq) return;
      state.details = details || null;
    } catch (error) {
      if (seq !== detailSeq) return;
      state.detailError = errText(error);
      state.details = null;
    } finally {
      if (seq === detailSeq) {
        state.loadingDetail = false;
        renderAll();
        // 预览日志只查缓存：活跃任务已被后台预取，选中即显示最后 20 行。
        if (!state.logsLoaded) loadJobLogs(jobId, { cacheOnly: true });
      }
    }
  }

  async function loadJobLogs(jobId, { force = false, cacheOnly = false } = {}) {
    if (!invoke || !jobId) return;
    const seq = ++logSeq;
    if (!cacheOnly) {
      state.loadingLogs = true;
      state.logErrors = [];
      renderDetail();
    }
    try {
      const bundle = await invoke("fetch_job_bundle", { jobId, force, cacheOnly });
      if (seq !== logSeq || jobId !== state.selectedId) return;
      if (!bundle) {
        // 缓存未命中（只查缓存模式）：保持“加载日志”按钮，不发 SSH。
        return;
      }
      if (bundle.details) state.details = bundle.details;
      state.stdoutLog = bundle.stdout_log === undefined ? null : bundle.stdout_log;
      state.stderrLog = bundle.stderr_log === undefined ? null : bundle.stderr_log;
      state.logErrors = Array.isArray(bundle.log_errors) ? bundle.log_errors : [];
      state.candidates = Array.isArray(bundle.candidates) ? bundle.candidates : [];
      state.resolvedStdoutPath = bundle.resolved_stdout_path || "";
      state.resolvedStderrPath = bundle.resolved_stderr_path || "";
      state.logsLoaded = true;
      state.logsFull = false;
    } catch (error) {
      if (seq !== logSeq) return;
      if (cacheOnly) return;
      state.logErrors = [errText(error)];
      state.logsLoaded = true;
    } finally {
      if (seq === logSeq && !cacheOnly) {
        state.loadingLogs = false;
        renderAll();
      } else if (seq === logSeq && state.logsLoaded) {
        renderAll();
      }
    }
  }

  async function loadFullLogs() {
    if (!invoke || !state.selectedId || state.loadingLogs) return;
    const jobId = state.selectedId;
    const seq = ++logSeq;
    state.loadingLogs = true;
    renderDetail();
    const lines = (state.settings && state.settings.log_lines) || 600;
    const stdoutPath = state.resolvedStdoutPath || (state.details && state.details.stdout_path) || "";
    const stderrPath = state.resolvedStderrPath || (state.details && state.details.stderr_path) || "";
    try {
      if (stdoutPath) {
        const log = await invoke("fetch_log_tail", { path: stdoutPath, lines });
        if (seq !== logSeq || jobId !== state.selectedId) return;
        state.stdoutLog = log;
      }
      if (stderrPath && stderrPath !== stdoutPath) {
        const log = await invoke("fetch_log_tail", { path: stderrPath, lines });
        if (seq !== logSeq || jobId !== state.selectedId) return;
        state.stderrLog = log;
      }
      if (seq !== logSeq || jobId !== state.selectedId) return;
      state.logsFull = true;
    } catch (error) {
      if (seq !== logSeq) return;
      state.logErrors = [errText(error)];
    } finally {
      if (seq === logSeq) {
        state.loadingLogs = false;
        renderAll();
      }
    }
  }

  async function refreshLogs() {
    if (!state.selectedId) return;
    const wasFull = state.logsFull;
    // 首次加载可命中预取缓存（尾 20 行预览）；“刷新日志”强制拉新。
    await loadJobLogs(state.selectedId, { force: Boolean(state.logsLoaded) });
    if (wasFull) await loadFullLogs();
  }

  function stopLogFollow() {
    if (state.logFollow && state.logFollow.timer) clearInterval(state.logFollow.timer);
    state.logFollow = null;
  }

  async function toggleLogFollow(path) {
    if (state.logFollow && state.logFollow.timer) {
      stopLogFollow();
      renderDetail();
      return;
    }
    if (!invoke || !path) return;
    try {
      // 不传 sinceLine 只取总行数，作为跟随起点。
      const meta = await invoke("fetch_log_follow", { path });
      const start = Number(meta.total_lines) || 0;
      state.logFollow = { path, lines: start, timer: null };
      state.logFollow.timer = setInterval(() => pollLogFollow(), 2000);
      renderDetail();
      toast(`开始跟随日志（当前 ${start} 行，每 2 秒拉取新增）`);
    } catch (error) {
      toast(errText(error));
    }
  }

  async function pollLogFollow() {
    const follow = state.logFollow;
    if (!follow || !invoke) return;
    try {
      const result = await invoke("fetch_log_follow", {
        path: follow.path,
        sinceLine: follow.lines,
      });
      if (state.logFollow !== follow) return;
      follow.lines = Number(result.total_lines) || follow.lines;
      const added = String(result.added || "");
      if (added.trim()) {
        const current = state.stdoutLog || "";
        state.stdoutLog = current ? current + added : added;
        if (state.stdoutLog.length > 600000) {
          state.stdoutLog = state.stdoutLog.slice(-400000);
        }
        renderDetail();
      }
    } catch (error) {
      stopLogFollow();
      renderDetail();
      toast(errText(error));
    }
  }

  async function loadCandidateLog(path) {
    if (!invoke || !path || !state.selectedId || state.loadingCandidate) return;
    const seq = ++candidateSeq;
    const jobId = state.selectedId;
    state.loadingCandidate = true;
    renderDetail();
    try {
      const log = await invoke("fetch_log_tail", {
        path,
        lines: (state.settings && state.settings.log_lines) || 600,
      });
      if (seq !== candidateSeq || jobId !== state.selectedId) return;
      state.resolvedStdoutPath = path;
      state.stdoutLog = log;
      state.logsFull = true;
      state.logTab = "output";
      state.logErrors = [];
    } catch (error) {
      if (seq !== candidateSeq) return;
      state.logErrors = [`读取候选日志失败：${errText(error)}`];
    } finally {
      if (seq === candidateSeq) {
        state.loadingCandidate = false;
        renderAll();
      }
    }
  }

  function nodeInfoByName(name) {
    return availableNodes.find((node) => node.name === name) || null;
  }

  function candidateNodeNames() {
    const names = new Set(availableNodes.map((node) => node.name));
    if (state.settings) {
      for (const name of state.settings.nodes || []) names.add(name);
      for (const name of (state.settings.monitor && state.settings.monitor.nodes) || []) {
        names.add(name);
      }
    }
    for (const name of settingsSelectedNodes) names.add(name);
    for (const name of schedulerSelectedNodes) names.add(name);
    return Array.from(names).sort((a, b) => a.localeCompare(b));
  }

  function renderNodePicker(listEl, summaryEl, selectedSet, query, onChanged) {
    clear(listEl);
    const needle = String(query || "").trim().toLowerCase();
    const names = candidateNodeNames().filter(
      (name) => !needle || name.toLowerCase().includes(needle),
    );
    if (!names.length) {
      listEl.append(
        make(
          "div",
          "node-check-empty",
          availableNodesLoading
            ? "正在读取集群节点…"
            : availableNodesError
              ? `无法读取节点列表：${availableNodesError}`
              : "没有匹配的节点",
        ),
      );
      summaryEl.textContent = `已选 ${selectedSet.size} 个`;
      return;
    }
    for (const name of names) {
      const info = nodeInfoByName(name);
      const label = make("label", "node-check");
      const checkbox = document.createElement("input");
      checkbox.type = "checkbox";
      checkbox.checked = selectedSet.has(name);
      checkbox.addEventListener("change", () => {
        if (checkbox.checked) selectedSet.add(name);
        else selectedSet.delete(name);
        onChanged();
      });
      label.append(checkbox, make("span", "node-check-name", name));
      if (info) {
        label.append(
          make("span", "node-check-meta", `${info.partition} · ${info.state}`),
        );
      }
      listEl.append(label);
    }
    summaryEl.textContent = `已选 ${selectedSet.size} 个${availableNodesError ? " · 节点列表加载失败" : ""}`;
    if (availableNodesError) {
      summaryEl.title = `节点列表读取失败：${availableNodesError}`;
    } else {
      summaryEl.removeAttribute("title");
    }
  }

  function renderSettingsNodePicker() {
    renderNodePicker(
      els.settingNodeList,
      els.settingNodeSummary,
      settingsSelectedNodes,
      settingsNodeQuery,
      () => renderSettingsNodePicker(),
    );
  }

  function renderSchedulerNodePicker() {
    renderNodePicker(
      els.schedulerNodeList,
      els.schedulerNodeSummary,
      schedulerSelectedNodes,
      schedulerNodeQuery,
      () => {
        schedulerDraftDirty = true;
        renderSchedulerNodePicker();
      },
    );
  }

  async function loadAvailableNodes(force = false) {
    if (!invoke || availableNodesLoading) return;
    if (!force && availableNodes.length) return;
    availableNodesLoading = true;
    try {
      const nodes = await invoke("fetch_available_nodes");
      if (Array.isArray(nodes)) availableNodes = nodes;
      availableNodesError = "";
    } catch (error) {
      availableNodesError = errText(error);
    } finally {
      availableNodesLoading = false;
      populateNodeFilter();
      renderSettingsNodePicker();
      renderSchedulerNodePicker();
    }
  }

  function fillSettingsForm(settings) {
    $id("setting-host").value = settings.host || "";
    $id("setting-user").value = settings.user || "";
    $id("setting-port").value = settings.port || 10022;
    $id("setting-identity").value = settings.identity || "";
    $id("setting-log-lines").value = settings.log_lines || 600;
    els.settingCacheDir.value = settings.cache_dir || "";
    els.settingCacheKeep.value = settings.cache_keep || 10;
    els.settingCacheMaxMb.value = settings.cache_max_mb || 50;
    // 文件夹选择只在桌面版可用；网页版缓存在服务器上，直接填路径。
    if (window.__TYSON_WEB__ && els.settingCacheDirPick) {
      els.settingCacheDirPick.classList.add("hidden");
    }
    const email = settings.email || DEFAULT_SETTINGS.email;
    populateEmailScanOptions();
    els.emailEnabled.checked = Boolean(email.enabled);
    els.emailHost.value = email.smtp_host || "";
    els.emailPort.value = email.smtp_port || 465;
    els.emailSecurity.value = email.smtp_security || "ssl";
    els.emailUser.value = email.smtp_user || "";
    els.emailPassword.value = email.smtp_password || "";
    els.emailPassword.placeholder = email.has_password
      ? "已设置（留空保持不变）"
      : "授权码（不是登录密码）";
    els.emailFrom.value = email.from || "";
    els.emailTo.value = email.to || "";
    els.emailKeyword.value = email.keyword || "";
    if (els.emailNodes) els.emailNodes.value = email.nodes || "";
    if (els.emailNotifyStart) els.emailNotifyStart.checked = Boolean(email.notify_start);
    if (els.emailNotifySuccess) els.emailNotifySuccess.checked = email.notify_success !== false;
    if (els.emailNotifyFailure) els.emailNotifyFailure.checked = email.notify_failure !== false;
    if (els.webhookKind) els.webhookKind.value = email.webhook_kind || "none";
    if (els.webhookUrl) els.webhookUrl.value = email.webhook_url || "";
    if (els.webhookStatus) els.webhookStatus.textContent = "";
    if (els.emailScan) {
      const scanValue = email.scan || "1m";
      const isPreset = EMAIL_SCAN_OPTIONS.some((option) => option.value === scanValue);
      els.emailScan.value = isPreset ? scanValue : "custom";
      if (els.emailScanCustom) els.emailScanCustom.value = isPreset ? "" : scanValue;
      toggleEmailScanCustom();
    }
    if (window.__TYSON_WEB__) {
      if (els.emailEnabledLabel) els.emailEnabledLabel.textContent = "开启我的邮件提醒（仅本浏览器）";
      // 网页版：发件邮箱由管理员在服务器环境变量里配置，界面不暴露。
      if (els.emailAdmin) els.emailAdmin.classList.add("hidden");
      if (els.emailScanLabel) els.emailScanLabel.classList.remove("hidden");
      if (els.emailScan) els.emailScan.classList.remove("hidden");
      els.emailHint.textContent =
        "网页版：管理员统一配置发件邮箱；你的收件邮箱只保存在本浏览器（localStorage）。请保持本页面开启，浏览器按所选时间扫描任务状态，任务结束时由管理员邮箱发信（关闭页面后不再发送）。";
    } else {
      if (els.emailEnabledLabel) els.emailEnabledLabel.textContent = "启用邮件提醒";
      if (els.emailAdmin) els.emailAdmin.classList.remove("hidden");
      if (els.emailScanLabel) els.emailScanLabel.classList.remove("hidden");
      if (els.emailScan) els.emailScan.classList.remove("hidden");
      if (els.emailAdminTitle) els.emailAdminTitle.textContent = "发件邮箱（SMTP）";
      if (els.emailAdminHint) {
        els.emailAdminHint.textContent =
          "QQ/163 邮箱需开启 SMTP 并生成授权码（不是登录密码）。桌面版保存在本机设置。";
      }
      if (els.emailAdmin) els.emailAdmin.open = !email.has_password;
      els.emailHint.textContent =
        "桌面版：邮件提醒与 Windows 通知是两套独立机制——这里按所选“定时扫描”由本机后台扫描任务并发邮件（关闭窗口后在托盘继续运行）；Windows 通知请在“定时提醒”页单独设置。";
    }
    settingsSelectedNodes = new Set(settings.nodes || []);
    settingsNodeQuery = "";
    if (els.settingNodeSearch) els.settingNodeSearch.value = "";
    renderSettingsNodePicker();
  }

  function fillAutoRefreshForm() {
    els.settingAutoRefresh.checked = Boolean(state.autoRefresh);
    const seconds =
      (state.settings && state.settings.auto_refresh_seconds) ||
      DEFAULT_SETTINGS.auto_refresh_seconds;
    els.settingAutoRefreshSeconds.value = seconds;
  }

  function switchSettingsTab(tab) {
    currentSettingsTab = tab;
    document.querySelectorAll(".settings-tab").forEach((button) => {
      button.classList.toggle("active", button.dataset.settingsTab === tab);
    });
    document.querySelectorAll(".settings-panel").forEach((panel) => {
      panel.classList.toggle("active", panel.dataset.settingsPanel === tab);
    });
    if (tab === "scheduler") refreshSchedulerStatus();
    if (tab === "email") refreshEmailStatus();
    if (tab === "nodes" || tab === "scheduler") loadAvailableNodes();
  }

  function populateEmailScanOptions() {
    if (!els.emailScan || els.emailScan.options.length) return;
    for (const option of EMAIL_SCAN_OPTIONS) {
      const element = document.createElement("option");
      element.value = option.value;
      element.textContent = option.label;
      els.emailScan.append(element);
    }
  }

  function toggleEmailScanCustom() {
    if (!els.emailScan || !els.emailScanCustom) return;
    const custom = els.emailScan.value === "custom";
    els.emailScanCustom.classList.toggle("hidden", !custom);
    if (custom) els.emailScanCustom.focus();
  }

  // 解析 cron 单段：支持 *、*/n、a-b、a-b/n、a,b,c、n；周 0=周日（7 也当周日）。
  function parseCronField(text, min, max, isDow) {
    const values = [];
    for (const raw of String(text).split(",")) {
      const part = raw.trim();
      if (!part) return null;
      let rangePart = part;
      let step = 1;
      if (part.includes("/")) {
        const pieces = part.split("/");
        if (pieces.length !== 2) return null;
        rangePart = pieces[0];
        step = Number(pieces[1]);
        if (!Number.isInteger(step) || step <= 0) return null;
      }
      let start;
      let end;
      if (rangePart === "*") {
        start = min;
        end = max;
      } else if (rangePart.includes("-")) {
        const pieces = rangePart.split("-");
        if (pieces.length !== 2) return null;
        let a = Number(pieces[0]);
        let b = Number(pieces[1]);
        if (isDow && b === 7) b = 6;
        if (!Number.isInteger(a) || !Number.isInteger(b) || a > b || a < min || b > max) return null;
        start = a;
        end = b;
      } else {
        let n = Number(rangePart);
        if (isDow && n === 7) n = 0;
        if (!Number.isInteger(n) || n < min || n > max) return null;
        start = n;
        end = part.includes("/") ? max : n;
      }
      for (let value = start; value <= end; value += step) values.push(value);
    }
    if (!values.length) return null;
    return Array.from(new Set(values)).sort((x, y) => x - y);
  }

  function parseCron(text) {
    const fields = String(text).trim().split(/\s+/);
    if (fields.length !== 5) return null;
    const minutes = parseCronField(fields[0], 0, 59, false);
    const hours = parseCronField(fields[1], 0, 23, false);
    const doms = parseCronField(fields[2], 1, 31, false);
    const months = parseCronField(fields[3], 1, 12, false);
    const dows = parseCronField(fields[4], 0, 6, true);
    if (!minutes || !hours || !doms || !months || !dows) return null;
    return {
      minutes,
      hours,
      doms,
      months,
      dows,
      domAny: fields[2] === "*",
      dowAny: fields[4] === "*",
    };
  }

  function cronDayMatches(spec, date) {
    const domOk = spec.doms.includes(date.getDate());
    const dowOk = spec.dows.includes(date.getDay());
    if (spec.domAny && spec.dowAny) return true;
    if (spec.domAny) return dowOk;
    if (spec.dowAny) return domOk;
    return domOk || dowOk;
  }

  function nextCronAt(spec, now) {
    const t = new Date(now);
    t.setSeconds(0, 0);
    t.setMinutes(t.getMinutes() + 1);
    const limit = now + 366 * 24 * 3600 * 1000;
    let guard = 0;
    while (t.getTime() <= limit && guard < 600000) {
      guard += 1;
      if (!spec.months.includes(t.getMonth() + 1)) {
        t.setMonth(t.getMonth() + 1, 1);
        t.setHours(0, 0, 0, 0);
        continue;
      }
      if (!cronDayMatches(spec, t)) {
        t.setDate(t.getDate() + 1);
        t.setHours(0, 0, 0, 0);
        continue;
      }
      if (!spec.hours.includes(t.getHours())) {
        t.setHours(t.getHours() + 1, 0, 0, 0);
        continue;
      }
      if (!spec.minutes.includes(t.getMinutes())) {
        t.setMinutes(t.getMinutes() + 1, 0, 0);
        continue;
      }
      return t.getTime();
    }
    return null;
  }

  // 解析“定时扫描”设置：间隔（s/m/h/d）、每天 HH:MM / daily:HH:MM、hourly、5 段 cron。
  function parseScanValue(value) {
    const text = String(value || "").trim();
    if (!text) return null;
    if (text === "hourly") {
      const spec = parseCron("0 * * * *");
      return spec ? { type: "cron", spec } : null;
    }
    const interval = text.match(/^(\d+)([smhd])$/);
    if (interval) {
      const amount = Number(interval[1]);
      const unit = interval[2];
      const factor = { s: 1000, m: 60000, h: 3600000, d: 86400000 }[unit];
      if (unit === "s" && amount < 10) return null;
      if (amount < 1) return null;
      return { type: "interval", ms: amount * factor };
    }
    const daily = text.match(/^(?:daily:)?(\d{1,2}):(\d{2})$/);
    if (daily) {
      const hour = Number(daily[1]);
      const minute = Number(daily[2]);
      if (hour < 24 && minute < 60) return { type: "daily", hour, minute };
      return null;
    }
    const spec = parseCron(text);
    if (spec) return { type: "cron", spec };
    return null;
  }

  function nextEmailScanAt(scan, now) {
    const parsed = parseScanValue(scan);
    if (!parsed) return now + 60000;
    if (parsed.type === "interval") return now + parsed.ms;
    if (parsed.type === "daily") {
      const date = new Date(now);
      date.setHours(parsed.hour, parsed.minute, 0, 0);
      if (date.getTime() <= now) date.setDate(date.getDate() + 1);
      return date.getTime();
    }
    if (parsed.type === "cron") {
      return nextCronAt(parsed.spec, now) || now + 60000;
    }
    return now + 60000;
  }

  function renderEmailStatusLine() {
    if (!els.emailStatus) return;
    const parts = [];
    if (emailServerStatusText) parts.push(emailServerStatusText);
    if (emailScanStatus) parts.push(emailScanStatus);
    els.emailStatus.textContent = parts.join(" · ");
  }

  function emailResultLabel(status) {
    switch (status && status.last_result) {
      case "idle":
        return "尚未扫描";
      case "baseline":
        return "已建立基线（不补发历史）";
      case "success":
        return "扫描正常，无新结束任务";
      case "notified":
        return "已发送通知";
      case "error":
        return "出错";
      default:
        return (status && status.last_result) || "尚未扫描";
    }
  }

  function formatScanLabel(scan) {
    const value = String(scan || "1m");
    const preset = EMAIL_SCAN_OPTIONS.find((option) => option.value === value);
    if (preset) return preset.label;
    const interval = value.match(/^(\d+)([smhd])$/);
    if (interval) {
      const unit = { s: "秒", m: "分钟", h: "小时", d: "天" }[interval[2]];
      return `每 ${interval[1]} ${unit}`;
    }
    const daily = value.match(/^(?:daily:)?(\d{1,2}):(\d{2})$/);
    if (daily) return `每天 ${String(daily[1]).padStart(2, "0")}:${daily[2]}`;
    return `cron：${value}`;
  }

  function renderEmailStatusCard() {
    if (!els.emailStatusCard) return;
    clear(els.emailStatusCard);
    const email = (state.settings && state.settings.email) || {};
    const data = emailStatusData || {};
    const webhookOn = Boolean(email.webhook_enabled && email.webhook_kind && email.webhook_kind !== "none");
    const enabled = Boolean(email.enabled || webhookOn);
    const head = make("div", "scheduler-status-head");
    head.append(make("span", "scheduler-task-name", "邮件提醒"));
    let badgeClass = "paused";
    let badgeLabel = "未启用";
    if (enabled && !data.smtp_configured && !webhookOn) {
      badgeClass = "missing";
      badgeLabel = "发件邮箱未配置";
    } else if (enabled) {
      badgeClass = "enabled";
      badgeLabel = "已启用";
    }
    head.append(make("span", `scheduler-state-badge ${badgeClass}`, badgeLabel));
    els.emailStatusCard.append(head);

    const grid = make("div", "scheduler-status-grid");
    const add = (label, value) => {
      grid.append(
        make("div", "scheduler-status-label", label),
        make("div", "scheduler-status-value", value),
      );
    };
    const nextScan = data.next_scan_at
      ? formatMonitorTime(data.next_scan_at)
      : enabled
        ? "即将扫描"
        : "已关闭";
    add("下次扫描", enabled ? nextScan : "已关闭");
    add("上次扫描", formatMonitorTime(data.last_scan_at));
    add("上次结果", emailResultLabel(data));
    if (data.last_error) add("错误信息", data.last_error);
    const total = Number(data.active_total) || 0;
    const matched = Number(data.active_matched) || 0;
    const keyword = String(email.keyword || "").trim();
    add(
      "当前活动",
      `${total} 个运行中任务${keyword ? `（符合关键词 ${matched} 个）` : ""}`,
    );
    add("上次发信", data.last_sent_at ? formatMonitorTime(data.last_sent_at) : "尚未发信");
    add("扫描间隔", formatScanLabel(email.scan));
    add("任务名关键词", keyword || "全部任务");
    add("收件邮箱", String(email.to || "").trim() || "未填写");
    add(
      "发件邮箱",
      data.smtp_user
        ? `${data.smtp_user}${data.smtp_host ? "（" + data.smtp_host + "）" : ""}`
        : "未配置",
    );
    add(
      "提醒事件",
      [
        email.notify_start ? "任务开始" : null,
        email.notify_success !== false ? "成功完成" : null,
        email.notify_failure !== false ? "失败 / 取消" : null,
      ]
        .filter(Boolean)
        .join(" / ") || "无",
    );
    add("节点过滤", String(email.nodes || "").trim() || "全部节点");
    add(
      "群机器人",
      webhookOn
        ? { wecom: "企业微信", dingtalk: "钉钉", feishu: "飞书" }[email.webhook_kind] || email.webhook_kind
        : "未启用",
    );
    els.emailStatusCard.append(grid);

    const finished = Array.isArray(data.last_finished) ? data.last_finished : [];
    if (finished.length) {
      const box = make("div", "scheduler-finished");
      box.append(make("div", "scheduler-finished-title", `上次通知任务（${finished.length} 个）`));
      for (const job of finished.slice(0, 4)) {
        box.append(
          make(
            "div",
            "scheduler-finished-item",
            `${job.job_id} · ${job.job_name} · ${job.state} · ${job.nodes} · exit ${job.exit_code}`,
          ),
        );
      }
      if (finished.length > 4) {
        box.append(make("div", "scheduler-finished-more", `另有 ${finished.length - 4} 个任务`));
      }
      els.emailStatusCard.append(box);
    }
  }

  async function refreshEmailStatus() {
    if (!invoke || !els.emailStatus) return;
    try {
      const status = (await invoke("get_email_status")) || {};
      const data = { ...status };
      if (window.__TYSON_WEB__) {
        let scanState = {};
        try {
          scanState = JSON.parse(localStorage.getItem("tyson-web-email-scan-v1") || "{}") || {};
        } catch (_error) {
          scanState = {};
        }
        const lastScanAt = Number(scanState.lastScanAt) || 0;
        data.last_scan_at = lastScanAt ? new Date(lastScanAt).toISOString() : null;
        data.last_result = scanState.lastResult || "idle";
        data.active_total = Number(scanState.activeTotal) || 0;
        data.active_matched = Number(scanState.activeMatched) || 0;
        data.last_finished = Array.isArray(scanState.lastFinished) ? scanState.lastFinished : [];
        data.next_scan_at = emailNextScanAt ? new Date(emailNextScanAt).toISOString() : null;
        if (!data.last_sent_at && scanState.lastSentAt) {
          data.last_sent_at = new Date(Number(scanState.lastSentAt)).toISOString();
        }
      }
      emailStatusData = data;
      if (data.last_error) {
        emailServerStatusText = `最近邮件错误：${data.last_error}`;
      } else if (data.last_sent_at) {
        emailServerStatusText = `最近发信：${formatMonitorTime(data.last_sent_at)}`;
      } else if (data.smtp_configured) {
        emailServerStatusText = "发件邮箱已配置";
      } else {
        emailServerStatusText = window.__TYSON_WEB__
          ? "管理员尚未配置发件邮箱（SMTP）"
          : "尚未配置发件邮箱（SMTP）";
      }
      if (!window.__TYSON_WEB__) {
        emailScanStatus = "";
      }
    } catch (error) {
      emailServerStatusText = `读取邮件状态失败：${errText(error)}`;
    }
    renderEmailStatusLine();
    renderEmailStatusCard();
  }

  // —— 网页版：客户端定时扫描任务状态，发现开始/结束任务后通知管理员邮箱或群机器人 ——
  function emailJobMatches(email, job) {
    const keyword = String(email.keyword || "").trim().toLowerCase();
    if (keyword && !String(job.name || "").toLowerCase().includes(keyword)) return false;
    const nodes = String(email.nodes || "")
      .split(/[,;\s]+/)
      .map((item) => item.trim().toLowerCase())
      .filter(Boolean);
    if (nodes.length) {
      const jobNodes = String(job.nodes || "")
        .toLowerCase()
        .split(",")
        .map((item) => item.trim());
      if (!nodes.some((node) => jobNodes.includes(node))) return false;
    }
    return true;
  }

  function webhookLines(kind, jobs) {
    if (kind === "started") {
      return {
        title: `Tyson Slurm：任务开始（${jobs.length} 个）`,
        lines: jobs.map(
          (job) =>
            `· ${job.job_name} (#${job.job_id}) — ${job.state} · 节点 ${job.nodes} · ${job.gpus || 0} GPU`,
        ),
      };
    }
    const failed = jobs.filter((job) => job.state !== "COMPLETED").length;
    const title =
      failed === 0
        ? `Tyson Slurm：任务完成（${jobs.length} 个）`
        : failed === jobs.length
          ? `Tyson Slurm：任务结束（${jobs.length} 个，均未成功）`
          : `Tyson Slurm：任务结束（${jobs.length} 个，${failed} 个未成功）`;
    return {
      title,
      lines: jobs.map(
        (job) =>
          `· ${job.job_name} (#${job.job_id}) — ${job.state} · 节点 ${job.nodes} · exit ${job.exit_code} · 用时 ${job.elapsed}`,
      ),
    };
  }

  async function sendWebhookBatch(email, kind, jobs) {
    if (!email.webhook_enabled || !email.webhook_kind || email.webhook_kind === "none" || !email.webhook_url) return;
    const message = webhookLines(kind, jobs);
    await invoke("send_webhook", {
      kind: email.webhook_kind,
      url: email.webhook_url,
      title: message.title,
      lines: message.lines,
    });
  }

  async function runEmailScan() {
    if (!invoke || !window.__TYSON_WEB__ || emailScanRunning) return;
    const email = (state.settings && state.settings.email) || {};
    const emailReady = Boolean(email.enabled && email.to);
    const webhookReady = Boolean(
      email.webhook_enabled && email.webhook_kind && email.webhook_kind !== "none" && email.webhook_url,
    );
    if (!emailReady && !webhookReady) return;
    emailScanRunning = true;
    try {
      const scanKey = "tyson-web-email-scan-v1";
      let scanState = {};
      try {
        scanState = JSON.parse(localStorage.getItem(scanKey) || "{}") || {};
      } catch (_error) {
        scanState = {};
      }
      const now = Date.now();
      const lastScanAt = Number(scanState.lastScanAt) || 0;
      const previousIds = Array.isArray(scanState.activeIds) ? scanState.activeIds : null;
      const previousStates =
        scanState.activeStates && typeof scanState.activeStates === "object"
          ? scanState.activeStates
          : null;
      const notified = Array.isArray(scanState.notified) ? scanState.notified : [];
      const active = await invoke("fetch_snapshot", { range: "active" });
      const activeJobs = (active && active.jobs) || [];
      const activeIds = activeJobs.map((job) => job.id);
      const activeStates = {};
      for (const job of activeJobs) activeStates[job.id] = baseState(job.state);
      const runningJobs = activeJobs.filter((job) => stateRank(job.state) === 0);
      const activeTotal = runningJobs.length;
      const activeMatched = runningJobs.filter((job) => emailJobMatches(email, job)).length;
      const activeSet = new Set(activeIds);
      const newlyNotified = [];
      const started = [];
      // 首次扫描或离开超过 6 小时：只建立基线，不补发历史任务。
      const canNotify = previousIds !== null && lastScanAt > 0 && now - lastScanAt <= 6 * 3600 * 1000;
      if (canNotify) {
        // 任务开始：新出现为 RUNNING，或由 PENDING 变为 RUNNING
        if (email.notify_start) {
          for (const job of runningJobs) {
            const prevState = previousStates ? previousStates[job.id] : undefined;
            const wasRunning = prevState !== undefined ? stateRank(prevState) === 0 : false;
            if (wasRunning) continue;
            if (!emailJobMatches(email, job)) continue;
            started.push({
              job_id: job.id,
              job_name: job.name || "",
              state: "RUNNING",
              nodes: job.nodes || "",
              exit_code: "",
              elapsed: job.elapsed || "0:00",
              end: "",
              gpus: job.gpus || 0,
            });
          }
        }
        // 任务结束：活跃列表消失 + 24h 快照为终态
        const vanished = previousIds.filter((id) => !activeSet.has(id));
        if (vanished.length) {
          const recent = await invoke("fetch_snapshot", { range: "24h" });
          const rows = (recent && recent.jobs) || [];
          for (const row of rows) {
            if (!vanished.includes(row.id)) continue;
            if (!isTerminalState(row.state)) continue;
            if (!emailJobMatches(email, row)) continue;
            const completed = baseState(row.state) === "COMPLETED";
            if (completed && email.notify_success === false) continue;
            if (!completed && email.notify_failure === false) continue;
            const endMs = parseTimeMs(row.end);
            if (endMs !== null && endMs < lastScanAt - 5 * 60 * 1000) continue;
            const key = `${row.id}|${row.end}|${baseState(row.state)}`;
            if (notified.includes(key)) continue;
            if (newlyNotified.some((item) => item.key === key)) continue;
            newlyNotified.push({
              id: row.id,
              key,
              info: {
                job_id: row.id,
                job_name: row.name || "",
                state: baseState(row.state),
                nodes: row.nodes || "",
                exit_code: row.exit_code || "",
                elapsed: row.elapsed || "",
                end: row.end || "",
                gpus: row.gpus || 0,
              },
            });
          }
        }
      }
      let nextActiveIds = activeIds;
      let sendError = "";
      let sentNow = false;
      if (started.length) {
        try {
          if (emailReady) {
            await invoke("notify_job_started", {
              email: email.to,
              jobIds: started.map((job) => job.job_id),
            });
          }
          if (webhookReady) await sendWebhookBatch(email, "started", started);
          sentNow = true;
        } catch (error) {
          sendError = errText(error);
        }
      }
      if (newlyNotified.length) {
        try {
          if (emailReady) {
            await invoke("notify_job_finished", {
              email: email.to,
              jobIds: newlyNotified.map((item) => item.id),
            });
          }
          if (webhookReady) {
            await sendWebhookBatch(
              email,
              "finished",
              newlyNotified.map((item) => item.info),
            );
          }
          for (const item of newlyNotified) notified.push(item.key);
          sentNow = true;
        } catch (error) {
          sendError = errText(error);
          // 发送失败：保留旧基线，下次扫描重试这些任务。
          nextActiveIds = Array.from(new Set([...(previousIds || []), ...activeIds]));
        }
      }
      const lastFinished =
        newlyNotified.length && !sendError
          ? newlyNotified.map((item) => item.info)
          : scanState.lastFinished || [];
      const lastResult = sendError
        ? "error"
        : sentNow
          ? "notified"
          : !canNotify
            ? "baseline"
            : "success";
      const nextState = {
        lastScanAt: now,
        activeIds: nextActiveIds,
        activeStates,
        notified: notified.slice(-300),
        activeTotal,
        activeMatched,
        lastResult,
        lastFinished: Array.isArray(lastFinished) ? lastFinished.slice(-30) : [],
        lastSentAt: sentNow ? now : scanState.lastSentAt || null,
      };
      try {
        localStorage.setItem(scanKey, JSON.stringify(nextState));
      } catch (_error) {
        /* localStorage 不可用时仅本次会话内去重 */
      }
      emailScanStatus = sendError
        ? `通知发送失败：${sendError}`
        : `上次扫描 ${formatClock(now)}${newlyNotified.length + started.length ? ` · 已通知 ${newlyNotified.length + started.length} 个任务` : ""}`;
      renderEmailStatusLine();
      refreshEmailStatus();
    } catch (error) {
      emailScanStatus = `扫描失败：${errText(error)}`;
      renderEmailStatusLine();
    } finally {
      emailScanRunning = false;
    }
  }

  function emailSchedulerTick() {
    if (!window.__TYSON_WEB__ || !invoke) return;
    const email = (state.settings && state.settings.email) || {};
    const emailReady = Boolean(email.enabled && email.to);
    const webhookReady = Boolean(
      email.webhook_enabled && email.webhook_kind && email.webhook_kind !== "none" && email.webhook_url,
    );
    if (!emailReady && !webhookReady) return;
    const now = Date.now();
    if (!emailNextScanAt) emailNextScanAt = nextEmailScanAt(email.scan, now);
    if (now >= emailNextScanAt) {
      emailNextScanAt = nextEmailScanAt(email.scan, now);
      runEmailScan();
    }
  }

  async function sendTestEmail() {
    if (!invoke) return;
    const to = els.emailTo.value.trim();
    if (!to) {
      showSettingsError("请先填写收件邮箱。");
      return;
    }
    els.settingsError.classList.add("hidden");
    els.emailStatus.textContent = "正在发送测试邮件…";
    try {
      await invoke("send_test_email", { email: to });
      els.emailStatus.textContent = `测试邮件已发送到 ${to}，请查收（可能进垃圾箱）。`;
    } catch (error) {
      els.emailStatus.textContent = "";
      showSettingsError(`测试邮件发送失败：${errText(error)}`);
    }
  }

  async function sendWebhookTest() {
    if (!invoke) return;
    const kind = els.webhookKind ? els.webhookKind.value : "none";
    const url = els.webhookUrl ? els.webhookUrl.value.trim() : "";
    if (kind === "none" || !url) {
      showSettingsError("请先选择群机器人类型并填写 Webhook 地址。");
      return;
    }
    els.settingsError.classList.add("hidden");
    if (els.webhookStatus) els.webhookStatus.textContent = "正在发送测试消息…";
    try {
      await invoke("test_webhook", { kind, url });
      if (els.webhookStatus) els.webhookStatus.textContent = "测试消息已发送，请查看群消息。";
    } catch (error) {
      if (els.webhookStatus) els.webhookStatus.textContent = "";
      showSettingsError(`群机器人测试失败：${errText(error)}`);
    }
  }

  function showSettingsError(message) {
    els.settingsError.textContent = message;
    els.settingsError.classList.remove("hidden");
  }

  function openSettings(tab = "connection") {
    fillSettingsForm(state.settings || DEFAULT_SETTINGS);
    fillAutoRefreshForm();
    if (schedulerStatus) {
      populateSchedulerForm(schedulerStatus);
    } else {
      const monitor =
        (state.settings && state.settings.monitor) || DEFAULT_SETTINGS.monitor;
      schedulerSelectedNodes = new Set(monitor.nodes || []);
      schedulerNodeQuery = "";
      if (els.schedulerNodeSearch) els.schedulerNodeSearch.value = "";
      els.schedulerInterval.value = monitor.interval_minutes || 20;
      els.schedulerPrefix.value = monitor.job_prefix || "";
      schedulerDraftDirty = false;
      renderSchedulerNodePicker();
    }
    els.settingsError.classList.add("hidden");
    els.settingsModal.classList.remove("hidden");
    switchSettingsTab(tab);
    loadAvailableNodes();
    refreshSchedulerStatus();
  }

  function closeSettings() {
    els.settingsModal.classList.add("hidden");
  }

  async function saveSettingsFromForm() {
    if (!invoke) return;
    const host = $id("setting-host").value.trim();
    const user = $id("setting-user").value.trim();
    const port = Number($id("setting-port").value);
    const identity = $id("setting-identity").value.trim();
    const nodes = Array.from(settingsSelectedNodes);
    const logLines = Math.max(
      50,
      Math.min(5000, Number($id("setting-log-lines").value) || 600),
    );
    const autoEnabled = els.settingAutoRefresh.checked;
    const autoSeconds = Number(els.settingAutoRefreshSeconds.value);
    const cacheDir = els.settingCacheDir.value.trim();
    const cacheKeep = Number(els.settingCacheKeep.value) || 10;
    const cacheMaxMb = Number(els.settingCacheMaxMb.value) || 50;
    const email = {
      enabled: els.emailEnabled.checked,
      smtp_host: els.emailHost.value.trim(),
      smtp_port: Number(els.emailPort.value) || 465,
      smtp_security: els.emailSecurity.value || "ssl",
      smtp_user: els.emailUser.value.trim(),
      smtp_password: els.emailPassword.value,
      from: els.emailFrom.value.trim(),
      to: els.emailTo.value.trim(),
      keyword: els.emailKeyword.value.trim(),
      scan: (els.emailScan && els.emailScan.value) || "1m",
      nodes: els.emailNodes ? els.emailNodes.value.trim() : "",
      notify_start: els.emailNotifyStart ? els.emailNotifyStart.checked : false,
      notify_success: els.emailNotifySuccess ? els.emailNotifySuccess.checked : true,
      notify_failure: els.emailNotifyFailure ? els.emailNotifyFailure.checked : true,
      webhook_kind: els.webhookKind ? els.webhookKind.value || "none" : "none",
      webhook_url: els.webhookUrl ? els.webhookUrl.value.trim() : "",
      webhook_enabled: false,
    };
    email.webhook_enabled = email.webhook_kind !== "none" && Boolean(email.webhook_url);
    let scanValue = (els.emailScan && els.emailScan.value) || "1m";
    if (scanValue === "custom") {
      const custom = (els.emailScanCustom && els.emailScanCustom.value.trim()) || "";
      if (!custom || !parseScanValue(custom)) {
        showSettingsError("自定义定时格式不正确：可用 45s / 3m / 2h / 1d / 07:30，或 5 段 cron（如 */15 * * * *、0 8 * * 1-5）。");
        return;
      }
      scanValue = custom;
    }
    email.scan = scanValue;
    const emailAddresses = email.to.split(/[,;\s]+/).filter(Boolean);
    const emailLooksValid = (value) => /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(value);
    const monitorMinutes = Number(els.schedulerInterval.value);
    const monitorNodes = Array.from(schedulerSelectedNodes);
    const monitorPrefix = els.schedulerPrefix.value.trim();

    if (!host || !user) {
      showSettingsError("SSH 主机和用户名不能为空。");
      return;
    }
    if (!Number.isInteger(port) || port < 1 || port > 65535) {
      showSettingsError("SSH 端口必须在 1 到 65535 之间。");
      return;
    }
    if (!identity) {
      showSettingsError("私钥路径不能为空。");
      return;
    }
    if (!nodes.length) {
      showSettingsError("至少选择一个节点展示。");
      return;
    }
    if (nodes.some((node) => !/^[A-Za-z0-9._-]+$/.test(node))) {
      showSettingsError("节点名只能包含字母、数字、点、下划线和短横线。");
      return;
    }
    if (!Number.isInteger(autoSeconds) || autoSeconds < 5 || autoSeconds > 3600) {
      showSettingsError("自动刷新间隔必须是 5 到 3600 之间的整数秒。");
      return;
    }
    if (!Number.isInteger(cacheKeep) || cacheKeep < 1 || cacheKeep > 10) {
      showSettingsError("缓存保留份数必须是 1 到 10 之间的整数。");
      return;
    }
    if (!Number.isInteger(cacheMaxMb) || cacheMaxMb < 10 || cacheMaxMb > 500) {
      showSettingsError("缓存空间上限必须是 10 到 500 之间的整数 MB。");
      return;
    }
    if (!Number.isInteger(monitorMinutes) || monitorMinutes < 1 || monitorMinutes > 1440) {
      showSettingsError("定时检查间隔必须是 1 到 1440 之间的整数分钟。");
      return;
    }
    if (!monitorNodes.length) {
      showSettingsError("至少选择一个定时监控节点。");
      return;
    }
    if (monitorNodes.some((node) => !/^[A-Za-z0-9._-]+$/.test(node))) {
      showSettingsError("定时监控节点格式异常。");
      return;
    }
    if (emailAddresses.some((address) => !emailLooksValid(address))) {
      showSettingsError("收件邮箱格式不正确。");
      return;
    }
    if (window.__TYSON_WEB__ && email.enabled && !emailAddresses.length) {
      showSettingsError("开启邮件提醒前请填写收件邮箱。");
      return;
    }
    if (email.webhook_enabled) {
      const kind = email.webhook_kind;
      const url = email.webhook_url;
      const hostOk =
        (kind === "wecom" && url.startsWith("https://qyapi.weixin.qq.com/")) ||
        (kind === "dingtalk" && url.startsWith("https://oapi.dingtalk.com/")) ||
        (kind === "feishu" && url.startsWith("https://open.feishu.cn/"));
      if (!hostOk) {
        showSettingsError(
          "webhook 地址必须是官方 https 域名（企业微信 qyapi.weixin.qq.com / 钉钉 oapi.dingtalk.com / 飞书 open.feishu.cn）。",
        );
        return;
      }
    }
    if (!window.__TYSON_WEB__ && email.enabled) {
      if (!email.smtp_host) {
        showSettingsError("请填写 SMTP 服务器（例如 smtp.qq.com）。");
        return;
      }
      if (!Number.isInteger(email.smtp_port) || email.smtp_port < 1 || email.smtp_port > 65535) {
        showSettingsError("SMTP 端口必须在 1 到 65535 之间。");
        return;
      }
      if (!email.smtp_user) {
        showSettingsError("请填写发件账号（发件邮箱地址）。");
        return;
      }
      const hasSavedPassword = Boolean(
        state.settings && state.settings.email && state.settings.email.has_password,
      );
      if (!email.smtp_password && !(window.__TYSON_WEB__ && hasSavedPassword)) {
        showSettingsError("请填写 SMTP 授权码（不是邮箱登录密码）。");
        return;
      }
      if (!emailAddresses.length) {
        showSettingsError("启用邮件提醒前请填写收件邮箱。");
        return;
      }
    }

    const oldMonitor =
      (state.settings && state.settings.monitor) || DEFAULT_SETTINGS.monitor;
    const monitor = {
      ...oldMonitor,
      enabled: schedulerStatus ? schedulerStatus.enabled : Boolean(oldMonitor.enabled),
      interval_minutes: monitorMinutes,
      nodes: monitorNodes,
      job_prefix: monitorPrefix,
    };
    const settings = {
      host,
      user,
      port,
      identity,
      nodes,
      job_prefix: (state.settings && state.settings.job_prefix) || "",
      log_lines: logLines,
      auto_refresh_enabled: autoEnabled,
      auto_refresh_seconds: autoSeconds,
      cache_dir: cacheDir,
      cache_keep: cacheKeep,
      cache_max_mb: cacheMaxMb,
      email,
      monitor,
    };
    try {
      const saved = await invoke("save_settings", { settings });
      const status = await invoke("save_monitor_config", {
        minutes: monitorMinutes,
        nodes: monitorNodes,
        prefix: monitorPrefix,
      });
      state.settings = saved;
      state.settings.monitor = {
        ...(saved.monitor || monitor),
        enabled: status.enabled,
        interval_minutes: status.interval_minutes,
        nodes: status.nodes,
        job_prefix: status.job_prefix,
      };
      state.autoRefresh = autoEnabled;
      lastAutoRefreshAt = Date.now();
      emailNextScanAt = 0;
      state.nodeFilter = ALL_NODES;
      schedulerStatus = status;
      schedulerDraftDirty = false;
      populateSchedulerForm(status);
      closeSettings();
      applySettingsToControls();
      renderScheduler();
      renderAll();
      showToast("设置已保存");
      await refreshSnapshot({ refreshDetails: true });
    } catch (error) {
      showSettingsError(errText(error));
    }
  }
  function toast(message) {
    showToast(message);
  }

  function showToast(message) {
    els.toast.textContent = message;
    els.toast.classList.remove("hidden");
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
      els.toast.classList.add("hidden");
    }, 2600);
  }

  function selectedWorkdir() {
    const row = (state.snapshot.jobs || []).find(
      (job) => job.id === state.selectedId,
    );
    return (state.details && state.details.work_dir) || (row && row.work_dir) || "";
  }

  function pad2(value) {
    return String(value).padStart(2, "0");
  }

  function toLocalInputValue(date) {
    return `${date.getFullYear()}-${pad2(date.getMonth() + 1)}-${pad2(date.getDate())}T${pad2(date.getHours())}:${pad2(date.getMinutes())}:${pad2(date.getSeconds())}`;
  }

  function normalizeDateTimeLocal(value) {
    const text = String(value || "").trim();
    return /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(text) ? `${text}:00` : text;
  }

  function parseDateTimeLocal(value) {
    const text = normalizeDateTimeLocal(value);
    const match = text.match(/^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})$/);
    if (!match) return null;
    const date = new Date(
      Number(match[1]),
      Number(match[2]) - 1,
      Number(match[3]),
      Number(match[4]),
      Number(match[5]),
      Number(match[6]),
    );
    return Number.isNaN(date.getTime()) ? null : date;
  }

  function fillUsageForm() {
    if (!els.usageWorkdir.value.trim() && usageQuery.work_dir) {
      els.usageWorkdir.value = usageQuery.work_dir;
    }
    if (!els.usageWorkdir.value.trim()) {
      const current = selectedWorkdir();
      if (current) {
        els.usageWorkdir.value = current;
        usageQuery.work_dir = current;
      }
    }
    els.usageDays.value =
      usageQuery.time_mode === "custom" ? "custom" : String(usageQuery.days || 7);
    if (usageQuery.start) els.usageStart.value = usageQuery.start;
    if (usageQuery.end) els.usageEnd.value = usageQuery.end;
    els.usageGroupBy.value = usageQuery.group_by || "both";
    els.usageNameQuery.value = usageQuery.name_query || "";
    els.usageSubdirs.checked = usageQuery.include_subdirs !== false;
    syncUsageTimeControls();
    syncUsageGroupControls();
  }

  function syncUsageTimeControls() {
    const custom = els.usageDays.value === "custom";
    els.usageCustomRange.classList.toggle("hidden", !custom);
    if (!custom) return;
    if (!els.usageStart.value) {
      const days = usageQuery.days || 7;
      els.usageStart.value = toLocalInputValue(new Date(Date.now() - days * 86400000));
    }
    if (!els.usageEnd.value) {
      els.usageEnd.value = toLocalInputValue(new Date());
    }
  }

  function syncUsageGroupControls() {
    const mode = els.usageGroupBy.value || "both";
    const useDir = mode !== "name";
    const useName = mode !== "work_dir";
    $id("usage-workdir-label").classList.toggle("hidden", !useDir);
    els.usageWorkdir.closest(".usage-workdir-row").classList.toggle("hidden", !useDir);
    $id("usage-dir-match-label").classList.toggle("hidden", !useDir);
    $id("usage-subdirs-label").classList.toggle("hidden", !useDir);
    $id("usage-name-query-label").classList.toggle("hidden", !useName);
    els.usageNameQuery.classList.toggle("hidden", !useName);
  }

  function renderUsage() {
    els.usageRun.disabled = usageLoading;
    els.usageLoading.classList.toggle("hidden", !usageLoading);
    if (usageError) {
      els.usageError.textContent = usageError;
      els.usageError.classList.remove("hidden");
    } else {
      els.usageError.classList.add("hidden");
    }
    clear(els.usageResult);
    if (usageLoading && !usageResult) {
      els.usageResult.append(
        make("div", "usage-empty", "正在读取 Slurm 会计记录并统计…"),
      );
      return;
    }
    if (!usageResult) {
      const currentMode = els.usageGroupBy.value || "both";
      els.usageResult.append(
        make(
          "div",
          "usage-empty",
          currentMode === "name"
            ? "填写任务名前缀（可留空）后点击“开始统计”。"
            : "填写工作目录后点击“开始统计”。",
        ),
      );
      return;
    }

    const stats = usageResult;
    const summary = make("div", "usage-summary");
    const addStat = (label, value) => {
      const card = make("div", "usage-stat");
      card.append(make("span", "", label), make("strong", "", value));
      summary.append(card);
    };
    addStat("任务数", String(stats.job_count || 0));
    addStat("GPU 数量（卡次）", String(stats.gpu_alloc_total || 0));
    addStat("GPU 卡时", Number(stats.gpu_hours || 0).toFixed(2));
    addStat("峰值 GPU", String(stats.peak_gpu || 0));
    els.usageResult.append(summary);
    const mode = stats.group_by || usageQuery.group_by || "both";
    const showDir = mode === "work_dir" || mode === "both";
    const showName = mode === "name" || mode === "both";
    const modeLabel =
      mode === "work_dir"
        ? "按工作目录"
        : mode === "name"
          ? "按任务名"
          : "工作目录 + 任务名";
    const rangeMode = stats.range_mode || usageQuery.time_mode || "quick";
    const timeLabel =
      stats.range_start && stats.range_end
        ? rangeMode === "custom"
          ? `${stats.range_start} 至 ${stats.range_end}`
          : `近 ${stats.days} 天（${stats.range_start} 至 ${stats.range_end}）`
        : `近 ${stats.days} 天`;
    const metaParts = [];
    if (showDir) metaParts.push(`工作目录：${stats.work_dir}`);
    if (showName && stats.name_query) metaParts.push(`任务名搜索：${stats.name_query}`);
    metaParts.push(`时间范围：${timeLabel}`, `划分方式：${modeLabel}`);
    els.usageResult.append(make("div", "usage-result-meta", metaParts.join(" · ")));

    const wrap = make("div", "usage-table-wrap");
    if (!Array.isArray(stats.groups) || !stats.groups.length) {
      wrap.append(
        make(
          "div",
          "usage-empty",
          mode === "name"
            ? "所选时间范围内没有匹配的 GPU 任务。"
            : "该工作目录在所选时间范围内没有匹配的 GPU 任务。",
        ),
      );
    } else {
      const table = make("table", "usage-table");
      const thead = document.createElement("thead");
      const headRow = document.createElement("tr");
      const headers = [];
      if (showDir) headers.push("工作目录");
      if (showName) headers.push("任务名");
      headers.push("任务数", "GPU 数量", "GPU 卡时", "峰值 GPU");
      for (const label of headers) {
        headRow.append(make("th", "", label));
      }
      thead.append(headRow);
      table.append(thead);
      const tbody = document.createElement("tbody");
      for (const group of stats.groups) {
        const tr = document.createElement("tr");
        if (showDir) tr.append(make("td", "", group.work_dir || ""));
        if (showName) tr.append(make("td", "", group.job_name || ""));
        tr.append(
          make("td", "", String(group.job_count)),
          make("td", "", String(group.gpu_alloc_total)),
          make("td", "", Number(group.gpu_hours || 0).toFixed(2)),
          make("td", "", String(group.peak_gpu)),
        );
        tbody.append(tr);
      }
      table.append(tbody);
      wrap.append(table);
    }
    els.usageResult.append(wrap);
    els.usageResult.append(
      make(
        "div",
        "usage-note",
        "统计所选时间范围内与任务起止时间重叠的部分；GPU 数量为各任务分配 GPU 数之和；GPU 卡时 = GPU 数 × 区间内运行小时；运行中任务统计至当前时间；峰值 GPU 按所选区间内的并发 GPU 计算。",
      ),
    );
  }

  function openUsage() {
    usageError = "";
    if (els.settingsModal && !els.settingsModal.classList.contains("hidden")) {
      closeSettings();
    }
    fillUsageForm();
    els.usageModal.classList.remove("hidden");
    renderUsage();
    if (!usageResult && els.usageGroupBy.value !== "name" && els.usageWorkdir.value.trim()) {
      runUsageStats();
    }
  }

  function closeUsage() {
    els.usageModal.classList.add("hidden");
  }

  function useCurrentWorkdir() {
    const current = selectedWorkdir();
    if (!current) {
      usageError = "当前没有选中任务，或该任务没有工作目录信息。";
      renderUsage();
      return;
    }
    usageError = "";
    els.usageWorkdir.value = current;
    usageQuery.work_dir = current;
    renderUsage();
  }

  async function runUsageStats() {
    if (!invoke || usageLoading) return;
    const groupBy = els.usageGroupBy.value || "both";
    if (!["work_dir", "name", "both"].includes(groupBy)) {
      usageError = "划分方式无效。";
      renderUsage();
      return;
    }
    const useDir = groupBy !== "name";
    const useName = groupBy !== "work_dir";
    const workDir = useDir ? els.usageWorkdir.value.trim() : "";
    const timeMode = els.usageDays.value === "custom" ? "custom" : "quick";
    let days = timeMode === "quick" ? Number(els.usageDays.value) : (usageQuery.days || 7);
    let startValue = "";
    let endValue = "";
    const nameQuery = useName ? els.usageNameQuery.value.trim() : "";
    const includeSubdirs = useDir ? Boolean(els.usageSubdirs.checked) : false;
    if (useDir && (!workDir || !workDir.startsWith("/"))) {
      usageError = "请填写以 / 开头的绝对工作目录，例如 /share/home/tjfbb/...";
      renderUsage();
      return;
    }
    if (timeMode === "quick") {
      if (!Number.isInteger(days) || days < 1 || days > 90) {
        usageError = "时间范围无效。";
        renderUsage();
        return;
      }
    } else {
      startValue = normalizeDateTimeLocal(els.usageStart.value);
      endValue = normalizeDateTimeLocal(els.usageEnd.value);
      const startDate = parseDateTimeLocal(startValue);
      const endDate = parseDateTimeLocal(endValue);
      if (!startDate || !endDate) {
        usageError = "请填写完整的开始时间和结束时间（精确到时分秒）。";
        renderUsage();
        return;
      }
      if (endDate.getTime() <= startDate.getTime()) {
        usageError = "结束时间必须晚于开始时间。";
        renderUsage();
        return;
      }
      if (endDate.getTime() - startDate.getTime() > 90 * 86400000) {
        usageError = "统计时间范围不能超过 90 天。";
        renderUsage();
        return;
      }
      if (!Number.isInteger(days) || days < 1 || days > 90) days = 7;
    }
    usageQuery.work_dir = workDir;
    usageQuery.days = days;
    usageQuery.time_mode = timeMode;
    usageQuery.start = startValue;
    usageQuery.end = endValue;
    usageQuery.name_query = nameQuery;
    usageQuery.include_subdirs = includeSubdirs;
    usageQuery.group_by = groupBy;
    usageLoading = true;
    usageError = "";
    renderUsage();
    try {
      usageResult = await invoke("fetch_usage_stats", {
        query: {
          work_dir: workDir,
          days,
          start: timeMode === "custom" ? startValue : null,
          end: timeMode === "custom" ? endValue : null,
          name_query: nameQuery,
          include_subdirs: includeSubdirs,
          group_by: groupBy,
        },
      });
    } catch (error) {
      usageError = errText(error);
      usageResult = null;
    } finally {
      usageLoading = false;
      renderUsage();
    }
  }

  function formatMonitorTime(value) {
    if (!value) return "—";
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return String(value);
    return date.toLocaleString("zh-CN", {
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hour12: false,
    });
  }

  function monitorResultLabel(status) {
    if (!status) return "读取中";
    switch (status.last_result) {
      case "idle":
        return "尚未检查";
      case "baseline":
        return "已建立基线（不补发历史通知）";
      case "success":
        return "检查成功";
      case "error":
        return "查询失败";
      case "notify_error":
        return "通知发送失败";
      default:
        return status.last_result || "未知";
    }
  }

  function monitorDisplay(status) {
    if (!status) return { label: "读取中", className: "unknown" };
    if (!status.enabled) return { label: "已暂停", className: "paused" };
    if (status.checking) return { label: "正在检查", className: "enabled" };
    if (status.last_result === "error") {
      return { label: "已启用 · 上次失败", className: "paused" };
    }
    return { label: "已启用", className: "enabled" };
  }

  function populateSchedulerForm(status) {
    if (!status) return;
    if (document.activeElement !== els.schedulerInterval) {
      els.schedulerInterval.value = status.interval_minutes;
    }
    if (document.activeElement !== els.schedulerPrefix) {
      els.schedulerPrefix.value = status.job_prefix || "";
    }
    schedulerSelectedNodes = new Set(status.nodes || []);
    schedulerDraftDirty = false;
    renderSchedulerNodePicker();
  }

  function renderScheduler() {
    const display = monitorDisplay(schedulerStatus);
    let dotClass = "neutral";
    if (display.className === "enabled") {
      dotClass = schedulerStatus && schedulerStatus.checking ? "busy" : "ok";
    }
    if (
      schedulerStatus &&
      schedulerStatus.enabled &&
      (schedulerStatus.last_result === "error" || schedulerStatus.last_result === "notify_error")
    ) {
      dotClass = "error";
    }
    els.schedulerDot.className = `status-dot ${dotClass}`;
    els.settingsBtn.title = `设置 · 应用内定时提醒：${display.label}`;

    clear(els.schedulerStatusCard);
    if (!schedulerStatus) {
      els.schedulerStatusCard.append(
        make(
          "div",
          "scheduler-empty",
          schedulerLoading ? "正在读取内置定时监控状态…" : "暂无定时监控状态。",
        ),
      );
    } else {
      const head = make("div", "scheduler-status-head");
      head.append(
        make("span", "scheduler-task-name", "应用内定时提醒"),
        make("span", `scheduler-state-badge ${display.className}`, display.label),
      );
      els.schedulerStatusCard.append(head);

      const grid = make("div", "scheduler-status-grid");
      const add = (label, value) => {
        grid.append(
          make("div", "scheduler-status-label", label),
          make("div", "scheduler-status-value", value),
        );
      };
      add(
        "下次检查",
        !schedulerStatus.enabled
          ? "已暂停"
          : schedulerStatus.checking
            ? "正在检查…"
            : formatMonitorTime(schedulerStatus.next_check_at),
      );
      add("上次检查", formatMonitorTime(schedulerStatus.last_check_at));
      add("上次结果", monitorResultLabel(schedulerStatus));
      if (schedulerStatus.last_error) {
        add("错误信息", schedulerStatus.last_error);
      }
      add("当前活动", `${schedulerStatus.active_count || 0} 个运行中任务`);
      add(
        "上次通知",
        schedulerStatus.last_notified_at
          ? formatMonitorTime(schedulerStatus.last_notified_at)
          : "尚未通知",
      );
      add("检查间隔", `每 ${schedulerStatus.interval_minutes} 分钟`);
      add(
        "监控节点",
        (schedulerStatus.nodes || []).join(", ") || "—",
      );
      add("任务名前缀", schedulerStatus.job_prefix || "全部任务");
      els.schedulerStatusCard.append(grid);

      const finished = schedulerStatus.last_finished || [];
      if (finished.length) {
        const box = make("div", "scheduler-finished");
        box.append(make("div", "scheduler-finished-title", `上次通知任务（${finished.length} 个）`));
        for (const job of finished.slice(0, 4)) {
          box.append(
            make(
              "div",
              "scheduler-finished-item",
              `${job.job_id} · ${job.job_name} · ${job.state} · ${job.nodes} · exit ${job.exit_code}`,
            ),
          );
        }
        if (finished.length > 4) {
          box.append(make("div", "scheduler-finished-more", `另有 ${finished.length - 4} 个任务`));
        }
        els.schedulerStatusCard.append(box);
      }
    }

    if (
      schedulerStatus &&
      !schedulerDraftDirty &&
      !els.settingsModal.classList.contains("hidden")
    ) {
      populateSchedulerForm(schedulerStatus);
    }
    els.schedulerToggle.disabled = schedulerActionPending;
    els.schedulerRun.disabled = schedulerActionPending;
    els.schedulerTest.disabled = schedulerActionPending;
    els.schedulerRefresh.disabled = schedulerLoading || schedulerActionPending;
    els.schedulerToggle.textContent =
      schedulerStatus && schedulerStatus.enabled ? "暂停提醒" : "启用提醒";
    if (schedulerError) {
      els.schedulerError.textContent = schedulerError;
      els.schedulerError.classList.remove("hidden");
    } else {
      els.schedulerError.classList.add("hidden");
    }
  }

  async function refreshSchedulerStatus() {
    if (!invoke || schedulerLoading) return;
    schedulerLoading = true;
    try {
      schedulerStatus = await invoke("get_monitor_status");
      schedulerError = "";
    } catch (error) {
      schedulerError = errText(error);
    } finally {
      schedulerLoading = false;
      renderScheduler();
    }
  }

  async function toggleScheduler() {
    if (!invoke || schedulerActionPending) return;
    const enabled = !(schedulerStatus && schedulerStatus.enabled);
    schedulerActionPending = true;
    schedulerError = "";
    renderScheduler();
    try {
      schedulerStatus = await invoke("set_monitor_enabled", { enabled });
      showToast(enabled ? "定时提醒已启用" : "定时提醒已暂停");
    } catch (error) {
      schedulerError = errText(error);
    } finally {
      schedulerActionPending = false;
      renderScheduler();
    }
  }

  async function runSchedulerNow() {
    if (!invoke || schedulerActionPending) return;
    schedulerActionPending = true;
    schedulerError = "";
    renderScheduler();
    try {
      schedulerStatus = await invoke("run_monitor_now");
      showToast("已触发后台检查");
    } catch (error) {
      schedulerError = errText(error);
    } finally {
      schedulerActionPending = false;
      renderScheduler();
      setTimeout(refreshSchedulerStatus, 800);
      setTimeout(refreshSchedulerStatus, 2500);
      setTimeout(refreshSchedulerStatus, 8000);
    }
  }

  async function sendSchedulerTest() {
    if (!invoke || schedulerActionPending) return;
    schedulerActionPending = true;
    schedulerError = "";
    renderScheduler();
    try {
      await invoke("send_test_notification");
      showToast("测试通知已发送");
    } catch (error) {
      schedulerError = errText(error);
    } finally {
      schedulerActionPending = false;
      renderScheduler();
    }
  }
  function bindEvents() {
    els.refreshBtn.addEventListener("click", () => {
      // 手动点“刷新”要最新数据，跳过缓存同步拉取。
      refreshSnapshot({ refreshDetails: false, force: true });
    });
    els.autoRefresh.addEventListener("change", (event) => {
      state.autoRefresh = Boolean(event.target.checked);
      lastAutoRefreshAt = Date.now();
      renderStatus();
    });
    els.usageBtn.addEventListener("click", openUsage);
    els.usageClose.addEventListener("click", closeUsage);
    if (els.statsBtn) {
      els.statsBtn.addEventListener("click", openStats);
      els.statsClose.addEventListener("click", closeStats);
      els.statsModal.querySelector("[data-close-stats]").addEventListener("click", closeStats);
      els.statsRun.addEventListener("click", () => loadStats(true));
      els.statsDays.addEventListener("change", () => loadStats(false));
    }
    els.usageModal
      .querySelector("[data-close-usage]")
      .addEventListener("click", closeUsage);
    els.usageRun.addEventListener("click", runUsageStats);
    els.usageUseCurrent.addEventListener("click", useCurrentWorkdir);
    els.usageDays.addEventListener("change", () => {
      usageQuery.time_mode = els.usageDays.value === "custom" ? "custom" : "quick";
      if (usageQuery.time_mode === "quick") {
        usageQuery.days = Number(els.usageDays.value) || 7;
      }
      syncUsageTimeControls();
    });
    els.usageGroupBy.addEventListener("change", syncUsageGroupControls);
    els.usageWorkdir.addEventListener("keydown", (event) => {
      if (event.key === "Enter") runUsageStats();
    });
    els.usageNameQuery.addEventListener("keydown", (event) => {
      if (event.key === "Enter") runUsageStats();
    });
    for (const input of [els.usageStart, els.usageEnd]) {
      input.addEventListener("keydown", (event) => {
        if (event.key === "Enter") runUsageStats();
      });
    }
    els.settingsBtn.addEventListener("click", () => openSettings("connection"));
    $id("settings-close").addEventListener("click", closeSettings);
    $id("settings-cancel").addEventListener("click", closeSettings);
    $id("settings-save").addEventListener("click", saveSettingsFromForm);
    if (els.emailTest) {
      els.emailTest.addEventListener("click", sendTestEmail);
    }
    if (els.emailScan) {
      els.emailScan.addEventListener("change", toggleEmailScanCustom);
    }
    if (els.webhookTest) {
      els.webhookTest.addEventListener("click", sendWebhookTest);
    }
    if (els.settingCacheDirPick) {
      els.settingCacheDirPick.addEventListener("click", async () => {
        if (!invoke || window.__TYSON_WEB__) return;
        try {
          const folder = await invoke("pick_cache_folder");
          if (folder) els.settingCacheDir.value = folder;
        } catch (error) {
          showSettingsError(errText(error));
        }
      });
    }
    els.settingsModal
      .querySelector("[data-close-modal]")
      .addEventListener("click", closeSettings);

    els.settingsNav.addEventListener("click", (event) => {
      const button = event.target.closest(".settings-tab");
      if (!button) return;
      switchSettingsTab(button.dataset.settingsTab || "connection");
    });
    els.schedulerRefresh.addEventListener("click", refreshSchedulerStatus);
    els.schedulerToggle.addEventListener("click", toggleScheduler);
    els.schedulerRun.addEventListener("click", runSchedulerNow);
    els.schedulerTest.addEventListener("click", sendSchedulerTest);
    els.schedulerInterval.addEventListener("keydown", (event) => {
      if (event.key === "Enter") saveSettingsFromForm();
    });
    els.schedulerInterval.addEventListener("input", () => {
      schedulerDraftDirty = true;
    });
    els.schedulerPrefix.addEventListener("input", () => {
      schedulerDraftDirty = true;
    });
    els.schedulerNodeSearch.addEventListener("input", (event) => {
      schedulerNodeQuery = event.target.value;
      renderSchedulerNodePicker();
    });
    els.settingNodeSearch.addEventListener("input", (event) => {
      settingsNodeQuery = event.target.value;
      renderSettingsNodePicker();
    });
    document.querySelectorAll(".preset-btn[data-minutes]").forEach((button) => {
      button.addEventListener("click", () => {
        els.schedulerInterval.value = button.dataset.minutes || "20";
        schedulerDraftDirty = true;
        els.schedulerInterval.focus();
      });
    });
    document.querySelectorAll(".auto-preset-btn").forEach((button) => {
      button.addEventListener("click", () => {
        els.settingAutoRefreshSeconds.value = button.dataset.seconds || "30";
        els.settingAutoRefreshSeconds.focus();
      });
    });

    els.nodeFilter.addEventListener("change", async (event) => {
      state.nodeFilter = event.target.value;
      renderAll();
      await syncSelection();
      writeUrlState();
    });
    els.prefixFilter.addEventListener("input", async (event) => {
      if (state.settings) state.settings.job_prefix = event.target.value;
      renderAll();
      await syncSelection();
      writeUrlState();
    });
    els.stateFilter.addEventListener("change", async (event) => {
      state.stateFilter = event.target.value;
      renderAll();
      await syncSelection();
      writeUrlState();
    });
    els.historyFilter.addEventListener("change", async (event) => {
      state.historyRange = event.target.value;
      await refreshSnapshot({ refreshDetails: false });
    });

    els.detailTabs.addEventListener("click", (event) => {
      const button = event.target.closest(".tab-btn");
      if (!button) return;
      state.logTab = button.dataset.tab || "output";
      renderDetail();
    });
    els.detailPane.addEventListener("click", async (event) => {
      const deselectButton = event.target.closest("[data-action='deselect-job']");
      if (deselectButton) {
        deselectJob();
        return;
      }
      const spanButton = event.target.closest("[data-timeline-span]");
      if (spanButton) {
        state.timelineSpan = Number(spanButton.dataset.timelineSpan) || 0;
        renderTimeline();
        return;
      }
      const timelineJob = event.target.closest(".timeline [data-job-id]");
      if (timelineJob && timelineJob.dataset.jobId) {
        await loadDetails(timelineJob.dataset.jobId, { clear: true });
        writeUrlState();
        return;
      }
      const copyScancelBtn = event.target.closest("[data-action='copy-scancel']");
      if (copyScancelBtn) {
        const id = state.selectedId;
        if (id) {
          const ok = await copyText(`scancel ${id}`);
          toast(ok ? `已复制：scancel ${id}（仅复制，不会执行）` : "复制失败，请手动复制");
        }
        return;
      }
      const copyScontrolBtn = event.target.closest("[data-action='copy-scontrol']");
      if (copyScontrolBtn) {
        const id = state.selectedId;
        if (id) {
          const ok = await copyText(`scontrol show job ${id}`);
          toast(ok ? `已复制：scontrol show job ${id}` : "复制失败，请手动复制");
        }
        return;
      }
      const downloadBtn = event.target.closest("[data-action='download-log']");
      if (downloadBtn) {
        downloadCurrentLog();
        return;
      }
      const copyPathBtn = event.target.closest("[data-action='copy-log-path']");
      if (copyPathBtn) {
        const isErrorTab = state.logTab === "error";
        const logPath = isErrorTab
          ? state.resolvedStderrPath || (state.details && state.details.stderr_path) || ""
          : state.resolvedStdoutPath || (state.details && state.details.stdout_path) || "";
        if (logPath) {
          const ok = await copyText(logPath);
          toast(ok ? "已复制日志路径" : "复制失败，请手动复制");
        }
        return;
      }
      const actionButton = event.target.closest("[data-action='refresh-logs']");
      if (actionButton) {
        await refreshLogs();
        return;
      }
      const fullButton = event.target.closest("[data-action='load-full-logs']");
      if (fullButton) {
        await loadFullLogs();
        return;
      }
      const followButton = event.target.closest("[data-action='follow-logs']");
      if (followButton) {
        await toggleLogFollow(
          state.resolvedStdoutPath || (state.details && state.details.stdout_path) || "",
        );
        return;
      }
      const chip = event.target.closest("[data-candidate-index]");
      if (chip) {
        const index = Number(chip.dataset.candidateIndex);
        const path = state.candidates[index];
        if (path) await loadCandidateLog(path);
      }
    });
    if (els.pendingPanel) {
      els.pendingPanel.addEventListener("click", async (event) => {
        const item = event.target.closest("[data-job-id]");
        if (!item || !item.dataset.jobId) return;
        await loadDetails(item.dataset.jobId, { clear: true });
        writeUrlState();
      });
    }
    els.jobsBody.addEventListener("click", async (event) => {
      const tr = event.target.closest("tr[data-job-id]");
      if (!tr) return;
      const jobId = tr.dataset.jobId;
      if (!jobId) return;
      await loadDetails(jobId, { clear: true });
      writeUrlState();
    });

    // 虚拟滚动：滚动时按帧重绘可视窗口。
    let jobsScrollRaf = 0;
    els.tableWrap.addEventListener(
      "scroll",
      () => {
        if (jobsScrollRaf) return;
        jobsScrollRaf = requestAnimationFrame(() => {
          jobsScrollRaf = 0;
          if (filteredJobs().length > VIRTUAL_ROW_THRESHOLD) renderJobsTable();
        });
      },
      { passive: true },
    );

    window.addEventListener("keydown", (event) => {
      if (event.key === "Escape") {
        const modalOpen =
          !els.settingsModal.classList.contains("hidden") ||
          !els.usageModal.classList.contains("hidden") ||
          (els.statsModal && !els.statsModal.classList.contains("hidden"));
        if (!modalOpen && state.selectedId) {
          deselectJob();
          return;
        }
        closeSettings();
        closeUsage();
        closeStats();
      } else if (event.key === "F5") {
        event.preventDefault();
        refreshSnapshot({ refreshDetails: false });
      }
    });
  }

  async function init() {
    cacheElements();
    bindEvents();
    if (!window.__TAURI__ || !window.__TAURI__.core) {
      state.error = "未检测到 Tauri 运行时，请通过 TysonSlurmViewer.exe 启动。";
      renderStatus();
      renderError();
      return;
    }
    invoke = window.__TAURI__.core.invoke;
    try {
      state.settings = await invoke("get_settings");
    } catch (error) {
      state.settings = { ...DEFAULT_SETTINGS };
      state.error = `读取配置失败：${errText(error)}`;
    }
    if (!state.settings || !Array.isArray(state.settings.nodes)) {
      state.settings = { ...DEFAULT_SETTINGS };
    }
    readUrlState();
    applySettingsToControls();
    renderAll();
    refreshSchedulerStatus();
    setInterval(refreshSchedulerStatus, 5000);
    await refreshSnapshot({ refreshDetails: false });
    lastAutoRefreshAt = Date.now();
    loadAvailableNodes();
    connectSnapshotStream();
    populateEmailScanOptions();
    setInterval(emailSchedulerTick, 5000);
    setInterval(() => {
      if (!state.autoRefresh || state.loadingSnapshot) return;
      const seconds =
        (state.settings && state.settings.auto_refresh_seconds) ||
        DEFAULT_SETTINGS.auto_refresh_seconds;
      const now = Date.now();
      if (now - lastAutoRefreshAt >= seconds * 1000) {
        lastAutoRefreshAt = now;
        refreshSnapshot({ refreshDetails: false });
      }
    }, 1000);
    // 空状态时间轴的“现在”线随时间推进，每 30 秒重绘一次。
    setInterval(() => {
      if (!state.selectedId) renderTimeline();
    }, 30000);
  }

  function connectSnapshotStream() {
    // 网页版：SSE 监听后台缓存刷新，数据变化时按需拉增量；自动刷新轮询保留作兜底。
    if (!window.__TYSON_WEB__ || typeof EventSource === "undefined") return;
    const source = new EventSource("/api/events");
    source.onmessage = () => {
      if (!state.autoRefresh || state.loadingSnapshot) return;
      refreshSnapshot({ refreshDetails: false });
    };
    source.onerror = () => {
      // 浏览器自动重连；期间自动刷新轮询仍在工作。
    };
  }

  function writeUrlState() {
    // 网页版：把范围/选中任务/筛选写进 URL，刷新和分享都能直达。
    if (!window.__TYSON_WEB__ || !window.history || !window.history.replaceState) return;
    const params = new URLSearchParams();
    if (state.historyRange && state.historyRange !== "active") params.set("range", state.historyRange);
    if (state.selectedId) params.set("job", state.selectedId);
    if (state.nodeFilter && state.nodeFilter !== ALL_NODES) params.set("node", state.nodeFilter);
    if (state.stateFilter && state.stateFilter !== "all") params.set("state", state.stateFilter);
    const q = (state.settings && state.settings.job_prefix) || "";
    if (q) params.set("q", q);
    const query = params.toString();
    window.history.replaceState(null, "", query ? `${location.pathname}?${query}` : location.pathname);
  }

  function readUrlState() {
    if (!window.__TYSON_WEB__) return;
    const params = new URLSearchParams(location.search);
    const range = params.get("range");
    if (["active", "24h", "7d"].includes(range)) state.historyRange = range;
    const job = params.get("job");
    if (job && /^[0-9]+(_[0-9]+)?$/.test(job)) state.selectedId = job;
    const node = params.get("node");
    if (node && /^[A-Za-z0-9._\[\]-]+$/.test(node)) state.nodeFilter = node;
    const status = (params.get("state") || "").toLowerCase();
    if (["running", "pending", "completed", "failed"].includes(status)) {
      state.stateFilter = status;
    }
    const q = params.get("q");
    if (q && state.settings) state.settings.job_prefix = q.slice(0, 64);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();

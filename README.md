# Tyson Slurm Viewer

用 **Rust + Tauri 2** 写的 Windows 10 / 11 桌面工具，用于查看同济超算 GPU 节点上的 Slurm 任务、节点资源占用和作业日志。Rust 后端通过本机 OpenSSH 只读查询集群，并在程序内用独立 Rust 线程执行定时监控和 Windows Toast 提醒。

项目主页：<https://github.com/TYsonHe/tyson-slurm-viewer>  
许可证：[MIT](LICENSE)

## 启动与关闭

双击项目根目录下的 `TysonSlurmViewer.exe`，或执行：

```powershell
Start-Process .\TysonSlurmViewer.exe
```

关闭窗口不会退出程序，而是隐藏到 Windows 系统托盘，内置定时提醒继续在后台运行。左键点击托盘图标可以重新显示主窗口。

**彻底退出程序**：右键任务栏通知区域的托盘图标，选择 **“退出 Tyson Slurm Viewer”**。如果托盘图标被折叠，点击任务栏右下角的 `^` 展开后即可看到。退出程序后内置定时提醒才会停止；重新打开后继续使用已保存的监控配置和去重状态。

旧的 PowerShell 监控脚本和 Windows 计划任务已经移除，提醒不再依赖 PowerShell 脚本或 Windows 任务计划程序。

## 设置页面

点击顶部 **“设置”** 打开统一设置页面，左侧按分类切换：

- **连接设置**：SSH 主机、用户、端口、私钥路径、日志读取行数
- **定时提醒**：内置定时监控状态、检查间隔、监控节点、任务名前缀、启用/暂停、立即检查、测试通知
- **自动刷新**：启用/关闭自动刷新，自定义 5–3600 秒刷新间隔，顶部标签同步显示当前秒数
- **节点展示**：多选并搜索集群 GPU 节点，控制“节点概览”展示哪些节点

点击页面底部 **“保存并应用”** 后，连接、自动刷新、节点展示和定时提醒设置统一保存。

## GPU 使用统计

点击顶部 **“使用统计”** 打开统计页面：

- 选择时间范围：近 24 小时 / 近 7 天 / 近 30 天，或选择 **自定义时间** 后手动填写开始和结束时间（精确到时分秒，最长 90 天）
- 选择划分方式，界面只显示该方式需要的输入：
  - **按任务名**：只需填写“任务名搜索”（输入关键词匹配任务名任意位置，不区分大小写，例如 `q1utility`；留空 = 全部任务）；**不需要工作目录**
  - **按工作目录**：只需填写工作目录（支持“使用当前任务目录”快捷填充）并选择是否包含子目录；**不使用任务名搜索**
  - **工作目录 + 任务名**（默认）：同时使用工作目录和任务名搜索
- 按任务名分组时按**完整任务名**分组（不再按 `-` 截取前 N 段）

统计结果包含：

- **任务数**
- **GPU 数量（卡次）**：各任务分配 GPU 数之和
- **GPU 卡时**：`GPU 数 × 运行小时` 的总和
- **峰值 GPU**：按任务起止时间计算的最高并发 GPU 数
- **分组结果表**：根据所选划分方式显示工作目录、任务名及其任务数、GPU 数量、GPU 卡时、峰值 GPU

数据来自 Slurm `sacct` 会计记录。统计所选时间范围内与任务起止时间重叠的部分：GPU 卡时按 GPU 数 × 区间内运行小时计算，峰值 GPU 按区间内的并发 GPU 计算；运行中任务统计至当前时间，统计包含所有已分配 GPU 的任务状态。

## 应用内定时提醒

点击顶部 **“设置”**，在统一设置页面左侧选择 **“定时提醒”**：

- 查看内置定时监控是否启用、是否正在检查、上次检查时间、下次检查时间、上次结果、当前活动任务数和上次通知时间
- 启用 / 暂停提醒
- 立即检查一次
- 发送 Rust 原生 Windows Toast 测试通知
- 设置检查间隔 **1–1440 分钟**，或使用 5 / 10 / 20 / 30 / 60 分钟预设
- 多选监控节点：节点列表通过 `sinfo` 从集群动态读取，支持搜索和任意选择
- 设置监控任务名前缀，留空表示监控所有任务

点击 **“保存并应用”** 后，配置写入 `%APPDATA%\TysonSlurmViewer\settings.json`，后台线程立即按新配置运行。

定时提醒的工作方式：

- 默认每 20 分钟检查一次，默认监控 `tyson` 前缀任务
- 每轮读取最近 7 天结束记录，只通知所选节点上新结束的任务
- 首次运行建立基线，不补发历史通知
- 同一结束记录只通知一次；Windows 通知发送失败时，下轮重试
- 状态和已处理记录保存在 `%APPDATA%\TysonSlurmViewer\monitor-state.json`
- 连续 3 次查询失败时发送一次监控异常通知
- 提醒逻辑完全在 Rust 后端运行，不需要外部 PowerShell 脚本
- 关闭窗口只隐藏到系统托盘，后台线程继续按间隔检查；通过托盘菜单“退出 Tyson Slurm Viewer”才会真正停止

## 任务完成邮件提醒（2026-12-29）

任务结束时（COMPLETED / FAILED / CANCELLED 等）发送邮件通知。**不需要注册账号**。

### 邮件提醒状态卡（两端）

设置 → 邮件提醒 顶部有与“定时提醒”同风格的状态卡，显示：下次扫描、上次扫描、上次结果（尚未扫描 / 已建立基线 / 扫描正常无新结束任务 / 已发送通知 / 出错）、错误信息（若有）、当前活动（账号下运行中任务数，填了关键词时附“符合关键词 N 个”）、上次发信时间、扫描间隔、任务名关键词、收件邮箱、发件邮箱，以及“上次通知任务”列表（任务号 · 任务名 · 状态 · 节点 · exit）。

- 网页版：上次扫描/上次结果/当前活动/上次通知任务来自浏览器 localStorage 的扫描记录；上次发信/发件邮箱来自服务器状态。
- 桌面版：全部来自 Rust `email_service` 的运行状态（持久化在 `email-state.json`，重启后仍保留上次记录）。

### 网页版：管理员统一发件邮箱 + 每个人自己的收件邮箱

- **管理员**在服务器部署配置里填好一个统一发件邮箱（SMTP），网页界面不暴露、也不能修改。推荐写在 `/root/tyson-slurm-viewer/docker-compose.yml` 的 `environment` 里（把注释去掉并填值，然后 `docker-compose up -d`）：

  ```yaml
  - TYSON_SLURM_VIEWER_SMTP_HOST=smtp.qq.com
  - TYSON_SLURM_VIEWER_SMTP_PORT=465
  - TYSON_SLURM_VIEWER_SMTP_SECURITY=ssl        # ssl / starttls / none
  - TYSON_SLURM_VIEWER_SMTP_USER=you@qq.com     # 发件账号
  - TYSON_SLURM_VIEWER_SMTP_PASSWORD=授权码      # QQ/163 的 SMTP 授权码，不是登录密码
  - TYSON_SLURM_VIEWER_SMTP_FROM=you@qq.com     # 发件人地址，可留空 = 发件账号
  ```

  也可以直接改服务器 `data/settings.json` 的 `email` 字段（环境变量优先）。
- **每个用户**打开 设置 → 邮件提醒，只填自己的 **收件邮箱** 和 **任务名关键词**（留空 = 全部任务），勾选“开启我的邮件提醒”。这些只保存在本机浏览器 localStorage，不上传、不注册。
- **提醒事件**：可选 任务开始（新出现 RUNNING 或 PENDING→RUNNING）、成功完成（COMPLETED）、失败 / 取消（其他终态）；**节点过滤**可选（留空 = 全部节点，如 `gpu4038,gpu4039`）
- **群机器人（可选）**：同时推送到企业微信 / 钉钉 / 飞书群机器人（只允许三家官方 https 域名；填 webhook 地址，点“测试群机器人”验证）。网页版由浏览器扫描触发 `send_webhook`，桌面版由 Rust 调度器直接 POST；与邮件共用定时扫描、关键词、节点过滤和提醒事件
- **定时扫描**：可选项列表（每 30 秒 / 1 / 2 / 5 / 10 / 15 / 30 分钟、每小时整点、每天 08:00 / 09:00 / 12:00 / 18:00 / 20:00 / 22:00），也可选 **自定义…** 填：间隔 `45s` / `3m` / `2h` / `1d`、每天 `07:30`，或 5 段 cron（`*/15 * * * *`、`0 8 * * 1-5`，支持 `*`、`*/n`、`a-b`、`a-b/n`、`a,b`，周 0=周日）。保持**页面开启**，浏览器到点读取服务器缓存快照，对比上一轮活跃任务，发现任务结束（活跃列表消失且 24h 快照为终态）就请求服务器用管理员邮箱给该用户发信。
- 检测延迟 ≈ 服务器缓存刷新周期（默认 120 秒）+ 所选扫描间隔；**关闭页面后不再发送**。
- 同一任务对同一浏览器只发一次（localStorage 记录已通知）；首次扫描或离开超过 6 小时只建立基线，不补发历史任务；发送失败会保留基线，下次扫描重试。
- 服务器只接受最近 24h 快照里确实处于终态的任务号，邮件正文由服务器根据缓存数据生成；SMTP 授权码不回传浏览器。
- 服务器通过容器内 `curl` 走 SMTP 发信，凭据经标准输入传入，不出现在进程命令行。

### 桌面版（Windows 通知 与 邮件 两套独立机制）

- **Windows 通知**：在 设置 → 定时提醒 里配置（启用/暂停、检查间隔、监控节点、任务名前缀），与之前一致
- **邮件提醒**：在 设置 → 邮件提醒 里独立配置——启用开关、发件邮箱（SMTP，保存在本机 `%APPDATA%\TysonSlurmViewer\settings.json`，授权码为本机明文）、收件邮箱、任务名关键词、节点过滤、提醒事件（任务开始/成功/失败）、群机器人（企业微信/钉钉/飞书）、**定时扫描**（快捷列表同上；也可选“自定义…”填间隔 `45s`/`3m`/`2h`/`1d`、每天 `07:30` 或 5 段 cron 如 `*/15 * * * *`）
- 邮件由 Rust 后台线程（`email_service`）按定时扫描独立运行：读取活跃任务（squeue）→ 与上一轮基线比较 → 消失的任务去 24h 快照（sacct）确认终态 → 按关键词过滤 → 发信；不依赖“定时提醒”是否启用，也不依赖窗口是否打开（关闭窗口后在托盘继续运行）
- 首次扫描只建立基线不补发；同一任务只发一次（记录在 `email-state.json`）；发送失败保留基线，下次扫描重试；关闭邮件开关后重新开启会重新建立基线
- 最近发信/错误/上次扫描显示在“邮件提醒”页

### 关于账号

- 只读局域网工具不需要注册账号；邮箱地址不是密码，放 localStorage 只影响本机（共用电脑会看到别人填的邮箱）
- 若以后开放到公网或要防止他人滥用发信接口，再加登录鉴权

## 界面功能

- **统一设置页面**：顶部“设置”打开一个页面，左侧分为“连接设置”“定时提醒”“自动刷新”“缓存”“邮件提醒”“节点展示”六个标签
- **动态节点选择**：通过 `sinfo -N -h -o '%N|%P|%t|%G'` 获取集群全部 GPU 节点；顶部“节点”筛选始终列出全部 GPU 节点；在“设置 → 节点展示”中选择节点概览展示哪些节点
- **节点概览**：在“节点展示”中所选节点的状态、GPU 已分配/总数、CPU 已分配/总数、节点原因
- **任务筛选**：按节点、任务名搜索、状态和近 24 小时 / 近 7 天历史筛选。任务名搜索默认为空，表示显示全部任务；填入关键词（例如 `tyson` 或 `q1utility`）则显示任务名包含该关键词的任务（不区分大小写）
- **任务列表**：状态、任务号、任务名、节点、GPU 数、已用时间、开始时间；点击行查看详情
- **详情面板**：状态、节点、分区、CPU/GPU、用时/时限、开始/结束、退出码、工作目录、提交命令或脚本；右上角“× 返回时间轴”可取消选择
- **日志查看**：
  - 输出日志（StdOut）
  - 错误日志（StdErr）
  - 完整 `scontrol show job` 详情
  - 刷新日志按钮
- **历史任务日志**：运行中或刚结束任务通过 `scontrol` 直接取得 `StdOut` / `StdErr`；超过 Slurm 5 分钟详情保留期的历史任务，会通过 `sacct` 取得工作目录并搜索包含任务号的日志候选文件
- **连接设置**：SSH 主机、用户、端口、私钥路径、日志读取行数。只保存私钥路径，不保存私钥内容
- **自动刷新**：可在“设置 → 自动刷新”中启用/关闭并自定义 5–3600 秒间隔，顶部标签实时显示当前秒数；设置会持久化
- **手动刷新**：顶部刷新按钮和 F5 只刷新任务列表与节点状态，当前任务详情和日志按需读取
- **节点概览**：节点卡显示 GPU / CPU 分配、**CPU 负载（CPULoad）**、**内存使用（AllocMem/RealMemory）**及进度条
- **排队中面板**：列出 PENDING 任务的优先级、QOS、账号、排队原因与**预计开始时间**（`squeue --start`），点击可看详情
- **日志工具**：日志内搜索（高亮 + 上一处/下一处 + 匹配计数）、下载日志（网页版浏览器下载，桌面版“另存为”对话框）、复制日志路径
- **只读命令辅助**：任务详情提供“复制 scancel”“复制 scontrol”按钮（只复制命令，不执行）
- **任务统计**：顶部“任务统计”弹窗，基于 sacct 统计近 1/7/30 天的任务数、成功率、平均/最长用时、平均/最长排队等待（Eligible→Start）、GPU 卡时、失败原因 Top、按日趋势；结果按 5 分钟缓存，并按日持久化到本地 `stats-daily.json`（网页版在服务器数据目录，桌面版在 APPDATA）

所有远程操作只读：`squeue`、`sacct`、`scontrol show job/node`、`sinfo`、`tail`、`find`，不会提交、取消、修改或重启任何 Slurm 作业。

## 空状态：运行时间轴与取消选择（2026-12-29）

- 打开页面**不再自动选中第一个任务**：右侧默认显示“运行时间轴”，按当前筛选条件展示运行中的任务
- 每个运行中任务一行：任务名、任务号、节点、GPU 数、已用时间，以及**预计结束时间**（开始 + 时限）；时间条从开始时间画到“现在”，虚线框表示按时限预计还要运行到的位置；红色竖线是当前时间，“现在 HH:MM”标签显示在刻度下方不遮挡刻度
- 时间窗口支持 自适应 / 6 小时 / 12 小时 / 24 小时 切换；自适应窗口覆盖“最早开始 → 最晚预计结束”，跨度大时以“现在”为中心做**对称对数刻度**（近处放大、远处压缩，副标题提示“近处放大、远处压缩（对数刻度）”），刻度位置均分、对应非均匀时间；这样刚启动十几分钟的任务和 7 天时限的结束位置都看得清，很短的实心条也不会越过“现在”红线
- 排队中的任务以 chips 列在下方，点击可查看详情
- 点击时间条或列表行进入任务详情；详情右上角 **“× 返回时间轴”** 或按 **Esc** 可取消选择回到空状态（URL 的 `job` 参数同步移除）
- 选中的任务结束或不再符合筛选条件时，自动回到时间轴

## 性能与懒加载

- 首屏默认只加载“仅活跃任务”（`squeue` + 所选节点状态），不查询历史会计记录
- 近 24 小时 / 近 7 天历史任务只在切换历史范围时按需查询
- 首屏列表完成后异步读取 GPU 节点列表，供顶部节点筛选使用；打开“设置”中的节点/定时页面时按需刷新，并按应用生命周期缓存
- 选择任务时先读取 Slurm 详情；活跃任务的日志预览（最后 20 行）由后台预取进缓存，选中即显示，点 **“加载完整日志”** 才按需读取更多（上限为“读取日志行数”设置）
- 手动刷新 / F5 只刷新任务列表和节点状态，不再自动重读当前任务的详情和日志
- 内置定时监控的首次检查延迟 3 秒启动，避免与首屏查询同时连接登录节点

单次 SSH 命令通常约 1 秒；实际速度主要受本机到 `logina.tongji.edu.cn` 的网络、登录节点负载和 Slurm 会计查询影响。

## 传输与交互优化（2026-12-28）

在懒加载之上补了一轮传输层与前端渲染优化，两端（桌面 / 网页）共享同一套前端，其中网络层优化作用于网页版：

| 优化 | 说明 | 实测 |
| --- | --- | --- |
| HTTP gzip 压缩 | >512 B 的文本/JSON/JS/SVG 响应按 `Accept-Encoding` 压缩（`Content-Encoding` + `Vary`） | `app.js` 71776 → 23833 字节（-67%）；7d 快照 584 KB → 42 KB |
| 静态资源 ETag/304 | 静态文件带 `"<mtime>-<size>"` ETag 与 `Cache-Control: no-cache`，命中返回 304 | 二次加载 71776 → 0 字节 |
| keep-alive 持久连接 | HTTP/1.1 长连接（10 秒空闲超时，支持管线化），一次加载省掉多次握手 | 同一 TCP 连接连续请求复用成功 |
| 快照条件请求 | 快照响应附 `_hash`（内容哈希，忽略 `fetched_at`），请求带 `since` 时内容没变直接返回 `null`，前端不重渲染 | 无变化 46 ms / 0 字节；有变化 131 ms 全量 |
| 使用统计缓存 | 相同查询按 5 分钟时间桶缓存（内存 + 磁盘），重复统计零 SSH | 2484 ms → 28 ms |
| 日志增量拉取 + 跟随 | `fetch_log_follow` 只取 `since_line` 之后新增行（尾部截断 256 KB）；工具栏「跟随」每 2 秒增量追加 | 无新增时仅返回行数（几百字节） |
| 大列表虚拟滚动 | 超过 60 行启用窗口化渲染（可视区 + 10 行缓冲，上下占位行撑高度），滚动按帧重绘 | 1194 行滚动/刷新不再整表重建 |
| 深链 / URL 状态 | 网页版把 `?range=&job=&node=&state=&q=` 写进 URL，刷新不丢现场、可分享直达 | 直达任务 + 筛选生效、变更后 URL 回写 |
| SSE 推送 | `GET /api/events` 推送快照版本变化（1.5 秒探测、15 秒 ping），数据变化秒级触发增量拉取 | 事件延迟 ~1.5 秒；自动刷新轮询保留兜底 |

以上由 `web/tools/smoke_web.py`、`smoke_usage_modes.py`、`smoke_deeplink.py` 无头回归覆盖（页面加载、详情、日志、统计、深链，console 零错误）。

两项调研结论记录如下：

- **前置 Caddy/nginx 反代**（调研项 11）：与 gzip + ETag/304 二选一。压缩与缓存协商已在代码内实现并实测达标，纯 HTTP 局域网下反代无剩余收益（HTTP/2 需 TLS），故不引入额外组件，避免端口与配置漂移。
- **移动端适配**（调研项 10）：本轮不做。虚拟滚动已改善手机长列表体验，但布局适配是独立工作量。

## 重新编译

本机 Rust 工具链安装在 `F:\rust`（rustc/cargo 1.101.0，MSVC 工具链）；换机器时按实际 Rust 安装位置调整：

- `RUSTUP_HOME=F:\rust\rustup`
- `CARGO_HOME=F:\rust\cargo`
- `F:\rust\cargo\bin` 已加入当前用户 `PATH`

运行一键编译脚本：

```powershell
powershell.exe -ExecutionPolicy Bypass -File .\build.ps1
```

脚本会自动设置上述 Rust 环境变量，检查前端 JS 语法、执行 `cargo build --release`，并把产物复制到项目根目录的 `TysonSlurmViewer.exe`。

手动运行后端测试：

```powershell
$env:RUSTUP_HOME = 'F:\rust\rustup'
$env:CARGO_HOME = 'F:\rust\cargo'
$env:Path = "$env:CARGO_HOME\bin;$env:Path"
cargo test --manifest-path .\src-tauri\Cargo.toml
```

实时检查 Rust 后端（调试构建会显示控制台输出）：

```powershell
$env:RUSTUP_HOME = 'F:\rust\rustup'
$env:CARGO_HOME = 'F:\rust\cargo'
$env:Path = "$env:CARGO_HOME\bin;$env:Path"
cargo run --manifest-path .\src-tauri\Cargo.toml -- --probe
```

## 运行依赖

- 支持 Windows 10（1903 及以上）和 Windows 11
- Windows WebView2 Runtime（本机已安装 159.0.4402.78）
- 本机 OpenSSH `ssh.exe`
- 已有 SSH 私钥 `%USERPROFILE%\.ssh\id_ed25519_tongji`
- 同济超算 `logina.tongji.edu.cn:10022` 的 `tjfbb` 账号

前端使用 `app.withGlobalTauri` 直接调用 Tauri 命令，运行已编译 exe 不需要 Node.js。

## 发布文件

本仓库提交完整源码、构建脚本和文档，编译产物不纳入 Git：

- GitHub Releases 提供 `TysonSlurmViewer-v0.4.0-win10-win11.zip`，内含 exe 和本说明
- 本地运行 `build.ps1` 会在项目根目录生成 `TysonSlurmViewer.exe`
- `dist/`、`src-tauri/`、`build.ps1`、`Cargo.lock` 构成完整可重建源码
- 构建中间目录 `src-tauri/target` 不纳入 Git，重新编译时会自动生成

## 网页版（2026-12-27）

已部署到实验室服务器，浏览器直接打开：

- **http://10.60.150.74:18085**
- 运维面板入口：http://10.60.150.74:18080 → 「站点」组 → **Slurm 查看器**

网页版复用同一套前端页面（`dist/`）与只读 Slurm 查询逻辑：

- `dist/web-bridge.js`：在浏览器里把原来的 Tauri `invoke` 映射到同源 `/api/invoke`；在桌面版中检测到 `window.__TAURI__.core` 时不做任何事。
- `web/`：Rust Web 后端（标准库 HTTP 服务，复用 `src-tauri/src/{config,slurm,usage}.rs`），提供静态文件、`/api/invoke`、`/api/health` 和 `/api/cache/status`。
- 服务器部署：**Docker 容器 `tyson-slurm-viewer-web`**（镜像 `tyson-slurm-viewer-web:latest`，基于 `alpine:3.20` + `openssh-client`），compose 目录 `/root/tyson-slurm-viewer/`（`Dockerfile`、`docker-compose.yml`、`dist/`、`data/settings.json`）；监听 `0.0.0.0:18085`，`restart: unless-stopped`，healthcheck 走 `/api/health`。
- 容器挂载：`./data:/opt/tyson-slurm-viewer/data`（设置可写，页面保存会写 `data/settings.json`）、`/root/.ssh/id_ed25519_tongji:/root/.ssh/id_ed25519_tongji:ro`。
- 服务器到超算使用专用 SSH 密钥 `/root/.ssh/id_ed25519_tongji`（公钥已加入超算 `tjfbb` 的 `authorized_keys`）；`TYSON_SLURM_VIEWER_INSECURE_HOSTKEY=1` 仅用于网页版跳过轮询登录节点的主机指纹校验。
- 网页版差异：SSH 主机/用户/端口/私钥路径由服务器固定（设置页只读）；Windows 桌面通知与定时提醒在网页版中隐藏（`get_monitor_status` 返回未启用）；自动刷新默认开启 30 秒；邮件提醒的发件邮箱（SMTP）由管理员在服务器环境变量里统一配置，收件邮箱/关键词/定时扫描按浏览器 localStorage 保存；保持页面开启时由浏览器定时扫描并请求管理员邮箱发信。
- **网页版设置按浏览器保存**：节点展示、日志行数、自动刷新、任务名搜索等界面偏好存在各浏览器的 localStorage，每人每台机器独立，互不覆盖（新浏览器默认查看 `gpu4038` + `gpu4039`）；SSH 连接、缓存、监控仍是服务器全局配置。服务器快照查询全部 GPU 节点，页面只按本地偏好展示所选节点。
- 只读查询命令与桌面版一致（`squeue`、`sacct`、`scontrol`、`sinfo`、`tail`、`find`），不会提交、取消或修改任何 Slurm 作业。

重新构建（Windows 上交叉编译 Linux musl 静态二进制，需 `rustup target add x86_64-unknown-linux-musl`）：

```powershell
powershell.exe -ExecutionPolicy Bypass -File .\web\build-web.ps1
powershell.exe -ExecutionPolicy Bypass -File .\web\deploy-web.ps1
```

`deploy-web.ps1` 会把二进制和 `dist/` 上传到 `/root/tyson-slurm-viewer/`，然后执行 `docker-compose up -d --build` 重建并启动容器（`data/settings.json` 与 SSH 密钥不会被覆盖）。

### 性能优化（2026-12-27）

针对“读取任务详情慢”（服务器到部分登录节点的 SSH 会话慢至 24–40s），桌面版和网页版一起做了四项优化：

1. **登录节点优选与自动切换**：`logina.tongji.edu.cn` 的 DNS 轮询 4 个登录节点，实测速度 logina03（.15）约 0.75s、logina02（.14）2.4s、logina04（.19）0.8–11s、logina01（.10）24–40s。SSH 默认按 `.15 → .14 → .19 → .10` 顺序尝试，失败或超时自动换下一个，最后回退直连域名；记住最近成功的节点优先复用。可用环境变量 `TYSON_SLURM_VIEWER_LOGIN_HOSTS`（逗号分隔 IP）覆盖候选顺序。
2. **后台缓存 + 懒加载**：网页版后台每 120 秒拉一次节点列表和 active / 24h / 7d 快照；桌面版同样带缓存，重复查看秒开。缓存先返回、后台异步拉新，冷启动才同步等待；手动点“刷新”按钮强制拉新。
3. **详情 / 日志预取 + 缓存**：后台预取活跃任务的详情与日志预览（每份日志最后 20 行），点开活跃任务基本即时；点“加载完整日志”按需读取更多，“刷新日志”强制拉取最新预览。single-flight 去重，避免后台与请求重复拉取。
4. **并发 SSH + 超时取消**：去掉全局 SSH 串行锁，不同请求并发执行、互不阻塞；单次 SSH 尝试 8 秒超时（`TYSON_SLURM_VIEWER_SSH_TIMEOUT_SECS` 可调）自动终止并切换登录节点；网页前端请求 30 秒未返回自动取消（`web-bridge.js` 的 AbortController）。

缓存设置在“设置 → 缓存”页签（桌面版与网页版通用）：**缓存保存位置**（留空 = 默认位置，桌面为 `APPDATA\TysonSlurmViewer\cache`，网页为数据目录 `cache/`；桌面版可点“选择文件夹”浏览选取，修改保存后旧缓存自动搬到新位置）、**保留份数**（每类最多 10 份，快照按 active / 24h / 7d 各算）、**空间上限**（默认 50 MB，超出自动删最旧）。网页版可用 `TYSON_SLURM_VIEWER_CACHE_INTERVAL`（默认 120 秒）、`TYSON_SLURM_VIEWER_CACHE_DIR` 调整。缓存状态接口：`GET /api/cache/status`（份数、目录、占用空间、最近刷新时间、是否正在刷新、最近错误）。

实测（服务器侧）：快照最差 34s → 缓存命中约 20ms、冷取 1–3s；3 个任务详情并发 0.91s（原串行约 2.5s）；活跃任务详情与日志点开即显示；磁盘快照按范围稳定保留 12 份。

冒烟测试（无头 Edge，需 `websockets`）：

```powershell
D:\anaconda\envs\minimind\python.exe .\web\tools\smoke_web.py
```

已验证：页面加载节点/任务、任务详情、加载日志（约 5.2 万字符）、使用统计（7 天 866 任务 / 853.43 GPU 卡时 / 峰值 13），无控制台错误。

## 许可证

本项目使用 MIT License，详见 [LICENSE](LICENSE)。

## 目录结构

```text
tyson-slurm-viewer/
  TysonSlurmViewer.exe      编译后的桌面程序
  dist/                     前端页面、样式和脚本（含 web-bridge.js）
  src-tauri/                Rust Tauri 后端、配置、图标
  web/                      网页版 Rust 后端、构建/部署脚本、冒烟测试
  build.ps1                 一键编译脚本
  README.md                 使用说明
```

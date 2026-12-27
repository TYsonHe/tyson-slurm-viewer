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

- 输入某个 Slurm 工作目录（支持“使用当前任务目录”快捷填充）
- 选择时间范围：近 24 小时 / 近 7 天 / 近 30 天，或选择 **自定义时间** 后手动填写开始和结束时间（精确到时分秒，最长 90 天）
- 选择划分方式：**按工作目录**、**按任务名前缀**、**工作目录 + 任务名前缀**（默认）
- 可选任务名前缀筛选，例如 `tyson`
- 设置前缀分组段数：仅在按任务名前缀分组时生效；按任务名中的 `-` 分段，默认前 3 段，例如 `tyson-rd-q1utility-online` 归为 `tyson-rd-q1utility`
- 可选择是否包含子目录

统计结果包含：

- **任务数**
- **GPU 数量（卡次）**：各任务分配 GPU 数之和
- **GPU 卡时**：`GPU 数 × 运行小时` 的总和
- **峰值 GPU**：按任务起止时间计算的最高并发 GPU 数
- **分组结果表**：根据所选划分方式显示工作目录、任务名前缀及其任务数、GPU 数量、GPU 卡时、峰值 GPU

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

## 界面功能

- **统一设置页面**：顶部“设置”打开一个页面，左侧分为“连接设置”“定时提醒”“自动刷新”“节点展示”四个标签
- **动态节点选择**：通过 `sinfo -N -h -o '%N|%P|%t|%G'` 获取集群全部 GPU 节点；顶部“节点”筛选始终列出全部 GPU 节点；在“设置 → 节点展示”中选择节点概览展示哪些节点
- **节点概览**：在“节点展示”中所选节点的状态、GPU 已分配/总数、CPU 已分配/总数、节点原因
- **任务筛选**：按节点、任务名前缀、状态和近 24 小时 / 近 7 天历史筛选。任务名前缀默认为空，表示显示全部任务；填入 `tyson` 则只显示 `tyson` 开头的任务
- **任务列表**：状态、任务号、任务名、节点、GPU 数、已用时间、开始时间；点击行查看详情
- **详情面板**：状态、节点、分区、CPU/GPU、用时/时限、开始/结束、退出码、工作目录、提交命令或脚本
- **日志查看**：
  - 输出日志（StdOut）
  - 错误日志（StdErr）
  - 完整 `scontrol show job` 详情
  - 刷新日志按钮
- **历史任务日志**：运行中或刚结束任务通过 `scontrol` 直接取得 `StdOut` / `StdErr`；超过 Slurm 5 分钟详情保留期的历史任务，会通过 `sacct` 取得工作目录并搜索包含任务号的日志候选文件
- **连接设置**：SSH 主机、用户、端口、私钥路径、日志读取行数。只保存私钥路径，不保存私钥内容
- **自动刷新**：可在“设置 → 自动刷新”中启用/关闭并自定义 5–3600 秒间隔，顶部标签实时显示当前秒数；设置会持久化
- **手动刷新**：顶部刷新按钮和 F5 只刷新任务列表与节点状态，当前任务详情和日志按需读取

所有远程操作只读：`squeue`、`sacct`、`scontrol show job/node`、`sinfo`、`tail`、`find`，不会提交、取消、修改或重启任何 Slurm 作业。

## 性能与懒加载

- 首屏默认只加载“仅活跃任务”（`squeue` + 所选节点状态），不查询历史会计记录
- 近 24 小时 / 近 7 天历史任务只在切换历史范围时按需查询
- 首屏列表完成后异步读取 GPU 节点列表，供顶部节点筛选使用；打开“设置”中的节点/定时页面时按需刷新，并按应用生命周期缓存
- 选择任务时先读取 Slurm 详情，输出/错误日志需要点击 **“加载日志”** 才读取
- 手动刷新 / F5 只刷新任务列表和节点状态，不再自动重读当前任务的详情和日志
- 内置定时监控的首次检查延迟 3 秒启动，避免与首屏查询同时连接登录节点

单次 SSH 命令通常约 1 秒；实际速度主要受本机到 `logina.tongji.edu.cn` 的网络、登录节点负载和 Slurm 会计查询影响。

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

- GitHub Releases 提供 `TysonSlurmViewer-v0.3.1-win10-win11.zip`，内含 exe 和本说明
- 本地运行 `build.ps1` 会在项目根目录生成 `TysonSlurmViewer.exe`
- `dist/`、`src-tauri/`、`build.ps1`、`Cargo.lock` 构成完整可重建源码
- 构建中间目录 `src-tauri/target` 不纳入 Git，重新编译时会自动生成

## 许可证

本项目使用 MIT License，详见 [LICENSE](LICENSE)。

## 目录结构

```text
tyson-slurm-viewer/
  TysonSlurmViewer.exe      编译后的桌面程序
  dist/                     前端页面、样式和脚本
  src-tauri/                Rust Tauri 后端、配置、图标
  build.ps1                 一键编译脚本
  README.md                 使用说明
```

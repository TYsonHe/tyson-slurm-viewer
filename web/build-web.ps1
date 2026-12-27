$ErrorActionPreference = 'Stop'

# 在 Windows 上交叉编译 Linux musl 静态二进制（部署到 10.60.150.74 的 /opt/tyson-slurm-viewer）
$root = $PSScriptRoot
$toolRoot = 'F:\rust'
$env:RUSTUP_HOME = Join-Path $toolRoot 'rustup'
$env:CARGO_HOME = Join-Path $toolRoot 'cargo'
$env:Path = "$env:CARGO_HOME\bin;$env:Path"
$env:CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER = 'rust-lld'

$cargo = Join-Path $env:CARGO_HOME 'bin\cargo.exe'
if (-not (Test-Path -LiteralPath $cargo)) {
    throw "找不到 Rust 工具链：$cargo"
}

$manifest = Join-Path $root 'Cargo.toml'
& $cargo build --manifest-path $manifest --release --target x86_64-unknown-linux-musl
if ($LASTEXITCODE -ne 0) { throw 'Web 后端编译失败。' }

$built = Join-Path $root 'target\x86_64-unknown-linux-musl\release\tyson-slurm-viewer-web'
if (-not (Test-Path -LiteralPath $built)) {
    throw "找不到编译产物：$built"
}
$file = Get-Item -LiteralPath $built
Write-Output "构建完成：$($file.FullName)"
Write-Output "文件大小：$([math]::Round($file.Length / 1MB, 2)) MB"

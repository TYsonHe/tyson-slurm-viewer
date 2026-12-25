$ErrorActionPreference = 'Stop'

$root = $PSScriptRoot
$toolRoot = 'F:\rust'
$env:RUSTUP_HOME = Join-Path $toolRoot 'rustup'
$env:CARGO_HOME = Join-Path $toolRoot 'cargo'
$env:Path = "$env:CARGO_HOME\bin;$env:Path"

$cargo = Join-Path $env:CARGO_HOME 'bin\cargo.exe'
if (-not (Test-Path -LiteralPath $cargo)) {
    throw "找不到 Rust 工具链：$cargo"
}

$js = Join-Path $root 'dist\app.js'
if (Get-Command node.exe -ErrorAction SilentlyContinue) {
    & node.exe --check $js
    if ($LASTEXITCODE -ne 0) { throw '前端 JavaScript 语法检查失败。' }
}

$manifest = Join-Path $root 'src-tauri\Cargo.toml'
& $cargo build --manifest-path $manifest --release
if ($LASTEXITCODE -ne 0) { throw 'Rust/Tauri 编译失败。' }

$built = Join-Path $root 'src-tauri\target\release\TysonSlurmViewer.exe'
$output = Join-Path $root 'TysonSlurmViewer.exe'
if (-not (Test-Path -LiteralPath $built)) {
    throw "找不到编译产物：$built"
}
Copy-Item -LiteralPath $built -Destination $output -Force
$file = Get-Item -LiteralPath $output
Write-Output "构建完成：$($file.FullName)"
Write-Output "文件大小：$([math]::Round($file.Length / 1MB, 2)) MB"

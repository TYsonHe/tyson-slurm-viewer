$ErrorActionPreference = 'Stop'

# 部署 Web 版到 10.60.150.74（Docker：/root/tyson-slurm-viewer，容器 tyson-slurm-viewer-web）
$server = 'root@10.60.150.74'
$target = '/root/tyson-slurm-viewer'
$bin = Join-Path $PSScriptRoot 'target\x86_64-unknown-linux-musl\release\tyson-slurm-viewer-web'
if (-not (Test-Path -LiteralPath $bin)) {
    throw "找不到构建产物：$bin，请先运行 build-web.ps1"
}
$dist = Join-Path $PSScriptRoot '..\dist'

& ssh -o BatchMode=yes -o ConnectTimeout=8 $server "mkdir -p $target/dist $target/data"
if ($LASTEXITCODE -ne 0) { throw '创建服务器目录失败。' }

& scp -o BatchMode=yes -o ConnectTimeout=8 $bin "${server}:${target}/tyson-slurm-viewer-web"
if ($LASTEXITCODE -ne 0) { throw '上传二进制失败。' }
& scp -o BatchMode=yes -o ConnectTimeout=8 `
    (Join-Path $dist 'index.html') (Join-Path $dist 'app.js') (Join-Path $dist 'styles.css') (Join-Path $dist 'web-bridge.js') `
    "${server}:${target}/dist/"
if ($LASTEXITCODE -ne 0) { throw '上传前端失败。' }

& ssh -o BatchMode=yes -o ConnectTimeout=8 $server "cd $target && docker-compose up -d --build && sleep 3 && docker ps --filter name=tyson-slurm-viewer-web --format '{{.Names}} {{.Status}}' && curl -s -m 8 http://127.0.0.1:18085/api/health"
if ($LASTEXITCODE -ne 0) { throw '构建/启动容器失败。' }

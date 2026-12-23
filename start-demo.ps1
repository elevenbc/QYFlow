param(
    [int]$EnginePort = 8080,
    [int]$StudioPort = 5173,
    [switch]$RebuildEngine,
    [switch]$NoBrowser
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$engineDir = Join-Path $root 'qyflow-engine'
$studioDir = Join-Path $root 'qyflow-studio'
$jarPath = Join-Path $engineDir 'target\qyflow-engine.jar'
$logDir = Join-Path $root '.demo-logs'
$pidFile = Join-Path $root '.demo-pids.json'

function Test-PortFree([int]$Port) {
    $listener = $null
    try {
        $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, $Port)
        $listener.Start()
        return $true
    } catch {
        return $false
    } finally {
        if ($listener) { $listener.Stop() }
    }
}

function Find-FreePort([int]$StartPort) {
    $port = $StartPort
    while (-not (Test-PortFree $port)) {
        $port++
        if ($port -gt $StartPort + 50) { throw "No available port found near $StartPort" }
    }
    return $port
}

if (-not (Get-Command java -ErrorAction SilentlyContinue)) { throw '未检测到 Java 21，请先安装 JDK 21 并加入 PATH。' }
if (-not (Get-Command npm -ErrorAction SilentlyContinue)) { throw '未检测到 npm，请先安装 Node.js 20+ 并加入 PATH。' }

if ($RebuildEngine -or -not (Test-Path -LiteralPath $jarPath)) {
    if (-not (Get-Command mvn -ErrorAction SilentlyContinue)) { throw '未检测到 Maven，无法构建 qyflow-engine.jar。' }
    Write-Host '[1/4] 构建 qyflow-engine.jar ...' -ForegroundColor Cyan
    & mvn -f (Join-Path $engineDir 'pom.xml') -B package -DskipTests
    if ($LASTEXITCODE -ne 0) { throw 'qyflow-engine 构建失败。' }
} else {
    Write-Host '[1/4] 复用已构建的 qyflow-engine.jar（如需重编请加 -RebuildEngine）。' -ForegroundColor Green
}

if (-not (Test-Path -LiteralPath (Join-Path $studioDir 'node_modules'))) {
    Write-Host '[2/4] 安装 qyflow-studio 前端依赖 ...' -ForegroundColor Cyan
    & npm --prefix $studioDir ci
    if ($LASTEXITCODE -ne 0) { throw 'qyflow-studio 依赖安装失败。' }
} else {
    Write-Host '[2/4] 前端依赖已就绪。' -ForegroundColor Green
}

$EnginePort = Find-FreePort $EnginePort
$StudioPort = Find-FreePort $StudioPort
New-Item -ItemType Directory -Path $logDir -Force | Out-Null

$engineOut = Join-Path $logDir 'engine.out.log'
$engineErr = Join-Path $logDir 'engine.err.log'
$studioOut = Join-Path $logDir 'studio.out.log'
$studioErr = Join-Path $logDir 'studio.err.log'

Write-Host "[3/4] 启动 QYFlow Engine (H2 演示模式, 端口 $EnginePort) ..." -ForegroundColor Cyan
$engineProc = Start-Process -FilePath 'java' `
    -ArgumentList @('-jar', $jarPath, '--spring.profiles.active=h2', "--server.port=$EnginePort") `
    -WorkingDirectory $root `
    -RedirectStandardOutput $engineOut `
    -RedirectStandardError $engineErr `
    -WindowStyle Hidden `
    -PassThru

$healthUrl = "http://127.0.0.1:$EnginePort/actuator/health"
$ready = $false
for ($i = 0; $i -lt 60; $i++) {
    if ($engineProc.HasExited) {
        throw "QYFlow Engine 启动失败，请查看日志：$engineErr"
    }
    try {
        $resp = Invoke-RestMethod -Uri $healthUrl -TimeoutSec 2
        if ($resp.status -eq 'UP') { $ready = $true; break }
    } catch {}
    Start-Sleep -Milliseconds 500
}
if (-not $ready) { throw "QYFlow Engine 健康检查超时：$healthUrl" }

Write-Host "[4/4] 启动 QYFlow Studio (端口 $StudioPort -> Engine $EnginePort) ..." -ForegroundColor Cyan
$prevTarget = $env:QYFLOW_ENGINE_TARGET
$env:QYFLOW_ENGINE_TARGET = "http://127.0.0.1:$EnginePort"
try {
    $studioProc = Start-Process -FilePath 'cmd.exe' `
        -ArgumentList @('/c', "npm run dev -- --host 127.0.0.1 --port $StudioPort --strictPort") `
        -WorkingDirectory $studioDir `
        -RedirectStandardOutput $studioOut `
        -RedirectStandardError $studioErr `
        -WindowStyle Hidden `
        -PassThru
} finally {
    $env:QYFLOW_ENGINE_TARGET = $prevTarget
}

$studioUrl = "http://127.0.0.1:$StudioPort/"
$studioReady = $false
for ($i = 0; $i -lt 40; $i++) {
    if ($studioProc.HasExited) {
        throw "QYFlow Studio 启动失败，请查看日志：$studioErr"
    }
    try {
        $status = (Invoke-WebRequest -Uri $studioUrl -UseBasicParsing -TimeoutSec 2).StatusCode
        if ($status -eq 200) { $studioReady = $true; break }
    } catch {}
    Start-Sleep -Milliseconds 500
}
if (-not $studioReady) { throw "QYFlow Studio 启动超时：$studioUrl" }

@{
    enginePid  = $engineProc.Id
    studioPid  = $studioProc.Id
    enginePort = $EnginePort
    studioPort = $StudioPort
    startedAt  = (Get-Date).ToString('o')
} | ConvertTo-Json | Set-Content -LiteralPath $pidFile -Encoding UTF8

Write-Host ''
Write-Host '=======================================================' -ForegroundColor Green
Write-Host '  QYFlow 本地演示环境已就绪！' -ForegroundColor Green
Write-Host "  Studio 控制台 : $studioUrl" -ForegroundColor White
Write-Host "  Engine 后端   : http://127.0.0.1:$EnginePort" -ForegroundColor White
Write-Host "  运行日志目录  : $logDir" -ForegroundColor DarkGray
Write-Host '  停止演示环境  : .\stop-demo.ps1' -ForegroundColor Yellow
Write-Host '=======================================================' -ForegroundColor Green

if (-not $NoBrowser) {
    Start-Process $studioUrl
}

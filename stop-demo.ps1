$ErrorActionPreference = 'SilentlyContinue'
$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$pidFile = Join-Path $root '.demo-pids.json'

if (-not (Test-Path -LiteralPath $pidFile)) {
    Write-Host '未找到 .demo-pids.json，没有正在记录的演示进程。' -ForegroundColor Yellow
    exit 0
}

$info = Get-Content -LiteralPath $pidFile -Raw -Encoding UTF8 | ConvertFrom-Json
foreach ($name in @('studioPid', 'enginePid')) {
    $procId = $info.$name
    if ($procId) {
        & taskkill /PID $procId /T /F 2>$null | Out-Null
        Write-Host "已停止 $name (PID $procId)" -ForegroundColor Green
    }
}
Remove-Item -LiteralPath $pidFile -Force
Write-Host 'QYFlow 本地演示进程已全部停止。' -ForegroundColor Cyan

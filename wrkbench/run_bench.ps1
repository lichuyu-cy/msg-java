param(
    [ValidateSet("sms", "timer")]
    [string]$Mode = "sms",
    [int]$Threads = 8,
    [int]$Connections = 100,
    [string]$Duration = "15s",
    [string]$TargetHost = "msg-app-1:8082",
    [switch]$DualCluster
)

$scriptName = if ($Mode -eq "timer") { "bench_send_timer.lua" } else { "bench_send_sms.lua" }
$scriptDir = (Resolve-Path "$PSScriptRoot").Path

if ($DualCluster) {
    Write-Host "============================================================" -ForegroundColor Cyan
    Write-Host " Running DUAL-INSTANCE wrk benchmark (app-1 + app-2 in parallel)" -ForegroundColor Cyan
    Write-Host " Each node: Threads=$Threads, Conns=$Connections, Duration=$Duration" -ForegroundColor Cyan
    Write-Host "============================================================" -ForegroundColor Cyan

    $j1 = Start-Job -ScriptBlock {
        param($sd, $sn, $t, $c, $d)
        docker run --rm --network msgcenter-net -v "${sd}:/scripts:ro" docker.m.daocloud.io/skandyla/wrk:latest -t $t -c $c -d $d --timeout 5s -s "/scripts/$sn" --latency "http://msg-app-1:8082/msg/send_msg"
    } -ArgumentList $scriptDir, $scriptName, $Threads, $Connections, $Duration

    $j2 = Start-Job -ScriptBlock {
        param($sd, $sn, $t, $c, $d)
        docker run --rm --network msgcenter-net -v "${sd}:/scripts:ro" docker.m.daocloud.io/skandyla/wrk:latest -t $t -c $c -d $d --timeout 5s -s "/scripts/$sn" --latency "http://msg-app-2:8082/msg/send_msg"
    } -ArgumentList $scriptDir, $scriptName, $Threads, $Connections, $Duration

    Wait-Job $j1, $j2 | Out-Null
    Write-Host "`n--- Node 1 (msg-app-1:8082) ---" -ForegroundColor Green
    Receive-Job $j1
    Write-Host "`n--- Node 2 (msg-app-2:8082) ---" -ForegroundColor Green
    Receive-Job $j2
    Remove-Job $j1, $j2
    exit 0
}

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host " Running wrk benchmark: Mode=$Mode, Threads=$Threads, Conns=$Connections, Duration=$Duration" -ForegroundColor Cyan
Write-Host " Target: http://$TargetHost/msg/send_msg" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

docker run --rm --network msgcenter-net `
    -v "${scriptDir}:/scripts:ro" `
    docker.m.daocloud.io/skandyla/wrk:latest `
    -t $Threads -c $Connections -d $Duration --timeout 5s `
    -s "/scripts/$scriptName" `
    --latency "http://$TargetHost/msg/send_msg"

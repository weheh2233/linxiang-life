<#
  秒杀压测一键脚本
  用法：
    powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 500
    powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 500 -Stock 300
#>
param(
    [int]$Threads = 500,
    [int]$Stock   = 3000,
    [int]$Ramp    = 1,
    [int]$Voucher = 19,
    [string]$Csv  = 'tokens.csv',
    [string]$Tag  = ''
)

$ErrorActionPreference = 'Continue'

$MYSQL         = 'E:\MySQL\mysql-8.4.8-winx64\mysql-8.4.8-winx64\bin\mysql.exe'
$JMETER        = 'D:\Idea\tools\apache-jmeter-5.6.3\bin\jmeter.bat'
$JAVA_HOME_DIR = 'C:\Users\22339\.jdks\ms-11.0.32.1'
$REDIS         = 'hmdp-redis'
$RPass         = '123456'
$WorkDir       = Split-Path -Parent $MyInvocation.MyCommand.Path

function Run-Sql($sql) {
    # 应用连的是容器 MySQL（宿主 3307），不是本机 3306，必须显式指定端口
    (& $MYSQL '--host=127.0.0.1' '--port=3307' -uroot -p1234 -D hmdp -N -e $sql 2>&1) | Where-Object { "$_" -notlike '*Warning*' }
}
function Redis-Cli([string]$cmd) {
    docker exec $REDIS redis-cli -a $RPass --no-auth-warning -n 11 $cmd.Split(' ')
}

if (-not (Test-NetConnection -ComputerName 127.0.0.1 -Port 8081 -WarningAction SilentlyContinue).TcpTestSucceeded) {
    Write-Host 'app is not running on 8081' -ForegroundColor Red
    exit 1
}

Write-Host "[1/4] reset data: stock=$Stock" -ForegroundColor Cyan
Run-Sql "DELETE FROM tb_voucher_order WHERE voucher_id=$Voucher;" | Out-Null
# 同时把活动时间设为进行中，否则 Lua 会返回「未开始 / 已结束」
Run-Sql "UPDATE tb_seckill_voucher SET stock=$Stock, begin_time=NOW()-INTERVAL 1 HOUR, end_time=NOW()+INTERVAL 1 DAY WHERE voucher_id=$Voucher;" | Out-Null
Redis-Cli "DEL seckill:order:$Voucher" | Out-Null
Redis-Cli "SET seckill:stock:$Voucher $Stock" | Out-Null
$nowMs = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
Redis-Cli "SET seckill:begin:$Voucher $($nowMs - 3600000)" | Out-Null
Redis-Cli "SET seckill:end:$Voucher $($nowMs + 86400000)" | Out-Null
Start-Sleep -Seconds 2

Write-Host "[2/4] run: threads=$Threads stock=$Stock" -ForegroundColor Cyan
$env:JAVA_HOME = $JAVA_HOME_DIR
$env:PATH = "$JAVA_HOME_DIR\bin;$env:PATH"
Set-Location $WorkDir

$suffix = if ($Tag) { "-$Tag" } else { '' }
$jtl = "result-$Threads$suffix.jtl"
$rep = "report-$Threads$suffix"
Remove-Item $jtl -Force -ErrorAction SilentlyContinue
Remove-Item $rep -Recurse -Force -ErrorAction SilentlyContinue

$conn = Get-NetTCPConnection -LocalPort 8081 -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
$appProc = if ($conn) { Get-Process -Id $conn.OwningProcess } else { $null }
$cpu0 = if ($appProc) { $appProc.CPU } else { 0 }
$t0 = Get-Date

$jmArgs = @('-n', '-t', 'seckill.jmx', "-Jthreads=$Threads", "-Jramp=$Ramp", "-Jcsv=$Csv", '-l', $jtl, '-e', '-o', $rep)
Write-Host ("  cmd: jmeter " + ($jmArgs -join ' ')) -ForegroundColor DarkGray
$jmOut = & $JMETER @jmArgs 2>&1
$jmOut | Out-File jmeter-last.log -Encoding utf8

$wall = ((Get-Date) - $t0).TotalSeconds
if ($appProc) { $appProc.Refresh(); $cpuUsed = $appProc.CPU - $cpu0 } else { $cpuUsed = 0 }

if (-not (Test-Path $jtl) -or (Get-Item $jtl).Length -eq 0) {
    Write-Host ''
    Write-Host 'JMeter failed to produce result. Last lines of output:' -ForegroundColor Red
    $jmOut | Select-Object -Last 20 | ForEach-Object { Write-Host $_ }
    exit 2
}

$rows = @(Import-Csv $jtl)
$times = @($rows | ForEach-Object { [int]$_.elapsed } | Sort-Object)
function Pct($arr, $p) { $i = [Math]::Ceiling($p * $arr.Count) - 1; if ($i -lt 0) { $i = 0 }; $arr[$i] }
$err = @($rows | Where-Object { $_.success -eq 'false' }).Count

Write-Host ''
Write-Host '===== RESULT =====' -ForegroundColor Green
Write-Host ("samples   : {0}" -f $times.Count)
Write-Host ("errors    : {0} ({1:P1})" -f $err, ($err / $times.Count))
Write-Host ("avg       : {0} ms" -f [Math]::Round(($times | Measure-Object -Average).Average, 0))
Write-Host ("P50/P95/P99: {0} / {1} / {2} ms" -f (Pct $times 0.5), (Pct $times 0.95), (Pct $times 0.99))
Write-Host ("max       : {0} ms" -f $times[-1])
Write-Host ("wall time : {0:N2} s" -f $wall)
Write-Host ("app CPU   : {0:N2} s -> about {1:N1} cores" -f $cpuUsed, ($cpuUsed / $wall))

if ($err -gt 0) {
    Write-Host ''
    Write-Host 'error distribution:' -ForegroundColor Yellow
    $rows | Where-Object { $_.success -eq 'false' } | Group-Object responseCode |
        ForEach-Object { Write-Host ("  {0}  x{1}" -f $_.Name, $_.Count) }
}

Write-Host ''
Write-Host '[3/4] waiting for queue drain...' -ForegroundColor Cyan
$auth = @{ Authorization = ('Basic ' + [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes('guest:guest'))) }
$stable = 0
for ($i = 0; $i -lt 90; $i++) {
    Start-Sleep -Seconds 2
    $queues = Invoke-RestMethod -Uri 'http://127.0.0.1:15672/api/queues' -Headers $auth
    $pending = ($queues | ForEach-Object { [int]$_.messages_ready + [int]$_.messages_unacknowledged } | Measure-Object -Sum).Sum
    if ($null -eq $pending) { $pending = 0 }
    if ($pending -eq 0) { $stable++ } else { $stable = 0 }
    if ($stable -ge 3) { break }
}

Write-Host '[4/4] consistency check' -ForegroundColor Cyan
$orderCount = ((Run-Sql "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=$Voucher;") -join '').Trim()
$dbStock    = ((Run-Sql "SELECT stock FROM tb_seckill_voucher WHERE voucher_id=$Voucher;") -join '').Trim()
$dupCount   = ((Run-Sql "SELECT COUNT(*) FROM (SELECT user_id FROM tb_voucher_order WHERE voucher_id=$Voucher GROUP BY user_id HAVING COUNT(*)>1) x;") -join '').Trim()
$redisStock = ((Redis-Cli "GET seckill:stock:$Voucher") -join '').Trim()

Write-Host ''
Write-Host '===== CONSISTENCY =====' -ForegroundColor Green
Write-Host ("orders        : {0}" -f $orderCount)
Write-Host ("DB stock      : {0}" -f $dbStock)
Write-Host ("Redis stock   : {0}" -f $redisStock)
Write-Host ("dup users     : {0}" -f $dupCount)

$ok = ($dbStock -eq $redisStock) -and ($dupCount -eq '0') -and ([int]$orderCount -le $Stock)
if ($ok) { Write-Host 'RESULT: PASS' -ForegroundColor Green } else { Write-Host 'RESULT: FAIL' -ForegroundColor Red }
Write-Host ''
Write-Host ("report: {0}\index.html" -f $rep)
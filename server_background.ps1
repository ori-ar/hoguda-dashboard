# ============================================================================
# 호구다 대시보드 - 창 없이 백그라운드로 상시 실행 (Windows 작업 스케줄러 방식)
#
#   -Action Install    : 백그라운드 실행 등록 + 바로 시작 (이미 켜져 있던 서버는 정리 후 교체)
#   -Action Uninstall  : 등록 해제 + 서버 끄기 (이후엔 start_dashboard.bat 으로 예전처럼 실행 가능)
#   -Action Restart    : 백그라운드 서버만 껐다 켜기
#   -Action Status     : 지금 상태 확인 (관리자 권한 없이도 가능)
#
# 이 파일은 보통 아래 .bat 파일로 실행합니다 (직접 열 필요 없음).
#   서버_백그라운드_켜기.bat / 서버_백그라운드_끄기.bat / 서버_상태_확인.bat
#
# 등록 내용
#   - 작업 이름 : HogudaDashboard
#   - 실행      : venv\Scripts\pythonw.exe run_dashboard.py --background   (창 없음)
#   - 계정      : SYSTEM  (로그인 안 해도 부팅만 되면 시작, 창 닫을 일 없음)
#   - 시작 시점 : 윈도우 시작 30초 뒤 + 5분마다 살아있는지 확인(꺼져 있으면 다시 켬)
#   - 로그      : logs\dashboard.log (5MB씩 5개까지 보관)
# ============================================================================
param(
    [ValidateSet('Install', 'Uninstall', 'Restart', 'Status')]
    [string]$Action = 'Status'
)

$ErrorActionPreference = 'Stop'
$TaskName = 'HogudaDashboard'
$Port     = 3000
$Root     = $PSScriptRoot
$VenvDir  = Join-Path $Root 'venv'
$Pythonw  = Join-Path $VenvDir 'Scripts\pythonw.exe'
$Python   = Join-Path $VenvDir 'Scripts\python.exe'
$Super    = Join-Path $Root 'run_dashboard.py'
$Dash     = Join-Path $Root 'dashboard.py'
$LogFile  = Join-Path $Root 'logs\dashboard.log'

try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch { }

function Say([string]$msg)  { Write-Host $msg }
function Ok([string]$msg)   { Write-Host ("  [OK]   " + $msg) -ForegroundColor Green }
function Warn([string]$msg) { Write-Host ("  [주의] " + $msg) -ForegroundColor Yellow }
function Bad([string]$msg)  { Write-Host ("  [실패] " + $msg) -ForegroundColor Red }
function Head([string]$msg) { Write-Host ""; Write-Host ("■ " + $msg) -ForegroundColor Cyan }

function Wait-Close {
    Write-Host ""
    try { [void](Read-Host '엔터를 누르면 창이 닫힙니다') } catch { }
}

function Test-Admin {
    $id = [Security.Principal.WindowsIdentity]::GetCurrent()
    return ([Security.Principal.WindowsPrincipal]$id).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}

# ---------------------------------------------------------------- 관리자 권한
if ($Action -ne 'Status' -and -not (Test-Admin)) {
    Say '관리자 권한이 필요해서 권한 요청 창을 띄웁니다. 나타나는 창에서 "예"를 눌러 주세요.'
    try {
        Start-Process -FilePath 'powershell.exe' -Verb RunAs -ArgumentList @(
            '-NoProfile', '-ExecutionPolicy', 'Bypass',
            '-File', ('"' + $PSCommandPath + '"'), '-Action', $Action)
        Say '관리자 창에서 이어서 진행됩니다. 이 창은 닫아도 됩니다.'
    } catch {
        Bad '관리자 권한을 받지 못했어요. 이 .bat 파일을 마우스 오른쪽 → "관리자 권한으로 실행" 해 주세요.'
    }
    exit 0
}

# ---------------------------------------------------------------- 공통 도우미
function Get-ProcTable {
    # 모든 프로세스의 (Id, 부모Id, 실행파일, 명령줄)
    @(Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
        Select-Object ProcessId, ParentProcessId, Name, ExecutablePath, CommandLine)
}

function Get-ListenerPids {
    $pids = @()
    try {
        $pids = @(Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction Stop |
            Select-Object -ExpandProperty OwningProcess -Unique)
    } catch { $pids = @() }
    return @($pids | Where-Object { $_ -and $_ -ne 0 })
}

function Get-DashboardProcessIds {
    # 이 폴더의 venv 파이썬으로 돌고 있는 감독 실행기/서버, 그리고 그 하위 프로세스들의 번호
    $all  = Get-ProcTable
    $venv = ($VenvDir.TrimEnd('\') + '\')
    $set  = New-Object 'System.Collections.Generic.HashSet[int]'
    foreach ($p in $all) {
        if ($p.ExecutablePath -and $p.ExecutablePath.StartsWith($venv, [StringComparison]::OrdinalIgnoreCase) -and
            $p.CommandLine -and ($p.CommandLine -match 'run_dashboard\.py|dashboard\.py')) {
            [void]$set.Add([int]$p.ProcessId)
        }
    }
    $grew = $true
    while ($grew) {
        $grew = $false
        foreach ($p in $all) {
            if ($set.Contains([int]$p.ParentProcessId) -and -not $set.Contains([int]$p.ProcessId) -and
                $p.CommandLine -and ($p.CommandLine -match 'dashboard\.py')) {
                [void]$set.Add([int]$p.ProcessId); $grew = $true
            }
        }
    }
    return @($set)
}

function Describe-Pid([int]$procId) {
    try {
        $p = Get-CimInstance Win32_Process -Filter ("ProcessId=" + $procId) -ErrorAction Stop
        return ("PID {0} / {1} / {2}" -f $procId, $p.Name, $p.ExecutablePath)
    } catch { return ("PID " + $procId) }
}

function Stop-DashboardProcesses {
    # 1) 감독 실행기(run_dashboard.py)를 먼저 끈다 → 서버를 다시 살리지 못하게
    # 2) 남은 서버/하위 프로세스를 끈다
    $ids = Get-DashboardProcessIds
    if ($ids.Count -eq 0) { return 0 }
    $all = Get-ProcTable
    $sup = @($all | Where-Object { $ids -contains [int]$_.ProcessId -and $_.CommandLine -match 'run_dashboard\.py' })
    foreach ($p in $sup) { try { Stop-Process -Id $p.ProcessId -Force -ErrorAction Stop } catch { } }
    Start-Sleep -Milliseconds 700
    foreach ($id in (Get-DashboardProcessIds)) { try { Stop-Process -Id $id -Force -ErrorAction Stop } catch { } }
    Start-Sleep -Milliseconds 700
    return $ids.Count
}

function Wait-PortFree([int]$seconds) {
    $end = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $end) {
        if ((Get-ListenerPids).Count -eq 0) { return $true }
        Start-Sleep -Milliseconds 500
    }
    return ((Get-ListenerPids).Count -eq 0)
}

function Test-Ping {
    try {
        $r = Invoke-WebRequest -Uri ("http://127.0.0.1:{0}/ping" -f $Port) -UseBasicParsing -TimeoutSec 2
        return ($r.StatusCode -eq 200)
    } catch { return $false }
}

function Wait-Ping([int]$seconds) {
    $end = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $end) {
        if (Test-Ping) { return $true }
        Start-Sleep -Seconds 1
    }
    return (Test-Ping)
}

function Show-LogTail([int]$n) {
    if (Test-Path -LiteralPath $LogFile) {
        Say ("  ─ 로그 마지막 {0}줄 ({1}) ─" -f $n, $LogFile)
        Get-Content -LiteralPath $LogFile -Tail $n -Encoding UTF8 | ForEach-Object { Say ("  " + $_) }
    } else {
        Say '  (아직 로그 파일이 없어요: logs\dashboard.log)'
    }
}

function Get-OurTask {
    try { return (Get-ScheduledTask -TaskName $TaskName -ErrorAction Stop) } catch { return $null }
}

function Remove-OurTask {
    $t = Get-OurTask
    if ($t) {
        try { Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue } catch { }
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
    }
}

function Test-Files {
    $missing = @()
    foreach ($f in @($Pythonw, $Python, $Super, $Dash)) {
        if (-not (Test-Path -LiteralPath $f)) { $missing += $f }
    }
    if ($missing.Count -gt 0) {
        Bad '필요한 파일이 없어요:'
        $missing | ForEach-Object { Say ("       " + $_) }
        Say '  → 이 파일들을 naver-commerce-dashboard 폴더 안(= dashboard.py 가 있는 폴더)에 넣고 다시 실행해 주세요.'
        return $false
    }
    # 새 run_dashboard.py 인지 확인 (--background 를 모르는 예전 파일이면 창 없는 실행이 안 됨)
    $txt = Get-Content -LiteralPath $Super -Raw -Encoding UTF8
    if ($txt -notmatch '--background') {
        Bad 'run_dashboard.py 가 예전 버전이에요. 새 run_dashboard.py 로 교체한 뒤 다시 실행해 주세요.'
        return $false
    }
    return $true
}

function Register-OurTask {
    $act = New-ScheduledTaskAction -Execute $Pythonw -Argument 'run_dashboard.py --background' -WorkingDirectory $Root

    $trgBoot = New-ScheduledTaskTrigger -AtStartup
    try { $trgBoot.Delay = 'PT30S' } catch { Warn '시작 지연(30초) 설정을 건너뜁니다.' }

    $triggers = @($trgBoot)
    $watchOk = $false
    $startAt = (Get-Date).Date.AddMinutes([int](Get-Date).TimeOfDay.TotalMinutes + 1)
    try {
        $trgWatch = New-ScheduledTaskTrigger -Once -At $startAt -RepetitionInterval (New-TimeSpan -Minutes 5)
        $triggers += $trgWatch; $watchOk = $true
    } catch {
        try {
            $trgWatch = New-ScheduledTaskTrigger -Once -At $startAt -RepetitionInterval (New-TimeSpan -Minutes 5) -RepetitionDuration (New-TimeSpan -Days 3650)
            $triggers += $trgWatch; $watchOk = $true
        } catch { Warn '5분 점검 설정을 만들지 못했어요. (부팅 시 자동 시작은 정상 등록됩니다)' }
    }

    $set = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable `
        -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) `
        -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -Hidden
    $pri = New-ScheduledTaskPrincipal -UserId 'SYSTEM' -LogonType ServiceAccount -RunLevel Highest

    [void](Register-ScheduledTask -TaskName $TaskName -Action $act -Trigger $triggers -Principal $pri -Settings $set `
        -Description '호구다 대시보드 서버를 창 없이 백그라운드로 실행합니다 (부팅 시 시작 + 5분마다 점검).' -Force)
    return $watchOk
}

function Start-AndVerify {
    Head '서버를 시작하고 확인하는 중... (최대 60초)'
    Start-ScheduledTask -TaskName $TaskName
    if (Wait-Ping 60) {
        Ok ("서버가 켜졌어요! (http://127.0.0.1:{0}/ping 응답 확인)" -f $Port)
        return $true
    }
    Bad '60초 안에 서버가 응답하지 않았어요.'
    $info = $null
    try { $info = Get-ScheduledTaskInfo -TaskName $TaskName } catch { }
    if ($info) { Say ("  작업 상태 마지막 결과 코드: {0}" -f $info.LastTaskResult) }
    Show-LogTail 25
    Say ''
    Say '  → 로그에 파이썬 오류가 보이면 그 내용을 그대로 알려 주세요.'
    Say '  → 아무 로그도 없다면 SYSTEM 계정이 파이썬 폴더에 접근하지 못하는 경우일 수 있어요.'
    Say '     서버_백그라운드_끄기.bat 로 해제한 뒤 start_dashboard.bat 으로 예전처럼 실행할 수 있습니다.'
    return $false
}

# ---------------------------------------------------------------- 동작
switch ($Action) {

    'Install' {
        Head '백그라운드 실행 설치'
        Say ("  폴더: " + $Root)
        if (-not (Test-Files)) { Wait-Close; exit 1 }
        Ok '필요한 파일 확인 완료 (venv, run_dashboard.py, dashboard.py)'

        # 3000번 포트를 쓰는 게 우리 서버가 아니면 건드리지 않고 멈춘다
        $ours   = Get-DashboardProcessIds
        $others = @(Get-ListenerPids | Where-Object { $ours -notcontains [int]$_ })
        if ($others.Count -gt 0) {
            Bad ("{0}번 포트를 다른 프로그램이 쓰고 있어요. 건드리지 않고 멈춥니다." -f $Port)
            $others | ForEach-Object { Say ("       " + (Describe-Pid $_)) }
            Say '  → 이게 예전 방식으로 켠 대시보드가 맞다면, 그 명령 프롬프트 창을 닫고 다시 실행해 주세요.'
            Wait-Close; exit 1
        }

        Head '지금 켜져 있는 서버 정리'
        $n = Stop-DashboardProcesses
        if ($n -gt 0) { Ok ("켜져 있던 대시보드 프로세스 {0}개를 껐어요." -f $n) } else { Say '  켜져 있는 서버 없음' }
        if (-not (Wait-PortFree 15)) {
            Bad ("{0}번 포트가 아직 사용 중이에요. 잠시 후 다시 실행해 주세요." -f $Port)
            Get-ListenerPids | ForEach-Object { Say ("       " + (Describe-Pid $_)) }
            Wait-Close; exit 1
        }
        Ok ("{0}번 포트 비어 있음" -f $Port)

        Head '작업 스케줄러에 등록'
        Remove-OurTask
        $watch = Register-OurTask
        Ok ("등록 완료: 작업 이름 {0} (SYSTEM 계정, 창 없음)" -f $TaskName)
        if ($watch) { Ok '5분마다 살아있는지 확인하고, 꺼져 있으면 다시 켭니다.' }

        $up = Start-AndVerify
        Head '결과'
        if ($up) {
            Say '  이제 명령 프롬프트 창 없이 계속 돌아갑니다. (컴퓨터를 켜면 30초 뒤 자동 시작)'
            Say '  상태 확인: 서버_상태_확인.bat   /   로그: logs\dashboard.log'
            Say '  다른 기기에서 http://lcmall.iptime.org:3000 이 열리는지도 한 번 확인해 보세요.'
            Wait-Close; exit 0
        }
        Wait-Close; exit 1
    }

    'Uninstall' {
        Head '백그라운드 실행 해제'
        $t = Get-OurTask
        if ($t) { Remove-OurTask; Ok ("작업 스케줄러 등록 해제 ({0})" -f $TaskName) } else { Say '  등록된 작업이 없어요.' }
        $n = Stop-DashboardProcesses
        if ($n -gt 0) { Ok ("실행 중이던 서버 {0}개 프로세스를 껐어요." -f $n) }
        if (Wait-PortFree 15) { Ok ("{0}번 포트 비어 있음" -f $Port) } else { Warn ("{0}번 포트를 아직 쓰는 프로그램이 있어요." -f $Port) }
        Say ''
        Say '  예전처럼 쓰려면 start_dashboard.bat 을 실행하세요. (다시 백그라운드로: 서버_백그라운드_켜기.bat)'
        Wait-Close; exit 0
    }

    'Restart' {
        Head '백그라운드 서버 재시작'
        if (-not (Get-OurTask)) {
            Bad '백그라운드 실행이 등록되어 있지 않아요. 서버_백그라운드_켜기.bat 를 먼저 실행해 주세요.'
            Wait-Close; exit 1
        }
        try { Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue } catch { }
        [void](Stop-DashboardProcesses)
        if (-not (Wait-PortFree 15)) {
            Bad ("{0}번 포트가 비워지지 않았어요." -f $Port)
            Get-ListenerPids | ForEach-Object { Say ("       " + (Describe-Pid $_)) }
            Wait-Close; exit 1
        }
        $up = Start-AndVerify
        if ($up) { Wait-Close; exit 0 } else { Wait-Close; exit 1 }
    }

    'Status' {
        Head '대시보드 서버 상태'
        $t = Get-OurTask
        if ($t) {
            $info = $null
            try { $info = Get-ScheduledTaskInfo -TaskName $TaskName } catch { }
            Ok ("백그라운드 실행 등록됨 (작업 상태: {0})" -f $t.State)
            if ($info) {
                Say ("       마지막 실행: {0}   결과 코드: {1}" -f $info.LastRunTime, $info.LastTaskResult)
            }
            $reps = @($t.Triggers | ForEach-Object { $_.Repetition.Interval } | Where-Object { $_ })
            if ($reps.Count -gt 0) { Say ("       점검 주기: {0}" -f ($reps -join ', ')) } else { Warn '5분 점검 설정이 없어요. (부팅 시 자동 시작만 동작)' }
        } else {
            Say '  백그라운드 실행은 등록되어 있지 않아요. (예전 방식 또는 꺼진 상태)'
        }

        $pids = Get-ListenerPids
        if ($pids.Count -gt 0) {
            Ok ("{0}번 포트 사용 중:" -f $Port)
            $pids | ForEach-Object { Say ("       " + (Describe-Pid $_)) }
        } else {
            Bad ("{0}번 포트를 쓰는 서버가 없어요. (꺼져 있음)" -f $Port)
        }
        if (Test-Ping) { Ok '응답 확인: /ping 정상' } else { Bad '응답 없음: /ping 에 답하지 않아요.' }

        $sup = @(Get-ProcTable | Where-Object { $_.CommandLine -match 'run_dashboard\.py' -and $_.ExecutablePath -and $_.ExecutablePath.StartsWith(($VenvDir.TrimEnd('\') + '\'), [StringComparison]::OrdinalIgnoreCase) })
        if ($sup.Count -gt 0) {
            $mode = if ($sup[0].CommandLine -match '--background') { '창 없는 백그라운드' } else { '명령 프롬프트 창(예전 방식)' }
            Say ("       감독 실행기 {0}개 / 실행 방식: {1}" -f $sup.Count, $mode)
        }

        Head '최근 로그'
        Show-LogTail 15
        Wait-Close
        exit 0
    }
}

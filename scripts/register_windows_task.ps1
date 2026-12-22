<#
.SYNOPSIS
    Template script to register a daily Windows Task Scheduler job for the IHSG ETL pipeline.

.DESCRIPTION
    Schedules `python -m src.run_pipeline --mode incremental` to run automatically every
    Monday through Friday at 17:30 local time (WIB — ~90 minutes after IDX market close).

    Output logs are saved under `<ProjectRoot>\logs\scheduled_etl.log`.

.NOTES
    Run this script yourself from PowerShell ONLY after you have created `.venv`,
    installed `requirements.txt`, and completed your first `--mode backfill` run.
    To remove the scheduled task later:
        Unregister-ScheduledTask -TaskName "IHSG_Daily_Market_ETL" -Confirm:$false
#>

$TaskName    = "IHSG_Daily_Market_ETL"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$PythonExe   = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$LogDir      = Join-Path $ProjectRoot "logs"
$LogFile     = Join-Path $LogDir "scheduled_etl.log"

if (-not (Test-Path $PythonExe)) {
    Write-Error "Virtual environment Python not found at '$PythonExe'. Create .venv and install requirements first."
    exit 1
}

if (-not (Test-Path $LogDir)) {
    New-Item -ItemType Directory -Path $LogDir | Out-Null
}

# Wrap execution in powershell.exe so stdout & stderr are appended to a daily log file.
$Command = "& '$PythonExe' -m src.run_pipeline --mode incremental *>> '$LogFile'"
$Action  = New-ScheduledTaskAction `
    -Execute "powershell.exe" `
    -Argument "-NoProfile -WindowStyle Hidden -Command `"$Command`"" `
    -WorkingDirectory $ProjectRoot

# Trigger: Monday-Friday at 17:30 WIB (post-IDX close)
$Trigger = New-ScheduledTaskTrigger `
    -Weekly `
    -DaysOfWeek Monday, Tuesday, Wednesday, Thursday, Friday `
    -At 17:30

$Settings = New-ScheduledTaskSettingsSet `
    -StartWhenAvailable `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $Action `
    -Trigger $Trigger `
    -Settings $Settings `
    -Description "Runs incremental IDX (.JK) OHLCV ETL and automated data quality checks after market close." `
    -Force

Write-Host "Scheduled task '$TaskName' registered successfully (Mon-Fri at 17:30)." -ForegroundColor Green
Write-Host "Logs will be written to: $LogFile"

<#
.SYNOPSIS
    Registers (or unregisters) Windows Task Scheduler jobs for BKK-Meteo-Analytics (Okosmenetrend).

.DESCRIPTION
    Creates 4 scheduled tasks matching the project specification:
      1. BKK_Meteo_Extract_Futar_10min          - Every 10 minutes: BKK FUTAR collection
      2. BKK_Meteo_Extract_Weather_ETL_Hourly   - Every 1 hour: Open-Meteo weather + incremental ETL & DQ tests
      3. BKK_Meteo_Predict_Delays_Daily         - Daily at 02:30: ML delay prediction & anomaly detection
      4. BKK_Meteo_Load_GTFS_Static_Weekly      - Weekly (Sunday 03:00): GTFS static & KSH refresh + SCD sync

.EXAMPLE
    .\scheduling\register_windows_tasks.ps1
    .\scheduling\register_windows_tasks.ps1 -PythonExe "C:\path\to\.venv\Scripts\python.exe"
    .\scheduling\register_windows_tasks.ps1 -Unregister
#>
param(
    [string]$PythonExe = "",
    [switch]$Unregister
)

$ErrorActionPreference = "Stop"

$ProjectDir = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$LogDir = Join-Path $ProjectDir "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

$TaskNames = @(
    "BKK_Meteo_Extract_Futar_10min",
    "BKK_Meteo_Extract_Weather_ETL_Hourly",
    "BKK_Meteo_Predict_Delays_Daily",
    "BKK_Meteo_Load_GTFS_Static_Weekly"
)

if ($Unregister) {
    foreach ($name in $TaskNames) {
        if (Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue) {
            Unregister-ScheduledTask -TaskName $name -Confirm:$false
            Write-Host "Unregistered task: $name"
        } else {
            Write-Host "Task not found (skipped): $name"
        }
    }
    exit 0
}

if ([string]::IsNullOrWhiteSpace($PythonExe)) {
    $VenvPython = Join-Path $ProjectDir ".venv\Scripts\python.exe"
    if (Test-Path $VenvPython) {
        $PythonExe = $VenvPython
    } else {
        $PythonExe = (Get-Command python).Source
    }
}

Write-Host "Using ProjectDir: $ProjectDir"
Write-Host "Using PythonExe : $PythonExe"

$Settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -MultipleInstances IgnoreNew

# 1. Every 10 minutes: BKK FUTAR collection
$ActionFutar = New-ScheduledTaskAction `
    -Execute "cmd.exe" `
    -Argument "/c `"`"$PythonExe`" scripts\collect_data.py --mode futar >> `"$LogDir\futar.log`" 2>&1`"" `
    -WorkingDirectory $ProjectDir
$TriggerFutar = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) `
    -RepetitionInterval (New-TimeSpan -Minutes 10) `
    -RepetitionDuration (New-TimeSpan -Days 3650)
Register-ScheduledTask -TaskName "BKK_Meteo_Extract_Futar_10min" `
    -Action $ActionFutar -Trigger $TriggerFutar -Settings $Settings `
    -Description "Every 10 minutes: extract BKK FUTAR live transit delays into staging." -Force | Out-Null

# 2. Every 1 hour: Open-Meteo weather + incremental ETL & DQ tests
$ActionWeatherEtl = New-ScheduledTaskAction `
    -Execute "cmd.exe" `
    -Argument "/c `"`"$PythonExe`" scripts\collect_data.py --mode weather --past-hours 1 >> `"$LogDir\weather.log`" 2>&1 && `"$PythonExe`" scripts\run_etl_and_tests.py --skip-static >> `"$LogDir\etl.log`" 2>&1`"" `
    -WorkingDirectory $ProjectDir
$TriggerWeatherEtl = New-ScheduledTaskTrigger -Once -At ((Get-Date).Date.AddHours((Get-Date).Hour + 1).AddMinutes(5)) `
    -RepetitionInterval (New-TimeSpan -Hours 1) `
    -RepetitionDuration (New-TimeSpan -Days 3650)
Register-ScheduledTask -TaskName "BKK_Meteo_Extract_Weather_ETL_Hourly" `
    -Action $ActionWeatherEtl -Trigger $TriggerWeatherEtl -Settings $Settings `
    -Description "Hourly: extract Open-Meteo weather and run incremental DWH ETL + DQ tests." -Force | Out-Null

# 3. Daily at 02:30: ML delay prediction & anomaly detection
$ActionPredict = New-ScheduledTaskAction `
    -Execute "cmd.exe" `
    -Argument "/c `"`"$PythonExe`" scripts\predict_delays.py >> `"$LogDir\predict.log`" 2>&1`"" `
    -WorkingDirectory $ProjectDir
$TriggerPredict = New-ScheduledTaskTrigger -Daily -At "02:30"
Register-ScheduledTask -TaskName "BKK_Meteo_Predict_Delays_Daily" `
    -Action $ActionPredict -Trigger $TriggerPredict -Settings $Settings `
    -Description "Daily: train delay regression models and flag anomalies in DWH." -Force | Out-Null

# 4. Weekly on Sunday at 03:00: BKK GTFS static + KSH refresh + SCD dimension sync
$ActionStatic = New-ScheduledTaskAction `
    -Execute "cmd.exe" `
    -Argument "/c `"`"$PythonExe`" scripts\setup_static_data.py >> `"$LogDir\gtfs_static.log`" 2>&1 && `"$PythonExe`" scripts\run_etl_and_tests.py >> `"$LogDir\etl.log`" 2>&1`"" `
    -WorkingDirectory $ProjectDir
$TriggerStatic = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Sunday -At "03:00"
Register-ScheduledTask -TaskName "BKK_Meteo_Load_GTFS_Static_Weekly" `
    -Action $ActionStatic -Trigger $TriggerStatic -Settings $Settings `
    -Description "Weekly: refresh BKK GTFS static data, KSH district CSV, and sync SCD dimensions." -Force | Out-Null

Write-Host "SUCCESS: Registered all 4 BKK-Meteo-Analytics tasks in Windows Task Scheduler."

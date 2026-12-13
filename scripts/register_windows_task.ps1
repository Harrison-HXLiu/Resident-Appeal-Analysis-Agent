# Register a monthly Windows Scheduled Task for the RADS Phase-8 collection loop.
# Run from an elevated PowerShell only after ops approval. No secrets are stored here.
$ErrorActionPreference = "Stop"
$ProjectRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
$Python = "D:\Anaconda_envs\PulseWeave\python.exe"
$Action = New-ScheduledTaskAction -Execute $Python `
  -Argument ("`"{0}`" --runtime `"{1}`"" -f (Join-Path $ProjectRoot "scripts\monthly_update.py"), (Join-Path $ProjectRoot "runtime")) `
  -WorkingDirectory $ProjectRoot
$Trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Monday -At 03:30
$Settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew `
  -ExecutionTimeLimit (New-TimeSpan -Hours 6)
Register-ScheduledTask -TaskName "RADS-Phase8-Monthly-Collection" -Action $Action `
  -Trigger $Trigger -Settings $Settings -Description "RADS Phase 8 monthly incremental collection (isolated candidate warehouse)" -Force

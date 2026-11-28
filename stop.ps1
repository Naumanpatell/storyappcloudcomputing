$Root  = $PSScriptRoot
$Tools = "$env:LOCALAPPDATA\storyapp-tools"
if (Test-Path "$Root\logs\pids.txt") {
    Get-Content "$Root\logs\pids.txt" | ForEach-Object {
        try { Stop-Process -Id ([int]$_) -Force -ErrorAction Stop } catch {}
    }
    Remove-Item "$Root\logs\pids.txt"
}
& "$Tools\pg-extract\pgsql\bin\pg_ctl.exe" -D "$Tools\pgdata" stop -m fast
Write-Host "stopped"

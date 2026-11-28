param(
    [int]$AgentReplicas = 1,
    [double]$FakeDelay = 0,
    [switch]$Reset
)
$ErrorActionPreference = 'Stop'
$Root  = $PSScriptRoot
$Tools = "$env:LOCALAPPDATA\storyapp-tools"
$PgBin = "$Tools\pg-extract\pgsql\bin"
$Py    = "$Root\.venv\Scripts\python.exe"
$Logs  = "$Root\logs"
New-Item -ItemType Directory -Force $Logs | Out-Null
Remove-Item "$Logs\*.log" -ErrorAction SilentlyContinue

& "$PgBin\pg_ctl.exe" -D "$Tools\pgdata" status *> $null
if ($LASTEXITCODE -ne 0) {
    $pg = Start-Process "$PgBin\pg_ctl.exe" -ArgumentList @('-D', "`"$Tools\pgdata`"", '-l', "`"$Logs\postgres.log`"", '-o', '"-p 5432"', 'start', '-w') `
        -WindowStyle Hidden -PassThru
    $pg.WaitForExit()
}
Write-Host "postgres  running on :5432"

if ($Reset) {
    $env:PGPASSWORD = 'story'
    & "$PgBin\psql.exe" -h localhost -U story -d story -q -c "DROP TABLE IF EXISTS story_events, stories;"
    & "$PgBin\psql.exe" -h localhost -U story -d story -q -v ON_ERROR_STOP=1 -f "$Root\schema.sql"
    Remove-Item -Recurse -Force "$Tools\nats-data" -ErrorAction SilentlyContinue
    Write-Host "reset: tables recreated, NATS data wiped"
}

$pids = @()
function Start-Bg($name, $exe, $argList, $role) {
    if ($role) { $env:ROLE = $role } else { Remove-Item Env:ROLE -ErrorAction SilentlyContinue }
    $env:HOSTNAME = $name
    $p = Start-Process -FilePath $exe -ArgumentList $argList -WorkingDirectory "$Root\app" `
        -RedirectStandardOutput "$Logs\$name.log" -RedirectStandardError "$Logs\$name.err.log" `
        -WindowStyle Hidden -PassThru
    Write-Host ("{0,-16} pid {1}" -f $name, $p.Id)
    return $p.Id
}

$pids += Start-Bg 'nats' "$Tools\nats\nats-server.exe" @('-js', '-m', '8222', '-sd', "`"$Tools\nats-data`"") $null
Start-Sleep -Seconds 2

$env:PYTHONUNBUFFERED = '1'
$env:FAKE_DELAY = "$FakeDelay"
$pids += Start-Bg 'api'          $Py @('-m', 'uvicorn', 'api:app', '--port', '8000') $null
$pids += Start-Bg 'orchestrator' $Py @('orchestrator.py') $null
foreach ($r in 'plot', 'character', 'dialogue', 'continuity') {
    for ($i = 1; $i -le $AgentReplicas; $i++) {
        $pids += Start-Bg "agent-$r-$i" $Py @('agent.py') $r
    }
}
Remove-Item Env:ROLE, Env:HOSTNAME -ErrorAction SilentlyContinue
$pids | Set-Content "$Logs\pids.txt"

Write-Host "`n$AgentReplicas replica(s) per agent role, FAKE_DELAY=$FakeDelay s"
Write-Host "API docs: http://localhost:8000/docs   NATS monitor: http://localhost:8222"

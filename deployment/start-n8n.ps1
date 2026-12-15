param(
    [string]$Image = 'fx-n8n-ja:2.49.8',
    [string]$Shared = 'C:\FX-Analyzer\shared'
)
# Recreates the n8n container as it was set up for FX Analyzer (data stays in the n8n_data volume).
$ErrorActionPreference = 'Stop'
$log = Join-Path $Shared 'log'
if (-not (Test-Path -LiteralPath $log -PathType Container)) { throw "Missing $log" }
docker volume inspect n8n_data --format '{{.Name}}' | Out-Null
if ($LASTEXITCODE) { throw 'Required Docker volume is unavailable: n8n_data' }
docker run -d --name n8n --restart unless-stopped `
    --publish 127.0.0.1:5678:5678 --publish 192.0.2.10:5678:5678 `
    --env GENERIC_TIMEZONE=Asia/Tokyo --env TZ=Asia/Tokyo `
    --env N8N_SECURE_COOKIE=false --env N8N_ENFORCE_SETTINGS_FILE_PERMISSIONS=true `
    --mount type=volume,source=n8n_data,target=/home/node/.n8n `
    --mount ('type=bind,source={0},target=/home/node/.n8n-files' -f $log) `
    $Image
if ($LASTEXITCODE) { throw 'Unable to create the n8n container' }
docker network connect fx-codex-workflow n8n
if ($LASTEXITCODE) { throw 'Unable to attach n8n to fx-codex-workflow' }

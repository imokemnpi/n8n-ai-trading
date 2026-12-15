param(
    [string]$Image = 'fx-analyzer-unified:ea',
    [string]$BindIp = '192.0.2.10'
)
# Relay for the Main-PC EA: host 443 -> fx-analyzer:8766 (TLS passes through unchanged).
$ErrorActionPreference = 'Stop'
$script = Join-Path $PSScriptRoot 'tcp_forward.py'
docker run -d --name fx-ea-gateway --init --restart unless-stopped `
    --network fx-codex-workflow `
    --publish ('{0}:443:443' -f $BindIp) `
    --mount ('type=bind,source={0},target=/opt/tcp_forward.py,readonly' -f $script) `
    --entrypoint python $Image /opt/tcp_forward.py
if ($LASTEXITCODE) { throw 'Unable to create the EA gateway container' }

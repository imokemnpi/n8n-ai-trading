param(
    [string]$Image = 'fx-analyzer-unified:local'
)

$ErrorActionPreference = 'Stop'
$dockerBin = Join-Path $env:LOCALAPPDATA 'Programs\DockerDesktop\resources\bin'
if (Test-Path -LiteralPath (Join-Path $dockerBin 'docker.exe')) {
    $env:Path = "$dockerBin;$env:Path"
}
$sourceRoot = Join-Path $PSScriptRoot '..\..'
$settings = @{}
foreach ($line in Get-Content -LiteralPath (Join-Path $sourceRoot '.env')) {
    if ($line -match '^(FX_BIND_IP|FX_HOST_PORT|FX_BRIDGE|FX_PROMPTS)=(.+)$') {
        $settings[$Matches[1]] = $Matches[2].Trim().Trim([char]39).Trim([char]34)
    }
}
foreach ($key in @('FX_BIND_IP','FX_HOST_PORT','FX_BRIDGE','FX_PROMPTS')) {
    if (-not $settings[$key]) { throw "Missing $key in project .env" }
}
foreach ($key in @('FX_BRIDGE','FX_PROMPTS')) {
    if (-not (Test-Path -LiteralPath $settings[$key] -PathType Container)) {
        throw "Missing Windows directory for $key"
    }
}

$reviewTemplate = Join-Path (Split-Path -Parent $settings.FX_PROMPTS) 'FX-Review.HTML'
if (-not (Test-Path -LiteralPath $reviewTemplate -PathType Leaf)) {
    throw 'Missing FX-Review.HTML alongside the shared prompts directory'
}

$volumes = [ordered]@{
    'fx-analyzer_fx-runtime' = '/runtime'
    'fx-analyzer_fx-data' = '/runtime/data'
    'fx-analyzer_codex-auth' = '/home/node/.codex'
    'fx-analyzer_claude-auth' = '/home/node/.claude'
    'fx-analyzer_credentials' = '/credentials'
}
$dockerArgs = @(
    'run', '-d', '--name', 'fx-analyzer', '--init', '--restart', 'unless-stopped',
    '--stop-timeout', '20', '--network', 'fx-codex-workflow',
    '--network-alias', 'fx-collector', '--network-alias', 'fx-market-data',
    '--network-alias', 'fx-codex-runner',
    '--env', 'FX_ANALYZER_CONFIG=/runtime/config.toml',
    '--publish', ('{0}:{1}:8766' -f $settings.FX_BIND_IP, $settings.FX_HOST_PORT),
    '--mount', ('type=bind,source={0},target=/bridge' -f $settings.FX_BRIDGE),
    '--mount', ('type=bind,source={0},target=/app/prompts,readonly' -f $settings.FX_PROMPTS),
    '--mount', ('type=bind,source={0},target=/app/generated-predictions,readonly' -f (Join-Path (Split-Path -Parent $settings.FX_PROMPTS) 'log')),
    '--mount', ('type=bind,source={0},target=/app/templates/FX-Review.HTML,readonly' -f $reviewTemplate)
)
foreach ($name in $volumes.Keys) {
    docker volume inspect $name --format '{{.Name}}' | Out-Null
    if ($LASTEXITCODE) { throw "Required Docker volume is unavailable: $name" }
    $mount = 'type=volume,source={0},target={1}' -f $name, $volumes[$name]
    if ($name -eq 'fx-analyzer_credentials') { $mount += ',readonly' }
    $dockerArgs += @('--mount', $mount)
}
$dockerArgs += $Image
docker @dockerArgs
if ($LASTEXITCODE) { throw 'Unable to create the FX Analyzer container' }

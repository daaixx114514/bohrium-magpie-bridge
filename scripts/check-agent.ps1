param(
    [ValidateSet('list', 'chat', 'stream', 'tools')]
    [string]$Mode = 'list'
)

$ErrorActionPreference = 'Stop'
$client = Join-Path $PSScriptRoot 'check-agent.mjs'
$previous = $env:MAGPIE_GATEWAY_KEY
$temporary = magpie gateway-key issue --ttl 2m --name bohrium-agent-check --models 'bohrium/*' --json | ConvertFrom-Json
if ($LASTEXITCODE -ne 0 -or !$temporary.id -or !$temporary.key) {
    throw 'Magpie did not issue a temporary gateway key.'
}
try {
    $env:MAGPIE_GATEWAY_KEY = $temporary.key
    node $client "--$Mode"
    $result = $LASTEXITCODE
} finally {
    $env:MAGPIE_GATEWAY_KEY = $previous
    $null = magpie gateway-key remove $temporary.id
    if ($LASTEXITCODE -ne 0) { Write-Warning 'Could not revoke the temporary key. It expires after two minutes.' }
}
exit $result

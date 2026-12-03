param([string]$UvPath)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$toolDirectory = Join-Path $repoRoot 'tools/kis-code-assistant'
$nodeCommand = (Get-Command node -ErrorAction Stop).Source
$null = Get-Command codex -ErrorAction Stop

if (-not $UvPath) {
    $UvPath = (Get-Command uv -ErrorAction Stop).Source
}
$UvPath = (Resolve-Path -LiteralPath $UvPath).Path
& $UvPath --version
if ($LASTEXITCODE -ne 0) { throw 'uv is unavailable' }

Push-Location -LiteralPath $toolDirectory
try {
    & npm.cmd ci --ignore-scripts
    if ($LASTEXITCODE -ne 0) { throw 'MCP package installation failed' }
    $packageDirectory = Join-Path $toolDirectory 'node_modules/@koreainvestment/kis-code-assistant-mcp'
    Push-Location -LiteralPath $packageDirectory
    try {
        & $UvPath sync --frozen
        if ($LASTEXITCODE -ne 0) { throw 'MCP Python environment installation failed' }
    } finally { Pop-Location }
    $entryPoint = Join-Path $packageDirectory 'bin/cli.js'
    & codex mcp add kis-code-assistant --env "UV_PATH=$UvPath" -- $nodeCommand $entryPoint
    if ($LASTEXITCODE -ne 0) { throw 'Codex MCP registration failed' }
} finally { Pop-Location }

Write-Output 'KIS Code Assistant registered. Reopen Codex to load the MCP tools.'

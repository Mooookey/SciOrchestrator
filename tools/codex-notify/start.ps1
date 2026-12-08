#Requires -Version 5.1
param(
    [switch]$Configure,
    [string]$ThreadId = $env:CODEX_THREAD_ID
)

$ErrorActionPreference = 'Stop'
$listener = Join-Path $PSScriptRoot 'notify.py'
if ($Configure) {
    python -B $listener configure
} elseif ($ThreadId) {
    python -B $listener start --thread $ThreadId
} else {
    throw 'Specify -ThreadId when running outside a Codex conversation.'
}
exit $LASTEXITCODE

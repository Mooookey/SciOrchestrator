#Requires -Version 5.1
$ErrorActionPreference = 'Stop'
python -B (Join-Path $PSScriptRoot 'notify.py') stop
exit $LASTEXITCODE

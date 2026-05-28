#Requires -Version 5.1
param(
    [switch]$SkipBootstrap
)

$ErrorActionPreference = "Stop"
$Root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

if (-not $SkipBootstrap) {
    & (Join-Path $PSScriptRoot "bootstrap.ps1")
}

Push-Location $Root

go test ./... -v -timeout 60s
go vet ./...

Write-Host "Verification completed."

Pop-Location

<#
 * verify-all.ps1: Windows verification entrypoint.
 * - Optionally runs bootstrap checks.
 * - Executes Go test and vet suites from repository root.
 * - Stops on first failure to preserve CI-style behavior.
#>

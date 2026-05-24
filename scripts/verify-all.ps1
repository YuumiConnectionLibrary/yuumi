#Requires -Version 5.1
param(
    [string]$PipeName = "yuumi-bridge",
    [switch]$SkipBootstrap
)

$ErrorActionPreference = "Stop"
$Root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

if (-not $SkipBootstrap) {
    & (Join-Path $PSScriptRoot "bootstrap.ps1")
}

Push-Location $Root

cmake --fresh --preset windows-msvc-debug
cmake --build --preset windows-msvc-debug-build
go build ./pkg/yuumi/...
go build ./tests/go/path_check

$goPath = (go run .\tests\go\path_check --pipe-name $PipeName).Trim()

$cppCandidates = @(
    (Join-Path $Root "build\windows-msvc-debug\Debug\yuumi_path_check.exe"),
    (Join-Path $Root "build\windows-msvc-debug\yuumi_path_check.exe")
)

$cppExe = $cppCandidates | Where-Object { Test-Path $_ } | Select-Object -First 1
if (-not $cppExe) {
    throw "yuumi_path_check executable not found in expected build directories."
}

$cppPath = (& $cppExe $PipeName).Trim()

if ($goPath -ne $cppPath) {
    throw "Path mismatch for '$PipeName'. Go='$goPath' C++='$cppPath'"
}

Write-Host "Verification completed."
Write-Host "Path parity OK: $goPath"

Pop-Location

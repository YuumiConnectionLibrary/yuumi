param(
    [string]$PipeName = "yuumi-bridge"
)

$ErrorActionPreference = "Stop"
$Root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

$goPath = (go run .\tests\go\path_check --pipe-name $PipeName).Trim()

cmake --fresh --preset windows-msvc-debug | Out-Null
cmake --build --preset windows-msvc-debug-build --target yuumi_path_check | Out-Null

$cppCandidates = @(
    (Join-Path $Root "build\windows-msvc-debug\Debug\yuumi_path_check.exe"),
    (Join-Path $Root "build\windows-msvc-debug\yuumi_path_check.exe")
)
$cppExe = $cppCandidates | Where-Object { Test-Path $_ } | Select-Object -First 1
if (-not $cppExe) { throw "C++ checker not found in expected build directories." }

$cppPath = (& $cppExe $PipeName).Trim()

if ($goPath -ne $cppPath) {
    throw "Path mismatch for '$PipeName'`nGo : $goPath`nC++: $cppPath"
}

Write-Host "Path match OK for '$PipeName': $goPath"

param(
    [string]$PipeName = "yuumi-bridge"
)

$ErrorActionPreference = "Stop"

$goPath = (go run .\tests\go\path_check --pipe-name $PipeName).Trim()

cmake -B build | Out-Null
cmake --build build --target yuumi_path_check | Out-Null

$cppExe = Join-Path (Get-Location) "build\yuumi_path_check.exe"
if (-not (Test-Path $cppExe)) {
    throw "C++ checker not found at $cppExe"
}

$cppPath = (& $cppExe $PipeName).Trim()

if ($goPath -ne $cppPath) {
    throw "Path mismatch for '$PipeName'`nGo : $goPath`nC++: $cppPath"
}

Write-Host "Path match OK for '$PipeName': $goPath"

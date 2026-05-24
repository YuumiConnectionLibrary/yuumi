#Requires -Version 5.1
param(
    [switch]$SkipVcpkgInstall
)

$ErrorActionPreference = "Stop"
$Root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

function Assert-Command([string]$Name, [string]$Hint) {
    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "'$Name' was not found in PATH. $Hint"
    }
}

function Resolve-VsInstallPath {
    $vsWhere = Join-Path ${env:ProgramFiles(x86)} "Microsoft Visual Studio\Installer\vswhere.exe"
    if (-not (Test-Path $vsWhere)) {
        $vsWhere = Join-Path $env:ProgramFiles "Microsoft Visual Studio\Installer\vswhere.exe"
    }
    if (-not (Test-Path $vsWhere)) {
        throw "vswhere.exe was not found. Install Visual Studio 2022 Build Tools with C++ workload."
    }
    $vsPath = & $vsWhere -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
    if (-not $vsPath) {
        throw "Visual Studio C++ Build Tools were not found. Install Visual Studio 2022 Build Tools."
    }
    return $vsPath.Trim()
}

function Resolve-VcpkgRoot([string]$ProjectRoot) {
    if ($env:VCPKG_ROOT -and (Test-Path $env:VCPKG_ROOT)) {
        return (Resolve-Path $env:VCPKG_ROOT).Path
    }
    $localVcpkg = Join-Path $ProjectRoot "vcpkg"
    if (-not (Test-Path $localVcpkg)) {
        git clone https://github.com/microsoft/vcpkg $localVcpkg | Out-Null
    }
    return (Resolve-Path $localVcpkg).Path
}

Assert-Command "git" "Install Git from https://git-scm.com/downloads."
Assert-Command "cmake" "Install CMake 3.28+ from https://cmake.org/download/."
Assert-Command "go" "Install Go 1.24+ from https://go.dev/dl/."

$null = Resolve-VsInstallPath
$vcpkgRoot = Resolve-VcpkgRoot $Root
$env:VCPKG_ROOT = $vcpkgRoot

$bootstrapBat = Join-Path $vcpkgRoot "bootstrap-vcpkg.bat"
if (-not (Test-Path (Join-Path $vcpkgRoot "vcpkg.exe"))) {
    & $bootstrapBat | Out-Null
}

if (-not $SkipVcpkgInstall) {
    & (Join-Path $vcpkgRoot "vcpkg.exe") install --x-manifest-root=$Root --triplet x64-windows | Out-Null
}

Write-Host "Bootstrap completed."
Write-Host "VCPKG_ROOT=$vcpkgRoot"

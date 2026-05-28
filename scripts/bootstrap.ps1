#Requires -Version 5.1

$ErrorActionPreference = "Stop"

function Assert-Command([string]$Name, [string]$Hint) {
    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "'$Name' was not found in PATH. $Hint"
    }
}

Assert-Command "git" "Install Git from https://git-scm.com/downloads."
Assert-Command "go" "Install Go 1.24+ from https://go.dev/dl/."

go version | Out-Null
Write-Host "Bootstrap completed for yuumi."

<#
 * bootstrap.ps1: Windows dependency bootstrap for Yuumi.
 * - Verifies required CLI tools are present in PATH.
 * - Fails fast with actionable installation hints.
 * - Confirms Go runtime availability before development tasks.
#>

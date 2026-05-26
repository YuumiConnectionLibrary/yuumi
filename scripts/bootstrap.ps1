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

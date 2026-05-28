#!/usr/bin/env bash
set -euo pipefail

assert_command() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "ERROR: '$1' not found in PATH. $2" >&2
    exit 1
  fi
}

assert_command git "Install Git."
assert_command go "Install Go 1.24+."

go version >/dev/null
echo "Bootstrap completed for yuumi."

: <<'EOF_COMMENT'
bootstrap.sh: Unix bootstrap for Yuumi.
- Verifies required CLI tools are available in PATH.
- Fails fast with installation hints when dependencies are missing.
- Confirms Go runtime availability before development tasks.
EOF_COMMENT

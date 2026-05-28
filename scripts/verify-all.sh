#!/usr/bin/env bash
set -euo pipefail

SKIP_BOOTSTRAP=0
if [ "${1:-}" = "--skip-bootstrap" ]; then
  SKIP_BOOTSTRAP=1
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if [ "$SKIP_BOOTSTRAP" -eq 0 ]; then
  "$ROOT/scripts/bootstrap.sh"
fi

go test ./... -v -timeout 60s
go vet ./...

echo "Verification completed."

: <<'EOF_COMMENT'
verify-all.sh: Unix verification entrypoint.
- Optionally runs bootstrap checks.
- Executes Go test and vet suites from repository root.
- Exits immediately on first failure for CI parity.
EOF_COMMENT

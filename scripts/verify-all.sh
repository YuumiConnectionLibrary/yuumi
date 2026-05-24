#!/usr/bin/env bash
set -euo pipefail

PIPE_NAME="yuumi-bridge"
SKIP_BOOTSTRAP=0

while [ $# -gt 0 ]; do
  case "$1" in
    --pipe-name)
      PIPE_NAME="$2"
      shift 2
      ;;
    --skip-bootstrap)
      SKIP_BOOTSTRAP=1
      shift
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if [ "$SKIP_BOOTSTRAP" -eq 0 ]; then
  "$ROOT/scripts/bootstrap.sh"
fi

OS="$(uname -s)"
if [ "$OS" = "Darwin" ]; then
  CONFIG_PRESET="macos-clang-debug"
  BUILD_PRESET="macos-clang-debug-build"
elif [ "$OS" = "Linux" ]; then
  CONFIG_PRESET="linux-clang-debug"
  BUILD_PRESET="linux-clang-debug-build"
else
  echo "ERROR: unsupported OS for verify-all.sh" >&2
  exit 1
fi

cmake --fresh --preset "$CONFIG_PRESET"
cmake --build --preset "$BUILD_PRESET"
go build ./pkg/yuumi/...
go build ./tests/go/path_check

GO_PATH="$(go run ./tests/go/path_check --pipe-name "$PIPE_NAME")"
CPP_PATH="$("$ROOT/build/$CONFIG_PRESET/yuumi_path_check" "$PIPE_NAME")"

if [ "$GO_PATH" != "$CPP_PATH" ]; then
  echo "ERROR: path mismatch for '$PIPE_NAME'" >&2
  echo "Go : $GO_PATH" >&2
  echo "C++: $CPP_PATH" >&2
  exit 1
fi

echo "Verification completed."
echo "Path parity OK: $GO_PATH"

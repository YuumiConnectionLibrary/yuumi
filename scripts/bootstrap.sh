#!/usr/bin/env bash
set -euo pipefail

SKIP_VCPKG_INSTALL=0
if [ "${1:-}" = "--skip-vcpkg-install" ]; then
  SKIP_VCPKG_INSTALL=1
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

assert_command() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "ERROR: '$1' not found in PATH. $2" >&2
    exit 1
  fi
}

resolve_triplet() {
  local os arch
  os="$(uname -s)"
  arch="$(uname -m)"
  case "$os" in
    Darwin)
      if [ "$arch" = "arm64" ]; then
        echo "arm64-osx"
      else
        echo "x64-osx"
      fi
      ;;
    Linux)
      if [ "$arch" = "aarch64" ] || [ "$arch" = "arm64" ]; then
        echo "arm64-linux"
      else
        echo "x64-linux"
      fi
      ;;
    *)
      echo "unsupported"
      ;;
  esac
}

assert_command git "Install Git."
assert_command cmake "Install CMake 3.28+."
assert_command go "Install Go 1.24+."
if ! command -v clang++ >/dev/null 2>&1 && ! command -v g++ >/dev/null 2>&1; then
  echo "ERROR: no C++ compiler found. Install clang++ or g++." >&2
  exit 1
fi

if [ -n "${VCPKG_ROOT:-}" ] && [ -d "${VCPKG_ROOT}" ]; then
  VCPKG_DIR="${VCPKG_ROOT}"
else
  VCPKG_DIR="$ROOT/vcpkg"
  if [ ! -d "$VCPKG_DIR" ]; then
    git clone https://github.com/microsoft/vcpkg "$VCPKG_DIR" >/dev/null
  fi
fi

export VCPKG_ROOT="$VCPKG_DIR"

if [ ! -x "$VCPKG_DIR/vcpkg" ]; then
  "$VCPKG_DIR/bootstrap-vcpkg.sh" >/dev/null
fi

if [ "$SKIP_VCPKG_INSTALL" -eq 0 ]; then
  TRIPLET="$(resolve_triplet)"
  if [ "$TRIPLET" = "unsupported" ]; then
    echo "ERROR: unsupported OS for local bootstrap." >&2
    exit 1
  fi
  "$VCPKG_DIR/vcpkg" install --x-manifest-root="$ROOT" --triplet "$TRIPLET" >/dev/null
fi

echo "Bootstrap completed."
echo "VCPKG_ROOT=$VCPKG_ROOT"

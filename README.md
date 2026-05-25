# yuumi

> C++/Go IPC bridge library — named pipe / Unix socket transport with MessagePack framing.

## Structure

```
yuumi/
├── include/yuumi/   # C++23 header-only library
├── pkg/yuumi/       # Go client package
├── tests/cpp/       # C++ integration tests
├── tests/go/        # Go integration tests
├── examples/
│   ├── cpp_server/  # Example C++ server using Bridge
│   └── go_client/   # Example Go client
└── docs/
```

## Requirements

- **C++**: CMake 3.28+, C++23 compiler (MSVC 19.38+, GCC 13+, Clang 17+), vcpkg
- **Go**: Go 1.24+

## C++ quick start

Set `VCPKG_ROOT` or bootstrap a local vcpkg clone:

```bash
git clone https://github.com/microsoft/vcpkg vcpkg
./vcpkg/bootstrap-vcpkg.sh   # Linux / macOS
.\vcpkg\bootstrap-vcpkg.bat  # Windows
```

If `VCPKG_ROOT` is not set, CMake automatically tries `./vcpkg`.

```bash
cmake --preset linux-clang-debug         # Linux
cmake --preset macos-clang-debug         # macOS
cmake --preset windows-msvc-debug        # Windows (PowerShell)

cmake --build --preset linux-clang-debug-build
cmake --build --preset macos-clang-debug-build
cmake --build --preset windows-msvc-debug-build
```

## Go quick start

```bash
go build ./pkg/yuumi/...
```

## Transport address behavior

- Transport endpoint paths are built under the OS temporary directory (`os.TempDir()` in Go, `std::filesystem::temp_directory_path()` in C++).
- Logical pipe names are normalized to a maximum of 64 characters before appending `.sock`, ensuring Go/C++ parity for long names.

## Local toolchain bootstrap and full verification

**Windows (PowerShell):**

```powershell
.\scripts\bootstrap.ps1
.\scripts\verify-all.ps1
```

**Linux/macOS:**

```bash
chmod +x ./scripts/bootstrap.sh ./scripts/verify-all.sh
./scripts/bootstrap.sh
./scripts/verify-all.sh
```

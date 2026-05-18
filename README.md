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

```bash
cmake -B build -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake
cmake --build build
```

## Go quick start

```bash
go build ./pkg/yuumi/...
```

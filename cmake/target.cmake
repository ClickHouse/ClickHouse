if (CMAKE_SYSTEM_NAME MATCHES "Linux")
    set (OS_LINUX 1)
    add_definitions(-D OS_LINUX)
elseif (CMAKE_SYSTEM_NAME MATCHES "Android")
    # This is a toy configuration and not in CI, so expect it to be broken.
    # Use cmake flags such as: -DCMAKE_TOOLCHAIN_FILE=~/ch2/android-ndk-r21d/build/cmake/android.toolchain.cmake -DANDROID_ABI=arm64-v8a -DANDROID_PLATFORM=28
    set (OS_ANDROID 1)
    add_definitions(-D OS_ANDROID)
elseif (CMAKE_SYSTEM_NAME MATCHES "FreeBSD")
    set (OS_FREEBSD 1)
    add_definitions(-D OS_FREEBSD)
elseif (CMAKE_SYSTEM_NAME MATCHES "Darwin")
    set (OS_DARWIN 1)
    add_definitions(-D OS_DARWIN)
    # For MAP_ANON/MAP_ANONYMOUS
    add_definitions(-D _DARWIN_C_SOURCE)
elseif (CMAKE_SYSTEM_NAME MATCHES "SunOS")
    set (OS_SUNOS 1)
    add_definitions(-D OS_SUNOS)

    # Disable features that aren't currently supported on illumos.
    # `CACHE INTERNAL` forces the value, so it also applies on reconfigure of an existing build directory.
    set (ENABLE_AZURE_BLOB_STORAGE OFF CACHE INTERNAL "")
    set (ENABLE_HDFS OFF CACHE INTERNAL "")
    set (ENABLE_LDAP OFF CACHE INTERNAL "")
    set (ENABLE_LIBPQXX OFF CACHE INTERNAL "")
    set (ENABLE_PARQUET OFF CACHE INTERNAL "")
    set (ENABLE_ROCKSDB OFF CACHE INTERNAL "")
    set (ENABLE_SSH OFF CACHE INTERNAL "")
    set (ENABLE_RUST OFF CACHE INTERNAL "")
elseif (CMAKE_SYSTEM_NAME MATCHES "Windows")
    set (OS_WINDOWS 1)
    add_definitions(-D OS_WINDOWS)
    # Ask `windows.h` for the leaner set of declarations and, in particular, to not define
    # the `min`/`max` macros, which break every `std::min`/`std::max` in a translation unit
    # that includes it.
    add_definitions(-D WIN32_LEAN_AND_MEAN -D NOMINMAX)
    # The minimum supported Windows version, which gates which API declarations the headers
    # expose. 0x0A00 / 0x0A000000 is Windows 10. `NTDDI_VERSION` is the finer-grained
    # (per-update) counterpart of `_WIN32_WINNT` and has to be set explicitly to stay
    # consistent: left alone, mingw-w64 defaults it to the newest version its headers know
    # about rather than deriving it from `_WIN32_WINNT`, which both exposes APIs above our
    # stated baseline and selects header paths that mingw-w64 does not actually implement
    # (cctz's WinRT time-zone lookup pulls in a `windows.globalization.h` whose
    # `IReference<BYTE>` specializations do not compile).
    add_definitions(-D WINVER=0x0A00 -D _WIN32_WINNT=0x0A00 -D NTDDI_VERSION=0x0A000000)
    # mingw-w64's `off_t` is 32 bits unless this is set, which would cap file offsets at 2 GiB.
    # It also makes `fseeko`/`ftello`/`stat` and friends resolve to their 64-bit variants.
    add_definitions(-D _FILE_OFFSET_BITS=64)
    # The Windows CRT declares `M_PI` and the rest of the `M_*` constants only when asked to;
    # they are not standard C, so <cmath> hides them by default.
    add_definitions(-D _USE_MATH_DEFINES)
    # `O_CLOEXEC` asks that a descriptor not survive into a child process. Windows has no `exec`,
    # so it spells the same idea as handle inheritance: `_O_NOINHERIT`, from the same <fcntl.h>
    # that every user of `O_CLOEXEC` already includes to get `open`.
    add_definitions(-D O_CLOEXEC=_O_NOINHERIT)
    # Note: deliberately no `_POSIX_C_SOURCE`/`_GNU_SOURCE` here. mingw-w64 already exposes
    # the POSIX-flavoured CRT names we use (`strdup`, `fileno`, `getpid`, ...) without them,
    # and claiming POSIX conformance on a platform that does not have it makes third-party
    # feature detection pick branches that then fail to link - OpenSSL, for instance,
    # switches `CRYPTO_aligned_alloc` to `posix_memalign`, which mingw-w64 does not provide.
elseif (CMAKE_SYSTEM_NAME MATCHES "Cosmopolitan")
    # Cosmopolitan Libc: one executable for Linux, macOS, Windows, FreeBSD, OpenBSD and NetBSD,
    # see cmake/cosmopolitan/toolchain-common.cmake.
    # This is for fun and not in CI, so expect it to be broken.
    set (OS_COSMOPOLITAN 1)
    add_definitions(-D OS_COSMOPOLITAN)
    # Note: no `_GNU_SOURCE` and no `_COSMO_SOURCE` here. The headers of Cosmopolitan declare the
    # extensions of BSD and GNU that this tree needs without them, `_COSMO_SOURCE` adds a lot of
    # macros with plain names, and `_GNU_SOURCE` makes OpenSSL select the GNU `strerror_r`, which
    # returns `char *` and which Cosmopolitan does not have. (Clang defines `_GNU_SOURCE` for C++
    # itself.)
elseif (CMAKE_SYSTEM_NAME MATCHES "Emscripten")
    # WebAssembly, through the Emscripten toolchain. Configure with `emcmake cmake ...`, which
    # sets CMAKE_SYSTEM_NAME and points CMAKE_TOOLCHAIN_FILE at Emscripten's own toolchain file.
    # This is experimental and not in CI, so expect it to be broken.
    set (OS_WASM 1)
    add_definitions(-D OS_WASM)
    # Note: unlike the other platforms, no `_GNU_SOURCE`. Emscripten's musl-derived libc declares
    # everything this tree needs without it (`MAP_ANONYMOUS`, for one), and defining it makes
    # OpenSSL select the GNU `strerror_r`, which returns `char *` and which musl does not have.
else ()
    message (FATAL_ERROR "Platform ${CMAKE_SYSTEM_NAME} is not supported")
endif ()

if (OS_WASM)
    # ClickHouse assumes a 64-bit `size_t` and 64-bit pointers pervasively - `1e12uz` literals in
    # `Core/Defines.h`, sizeof-equality static_asserts in ProfileEvents, and so on - so build for
    # the 64-bit Memory64 ABI rather than wasm32. Needs a recent engine (Node >= 23, Chrome >= 133).
    # This is not a choice, hence not an option: a wasm32 build of this tree is not expected to
    # work, and offering the knob would only move the failure to some unrelated place later.
    add_compile_options (-sMEMORY64=1)
    add_link_options (-sMEMORY64=1)

    # ClickHouse catches exceptions everywhere. Emscripten only emits throws by default and turns
    # every `catch` into a no-op, so enable the native WebAssembly exception-handling proposal.
    # It is an ABI flag: it has to be on for every translation unit and at the link.
    add_compile_options (-fwasm-exceptions)
    add_link_options (-fwasm-exceptions)

    # Emscripten implements pthreads on Web Workers plus SharedArrayBuffer, which needs the page
    # to be cross-origin isolated. Also an ABI flag, so compile and link both.
    add_compile_options (-pthread)
    add_link_options (-pthread)

    # Nothing here can work in a WebAssembly sandbox: there are no raw sockets, no subprocesses,
    # no `dlopen`, no JIT and no architecture-specific code paths.
    set (ENABLE_JEMALLOC OFF CACHE INTERNAL "")
    set (ENABLE_GRPC OFF CACHE INTERNAL "")
    # Protobuf needs a `protoc` that runs on the host, and the nested native configure at the
    # bottom of the top-level `CMakeLists.txt` would be handed `emcc` as its host compiler.
    # Arrow and Parquet hard-depend on it, so they go with it.
    set (ENABLE_PROTOBUF OFF CACHE INTERNAL "")
    # Its `kj` library uses `fallocate` and friends unconditionally in its POSIX branch,
    # which the Emscripten libc does not provide.
    set (ENABLE_CAPNP OFF CACHE INTERNAL "")
    set (ENABLE_PARQUET OFF CACHE INTERNAL "")
    set (ENABLE_ARROW_FLIGHT OFF CACHE INTERNAL "")
    set (ENABLE_HDFS OFF CACHE INTERNAL "")
    set (ENABLE_MYSQL OFF CACHE INTERNAL "")
    set (ENABLE_LIBPQXX OFF CACHE INTERNAL "")
    set (ENABLE_NURAFT OFF CACHE INTERNAL "")
    set (ENABLE_KAFKA OFF CACHE INTERNAL "")
    set (ENABLE_RABBITMQ OFF CACHE INTERNAL "")
    set (ENABLE_NATS OFF CACHE INTERNAL "")
    set (ENABLE_CASSANDRA OFF CACHE INTERNAL "")
    set (ENABLE_MONGODB OFF CACHE INTERNAL "")
    set (ENABLE_AZURE_BLOB_STORAGE OFF CACHE INTERNAL "")
    set (ENABLE_AWS_S3 OFF CACHE INTERNAL "")
    set (ENABLE_S3 OFF CACHE INTERNAL "")
    set (ENABLE_HIVE OFF CACHE INTERNAL "")
    set (ENABLE_ODBC OFF CACHE INTERNAL "")
    set (ENABLE_LDAP OFF CACHE INTERNAL "")
    set (ENABLE_KRB5 OFF CACHE INTERNAL "")
    set (ENABLE_GSASL_LIBRARY OFF CACHE INTERNAL "")
    set (ENABLE_CURL OFF CACHE INTERNAL "")
    # `libssh` needs raw sockets, and its config headers are pregenerated per platform.
    set (ENABLE_SSH OFF CACHE INTERNAL "")
    # This also turns off `wasmtime`, the engine behind WebAssembly UDFs: a host WebAssembly
    # runtime inside a WebAssembly sandbox would need to run guest modules from native code,
    # which this target cannot provide.
    set (ENABLE_RUST OFF CACHE INTERNAL "")
    set (ENABLE_DELTA_KERNEL_RS OFF CACHE INTERNAL "")
    set (ENABLE_EMBEDDED_COMPILER OFF CACHE INTERNAL "")
    set (ENABLE_DWARF_PARSER OFF CACHE INTERNAL "")
    set (ENABLE_ROCKSDB OFF CACHE INTERNAL "")
    set (ENABLE_VECTORSCAN OFF CACHE INTERNAL "")
    set (ENABLE_FASTOPS OFF CACHE INTERNAL "")
    # BLAKE3 is Rust, and its build pulls in a subset of llvm-project.
    set (ENABLE_BLAKE3 OFF CACHE INTERNAL "")
    # No assembler, so OpenSSL has to come from its portable C sources.
    set (OPENSSL_NO_ASM ON CACHE INTERNAL "")
    # No `libunwind`, and WebAssembly cannot walk its own call stack from user code.
    set (USE_UNWIND OFF CACHE INTERNAL "")
    set (GLIBC_COMPATIBILITY OFF CACHE INTERNAL "")
    # The Emscripten sysroot supplies its own math.
    set (ENABLE_LLVM_LIBC_MATH OFF CACHE INTERNAL "")
    # Emscripten's libc++ is not the patched one from `contrib/libcxx-cmake`, so an exception
    # carries no stack trace. See `base/defines.h`.
    add_definitions (-D STD_EXCEPTION_HAS_STACK_TRACE=0)

    # Executable links. The Emscripten defaults are sized for small programs: a 64 KiB shadow
    # stack and a fixed 16 MiB linear memory, while `clickhouse` needs ~50 MiB for static data
    # alone. An 8 MiB stack matches `DBMS_DEFAULT_THREAD_STACK_SIZE`. Memory starts at 2 GiB, enough for
    # `clickhouse local` to start without growing it: V8 checks some accesses against a per-thread copy of
    # the memory size that a grow on another thread updates later, so they can trap in just-grown memory
    # (https://issues.chromium.org/issues/529880019). It may still grow (the maximum has to be explicit
    # when growth is combined with shared memory).
    add_link_options (-sSTACK_SIZE=8388608)
    add_link_options (-sINITIAL_MEMORY=2147483648)
    add_link_options (-sALLOW_MEMORY_GROWTH=1)
    add_link_options (-sMAXIMUM_MEMORY=17179869184)
    # No DWARF in the linked module: binaryen's `wasm-opt` asserts in its debug-info
    # bookkeeping (`AddrExprMap::add`) on a module with this much DWARF, and gigabytes
    # of debug info are of no use to a WebAssembly engine anyway. `-g0` comes after the
    # `-g` from RelWithDebInfo on the link line, and the last one wins; `emcc` then has
    # `wasm-ld` strip the debug sections of the inputs.
    add_link_options (-g0)
    # This code blocks its calling thread freely (thread pools, condition variables). In a
    # browser the main thread must keep running the event loop, or the Web Workers that back
    # new pthreads can never be spawned and the first blocking `pthread_create` deadlocks the
    # page. Run `main` on a pthread of its own and leave the browser thread to the event loop.
    add_link_options (-sPROXY_TO_PTHREAD=1)
    # These are command-line programs: when `main` returns, tear the runtime down - including
    # the Workers backing the remaining background threads, which would otherwise keep the
    # process (or the page) alive indefinitely.
    add_link_options (-sEXIT_RUNTIME=1)
endif ()

# Since we always use toolchain files to generate hermetic builds, cmake will
# always think it's a cross-compilation, See
# https://cmake.org/cmake/help/latest/variable/CMAKE_CROSSCOMPILING.html
#
# This will slow down cmake configuration and compilation. For instance, LLVM
# will try to configure NATIVE LLVM targets with all tests enabled (You'll see
# Building native llvm-tblgen...).
#
# Here, we set it manually by checking the system name and processor.
if (${CMAKE_SYSTEM_NAME} STREQUAL ${CMAKE_HOST_SYSTEM_NAME} AND ${CMAKE_SYSTEM_PROCESSOR} STREQUAL ${CMAKE_HOST_SYSTEM_PROCESSOR})
    set (CMAKE_CROSSCOMPILING 0)
endif ()

if (CMAKE_CROSSCOMPILING)
    if (OS_DARWIN)
        set (ENABLE_FASTOPS OFF CACHE INTERNAL "")
    elseif (OS_LINUX OR OS_ANDROID)
        if (ARCH_PPC64LE)
            set (ENABLE_GRPC OFF CACHE INTERNAL "")
            set (ENABLE_ARROW_FLIGHT OFF CACHE INTERNAL "")
        elseif (ARCH_RISCV64)
            # RISC-V support is preliminary
            set (GLIBC_COMPATIBILITY OFF CACHE INTERNAL "")
            set (ENABLE_LDAP OFF CACHE INTERNAL "")
            set (OPENSSL_NO_ASM ON CACHE INTERNAL "")
            set (ENABLE_JEMALLOC ON CACHE INTERNAL "")
            set (ENABLE_PARQUET OFF CACHE INTERNAL "")
            set (ENABLE_GRPC OFF CACHE INTERNAL "")
            set (ENABLE_HDFS OFF CACHE INTERNAL "")
            set (ENABLE_MYSQL OFF CACHE INTERNAL "")
            # It might be ok, but we need to update 'sysroot'
            set (ENABLE_RUST OFF CACHE INTERNAL "")
        elseif (ARCH_S390X)
            set (ENABLE_GRPC OFF CACHE INTERNAL "")
            set (ENABLE_PARQUET OFF CACHE INTERNAL "")
            set (ENABLE_HDFS OFF CACHE INTERNAL "")
            set (ENABLE_HIVE OFF CACHE INTERNAL "")
            set (ENABLE_ARROW_FLIGHT OFF CACHE INTERNAL "")
            set (ENABLE_AZURE_BLOB_STORAGE OFF CACHE INTERNAL "")
            set (ENABLE_SZ3 OFF CACHE INTERNAL "")
            set (ENABLE_VECTORSCAN OFF CACHE INTERNAL "")
            set (ENABLE_MYSQL OFF CACHE INTERNAL "")
            set (ENABLE_NLP OFF CACHE INTERNAL "")
            set (ENABLE_DATASKETCHES OFF CACHE INTERNAL "")
    elseif (ARCH_LOONGARCH64)
            set (GLIBC_COMPATIBILITY OFF CACHE INTERNAL "")
            set (ENABLE_LDAP OFF CACHE INTERNAL "")
            set (OPENSSL_NO_ASM ON CACHE INTERNAL "")
            set (ENABLE_JEMALLOC OFF CACHE INTERNAL "")
            set (ENABLE_PARQUET OFF CACHE INTERNAL "")
            set (ENABLE_GRPC OFF CACHE INTERNAL "")
            set (ENABLE_HDFS OFF CACHE INTERNAL "")
            set (ENABLE_MYSQL OFF CACHE INTERNAL "")
            set (ENABLE_RUST OFF CACHE INTERNAL "")
            set (ENABLE_LIBPQXX OFF CACHE INTERNAL "")
            set (ENABLE_EMBEDDED_COMPILER OFF CACHE INTERNAL "")
            set (ENABLE_DWARF_PARSER OFF CACHE INTERNAL "")
            set (ENABLE_BLAKE3 OFF CACHE INTERNAL "")
        elseif (ARCH_E2K)
            # added for future use
            # for now, we're compiling it natively.
        endif ()
    elseif (OS_FREEBSD)
        # FIXME: broken dependencies
        set (ENABLE_EMBEDDED_COMPILER OFF CACHE INTERNAL "")
        set (ENABLE_DWARF_PARSER OFF CACHE INTERNAL "")
    elseif (OS_WINDOWS)
        # The Windows port covers `clickhouse-client` and `clickhouse-local` only, and the
        # components below have no Windows support at all, so they are off unconditionally
        # rather than being left for the user to switch off. Everything that is merely
        # optional is instead governed by `ENABLE_LIBRARIES`, which the CI build sets to
        # `OFF`; see `ci/jobs/build_clickhouse.py`.
        #
        # `jemalloc` builds for mingw but its `pages_map` uses a Windows-specific path that
        # cannot honour our `MADV_DONTNEED`-based purging, and we do not need a custom
        # allocator for a client.
        set (ENABLE_JEMALLOC OFF CACHE INTERNAL "")
        set (ENABLE_TCMALLOC OFF CACHE INTERNAL "")
        # No Rust `x86_64-pc-windows-gnu` target in the CI image.
        set (ENABLE_RUST OFF CACHE INTERNAL "")
        # `Keeper` is server-side and pulls in `NuRaft`, which needs `epoll`.
        set (ENABLE_NURAFT OFF CACHE INTERNAL "")
        # The JIT and the DWARF parser both need a lot more of LLVM than we build here, and
        # neither applies to a PE binary.
        set (ENABLE_EMBEDDED_COMPILER OFF CACHE INTERNAL "")
        set (ENABLE_DWARF_PARSER OFF CACHE INTERNAL "")
        # `libfiu` injects failures through `dlsym` interposition.
        set (ENABLE_LIBFIU OFF CACHE INTERNAL "")
        # libarchive does have Windows support upstream, but it needs a hand-written
        # `config.h` for it (the one in `contrib/libarchive-cmake` describes a POSIX host).
        # Until that exists, `clickhouse-local` on Windows cannot read archives.
        set (ENABLE_LIBARCHIVE OFF CACHE INTERNAL "")
        # `liburing`/`numactl`/`librseq` are Linux kernel interfaces.
        set (ENABLE_LIBURING OFF CACHE INTERNAL "")
        set (ENABLE_NUMACTL OFF CACHE INTERNAL "")
        set (ENABLE_RSEQ OFF CACHE INTERNAL "")
        # The Kafka table engines are server-side, and the transport of their client
        # (`src/Storages/Kafka/Clients`) waits with `poll` on a socket together with a pipe,
        # which Windows cannot do. The client is not compiled there, see `src/CMakeLists.txt`.
        set (ENABLE_KAFKA OFF CACHE INTERNAL "")
    elseif (OS_COSMOPOLITAN)
        # The program is one for every operating system, so it can use only what all of them have,
        # and the libc is linked statically at a fixed address.
        #
        # `jemalloc` is configured at build time for one operating system, its page size and its
        # virtual address bits. The allocator is the one of the libc.
        set (ENABLE_JEMALLOC OFF CACHE INTERNAL "")
        set (ENABLE_TCMALLOC OFF CACHE INTERNAL "")
        # No Rust target for Cosmopolitan.
        set (ENABLE_RUST OFF CACHE INTERNAL "")
        set (ENABLE_DELTA_KERNEL_RS OFF CACHE INTERNAL "")
        set (ENABLE_BLAKE3 OFF CACHE INTERNAL "")
        # The JIT would have to generate code for the ABI of Cosmopolitan (a reserved register on
        # aarch64, calls into the libc for thread-local storage on x86_64).
        set (ENABLE_EMBEDDED_COMPILER OFF CACHE INTERNAL "")
        set (ENABLE_DWARF_PARSER OFF CACHE INTERNAL "")
        # Interfaces of the Linux kernel.
        set (ENABLE_LIBURING OFF CACHE INTERNAL "")
        set (ENABLE_NUMACTL OFF CACHE INTERNAL "")
        set (ENABLE_RSEQ OFF CACHE INTERNAL "")
        # `libfiu` injects failures through `dlsym` interposition.
        set (ENABLE_LIBFIU OFF CACHE INTERNAL "")
        # The math functions come from the libc.
        set (ENABLE_LLVM_LIBC_MATH OFF CACHE INTERNAL "")
        set (GLIBC_COMPATIBILITY OFF CACHE INTERNAL "")
        # Hand-written assembly does not know about the reserved registers on aarch64, and does
        # not go through the rewriting of thread-local storage accesses on x86_64.
        set (OPENSSL_NO_ASM ON CACHE INTERNAL "")
    elseif (OS_SUNOS)
        # The SunOS toolchain supplies the cross compiler and sysroot.
    elseif (OS_WASM)
        # Handled in the OS_WASM block above: it has to run before this one, because the
        # `CMAKE_CROSSCOMPILING` check below it needs `OS_WASM` to already be set.
    else ()
        message (FATAL_ERROR "Trying to cross-compile to unsupported system: ${CMAKE_SYSTEM_NAME}!")
    endif ()

    message (STATUS "Cross-compiling for target: ${CMAKE_CXX_COMPILER_TARGET}")
endif ()

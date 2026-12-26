# See https://doc.rust-lang.org/nightly/rustc/platform-support.html

macro(set_rust_target)
    if(DEFINED CMAKE_TOOLCHAIN_FILE AND NOT DEFINED Rust_CARGO_TARGET)
        if(CMAKE_TOOLCHAIN_FILE MATCHES "ppc64le")
            set(Rust_CARGO_TARGET "powerpc64le-unknown-linux-gnu" CACHE INTERNAL "Rust config")
        elseif(CMAKE_TOOLCHAIN_FILE MATCHES "linux/toolchain-(x86_64|aarch64)")
            # These toolchain files serve both libcs (see USE_MUSL there), and Rust has to follow.
            if (USE_MUSL)
                set(Rust_CARGO_TARGET "${CMAKE_MATCH_1}-unknown-linux-musl" CACHE INTERNAL "Rust config")
            else()
                set(Rust_CARGO_TARGET "${CMAKE_MATCH_1}-unknown-linux-gnu" CACHE INTERNAL "Rust config")
            endif()
        elseif((CMAKE_TOOLCHAIN_FILE MATCHES "darwin") AND (CMAKE_TOOLCHAIN_FILE MATCHES "x86_64"))
            set(Rust_CARGO_TARGET "x86_64-apple-darwin" CACHE INTERNAL "Rust config")
        elseif((CMAKE_TOOLCHAIN_FILE MATCHES "darwin") AND (CMAKE_TOOLCHAIN_FILE MATCHES "aarch64"))
            set(Rust_CARGO_TARGET "aarch64-apple-darwin" CACHE INTERNAL "Rust config")
        elseif((CMAKE_TOOLCHAIN_FILE MATCHES "freebsd") AND (CMAKE_TOOLCHAIN_FILE MATCHES "x86_64"))
            set(Rust_CARGO_TARGET "x86_64-unknown-freebsd" CACHE INTERNAL "Rust config")
        elseif(CMAKE_TOOLCHAIN_FILE MATCHES "linux/toolchain-riscv64")
            set(Rust_CARGO_TARGET "riscv64gc-unknown-linux-gnu" CACHE INTERNAL "Rust config")
        elseif(CMAKE_TOOLCHAIN_FILE MATCHES "linux/toolchain-loongarch64")
            set(Rust_CARGO_TARGET "loongarch64-unknown-linux-gnu" CACHE INTERNAL "Rust config")
        elseif(CMAKE_TOOLCHAIN_FILE MATCHES "linux/toolchain-s390x")
            set(Rust_CARGO_TARGET "s390x-unknown-linux-gnu" CACHE INTERNAL "Rust config")
        else()
            message(FATAL_ERROR "Unknown rust target for toolchain ${CMAKE_TOOLCHAIN_FILE}")
        endif()
        message(STATUS "Set Rust target to ${Rust_CARGO_TARGET}")
    endif ()

    # Rust's libc crate hardcodes the ABI of its target's libc, and the layouts differ between musl
    # and glibc (on aarch64, pthread_attr_t is 56 bytes in musl and 64 in glibc, so a Rust thread
    # would hand a short buffer to the linked pthread_attr_init). The Rust target has to use the same
    # libc as the C toolchain, also when Rust_CARGO_TARGET is given on the command line.
    if (CMAKE_C_COMPILER_TARGET MATCHES "linux-musl$" AND NOT Rust_CARGO_TARGET MATCHES "linux-musl$")
        message(FATAL_ERROR "Rust target ${Rust_CARGO_TARGET} does not match the musl C toolchain target ${CMAKE_C_COMPILER_TARGET}")
    elseif (CMAKE_C_COMPILER_TARGET MATCHES "linux-gnu$" AND NOT Rust_CARGO_TARGET MATCHES "linux-gnu$")
        message(FATAL_ERROR "Rust target ${Rust_CARGO_TARGET} does not match the glibc C toolchain target ${CMAKE_C_COMPILER_TARGET}")
    endif()

    # FindRust.cmake: our wrapper first, it includes the one of Corrosion
    foreach (RUST_MODULE_PATH "${ClickHouse_SOURCE_DIR}/contrib/corrosion-cmake/cmake" "${ClickHouse_SOURCE_DIR}/contrib/corrosion/cmake")
        if (NOT RUST_MODULE_PATH IN_LIST CMAKE_MODULE_PATH)
            list (APPEND CMAKE_MODULE_PATH "${RUST_MODULE_PATH}")
        endif()
    endforeach()
endmacro()

# Keep in sync with toolchain in docker images
# (must be called before find_package(Rust) and inclusion of Corrosion.cmake)
set(Rust_TOOLCHAIN "nightly-2026-11-02")

macro(find_rust)
    set_rust_target()
    if (NOT DEFINED Rust_FOUND)
        find_package(Rust)
    endif()
    if (NOT Rust_FOUND)
        message(${RECONFIGURE_MESSAGE_LEVEL} "Cannot find ${Rust_TOOLCHAIN} Rust toolchain. You can install it with 'rustup toolchain install ${Rust_TOOLCHAIN}'")
    endif()
endmacro()

# The registry of RUST_BUILD_CACHE_DIR (below): registers this build directory for `key_dir` (none if empty) in the cache
# directory `root`, and removes there the keys that no existing build directory has used for a week, one CMake at a time.
function(_rust_build_cache_prune root key_dir)
    if (NOT key_dir AND NOT EXISTS "${root}")
        return()
    endif()
    file(MAKE_DIRECTORY "${root}")
    file(LOCK "${root}/registry.lock" GUARD FUNCTION TIMEOUT 600 RESULT_VARIABLE _lock)
    if (NOT _lock EQUAL 0)
        if (key_dir)
            message(FATAL_ERROR "RUST_BUILD_CACHE_DIR needs a lock on ${root}/registry.lock: ${_lock}. Without the cache: -DRUST_BUILD_CACHE_DIR=")
        endif()
        return()
    endif()
    string(SHA256 _id "${CMAKE_BINARY_DIR}")
    string(SUBSTRING "${_id}" 0 16 _id)
    if (key_dir)
        file(WRITE "${key_dir}.dirs/${_id}" "${CMAKE_BINARY_DIR}")
        # A deleted cache re-runs CMake, which registers again.
        set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${key_dir}.dirs/${_id}")
    endif()
    file(GLOB _registries LIST_DIRECTORIES true "${root}/*.dirs")
    foreach (_registry IN LISTS _registries)
        string(REGEX REPLACE "\\.dirs$" "" _key_dir "${_registry}")
        get_filename_component(_key "${_key_dir}" NAME)
        string(LENGTH "${_key}" _length)
        if (NOT _length EQUAL 16 OR NOT _key MATCHES "^[0-9a-f]+$")
            continue()
        endif()
        # Left by a CMake that was interrupted while removing the key.
        file(REMOVE_RECURSE "${_key_dir}.removed")
        file(GLOB _users "${_registry}/*")
        foreach (_user IN LISTS _users)
            file(READ "${_user}" _dir)
            # This build directory uses only `key_dir`.
            if (NOT EXISTS "${_dir}" OR (_dir STREQUAL CMAKE_BINARY_DIR AND NOT _key_dir STREQUAL key_dir))
                file(REMOVE "${_user}")
                list(REMOVE_ITEM _users "${_user}")
            endif()
        endforeach()
        if (NOT _users)
            # Kept for a week, for a build directory that switches between two branches: the registry directory changed when its
            # last entry was removed.
            file(TIMESTAMP "${_registry}" _unused_since "%s" UTC)
            string(TIMESTAMP _now "%s" UTC)
            math(EXPR _unused_seconds "${_now} - ${_unused_since}")
            if (_unused_seconds LESS 604800)
                continue()
            endif()
            # Renamed first, so that nothing is ever deleted under the path of a key.
            file(RENAME "${_key_dir}" "${_key_dir}.removed" RESULT _rc)
            file(REMOVE_RECURSE "${_key_dir}.removed")
            file(REMOVE_RECURSE "${_registry}")
            message(STATUS "Removed ${_key_dir}: no build directory uses it")
        endif()
    endforeach()
endfunction()

# A build directory that moves its cache, turns it off or turns Rust off leaves the registry of the old cache directory.
function(_rust_build_cache_leave_previous current_root)
    if (RUST_BUILD_CACHE_KEY_DIR)
        get_filename_component(_root "${RUST_BUILD_CACHE_KEY_DIR}" DIRECTORY)
        get_filename_component(_previous "${_root}" REALPATH)
        get_filename_component(_current "${current_root}" REALPATH)
        if (NOT current_root OR NOT _previous STREQUAL _current)
            _rust_build_cache_prune("${_root}" "")
        endif()
    endif()
endfunction()

if (NOT ENABLE_LIBRARIES)
    set(DEFAULT_ENABLE_RUST FALSE)
elseif (NOT DEFINED ENABLE_RUST)
    find_rust()
    set(DEFAULT_ENABLE_RUST ${Rust_FOUND})
else()
    if (ENABLE_RUST)
        # Give a sensible warning if Rust is not available
        find_rust()
        set(DEFAULT_ENABLE_RUST TRUE)
    else()
        set(DEFAULT_ENABLE_RUST FALSE)
    endif()
endif()

option(ENABLE_RUST "Enable rust" ${DEFAULT_ENABLE_RUST})
if(NOT ENABLE_RUST)
    message(STATUS "Not using Rust")
    _rust_build_cache_leave_previous("")
    unset(RUST_BUILD_CACHE_KEY_DIR CACHE)
    return()
endif()

set_rust_target()
# Define function corrosion_import_crate()
include ("${ClickHouse_SOURCE_DIR}/contrib/corrosion/cmake/Corrosion.cmake")

set(CXX_INCLUDE_DIR "${ClickHouse_SOURCE_DIR}/contrib/llvm-project/libcxx/include")

# For musl, libc++ headers must come before musl's, but the toolchain puts musl includes
# into CMAKE_*_FLAGS. Strip them and re-add them after libc++ for CXXFLAGS.
if (USE_MUSL)
    string(REGEX REPLACE "-isystem [^ ]*musl[^ ]*" "" CMAKE_C_FLAGS_STRIPPED "${CMAKE_C_FLAGS}")
    string(REGEX REPLACE "-isystem [^ ]*musl[^ ]*" "" CMAKE_CXX_FLAGS_STRIPPED "${CMAKE_CXX_FLAGS}")

    set(MUSL_STUB_INCLUDE_DIR "${ClickHouse_SOURCE_DIR}/contrib/musl-cmake/include")
    set(MUSL_GENERATED_DIR "${ClickHouse_BINARY_DIR}/contrib/musl-cmake/include")
    set(MUSL_INCLUDE_DIR "${ClickHouse_SOURCE_DIR}/contrib/musl/include")
    set(MUSL_ARCH_DIR "${ClickHouse_SOURCE_DIR}/contrib/musl/arch/${MUSL_ARCH}")
    set(MUSL_GENERIC_DIR "${ClickHouse_SOURCE_DIR}/contrib/musl/arch/generic")
    set(MUSL_KERNEL_HEADERS_DIR "${ClickHouse_BINARY_DIR}/contrib/musl-cmake/kernel-headers")

    # The regex above strips every "-isystem ...musl..." entry, so we must reconstruct the full
    # musl header surface that cmake/linux/toolchain-{x86_64,aarch64}.cmake put into CMAKE_*_FLAGS
    # via MUSL_INCLUDE_FLAGS. Keep this in sync with those toolchain files: the stub headers (e.g.
    # execinfo.h) and the kernel-headers directory are part of the set and must not be dropped,
    # otherwise Cargo cc/cxx builds compile against a narrower header surface than the rest of
    # the tree. The order matches the toolchain's -isystem order.
    set(MUSL_C_INCLUDES "-isystem ${MUSL_STUB_INCLUDE_DIR} -isystem ${MUSL_GENERATED_DIR} -isystem ${MUSL_INCLUDE_DIR} -isystem ${MUSL_ARCH_DIR} -isystem ${MUSL_GENERIC_DIR} -isystem ${MUSL_KERNEL_HEADERS_DIR}")

    set(MUSL_CXX_INCLUDES "-isystem ${CXX_INCLUDE_DIR} -nostdinc++ ${MUSL_C_INCLUDES} -D_LIBCPP_HAS_MUSL_LIBC=1")

    # Mirror the per-build-type selection of the non-musl branch below so that Release and
    # MinSizeRel musl artifacts do not silently compile Cargo cc/cxx shims with RelWithDebInfo
    # optimisation/debug flags.
    if (CMAKE_BUILD_TYPE_UC STREQUAL "DEBUG")
        set(RUST_CFLAGS "${CMAKE_C_FLAGS_STRIPPED} ${CMAKE_C_FLAGS_DEBUG} ${MUSL_C_INCLUDES}")
        set(RUST_CXXFLAGS "${CMAKE_CXX_FLAGS_STRIPPED} ${CMAKE_CXX_FLAGS_DEBUG} ${MUSL_CXX_INCLUDES}")
    elseif (CMAKE_BUILD_TYPE_UC STREQUAL "RELEASE")
        set(RUST_CFLAGS "${CMAKE_C_FLAGS_STRIPPED} ${CMAKE_C_FLAGS_RELEASE} ${MUSL_C_INCLUDES}")
        set(RUST_CXXFLAGS "${CMAKE_CXX_FLAGS_STRIPPED} ${CMAKE_CXX_FLAGS_RELEASE} ${MUSL_CXX_INCLUDES}")
    elseif (CMAKE_BUILD_TYPE_UC STREQUAL "MINSIZEREL")
        set(RUST_CFLAGS "${CMAKE_C_FLAGS_STRIPPED} ${CMAKE_C_FLAGS_MINSIZEREL} ${MUSL_C_INCLUDES}")
        set(RUST_CXXFLAGS "${CMAKE_CXX_FLAGS_STRIPPED} ${CMAKE_CXX_FLAGS_MINSIZEREL} ${MUSL_CXX_INCLUDES}")
    else ()
        set(RUST_CFLAGS "${CMAKE_C_FLAGS_STRIPPED} ${CMAKE_C_FLAGS_RELWITHDEBINFO} ${MUSL_C_INCLUDES}")
        set(RUST_CXXFLAGS "${CMAKE_CXX_FLAGS_STRIPPED} ${CMAKE_CXX_FLAGS_RELWITHDEBINFO} ${MUSL_CXX_INCLUDES}")
    endif()
else()
    if (CMAKE_BUILD_TYPE_UC STREQUAL "DEBUG")
        set(RUST_CFLAGS "${CMAKE_C_FLAGS} ${CMAKE_C_FLAGS_DEBUG}")
        set(RUST_CXXFLAGS "${CMAKE_CXX_FLAGS} ${CMAKE_CXX_FLAGS_DEBUG} -isystem ${CXX_INCLUDE_DIR} -nostdinc++")
    elseif (CMAKE_BUILD_TYPE_UC STREQUAL "RELEASE")
        set(RUST_CFLAGS "${CMAKE_C_FLAGS} ${CMAKE_C_FLAGS_RELEASE}")
        set(RUST_CXXFLAGS "${CMAKE_CXX_FLAGS} ${CMAKE_CXX_FLAGS_RELEASE} -isystem ${CXX_INCLUDE_DIR} -nostdinc++")
    elseif (CMAKE_BUILD_TYPE_UC STREQUAL "MINSIZEREL")
        set(RUST_CFLAGS "${CMAKE_C_FLAGS} ${CMAKE_C_FLAGS_MINSIZEREL}")
        set(RUST_CXXFLAGS "${CMAKE_CXX_FLAGS} ${CMAKE_CXX_FLAGS_MINSIZEREL} -isystem ${CXX_INCLUDE_DIR} -nostdinc++")
    else ()
        set(RUST_CFLAGS "${CMAKE_C_FLAGS} ${CMAKE_C_FLAGS_RELWITHDEBINFO}")
        set(RUST_CXXFLAGS "${CMAKE_CXX_FLAGS} ${CMAKE_CXX_FLAGS_RELWITHDEBINFO} -isystem ${CXX_INCLUDE_DIR} -nostdinc++")
    endif()
endif()

set(RUST_CFLAGS "${RUST_CFLAGS} ${TRAP_UNREACHABLE_FLAGS}")
set(RUST_CXXFLAGS "${RUST_CXXFLAGS} ${TRAP_UNREACHABLE_FLAGS}")

if (CMAKE_OSX_SYSROOT)
    set(RUST_CXXFLAGS "${RUST_CXXFLAGS} -isysroot ${CMAKE_OSX_SYSROOT}")
    set(RUST_CFLAGS "${RUST_CFLAGS} -isysroot ${CMAKE_OSX_SYSROOT}")
elseif(CMAKE_SYSROOT)
    set(RUST_CXXFLAGS "${RUST_CXXFLAGS} --sysroot ${CMAKE_SYSROOT}")
    set(RUST_CFLAGS "${RUST_CFLAGS} --sysroot ${CMAKE_SYSROOT}")
endif()

if (CMAKE_OSX_DEPLOYMENT_TARGET)
    set(RUST_CXXFLAGS "${RUST_CXXFLAGS} -mmacosx-version-min=${CMAKE_OSX_DEPLOYMENT_TARGET}")
    set(RUST_CFLAGS "${RUST_CFLAGS} -mmacosx-version-min=${CMAKE_OSX_DEPLOYMENT_TARGET}")
endif()

if (SANITIZE STREQUAL "undefined" OR SANITIZE STREQUAL "address,undefined")
    # The C and C++ code built by the crates (e.g. the C code of `ring`) is third-party,
    # like the code in `contrib`, which is not checked for unsigned integer overflows either.
    set(RUST_CXXFLAGS "${RUST_CXXFLAGS} -fno-sanitize=unsigned-integer-overflow")
    set(RUST_CFLAGS "${RUST_CFLAGS} -fno-sanitize=unsigned-integer-overflow")
endif()

get_target_property(CXX_PUBLIC_DEFS cxx INTERFACE_COMPILE_DEFINITIONS)
if (CXX_PUBLIC_DEFS)
    list(TRANSFORM CXX_PUBLIC_DEFS PREPEND "-D")
    list(JOIN CXX_PUBLIC_DEFS " " CXX_PUBLIC_DEFS)
    set(RUST_CXXFLAGS "${RUST_CXXFLAGS} ${CXX_PUBLIC_DEFS}")
endif()

if(CCACHE_EXECUTABLE MATCHES "/sccache$")
    message(STATUS "Using RUSTC_WRAPPER: ${CCACHE_EXECUTABLE}")
    set(RUSTCWRAPPER "${CCACHE_EXECUTABLE}")
else()
    set(RUSTCWRAPPER "")
endif()

# Note that RUSTFLAGS_CPU is defined in cpu_features.cmake and RUSTFLAGS_ADD in the root CMakeLists.txt
set(RUSTFLAGS ${RUSTFLAGS_CPU} ${RUSTFLAGS_ADD})

# Otherwise /usr/bin/ld will not be able to link our openssl build (built with lld) to openssl rust wrapper (built ld)
if (LINKER_IS_LLD)
    list(APPEND RUSTFLAGS "-C" "link-arg=-fuse-ld=lld")
endif()

# RUSTFLAGS must not contain absolute paths (such as the sysroot): Cargo hashes them into the names of the files and the
# directories of every crate, including the `OUT_DIR` of build scripts, whose path goes into the generated code, so the
# build would depend on the directory of the checkout. Corrosion always passes `--target`, so RUSTFLAGS are not passed
# to build scripts and procedural macros, the only crates that rustc links, and need no sysroot.

# Rebuild the standard library with our RUSTFLAGS, so it gets the sanitizer instrumentation and the stack protector too.
set(RUST_CARGO_BUILD_STD "-Zbuild-std=std,panic_abort,core,alloc")
# For more info: https://doc.rust-lang.org/beta/unstable-book/compiler-flags/sanitizer.html#memorysanitizer
if (SANITIZE STREQUAL "memory")
    list(APPEND RUSTFLAGS "-Zsanitizer=memory" "-Zsanitizer-memory-track-origins")
elseif (SANITIZE STREQUAL "thread")
    list(APPEND RUSTFLAGS "-Zsanitizer=thread")
elseif (SANITIZE STREQUAL "address" OR SANITIZE STREQUAL "address,undefined")
    # Rust has no UBSan, so the combined ASan+UBSan build applies only ASan. Besides the
    # instrumentation itself, `-Zsanitizer=address` arms wasmtime's `cfg(asan)` guard, preventing
    # a stray munmap of live memory at thread exit: https://github.com/bytecodealliance/wasmtime/issues/13857
    list(APPEND RUSTFLAGS "-Zsanitizer=address")
endif()

# The standard library is rebuilt with these flags too (see above): the prebuilt one lacks the BTI property, which
# would disable BTI for the whole executable.
if (USE_BTI)
    list(APPEND RUSTFLAGS "-Zbranch-protection=bti,pac-ret")
endif()

if (ENABLE_FUZZING)
    # Match CMakeLists.txt:1017 (`-fsanitize=fuzzer-no-link -fno-sanitize-coverage=pc-table`):
    # C++ targets omit `pc-table` to stay within the 2 GiB small code model, and libFuzzer
    # aborts at startup if `__sancov_cntrs` and `__sancov_pcs` have different total counts.
    list(APPEND RUSTFLAGS
        "-Cpasses=sancov-module"
        "-Cllvm-args=-sanitizer-coverage-level=4"
        "-Cllvm-args=-sanitizer-coverage-inline-8bit-counters"
        "-Cllvm-args=-sanitizer-coverage-trace-compares"
    )
endif()

# Clang CFI is whole-program: the Rust code, its standard library included, is emitted as LLVM bitcode with CFI type
# metadata and checked in the final link with the C and C++ code (which uses the same normalized integer encoding).
if (ENABLE_CFI)
    # The final link reads the bitcode of rustc, and LLVM does not read bitcode of a newer version than its own.
    if (NOT Rust_LLVM_VERSION_MAJOR OR COMPILER_VERSION_MAJOR VERSION_LESS Rust_LLVM_VERSION_MAJOR)
        message(FATAL_ERROR "ENABLE_CFI requires Clang ${Rust_LLVM_VERSION_MAJOR} or newer, the LLVM version of rustc "
            "${Rust_VERSION} (${Rust_TOOLCHAIN}); found Clang ${CMAKE_CXX_COMPILER_VERSION}.")
    endif()
    list(APPEND RUSTFLAGS "-Clinker-plugin-lto" "-Zsanitizer=cfi" "-Zsanitizer-cfi-normalize-integers")
    # The next trait solver fails to normalize the projections that the CFI type ids of some trait methods build (an
    # internal compiler error in Cranelift since nightly-2026-08-22, https://github.com/rust-lang/rust/issues/166055),
    # so CFI builds use the previous one.
    list(APPEND RUSTFLAGS "-Znext-solver=no")
    if (ENABLE_CFI_DIAGNOSTICS)
        list(APPEND RUSTFLAGS "-Zsanitizer-cfi-diag" "-Zsanitizer-cfi-recover")
    endif()
endif()

# rustc refuses to combine a sanitizer, CFI included, with a statically linked libc (the musl Rust target
# defaults to `crt-static`). Disabling it only switches Rust's thread-locals to the
# general-dynamic TLS model, which calls __tls_get_addr - already provided by musl's static
# libc for exactly this case - so the resulting staticlib still needs no dynamic loader.
if (USE_MUSL AND (NOT SANITIZE STREQUAL "" OR ENABLE_CFI))
    list(APPEND RUSTFLAGS "-C" "target-feature=-crt-static")
endif()

# Force `rustix` to use its libc backend under sanitizers.
# On Linux `rustix` defaults to the `linux_raw` backend, which issues `mmap`, `munmap` and
# other syscalls directly via the `syscall` instruction, bypassing libc. The sanitizers
# intercept these operations at the libc symbol boundary, so with the raw backend they never
# observe `rustix`'s memory mappings. For ThreadSanitizer this means the shadow memory of a
# region is not reset when `rustix` (used by `wasmtime` for compiled-code `mmap` allocations)
# maps or unmaps it, so a freshly mapped region inherits the stale shadow of whatever
# previously occupied that virtual address, producing false-positive data races. The same gap
# affects MemorySanitizer (freshly mapped memory looks uninitialized) and AddressSanitizer.
# `--cfg=rustix_use_libc` is the mechanism `rustix` provides for transitive consumers to select
# the libc backend; it also activates the `libc` dependency (already pinned in `Cargo.lock`).
#
# Note: "no sanitizer" must be tested with CMake truthiness, not `STREQUAL ""`: in build
# directories configured before SANITIZE became a STRING cache variable, the cache holds
# the BOOL value `OFF`, which is not equal to the empty string (see cmake/sanitize.cmake).
if (SANITIZE)
    list(APPEND RUSTFLAGS "--cfg" "rustix_use_libc")
    # Check the preconditions of unsafe std functions (alignment, overlap, ...). A violation aborts, so not in production.
    list(APPEND RUSTFLAGS "-Zub-checks=yes")
endif()

# Set metadata flag to force different hashes for different sanitizers
if (SANITIZE)
    list(APPEND RUSTFLAGS "-C" "metadata=with-sanitizer-${SANITIZE}")
else()
    list(APPEND RUSTFLAGS "-C" "metadata=no-sanitizer")
endif()

# Use v0 symbol mangling for shorter symbol names.
# The legacy mangling produces extremely long symbols (up to 165 KB) from deeply nested
# generic types in parser combinator libraries like chumsky (used by prqlc).
# v0 mangling uses backreference compression for repeated type paths.
list(APPEND RUSTFLAGS "-C" "symbol-mangling-version=v0")

# Suppress warnings
list(APPEND RUSTFLAGS
    # delta-kernel-rs
    "-Adead_code"
    # wasmtime
    "-Aunused_parens -Aunused_imports"
)

list(JOIN RUSTFLAGS " " RUSTFLAGS)

message(STATUS "RUST_CFLAGS: ${RUST_CFLAGS}")
message(STATUS "RUST_CXXFLAGS: ${RUST_CXXFLAGS}")
message(STATUS "RUSTFLAGS: ${RUSTFLAGS}")
message(STATUS "RUST_CARGO_BUILD_STD: ${RUST_CARGO_BUILD_STD}")

set(RUST_VENDOR_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../rust_vendor")

# Every member of the workspace is imported with exactly this path: corrosion names the cargo target directory
# after the manifest path string, so this is what makes them share one.
set(RUST_CONTRIB_WORKSPACE_MANIFEST "${ClickHouse_SOURCE_DIR}/contrib/rust-contrib-workspace/Cargo.toml" CACHE INTERNAL "Rust config")

# Sanitizer instrumentation combined with opt-level=3 and the default codegen-units=16
# causes LLVM to use too much memory while compiling large crates like cranelift-codegen
# and polyglot-sql (with all-dialects). Set opt-level and codegen-units via the Cargo
# profile so that there is no conflict with the default profile flags.
#
# This condition used to be `NOT SANITIZE STREQUAL ""`, which also matched the value `OFF`
# that the cache holds when the user does not pass -DSANITIZE=... (see cmake/sanitize.cmake),
# so every default-configured local build silently compiled all vendored Rust crates with
# `opt-level = 0` — up to an order of magnitude slower at runtime (e.g. the `PCO` codec,
# Delta Lake reads). CI was unaffected only because it always passes -DSANITIZE= explicitly.
if (SANITIZE)
    set(RUST_RELEASE_PROFILE_EXTRA "opt-level = 1
codegen-units = 4
[profile.release.package._ch_rust_dwarf]
opt-level = 2
[profile.release.package.gimli]
opt-level = 2
[profile.release.package.object]
opt-level = 2
[profile.release.package.memchr]
opt-level = 2")
    message(STATUS "Rust release profile: opt-level = 1 (opt-level = 2 for DWARF parser), to limit LLVM memory usage under sanitizers")
elseif (ENABLE_CFI)
    # CFI links the crates as bitcode, where every codegen unit repeats the inline functions it uses.
    # vortex-array keeps 4 units so that it is not the longest ThinLTO backend job of the link.
    set(RUST_RELEASE_PROFILE_EXTRA "codegen-units = 1

[profile.release.package.vortex-array]
codegen-units = 4")
    message(STATUS "Rust release profile: one codegen unit per crate, for the CFI link")
elseif (NOT ENABLE_THINLTO)
    # Every codegen unit compiles its own copies of the inline and generic functions it uses.
    # The largest crates keep more units so that none of them is the longest job of the cargo build.
    set(RUST_RELEASE_PROFILE_EXTRA "codegen-units = 1

[profile.release.package.polyglot-sql]
codegen-units = 16

[profile.release.package.vortex-array]
codegen-units = 4

[profile.release.package.perfetto_protos]
codegen-units = 4

[profile.release.package.chdig]
codegen-units = 4")
    message(STATUS "Rust release profile: optimized")
else()
    # ThinLTO keeps the default number of codegen units: fewer units make its cargo build slower.
    set(RUST_RELEASE_PROFILE_EXTRA "")
    message(STATUS "Rust release profile: optimized")
endif()

# The vendored Rust crates otherwise build with cargo's default dev profile (full DWARF debug=2 +
# incremental). debug=1 is cargo's "limited" level: line tables plus function/scope info - so Rust
# backtraces still resolve file:line - but no type or variable-level info; and dropping the
# incremental cache stops target/debug/incremental growing unbounded across rebuilds. On by default
# to keep Debug build dirs lean; set -DREDUCE_RUST_DEBUG_INFO=OFF for full DWARF + incremental when
# stepping into the crates. Affects Debug only (Release uses profile.release, where this is inert).
option(REDUCE_RUST_DEBUG_INFO "Build vendored Rust crates with reduced debug info (cargo debug=1, the \"limited\" level) and no incremental caches" ON)
if (REDUCE_RUST_DEBUG_INFO)
    set(RUST_DEV_PROFILE "debug = 1
incremental = false
")
else()
    set(RUST_DEV_PROFILE "")
endif()

# Reproducible builds, the counterpart of the `-ffile-prefix-map` of ENABLE_BUILD_PATH_MAPPING for C and C++.
# Cargo's `trim-paths` remaps the paths that rustc writes into the code (panic locations, `file!`) and the debug info: the
# directory of every package (to `<name>-<version>`), the build directory (to `/cargo/build-dir`), where build scripts
# generate code, and the sources of the standard library from the `rust-src` component (to `/rustc/<commit>`), which
# rustc uses instead of the remapped paths of the prebuilt standard library when the component is installed.
if (ENABLE_BUILD_PATH_MAPPING)
    set(RUST_TRIM_PATHS "trim-paths = \"all\"")
else()
    set(RUST_TRIM_PATHS "")
endif()

# ccache cannot wrap rustc, so a new build directory compiles every Rust crate again. With RUST_BUILD_CACHE_DIR, Cargo keeps
# its intermediate artifacts (`build.build-dir`) there, one subdirectory per Rust configuration, and other build directories
# reuse them; Cargo's fingerprints decide what to rebuild. A configuration that no build directory has used for a week is
# removed. The default is the target directory of the Cargo workspace, except with sccache, which caches rustc already, and
# with ENABLE_BUILD_PATH_MAPPING, whose binaries must not depend on the checkout.
# In a build directory that contains the sources (an in-source build), every source path in the key names it (below).
string(FIND "${ClickHouse_SOURCE_DIR}/" "${CMAKE_BINARY_DIR}/" _rust_sources_in_build_dir)
if (NOT DEFINED CACHE{RUST_BUILD_CACHE_DIR} AND NOT RUSTCWRAPPER AND NOT ENABLE_BUILD_PATH_MAPPING
    AND NOT Rust_CARGO_VERSION VERSION_LESS "1.91" AND NOT _rust_sources_in_build_dir EQUAL 0)
    set(_rust_build_cache_dir "${ClickHouse_SOURCE_DIR}/contrib/target")
    # Not in a read-only source directory, nor on a file system without file locks (the registry below needs them).
    execute_process(COMMAND "${CMAKE_COMMAND}" -E make_directory "${_rust_build_cache_dir}"
        RESULT_VARIABLE _rc OUTPUT_QUIET ERROR_QUIET)
    if (_rc EQUAL 0)
        file(LOCK "${_rust_build_cache_dir}/registry.lock" GUARD PROCESS TIMEOUT 600 RESULT_VARIABLE _rc)
    endif()
    if (_rc EQUAL 0)
        file(LOCK "${_rust_build_cache_dir}/registry.lock" RELEASE)
    else()
        set(_rust_build_cache_dir "")
    endif()
endif()
set(RUST_BUILD_CACHE_DIR "${_rust_build_cache_dir}" CACHE PATH "Directory where Cargo keeps compiled Rust crates for other build directories to reuse (empty: in the build directory)")
set(RUST_BUILD_DIR_CONFIG "")
set(_rust_build_key_dir "")
if (RUST_BUILD_CACHE_DIR)
    get_filename_component(RUST_BUILD_CACHE_DIR "${RUST_BUILD_CACHE_DIR}" ABSOLUTE)
    if (Rust_CARGO_VERSION VERSION_LESS "1.91")
        message(FATAL_ERROR "RUST_BUILD_CACHE_DIR needs Cargo 1.91 or newer (`build.build-dir`), found ${Rust_CARGO_VERSION}")
    endif()
    # Cargo does not track the headers that build scripts compile C/C++ code against (libc++ and the compiler's implicit include
    # directories: libc and the compiler's own headers), so their contents are part of the key, and changing them (directories
    # included, for added and removed files) re-runs CMake.
    set(_rust_native_dirs ${CXX_INCLUDE_DIR} ${CMAKE_C_IMPLICIT_INCLUDE_DIRECTORIES} ${CMAKE_CXX_IMPLICIT_INCLUDE_DIRECTORIES})
    # CMake generates two include directories of musl in the build directory: `bits/*.h`, and links to the kernel headers
    # of the sysroot. The build scripts get a copy in the cache, one per checkout, architecture and sysroot, hashed into the
    # key with the kernel headers, like the other headers above.
    if (USE_MUSL)
        string(SHA256 _rust_musl_dir "${ClickHouse_SOURCE_DIR} ${MUSL_ARCH} ${CMAKE_SYSROOT}")
        string(SUBSTRING "${_rust_musl_dir}" 0 16 _rust_musl_dir)
        set(_rust_musl_dir "${RUST_BUILD_CACHE_DIR}/musl-${_rust_musl_dir}")
        foreach (_file bits/alltypes.h bits/syscall.h)
            configure_file("${MUSL_GENERATED_DIR}/${_file}" "${_rust_musl_dir}/include/${_file}" COPYONLY)
        endforeach()
        file(MAKE_DIRECTORY "${_rust_musl_dir}/kernel-headers")
        file(GLOB _links "${MUSL_KERNEL_HEADERS_DIR}/*")
        foreach (_link IN LISTS _links)
            file(READ_SYMLINK "${_link}" _target)
            get_filename_component(_name "${_link}" NAME)
            if (NOT EXISTS "${_rust_musl_dir}/kernel-headers/${_name}")
                file(CREATE_LINK "${_target}" "${_rust_musl_dir}/kernel-headers/${_name}" SYMBOLIC)
            endif()
            list(APPEND _rust_native_dirs "${_target}")
        endforeach()
        list(APPEND _rust_native_dirs "${_rust_musl_dir}/include" "${_rust_musl_dir}/kernel-headers")
        # The copy also stands in for the originals here: the compiler lists them as implicit include directories.
        list(REMOVE_ITEM _rust_native_dirs "${MUSL_GENERATED_DIR}" "${MUSL_KERNEL_HEADERS_DIR}")
        foreach (_flags RUST_CFLAGS RUST_CXXFLAGS)
            string(REPLACE "${MUSL_GENERATED_DIR}" "${_rust_musl_dir}/include" ${_flags} "${${_flags}}")
            string(REPLACE "${MUSL_KERNEL_HEADERS_DIR}" "${_rust_musl_dir}/kernel-headers" ${_flags} "${${_flags}}")
        endforeach()
    endif()
    list(REMOVE_DUPLICATES _rust_native_dirs)
    set(_rust_native_headers "")
    foreach (_dir IN LISTS _rust_native_dirs)
        file(GLOB_RECURSE _files LIST_DIRECTORIES true "${_dir}/*")
        set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${_dir}" ${_files})
        foreach (_file IN LISTS _files)
            if (IS_SYMLINK "${_file}" AND IS_DIRECTORY "${_file}")
                file(READ_SYMLINK "${_file}" _file_hash)
            elseif (IS_DIRECTORY "${_file}")
                continue()
            else()
                file(SHA256 "${_file}" _file_hash)
            endif()
            string(APPEND _rust_native_headers "${_file} ${_file_hash}\n")
        endforeach()
    endforeach()
    string(SHA256 _rust_native_headers "${_rust_native_headers}")
    # The build directory is mapped away by `-ffile-prefix-map=<build directory>/=` (ENABLE_BUILD_PATH_MAPPING), so the
    # compiled code is the same for every build directory, and the flag is not a part of the key.
    string(REPLACE "-ffile-prefix-map=${CMAKE_BINARY_DIR}/=" "" _rust_cflags_for_key "${RUST_CFLAGS}")
    string(REPLACE "-ffile-prefix-map=${CMAKE_BINARY_DIR}/=" "" _rust_cxxflags_for_key "${RUST_CXXFLAGS}")
    # The `cc` crate reruns build scripts when these flags change, and with the cache they compile outside the build
    # directory, so they get the flags of the key.
    set(RUST_CFLAGS "${_rust_cflags_for_key}")
    set(RUST_CXXFLAGS "${_rust_cxxflags_for_key}")
    set(_rust_build_key "${Rust_CARGO_TARGET}|${Rust_COMPILER_CACHED}|${Rust_VERSION}|${Rust_CARGO_CACHED}|${Rust_CARGO_VERSION}|${CMAKE_C_COMPILER}|${CMAKE_C_COMPILER_VERSION}|${CMAKE_CXX_COMPILER}|${CMAKE_CXX_COMPILER_VERSION}|${CMAKE_BUILD_TYPE_UC}|${ENABLE_THINLTO}|${RUSTFLAGS}|${RUST_CARGO_BUILD_STD}|${_rust_cflags_for_key}|${_rust_cxxflags_for_key}|${RUSTCWRAPPER}|${RUST_RELEASE_PROFILE_EXTRA}|${RUST_DEV_PROFILE}|${RUST_TRIM_PATHS}|${_rust_native_headers}")
    string(FIND "${_rust_build_key}" "${CMAKE_BINARY_DIR}/" _rust_build_key_has_build_dir)
    if (NOT _rust_build_key_has_build_dir EQUAL -1)
        message(FATAL_ERROR "RUST_BUILD_CACHE_DIR does not work for this configuration: its Rust compiler flags contain the build directory, so no other build directory could reuse the cache")
    endif()
    string(SHA256 _rust_build_key "${_rust_build_key}")
    string(SUBSTRING "${_rust_build_key}" 0 16 _rust_build_key)
    set(RUST_BUILD_DIR_CONFIG "[build]\nbuild-dir = \"${RUST_BUILD_CACHE_DIR}/${_rust_build_key}/{workspace-path-hash}\"\n")
    message(STATUS "Cargo build directory: ${RUST_BUILD_CACHE_DIR}/${_rust_build_key}")
    set(_rust_build_key_dir "${RUST_BUILD_CACHE_DIR}/${_rust_build_key}")
    _rust_build_cache_leave_previous("${RUST_BUILD_CACHE_DIR}")
    _rust_build_cache_prune("${RUST_BUILD_CACHE_DIR}" "${_rust_build_key_dir}")
elseif (ENABLE_BUILD_PATH_MAPPING)
    # The default build directory (corrosion's target directory) ends in a hash of the manifest's absolute path, which trim-paths
    # passes to every rustc: no sccache entry could be shared with a checkout at another path.
    set(RUST_BUILD_DIR_CONFIG "[build]\nbuild-dir = \"${CMAKE_BINARY_DIR}/cargo/build-dir\"\n")
endif()
if (NOT RUST_BUILD_CACHE_DIR)
    _rust_build_cache_leave_previous("")
endif()
set(RUST_BUILD_CACHE_KEY_DIR "${_rust_build_key_dir}" CACHE INTERNAL "Rust config")

# We now prepare a custom config.toml with all the flags and add it to cargo via flags
configure_file("config.toml.in" "config.toml" @ONLY)
set(RUST_CONFIG_FILE "${CMAKE_CURRENT_BINARY_DIR}/config.toml" CACHE INTERNAL "Rust config")
set(RUST_CFLAGS ${RUST_CFLAGS} CACHE INTERNAL "Rust config")
set(RUST_CXXFLAGS ${RUST_CXXFLAGS} CACHE INTERNAL "Rust config")
set(RUSTFLAGS "${RUSTFLAGS}" CACHE INTERNAL "Rust config")
set(RUSTCWRAPPER ${RUSTCWRAPPER} CACHE INTERNAL "Rust config")
set(RUST_CARGO_BUILD_STD ${RUST_CARGO_BUILD_STD} CACHE INTERNAL "Rust config")

function(clickhouse_import_crate)
    if (CMAKE_BUILD_TYPE_UC STREQUAL "DEBUG")
        set(profile "")
    else()
        if (ENABLE_THINLTO)
            set(profile "release-thinlto")
        else()
            set(profile "release")
        endif()
    endif()

    disable_dummy_launchers_if_needed()
    corrosion_import_crate(${ARGN}
            # We set manually the cargo config flags via command line `--config` option
            # We have to do it this way because workspaces are built from source folder and we can't place the `config.toml`
            # there, as it would conflict if you have multiple build folders
            FLAGS "--config=${RUST_CONFIG_FILE}"
            NO_STD
            PROFILE ${profile}
            # We only care about static libraries and want to avoid as much dynamic libs as possible
            CRATE_TYPES staticlib
            LOCKED
            FLAGS --offline
            NO_DEFAULT_FEATURES
            # Without it every cargo build runs in the Ninja `console` pool, which has depth 1,
            # so the cargo builds run one after another and block the C++ compilation that waits for them
            NO_USES_TERMINAL
    )
    enable_dummy_launchers_if_needed()
endfunction()

# Set the location of an imported library the way Corrosion does: generic and per configuration.
function(_clickhouse_set_rust_lib_location target_name location)
    set_property(TARGET ${target_name} PROPERTY IMPORTED_LOCATION "${location}")
    foreach (_config IN LISTS CMAKE_CONFIGURATION_TYPES)
        string(TOUPPER "${_config}" _config)
        set_property(TARGET ${target_name} PROPERTY "IMPORTED_LOCATION_${_config}" "${location}")
    endforeach()
endfunction()

# Post-process the static library of a Rust crate with `cmake/postprocess_rust_lib.sh`: localize the C symbols that
# the reference libraries recorded by `clickhouse_config_crate_flags` define too, and, with STRIP <ld>, strip the
# internal symbols, in one pass (see the script).
#
#     clickhouse_postprocess_rust_lib(<target> [STRIP <ld>])
#
# With Ninja, the step reads the library from the target directory of cargo and depends on the cargo command itself, not
# on the copy that Corrosion makes after it (with `copy_if_different`, in a separate edge). The C++ objects of the
# targets that link the library wait for that copy (an order-only dependency on the cargo target), so when it finishes,
# thousands of them become ready at once in a warm build, and Ninja runs first the jobs with the longest path to the end
# of the build by the durations of the build log, where the objects of a cold build are long: the step started ~8 s
# later, on the critical path of the build. When cargo finishes, the copy and the step are the only ready jobs, and the
# machine is idle. (Running the step as a POST_BUILD command of the cargo target, in the edge of the copy, would delay all
# these objects by its duration.) The command of cargo runs on every build, and so does the step, which then returns
# at once when its input has not changed since its last run, and leaves its output untouched, so nothing is relinked.
function(clickhouse_postprocess_rust_lib target_name)
    cmake_parse_arguments(ARG "" "STRIP" "" ${ARGN})

    get_target_property(_localize_refs ${target_name} CLICKHOUSE_RUST_LOCALIZE_REFS)
    get_target_property(_localize_deps ${target_name} CLICKHOUSE_RUST_LOCALIZE_DEPENDS)

    set(_args "")
    set(_depends "")
    if (ARG_STRIP)
        list(APPEND _args --strip "${ARG_STRIP}")
    endif()
    if (_localize_refs)
        list(APPEND _args --localize ${_localize_refs})
        # The targets of the reference libraries, and the prebuilt platform libm (a file).
        set(_depends ${_localize_deps} ${CH_RUST_LOCALIZE_MATHLIB})
    elseif (NOT ARG_STRIP)
        return()
    endif()

    set(_name "lib${target_name}.a")
    get_property(_multi_config GLOBAL PROPERTY GENERATOR_IS_MULTI_CONFIG)
    if (CMAKE_GENERATOR MATCHES "Ninja" AND NOT _multi_config)
        # The output of cargo, where Corrosion copies it from (see `_corrosion_add_cargo_build`): the target directory
        # is named after the directory of the manifest and a hash of its path, then the target triple and the profile.
        cmake_path(GET RUST_CONTRIB_WORKSPACE_MANIFEST PARENT_PATH _manifest_dir)
        cmake_path(GET _manifest_dir FILENAME _manifest_dir_name)
        string(SHA1 _manifest_hash "${RUST_CONTRIB_WORKSPACE_MANIFEST}")
        string(SUBSTRING "${_manifest_hash}" 0 5 _manifest_hash)
        _corrosion_strip_target_triple(${Rust_CARGO_TARGET} _triple)
        get_target_property(_profile ${target_name} INTERFACE_CORROSION_CARGO_PROFILE)
        if (NOT _profile OR _profile STREQUAL "dev")
            set(_profile "debug")
        endif()
        set(_input "${CMAKE_BINARY_DIR}/cargo/build/${_manifest_dir_name}_${_manifest_hash}/${_triple}/${_profile}/${_name}")
        # The output of the cargo command of the custom target in build.ninja: it is never created, so it always runs.
        list(APPEND _depends "${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/_cargo-build_${target_name}")
    else()
        get_target_property(_input ${target_name} IMPORTED_LOCATION)
        if (NOT _input OR _input MATCHES "NOTFOUND")
            set(_input "${CMAKE_CURRENT_BINARY_DIR}/${_name}")
        endif()
        list(APPEND _depends "${_input}")
    endif()

    set(_output "${CMAKE_CURRENT_BINARY_DIR}/postprocessed/${_name}")
    set(_explicit_only "")
    if (CMAKE_VERSION VERSION_GREATER_EQUAL "3.27")
        set(_explicit_only DEPENDS_EXPLICIT_ONLY)
    endif()
    add_custom_command(OUTPUT "${_output}"
        COMMAND bash "${ClickHouse_SOURCE_DIR}/cmake/postprocess_rust_lib.sh" "${_input}" "${_output}"
            "${CMAKE_AR}" "${CMAKE_OBJCOPY}" "${NM_PATH}" ${_args}
        DEPENDS "${ClickHouse_SOURCE_DIR}/cmake/postprocess_rust_lib.sh" ${_depends}
        COMMENT "Post-processing the Rust library ${_name}"
        ${_explicit_only}
        VERBATIM
    )
    add_custom_target(postprocess_${target_name} DEPENDS "${_output}")
    add_dependencies(postprocess_${target_name} _cargo-build_${target_name})
    # A dependency of `<target>` is an order-only dependency of every object of every target that links it, so the
    # C++ compilation would wait for the step, although only the link needs its result. Ninja finds the rule by the
    # path of the library in the link command; other generators need the dependency between the targets.
    if (NOT CMAKE_GENERATOR MATCHES "Ninja")
        add_dependencies(${target_name} postprocess_${target_name})
    endif()

    # Link the result. Corrosion sets IMPORTED_LOCATION of `<target>-static` in a call deferred to
    # the end of the directory that imported the crate, so override it at the end of the top-level
    # one. A deferred call expands variables when it runs, hence EVAL with the values substituted now.
    cmake_language(EVAL CODE "
        cmake_language(DEFER DIRECTORY [[${CMAKE_SOURCE_DIR}]] CALL
            _clickhouse_set_rust_lib_location [[${target_name}-static]] [[${_output}]])
    ")
endfunction()

# The build script of `prqlc` takes its version from `git describe --tags --dirty` of the repository around it, which is ours:
# the binary would depend on the commit, the tags that the clone has and the changes in the working tree, and `prqlc` would
# report a version derived from ours. With `VERGEN_GIT_DESCRIBE` set, it is the version of the crate.
file(READ "${ClickHouse_SOURCE_DIR}/contrib/Cargo.lock" _cargo_lock)
string(REGEX MATCH "name = \"prqlc\"\nversion = \"([^\"]+)\"" _prqlc_version_match "${_cargo_lock}")
set(RUST_PRQLC_VERSION "${CMAKE_MATCH_1}" CACHE INTERNAL "Rust config")
unset(_cargo_lock)

# Not the target directory of cargo (corrosion passes `--target-dir`): only build scripts read it, the one of
# `delta_kernel_ffi` writes its headers there. With RUST_BUILD_CACHE_DIR they are in the cache, one directory per key and
# checkout like the Cargo build directory, which says whether they are current.
if (RUST_BUILD_CACHE_DIR)
    file(REAL_PATH "${RUST_CONTRIB_WORKSPACE_MANIFEST}" _rust_workspace_manifest)
    string(SHA256 _rust_workspace_hash "${_rust_workspace_manifest}")
    string(SUBSTRING "${_rust_workspace_hash}" 0 16 _rust_workspace_hash)
    set(RUST_BUILD_SCRIPT_TARGET_DIR "${RUST_BUILD_CACHE_DIR}/${_rust_build_key}/build-script-target-dir/${_rust_workspace_hash}" CACHE INTERNAL "Rust config")
else()
    set(RUST_BUILD_SCRIPT_TARGET_DIR "${CMAKE_BINARY_DIR}/contrib/delta-kernel-rs/include" CACHE INTERNAL "Rust config")
endif()

# The environment of a cargo run in the workspace.
function(clickhouse_config_crate_env target_name)
    # Every member of the workspace gets the same environment: they share one target directory, and a build script whose
    # environment differs between two of them reruns, with everything depending on it, on every build.
    #
    # The build-script for `openssl-sys` expects all includes to be in one path
    # but the CMake build for OpenSSL results in headers in two different places
    corrosion_set_env_vars(${target_name} "CFLAGS=${RUST_CFLAGS} -I ${ClickHouse_SOURCE_DIR}/contrib/openssl/include/")
    corrosion_set_env_vars(${target_name} "CXXFLAGS=${RUST_CXXFLAGS}")
    # The C and C++ code of build scripts (the `cc` crate) is compiled with the same launcher as ours, which gives the
    # compiler the source file by a relative path (see `cmake/relative_source_path.sh`). Corrosion sets `CC_<target>` with
    # underscores in the target; the `cc` crate prefers the variant with dashes. The custom wrapper is the name of the
    # script, so that the `cc` crate still recognizes the compiler.
    if (RELATIVE_SOURCE_PATH_LAUNCHER)
        # The `cc` crate reruns build scripts when `CC_<target>` changes. With RUST_BUILD_CACHE_DIR, the launcher is the
        # script in the source directory, the same for every build directory, not the program built in it.
        set(_rust_launcher "${RELATIVE_SOURCE_PATH_LAUNCHER}")
        if (RUST_BUILD_CACHE_DIR)
            set(_rust_launcher "${ClickHouse_SOURCE_DIR}/cmake/relative_source_path.sh")
        endif()
        corrosion_set_env_vars(${target_name}
            "CC_${Rust_CARGO_TARGET}=${_rust_launcher} ${CMAKE_C_COMPILER}"
            "CXX_${Rust_CARGO_TARGET}=${_rust_launcher} ${CMAKE_CXX_COMPILER}"
            "CC_KNOWN_WRAPPER_CUSTOM=relative_source_path"
            "CLICKHOUSE_BUILD_DIR=${CMAKE_BINARY_DIR}")
    endif()
    corrosion_set_env_vars(${target_name} "RUSTFLAGS=${RUSTFLAGS}")
    corrosion_set_env_vars(${target_name} "RUSTDOCFLAGS=${RUSTFLAGS}")
    if (CMAKE_OSX_SYSROOT)
        corrosion_set_env_vars(${target_name} "SDKROOT=${CMAKE_OSX_SYSROOT}")
    endif()

    # sccache seems to be broken and mixes up builds
    if (NOT "${RUSTCWRAPPER}" STREQUAL "")
       corrosion_set_env_vars(${target_name} "CARGO_BUILD_RUSTC_WRAPPER=${RUSTCWRAPPER}")
       # With SCCACHE_BASEDIRS, a crate that bakes these paths into its code (protoc-bin-vendored) is cached per checkout.
       corrosion_set_env_vars(${target_name} "SCCACHE_BASEDIRS_VERBATIM_ENV_DEPS=CARGO_MANIFEST_DIR,CARGO_MANIFEST_PATH")
       if (SCCACHE_COMPILE_ENV)
           corrosion_set_env_vars(${target_name} ${SCCACHE_COMPILE_ENV})
           if (SCCACHE_COMPILE_UNSET)
               list(TRANSFORM SCCACHE_COMPILE_UNSET PREPEND "--unset=" OUTPUT_VARIABLE SCCACHE_COMPILE_UNSET_ARGS)
               corrosion_set_env_vars(${target_name} ${SCCACHE_COMPILE_UNSET_ARGS})
           endif()
       endif()
    endif()

    corrosion_set_cargo_flags(${target_name} "${RUST_CARGO_BUILD_STD}")

    # See [1] for more details, but basically:
    # - we need to explicitly set CXXSTDLIB to avoid using of libstdc++
    # - link with the library explicitly to add search path (-L)
    #
    #   [1]: https://github.com/rust-lang/cc-rs/blob/7666d4f4f36d3bcacce9ab72fc6538fcc0ea1716/src/lib.rs#L762-L775
    corrosion_set_env_vars(${target_name} "CXXSTDLIB=cxx")
    # Even with --offline it is still possible that some commands from build.rs
    # will try to download, force them not to with CARGO_NET_OFFLINE=true
    #
    # Refs: https://github.com/rust-lang/cargo/issues/15099#issuecomment-2732847355
    corrosion_set_env_vars(${target_name} "CARGO_NET_OFFLINE=true")
    if (RUST_PRQLC_VERSION)
        corrosion_set_env_vars(${target_name} "VERGEN_GIT_DESCRIBE=${RUST_PRQLC_VERSION}")
    endif()
    # Build scripts must not depend on the Git repository around the sources: the one of `cranelift-codegen` appends
    # `git rev-parse HEAD` to its version, which is the commit of the submodule, of ClickHouse for a copy of the sources
    # without the `.git` of the submodule, or nothing without Git. With `GIT_DIR` set to something that is not a
    # repository, Git commands in build scripts fail, and the version is the version of the crate.
    corrosion_set_env_vars(${target_name} "GIT_DIR=/dev/null")
    # The build script of `pco` warns on x86-64 when BMI1, BMI2 and AVX2 are not enabled at compile time. Our fork of the
    # crate (`contrib/pcodec`) selects the code for these instruction sets at runtime, so the warning does not apply.
    corrosion_set_env_vars(${target_name} "PCO_DISMISS_BUILD_WARNINGS=1")
    # The build script of `delta_kernel_ffi` runs `cargo metadata` (cbindgen), which finds the vendored sources only through this.
    corrosion_set_env_vars(${target_name} "CARGO_HOME=${CMAKE_BINARY_DIR}/contrib/corrosion-cmake/")
    # Empty, so that `openssl-sys` does not bundle a copy of OpenSSL into the archive:
    # the binary links `OpenSSL::SSL` and `OpenSSL::Crypto`.
    # So `OPENSSL_LIB_DIR` only has to exist; one in the build directory would rebuild `openssl-sys` per build directory.
    corrosion_set_env_vars(${target_name}
        "OPENSSL_LIBS="
        "OPENSSL_STATIC=1"
        "OPENSSL_LIB_DIR=${ClickHouse_SOURCE_DIR}/contrib/openssl-cmake/"
        "OPENSSL_INCLUDE_DIR=${ClickHouse_SOURCE_DIR}/contrib/openssl-cmake/common/include/")
    corrosion_set_env_vars(${target_name} "CARGO_TARGET_DIR=${RUST_BUILD_SCRIPT_TARGET_DIR}")
endfunction()

# Configure a Rust crate target with ClickHouse-specific flags.
function(clickhouse_config_crate_flags target_name)
    clickhouse_config_crate_env(${target_name})
    corrosion_link_libraries(${target_name} cxx)

    # Localize all C-namespace symbols from Rust static libraries so they
    # don't shadow our own implementations (libllvmlibc, glibc-compat).
    # Rust's compiler_builtins exports cbrt, fma, sin, etc. as global symbols;
    # without this, they silently win at link time and bypass our -falign-functions=64
    # and -march flags, causing performance regressions.
    #
    # For workspace crates the .a may land in a parent directory rather than
    # CMAKE_CURRENT_BINARY_DIR.  Set IMPORTED_LOCATION on the target before
    # calling this function if the default path is wrong.
    get_target_property(_rust_lib_path ${target_name} IMPORTED_LOCATION)
    if (NOT _rust_lib_path OR _rust_lib_path MATCHES "NOTFOUND")
        set(_rust_lib_path "${CMAKE_CURRENT_BINARY_DIR}/lib${target_name}.a")
    endif()

    # Skip on Darwin (Mach-O), ppc64le (broken .eh_frame), and dummy builds.
    if (CMAKE_OBJCOPY AND NOT OS_DARWIN
        AND NOT CMAKE_SYSTEM_PROCESSOR STREQUAL "ppc64le"
        AND NOT CMAKE_AR MATCHES "dummy_compiler_linker")
        # Verify the library path looks plausible at configure time.  The file
        # won't exist yet (cargo hasn't run), but the parent directory must exist
        # and the filename must end in .a — otherwise someone forgot to set
        # IMPORTED_LOCATION for a workspace subcrate.
        get_filename_component(_rust_lib_dir "${_rust_lib_path}" DIRECTORY)
        if (NOT IS_DIRECTORY "${_rust_lib_dir}")
            message(FATAL_ERROR
                "localize_rust_c_symbols: output directory '${_rust_lib_dir}' for "
                "target '${target_name}' does not exist.  If this is a workspace "
                "subcrate, set IMPORTED_LOCATION on the target before calling "
                "clickhouse_config_crate_flags().  Expected library: ${_rust_lib_path}")
        endif()

        # Reference libraries that define the C symbols Rust bundles.  The script
        # localizes exactly the symbols defined by both these libraries and the
        # Rust archive, so the binary's own copies win at link time.
        #
        # libllvmlibc (our optimized libm, AMD64/AARCH64 only) and clang_rt_builtins
        # (compiler-rt, every ELF target) are contrib targets, defined before any
        # caller of this function.
        set(_localize_ref_libs "")
        set(_localize_ref_deps "")
        foreach (_ref_target libllvmlibc aor clang_rt_builtins)
            if (TARGET ${_ref_target})
                list(APPEND _localize_ref_libs "$<TARGET_FILE:${_ref_target}>")
                list(APPEND _localize_ref_deps ${_ref_target})
            endif()
        endforeach()

        # Platform math provider: the library supplying the libm functions
        # libllvmlibc lacks (round, copysign, the ceil/rint/trunc IFUNCs, ...) and
        # the only such provider on arches without libllvmlibc.
        if (USE_MUSL)
            # musl has no separate libm: the math lives in libc, and libc is the
            # in-tree `musl` target built from sources (contrib/musl-cmake) — the
            # -static link uses it instead of a sysroot libc.a / -lc (see
            # cmake/musl.cmake and cmake/linux/default_libs.cmake).  Probing the
            # toolchain with -print-file-name would find a glibc library or
            # nothing, so use the built archive itself as the reference and add a
            # build dependency on it.
            list(APPEND _localize_ref_libs "$<TARGET_FILE:musl>")
            list(APPEND _localize_ref_deps musl)
        else()
            # Glibc keeps the math in libm (dynamic, -lm).  It is a prebuilt
            # sysroot/toolchain file, so no build dependency is needed.
            #
            # Resolve it once with the same constraints the toolchain compiles
            # with (--target/--sysroot/--gcc-toolchain/--no-default-config);
            # otherwise -print-file-name can return a host multiarch library.
            # Reject any result outside the sysroot/toolchain tree, or one
            # defining no symbols (an empty stub): a wrong or empty reference
            # would leave Rust's libm exports global and shadow the platform's.
            if (NOT DEFINED CACHE{CH_RUST_LOCALIZE_MATHLIB})
                set(_math_probe_flags "")
                set(_math_roots "")
                if (CMAKE_C_COMPILER_TARGET)
                    list(APPEND _math_probe_flags "--target=${CMAKE_C_COMPILER_TARGET}")
                endif()
                if (CMAKE_SYSROOT)
                    list(APPEND _math_probe_flags "--sysroot=${CMAKE_SYSROOT}")
                    list(APPEND _math_roots "${CMAKE_SYSROOT}")
                endif()
                if (TOOLCHAIN_PATH)
                    list(APPEND _math_probe_flags "--gcc-toolchain=${TOOLCHAIN_PATH}" "--no-default-config")
                    list(APPEND _math_roots "${TOOLCHAIN_PATH}")
                endif()

                set(_found_math "")
                foreach (_math_name libm.so.6 libm.a libm.so)
                    execute_process(
                        COMMAND "${CMAKE_C_COMPILER}" ${_math_probe_flags} "-print-file-name=${_math_name}"
                        OUTPUT_VARIABLE _math_out OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
                    if (NOT _math_out OR NOT EXISTS "${_math_out}")
                        continue()
                    endif()
                    # Must live inside the sysroot/toolchain tree (skipped only for a
                    # sysroot-less native build, where the host library is correct).
                    if (_math_roots)
                        set(_in_tree FALSE)
                        get_filename_component(_math_real "${_math_out}" REALPATH)
                        foreach (_root ${_math_roots})
                            get_filename_component(_root_real "${_root}" REALPATH)
                            string(FIND "${_math_real}" "${_root_real}/" _math_pos)
                            if (_math_pos EQUAL 0)
                                set(_in_tree TRUE)
                                break()
                            endif()
                        endforeach()
                        if (NOT _in_tree)
                            continue()
                        endif()
                    endif()
                    # Must define symbols (static archive: nm; shared object: nm -D);
                    # an empty stub is unusable.
                    execute_process(COMMAND "${NM_PATH}" "${_math_out}" OUTPUT_VARIABLE _nm_a ERROR_QUIET)
                    execute_process(COMMAND "${NM_PATH}" -D "${_math_out}" OUTPUT_VARIABLE _nm_d ERROR_QUIET)
                    if (NOT "${_nm_a}${_nm_d}" MATCHES "[0-9a-f] [TDBCWVi] ")
                        continue()
                    endif()
                    set(_found_math "${_math_out}")
                    break()
                endforeach()
                set(CH_RUST_LOCALIZE_MATHLIB "${_found_math}" CACHE INTERNAL
                    "Platform libm used as a reference for localizing Rust C symbols")
            endif()
            if (CH_RUST_LOCALIZE_MATHLIB)
                list(APPEND _localize_ref_libs "${CH_RUST_LOCALIZE_MATHLIB}")
            endif()
        endif()

        if (_localize_ref_libs)
            # Applied by `clickhouse_postprocess_rust_lib`.
            set_property(TARGET ${target_name} PROPERTY CLICKHOUSE_RUST_LOCALIZE_REFS ${_localize_ref_libs})
            set_property(TARGET ${target_name} PROPERTY CLICKHOUSE_RUST_LOCALIZE_DEPENDS ${_localize_ref_deps})
        else()
            message(STATUS
                "localize_rust_c_symbols: no reference C libraries for this "
                "platform; skipping symbol localization for ${target_name}")
        endif()
    endif()
endfunction()

# Add a member of the Rust workspace: the interface target `<crate>`, which links the one static library of the
# workspace, `_ch_rust_workspace` (imported by `contrib/rust-contrib-workspace` after every member), and enables the
# feature of the root package that re-exports the member.
#
#     clickhouse_add_rust_member(<crate> FEATURE <feature> [BUILD_DEPENDS <target> ...])
#
# BUILD_DEPENDS are targets the cargo run needs to be built first, such as libraries a build script looks for.
function(clickhouse_add_rust_member crate)
    cmake_parse_arguments(ARG "" "FEATURE" "BUILD_DEPENDS" ${ARGN})
    add_library(${crate} INTERFACE)
    target_link_libraries(${crate} INTERFACE _ch_rust_workspace)
    set_property(GLOBAL APPEND PROPERTY CLICKHOUSE_RUST_FEATURES ${ARG_FEATURE})
    set_property(GLOBAL APPEND PROPERTY CLICKHOUSE_RUST_BUILD_DEPENDS ${ARG_BUILD_DEPENDS})
endfunction()

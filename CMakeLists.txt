cmake_minimum_required(VERSION 3.25)

# Some CMakeLists.txt in contrib/ are not being good citizens and change cmake cache variables
# globally. This policy prevents such *cache* variable assignments from altering *normal* variables
# that we've set.
#
# Example: suppose our root CMakeLists.txt assigns a normal variable:
#   set(CMAKE_CXX_STANDARD 23)
# then llvm-project assigns cache variable with the same name:
#   set(CMAKE_CXX_STANDARD 17 CACHE STRING "...")
# The latter assignment doesn't affect the normal variable, so llvm-project effectively uses C++23.
#
# Without this policy, the behavior is nonlocal and brittle: if the cache variable doesn't exists,
# the normal variable is unset; otherwise it's left alone. So the effective value would depend e.g.
# on the order in which contrib/ libraries are traversed.
set (CMAKE_POLICY_DEFAULT_CMP0126 NEW)

project(ClickHouse LANGUAGES C CXX ASM)

# If turned off: e.g. when ENABLE_FOO is ON, but FOO tool was not found, the CMake will continue.
option(FAIL_ON_UNSUPPORTED_OPTIONS_COMBINATION
   "Stop/Fail CMake configuration if some ENABLE_XXX option is defined (either ON or OFF)
   but is not possible to satisfy" ON)

# This allows to compile some code conditionally in the private build while having byte-identical source files.
set (CLICKHOUSE_CLOUD 0)

if(FAIL_ON_UNSUPPORTED_OPTIONS_COMBINATION)
    set(RECONFIGURE_MESSAGE_LEVEL FATAL_ERROR)
else()
    set(RECONFIGURE_MESSAGE_LEVEL WARNING)
endif()

include (cmake/arch.cmake)
include (cmake/target.cmake)
include (cmake/tools.cmake)

if (NOT CMAKE_BUILD_TYPE OR CMAKE_BUILD_TYPE STREQUAL "None")
    set (CMAKE_BUILD_TYPE "RelWithDebInfo")
    message (STATUS "CMAKE_BUILD_TYPE is not set, set to default = ${CMAKE_BUILD_TYPE}")
endif ()
message (STATUS "CMAKE_BUILD_TYPE: ${CMAKE_BUILD_TYPE}")

string (TOUPPER ${CMAKE_BUILD_TYPE} CMAKE_BUILD_TYPE_UC)

# Reproducible builds.
if (CMAKE_BUILD_TYPE_UC STREQUAL "DEBUG")
    set (ENABLE_BUILD_PATH_MAPPING_DEFAULT OFF)
else ()
    set (ENABLE_BUILD_PATH_MAPPING_DEFAULT ON)
endif ()

option (ENABLE_BUILD_PATH_MAPPING "Enable remapping of file source paths in debug info, predefined preprocessor macros, and __builtin_FILE(). It's used to generate reproducible builds. See https://reproducible-builds.org/docs/build-path" ${ENABLE_BUILD_PATH_MAPPING_DEFAULT})

include (cmake/ccache.cmake)
include (cmake/clang_tidy.cmake)
include (cmake/git.cmake)
include (cmake/utils.cmake)

# Ignore export() since we don't use it,
# but it gets broken with global targets via link_libraries()
macro (export)
endmacro ()

# Write compile_commands.json, unless it is disabled with -DCMAKE_EXPORT_COMPILE_COMMANDS=OFF to generate faster.
# CMake always defines the variable in the cache, empty if it is not given.
if ("${CMAKE_EXPORT_COMPILE_COMMANDS}" STREQUAL "")
    set(CMAKE_EXPORT_COMPILE_COMMANDS 1)
endif()
set(CMAKE_LINK_DEPENDS_NO_SHARED 1) # Do not relink all depended targets on .so

# Enable the ability to organize targets into hierarchies of "folders" for capable GUI-based IDEs.
# For more info see https://cmake.org/cmake/help/latest/prop_gbl/USE_FOLDERS.html
set_property(GLOBAL PROPERTY USE_FOLDERS ON)

# Check that submodules are present
if (NOT EXISTS "${ClickHouse_SOURCE_DIR}/contrib/sysroot/README.md")
    message (FATAL_ERROR "Submodules are not initialized. Run\n\tgit submodule update --init")
endif ()

option(ENABLE_CHECK_HEAVY_BUILDS "Don't allow C++ translation units to compile too long or to take too much memory while compiling." OFF)
# The compiler launchers as a program instead of scripts (sets COMPILER_LAUNCHER_DIR).
include (cmake/compiler_launcher.cmake)
if (ENABLE_CHECK_HEAVY_BUILDS)
    enable_heavy_build_check_if_needed()
endif ()

list(REVERSE CMAKE_FIND_LIBRARY_SUFFIXES)

option (ENABLE_FUZZING "Fuzzy testing using libfuzzer" OFF)
option (ENABLE_BUZZHOUSE "Enable BuzzHouse fuzzer on the client" OFF)
option (ENABLE_FUZZER_TEST "Build testing fuzzers in order to test libFuzzer functionality" OFF)
option (FUZZERS_SINGLE_BINARY "Link the libFuzzer targets into one binary, programs/clickhouse-fuzzers, which runs the target named by its argv[0]" OFF)

if (ENABLE_FUZZING)
    message (STATUS "Fuzzing instrumentation enabled")
    set (FUZZER "libfuzzer")
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -nostdlib++")
    set (ENABLE_EXAMPLES 0)
    set (ENABLE_UTILS 0)
    set (ENABLE_THINLTO 0)
    set (ENABLE_TCMALLOC 0)
    set (ENABLE_JEMALLOC 0)
    set (ENABLE_CHECK_HEAVY_BUILDS 1)
    set (GLIBC_COMPATIBILITY OFF)
    set (ENABLE_BENCHMARKS 0)
    set (ENABLE_CLICKHOUSE_KEEPER 0)

    # For codegen_select_fuzzer
    set (ENABLE_PROTOBUF 1)
endif()

if (ENABLE_BUZZHOUSE)
    set (ENABLE_PROTOBUF 1)
endif()

option (ENABLE_XRAY "Enable LLVM XRay" ON)

if (NOT ENABLE_XRAY)
    message (STATUS "Not using LLVM XRay because it's disabled")
    set (ENABLE_XRAY 0)
endif()

if (NOT ((ARCH_AMD64 OR ARCH_AARCH64) AND OS_LINUX) OR SANITIZE)
    message (STATUS "Not using LLVM XRay, only Linux on amd64 and aarch64 is supported without sanitizers")
    set (ENABLE_XRAY 0)
endif()

# Global libraries
# See:
# - default_libs.cmake
# - sanitize.cmake
add_library(global-libs INTERFACE)

include (cmake/sanitize.cmake)
include (cmake/profile_optimization.cmake)

option(ENABLE_COLORED_BUILD "Enable colors in compiler output" ON)

set (CMAKE_COLOR_MAKEFILE ${ENABLE_COLORED_BUILD}) # works only for the makefile generator

if (ENABLE_COLORED_BUILD AND CMAKE_GENERATOR STREQUAL "Ninja")
    # Turn on colored output. https://github.com/ninja-build/ninja/wiki/FAQ
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fdiagnostics-color=always")
    set (CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fdiagnostics-color=always")
    # ... such manually setting of flags can be removed once CMake supports a variable to
    # activate colors in *all* build systems: https://gitlab.kitware.com/cmake/cmake/-/issues/15502
    # --> available since CMake 3.24: https://stackoverflow.com/a/73349744
endif ()

include (cmake/add_warning.cmake)

# Has to precede block_build_time_checks.cmake. `enable_language(CUDA)` runs CMake's own
# compiler test through `try_compile`, and `FindCUDAToolkit` reaches `find_package(Threads)`,
# which probes with `check_c_source_compiles`. Both are blocked below, so CUDA gets enabled
# here for the same reason `project()` enables C/CXX/ASM before the guard is installed.
include (cmake/cuda.cmake)

# Block build-time CMake probes (check_*, try_compile, try_run) project-wide. Compiler and
# toolchain are fixed (see cmake/tools.cmake), so feature detection is unnecessary - any
# version-dependent behaviour must be gated on CMAKE_CXX_COMPILER_VERSION explicitly.
include (cmake/block_build_time_checks.cmake)

option(ENABLE_TESTS "Provide unit_tests_dbms target with Google.Test unit tests" ON)
option(ENABLE_EXAMPLES "Build all example programs in 'examples' subdirectories" OFF)
option(ENABLE_BENCHMARKS "Build all benchmark programs in 'benchmarks' subdirectories" OFF)

if (OS_LINUX AND (ARCH_AMD64 OR ARCH_AARCH64) AND NOT USE_MUSL)
    # Only for Linux, x86_64 or aarch64.
    option(GLIBC_COMPATIBILITY "Enable compatibility with older glibc libraries." ON)
elseif(GLIBC_COMPATIBILITY)
    message (${RECONFIGURE_MESSAGE_LEVEL} "Glibc compatibility cannot be enabled in current configuration")
endif ()

if (OS_LINUX)
    # We should not export dynamic symbols, because:
    # - The main clickhouse binary does not use dlopen,
    #   and whatever is poisoning it by LD_PRELOAD should not link to our symbols.
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--no-export-dynamic -Wl,--gc-sections")

    if (LINKER_IS_LLD)
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--fatal-warnings")
    endif ()

    if (LINKER_IS_LLD AND NOT SANITIZE AND NOT SANITIZE_COVERAGE AND NOT WITH_COVERAGE)
        # Fold identical code and data sections to reduce binary size.
        # `all` also folds the functions whose address is taken (`safe` keeps them distinct, as C and C++ require).
        # This only matters for code that compares the addresses of two different functions with identical bodies.
        # zlib-ng did so (`zfree == zcfree`, and gRPC's `zfree_gpr` is folded with `zcfree`), which corrupted the heap
        # in gRPC compression; the implementation of zlib in `src/IO/Deflate` never compares the allocation callbacks.
        # Most of what `all` adds are instances of one template whose address is stored and called, never compared
        # (`IAggregateFunctionHelper<T>::addFree`, the type-erased thunks of `std::function`), and the whole Rust
        # library, whose address-significance table is lost when its symbols are stripped. Data is not affected:
        # the table produced by `-faddrsig` still keeps the data with a significant address (type tags) unique.
        # The cost is in diagnostics: a stack trace or a profile attributes a folded function to one of its copies.
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--icf=all")
    endif ()

    # In Release builds, strip residual debug sections that may come from contrib
    # libraries or Rust crates compiled with debug info by their own build systems.
    option (STRIP_DEBUG_SYMBOLS_AT_LINK "Strip debug symbols at link time, without changing the compile commands" OFF)
    if ((CMAKE_BUILD_TYPE_UC STREQUAL "RELEASE" AND NOT SPLIT_DEBUG_SYMBOLS) OR STRIP_DEBUG_SYMBOLS_AT_LINK)
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--strip-debug")
    endif ()
endif ()

if (OS_DARWIN)
    # Same reasoning as `--no-export-dynamic` on Linux: the main clickhouse binary does not
    # use dlopen, so it does not need to export any dynamic symbols. By default the Mach-O
    # linker puts every global symbol into the export trie (hundreds of thousands of them for
    # clickhouse), which dyld walks for weak-symbol coalescing on every launch, adding ~0.15s
    # of startup latency. An empty `-exported_symbols_list` suppresses the export trie while
    # keeping the LC_SYMTAB used for backtraces intact. We use it instead of the simpler
    # `-no_exported_symbols` because the latter is not understood by the cctools `ld` used for
    # cross-compilation in CI, while `-exported_symbols_list` is supported by both it and lld.
    #
    # Skip this for sanitizer builds: on Darwin we rely on Apple's bundled sanitizer runtime,
    # which resolves hooks such as `__asan_default_options` / `__lsan_default_suppressions`
    # (see base/base/sanitizer_options.h) by symbol name via dyld weak-symbol coalescing.
    # Hiding the executable's exports would silently drop those options. Sanitizer builds are
    # for testing and do not need the startup optimization anyway.
    if (NOT SANITIZE)
        set (EMPTY_EXPORTED_SYMBOLS_LIST "${CMAKE_BINARY_DIR}/empty_exported_symbols.txt")
        file (WRITE "${EMPTY_EXPORTED_SYMBOLS_LIST}" "")
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-exported_symbols_list,${EMPTY_EXPORTED_SYMBOLS_LIST}")
    endif ()

    # Remove unreachable functions/data (Darwin equivalent of --gc-sections).
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-dead_strip")

    # Emit chained fixups (`LC_DYLD_CHAINED_FIXUPS`) instead of classic dyld rebase/bind opcodes.
    # The clickhouse binary has about 1.4 million fixups; with opcodes dyld applies all of them
    # at launch, touching every data page, while chained fixups are applied lazily as pages are
    # first touched, which makes startup faster.
    # Chained fixups need macOS 11, which is already the minimum for arm64, so this is not
    # enabled for x86_64, where the deployment target is 10.15.
    # Both lld and the cctools `ld` used for cross-compilation in CI understand the flag.
    if (ARCH_AARCH64)
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-fixup_chains")
    endif ()

    # The `-all_load` flag forces loading of all symbols from all libraries,
    # and leads to multiply-defined symbols. This flag allows force loading
    # from a _specific_ library, which is what we need.
    set(WHOLE_ARCHIVE -force_load)
    # The `-noall_load` flag is the default and now obsolete.
    set(NO_WHOLE_ARCHIVE "-undefined,error") # Effectively, a no-op. Here to avoid empty "-Wl, " sequence to be generated in the command line.
else ()
    set(WHOLE_ARCHIVE --whole-archive)
    set(NO_WHOLE_ARCHIVE --no-whole-archive)
endif ()

if (NOT (SANITIZE_COVERAGE OR WITH_COVERAGE)
    AND (CMAKE_BUILD_TYPE_UC STREQUAL "RELEASE"
        OR CMAKE_BUILD_TYPE_UC STREQUAL "RELWITHDEBINFO"
        OR CMAKE_BUILD_TYPE_UC STREQUAL "MINSIZEREL"))
    set (OMIT_HEAVY_DEBUG_SYMBOLS_DEFAULT ON)
else()
    set (OMIT_HEAVY_DEBUG_SYMBOLS_DEFAULT OFF)
endif()
# Provides faster linking and lower binary size.
# Tradeoff is the inability to debug some source files with e.g. gdb
# (empty stack frames and no local variables).
# It has no effect in builds without debug info (Release, MinSizeRel, DISABLE_ALL_DEBUG_SYMBOLS).
option(OMIT_HEAVY_DEBUG_SYMBOLS
    "Do not generate debugger info for heavy modules (ClickHouse functions and dictionaries, some contrib)"
    ${OMIT_HEAVY_DEBUG_SYMBOLS_DEFAULT})

# The option works by putting `-g1` on those modules, which is a *reduction* only when the build
# has fuller debug info to begin with. Where there is none it is an increase, so it is off there.
if (DISABLE_ALL_DEBUG_SYMBOLS OR OS_WINDOWS)
    set (OMIT_HEAVY_DEBUG_SYMBOLS OFF)
endif ()

option(BUILD_STANDALONE_KEEPER "Deprecated: build keeper as a separate binary instead of a symlink to clickhouse" OFF)
if (BUILD_STANDALONE_KEEPER)
    message (WARNING "BUILD_STANDALONE_KEEPER is deprecated and will be removed: `clickhouse-keeper` is a symlink to the `clickhouse` binary, "
        "which runs Keeper in the same way, and a separate binary costs another full ThinLTO link in every build.")
endif ()

# Create BuildID when using lld. For other linkers it is created by default.
if (LINKER_IS_LLD AND NOT OS_DARWIN)
    # SHA1 is not cryptographically secure but it is the best what lld is offering.
    # ld64.lld (MachO linker) does not support --build-id.
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--build-id=sha1")
endif ()

# Add a section with the hash of the compiled machine code for integrity checks. Only for official builds.
if (CLICKHOUSE_OFFICIAL_BUILD AND OS_LINUX AND (ARCH_AMD64 OR ARCH_AARCH64) AND NOT ENABLE_CLANG_TIDY)
    message(STATUS "Official build: A checksum hash will be added to the clickhouse executable")
    set (USE_BINARY_HASH 1 CACHE STRING "Calculate binary hash and store it in the separate section")
else ()
    message(STATUS "No official build: A checksum hash will not be added to the clickhouse executable")
endif ()

# Optionally split binaries and debug symbols.
option(DISABLE_ALL_DEBUG_SYMBOLS "Disable debug symbols, independently of which build type is used" OFF)
option(SPLIT_DEBUG_SYMBOLS "Split binaries and debug symbols" OFF)
set(SYMBOL_SECTIONS "symtab" CACHE STRING "Symbol table format retained in packaged binaries")
set_property(CACHE SYMBOL_SECTIONS PROPERTY STRINGS symtab gnu_debugdata compact both)

set(SYMBOL_SECTIONS_VALID_VALUES symtab gnu_debugdata compact both)
if (NOT SYMBOL_SECTIONS IN_LIST SYMBOL_SECTIONS_VALID_VALUES)
    message(FATAL_ERROR "Unsupported SYMBOL_SECTIONS value '${SYMBOL_SECTIONS}'. Valid values: ${SYMBOL_SECTIONS_VALID_VALUES}")
endif()

# The sections added to the stripped binary in place of `.symtab`.
set(ADD_COMPACT_SYMBOLS_SECTION OFF)
set(ADD_GNU_DEBUGDATA_SECTION OFF)
if (SYMBOL_SECTIONS STREQUAL "compact" OR SYMBOL_SECTIONS STREQUAL "both")
    set(ADD_COMPACT_SYMBOLS_SECTION ON)
endif()
if (SYMBOL_SECTIONS STREQUAL "gnu_debugdata" OR SYMBOL_SECTIONS STREQUAL "both")
    set(ADD_GNU_DEBUGDATA_SECTION ON)
endif()

if (ADD_COMPACT_SYMBOLS_SECTION AND NOT SPLIT_DEBUG_SYMBOLS)
    message(FATAL_ERROR "SYMBOL_SECTIONS=${SYMBOL_SECTIONS} requires SPLIT_DEBUG_SYMBOLS=ON")
endif()

if (ADD_GNU_DEBUGDATA_SECTION)
    # `.gnu_debugdata` is an ELF section, and `SymbolIndex` reads it only on ELF targets.
    if (NOT (OS_LINUX OR OS_FREEBSD))
        message(FATAL_ERROR "SYMBOL_SECTIONS=${SYMBOL_SECTIONS} is supported only for ELF targets (Linux, FreeBSD)")
    endif()

    if (NOT SPLIT_DEBUG_SYMBOLS)
        message(FATAL_ERROR "SYMBOL_SECTIONS=${SYMBOL_SECTIONS} requires SPLIT_DEBUG_SYMBOLS=ON")
    endif()

    ch_find_program(XZ_PATH NAMES "xz")
    if (XZ_PATH)
        message(STATUS "Using xz: ${XZ_PATH}")
    else()
        message(FATAL_ERROR "Cannot find xz required by SYMBOL_SECTIONS=${SYMBOL_SECTIONS}")
    endif()
endif()

if (SPLIT_DEBUG_SYMBOLS)
    message(STATUS "Will split binaries and debug symbols")
    set(SPLIT_DEBUG_SYMBOLS_DIR "stripped" CACHE STRING "A separate directory for stripped information")
endif()

option(BUILD_STRIPPED_BINARY "Build stripped binary (clickhouse-stripped)" OFF)

include(cmake/cpu_features.cmake)


# Query Profiler doesn't work on MacOS for several reasons
# - PHDR cache is not available
# - We use native functionality to get stacktraces which is not async signal safe
# and thus we don't need to generate asynchronous unwind tables
if (NOT OS_DARWIN)
    # Asynchronous unwind tables are needed for Query Profiler.
    # They are already by default on some platforms but possibly not on all platforms.
    # Enable it explicitly.
    set (COMPILER_FLAGS "${COMPILER_FLAGS} -fasynchronous-unwind-tables")
endif()

if (ENABLE_BUILD_PATH_MAPPING)
    # Fix DW_AT_comp_dir to "." regardless of the build directory location, then strip the source
    # directory prefix from all file paths (trailing slash ensures the separator is stripped too,
    # leaving bare relative paths like "src/Foo.cpp" that the symbolizer resolves to "./src/Foo.cpp").
    # Then strip the build directory prefix (later maps take precedence), so that files generated in the build directory
    # have the same paths wherever it is, such as "src/Common/config_version.cpp".
    set (COMPILER_FLAGS "${COMPILER_FLAGS} -fdebug-compilation-dir=. -ffile-prefix-map=${PROJECT_SOURCE_DIR}/= -ffile-prefix-map=${CMAKE_BINARY_DIR}/=")
    set (CMAKE_ASM_FLAGS "${CMAKE_ASM_FLAGS} -fdebug-compilation-dir=. -ffile-prefix-map=${PROJECT_SOURCE_DIR}/= -ffile-prefix-map=${CMAKE_BINARY_DIR}/=")

    # `-ffile-prefix-map` does not apply to the paths of the source file and of the headers that Clang writes into the
    # module, which go into the hashes of ThinLTO, so the compiler gets them relative to the build directory, the paths in
    # the source directory through the link `.clickhouse-source` (see the script): the same wherever the build directory is.
    file (REMOVE "${CMAKE_BINARY_DIR}/.clickhouse-source")
    file (CREATE_LINK "${PROJECT_SOURCE_DIR}" "${CMAKE_BINARY_DIR}/.clickhouse-source" SYMBOLIC)
    if (COMPILER_LAUNCHER_DIR)
        set (RELATIVE_SOURCE_PATH_LAUNCHER "${COMPILER_LAUNCHER_DIR}/relative_source_path")
    else ()
        set (RELATIVE_SOURCE_PATH_LAUNCHER "${PROJECT_SOURCE_DIR}/cmake/relative_source_path.sh")
    endif ()
    if (NOT USING_DUMMY_LAUNCHERS AND NOT CMAKE_CXX_COMPILER_LAUNCHER MATCHES "/relative_source_path(\\.sh)?(;|$)")
        set (CMAKE_CXX_COMPILER_LAUNCHER "${RELATIVE_SOURCE_PATH_LAUNCHER}" ${CMAKE_CXX_COMPILER_LAUNCHER})
        set (CMAKE_C_COMPILER_LAUNCHER "${RELATIVE_SOURCE_PATH_LAUNCHER}" ${CMAKE_C_COMPILER_LAUNCHER})
        # The heavy build check (ENABLE_CHECK_HEAVY_BUILDS, on in CI) is already on and restores the launcher it saved
        # when it is switched off for the contrib libraries (`disable_heavy_build_check_if_needed`).
        if (USING_HEAVY_BUILD_CHECK_LAUNCHER)
            set (HEAVY_BUILD_CHECK_ORIGINAL_CMAKE_CXX_COMPILER_LAUNCHER "${RELATIVE_SOURCE_PATH_LAUNCHER}" ${HEAVY_BUILD_CHECK_ORIGINAL_CMAKE_CXX_COMPILER_LAUNCHER})
        endif ()
    endif ()
endif ()

option (ENABLE_BUILD_PROFILING "Enable profiling of build time" OFF)
if (ENABLE_BUILD_PROFILING)
    set (COMPILER_FLAGS "${COMPILER_FLAGS} -ftime-trace")

    # lld's MinGW driver does not implement `--time-trace` (only the ELF driver does),
    # so the Windows link would fail with "unknown argument".
    if (LINKER_IS_LLD AND NOT OS_WINDOWS)
        set (LINK_TIME_TRACE_GRANULARITY 50000 CACHE STRING "Minimum duration in microseconds of an event recorded in the linker time trace (lld --time-trace-granularity)")
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--time-trace -Wl,--time-trace-granularity=${LINK_TIME_TRACE_GRANULARITY}")
        set (CMAKE_MODULE_LINKER_FLAGS "${CMAKE_MODULE_LINKER_FLAGS} -Wl,--time-trace -Wl,--time-trace-granularity=${LINK_TIME_TRACE_GRANULARITY}")
    endif ()
endif ()

set (CMAKE_CXX_STANDARD 23)
set (CMAKE_CXX_EXTENSIONS OFF)
set (CMAKE_CXX_STANDARD_REQUIRED ON)

set (CMAKE_C_STANDARD 11)
set (CMAKE_C_EXTENSIONS ON) # required by most contribs written in C
set (CMAKE_C_STANDARD_REQUIRED ON)

# Align functions and loops to reduce performance sensitivity to code layout changes,
# providing more stable benchmarks.
# -falign-loops applies only to non-LTO builds; ThinLTO builds pass the loop alignment to the linker below.
# Sanitizer builds are not benchmarked, and the padding counts against the 2 GiB reach of x86-64 code.
if (NOT SANITIZE)
    set(COMPILER_FLAGS "${COMPILER_FLAGS} -falign-functions=64 -falign-loops=32")
endif ()

# Put each function and data item into its own section so that the linker can
# remove unused ones (--gc-sections / -dead_strip) and fold identical ones (--icf).
if (NOT SANITIZE_COVERAGE AND (NOT WITH_COVERAGE OR FUZZER))
    # Individual fuzzer targets intentionally link a minimal subset of ClickHouse. Keep
    # section GC in coverage builds so unreachable code from an extracted object cannot
    # retain references to unrelated server libraries.
    set(COMPILER_FLAGS "${COMPILER_FLAGS} -ffunction-sections -fdata-sections")
    # -faddrsig emits an address-significance table that lets lld's ICF
    # distinguish address-taken symbols from non-address-taken ones.
    # With `--icf=all` it decides which data sections may be folded (code is folded regardless).
    # Only useful on Linux where we use lld; Darwin's ld64 does not consume these sections.
    if (OS_LINUX)
        set(COMPILER_FLAGS "${COMPILER_FLAGS} -faddrsig")
    endif ()
endif()

# The global variables that are written only during startup are placed next to each other and become read-only
# when the startup is finished (see `programs/ro_after_init_variables.txt` and `src/Common/ReadOnlyAfterInit.h`).
# The list of the variables is a symbol ordering file, which relies on `lld`. The sanitizers add their own data
# to global variables.
option (ENABLE_READ_ONLY_AFTER_INIT "Place the global variables that are written only during startup next to each other, so that the server can make them read-only" ON)
if (NOT (OS_LINUX AND (ARCH_AMD64 OR ARCH_AARCH64) AND LINKER_IS_LLD AND NOT SANITIZE AND NOT SANITIZE_COVERAGE AND NOT WITH_COVERAGE))
    set (ENABLE_READ_ONLY_AFTER_INIT OFF)
endif ()
if (ENABLE_READ_ONLY_AFTER_INIT)
    if (ARCH_AARCH64)
        # For AArch64, the compiler merges the global variables of a translation unit into one section at `-O3`,
        # and the linker places a section as a whole: a listed variable would bring its neighbours with it.
        set (COMPILER_FLAGS "${COMPILER_FLAGS} -mno-global-merge")
    endif ()
endif ()

if (ARCH_AMD64 AND NOT SANITIZE)
    # align branches within a 32-Byte boundary to avoid the potential performance loss when code layout change,
    # which makes benchmark results more stable.
    set(BRANCHES_WITHIN_32B_BOUNDARIES "-mbranches-within-32B-boundaries")
    set(COMPILER_FLAGS "${COMPILER_FLAGS} ${BRANCHES_WITHIN_32B_BOUNDARIES}")
endif()

if (OS_LINUX AND ARCH_AARCH64 AND NOT SANITIZE)
    # Sign return addresses, so that overwriting one on the stack cannot redirect control flow.
    # `paciasp` and `autiasp` are no-ops on cores without `FEAT_PAuth` (before ARMv8.3), so the
    # binary still runs there. Code must not be compiled for ARMv8.3 or later (by `-march` or a
    # `target` attribute), because then the compiler emits `retaa`, which raises SIGILL on those
    # cores; the compatibility check guards against it.
    # Sanitizer builds are excluded, because the sanitizer runtimes do not strip the signature
    # when they unwind, so their reports would show garbage frames.
    #
    # With `ENABLE_BTI`, indirect branches may also land only on BTI landing pads (also hint instructions).
    # The linker enables BTI for the executable only if every linked object carries the BTI property and
    # silently drops it otherwise, so it reports the objects that lack it (an error with `--fatal-warnings`).
    # Supported with musl, whose startup objects and assembly in our fork carry the property, and with glibc
    # with `GLIBC_COMPATIBILITY`, which replaces the startup objects of the sysroot that lack it (see
    # base/glibc-compatibility/crt/aarch64/crt1.c).
    if (USE_MUSL OR GLIBC_COMPATIBILITY)
        set (ENABLE_BTI_DEFAULT ON)
    else ()
        set (ENABLE_BTI_DEFAULT OFF)
    endif ()
    option (ENABLE_BTI "Add branch target identification (BTI) to the return address signing on AArch64 Linux" ${ENABLE_BTI_DEFAULT})
    if (ENABLE_BTI)
        if (NOT (USE_MUSL OR GLIBC_COMPATIBILITY))
            message (FATAL_ERROR "ENABLE_BTI requires musl or GLIBC_COMPATIBILITY")
        endif ()
        set (USE_BTI 1)
        set (COMPILER_FLAGS "${COMPILER_FLAGS} -mbranch-protection=standard")
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-z,bti-report=warning")
    else ()
        set (COMPILER_FLAGS "${COMPILER_FLAGS} -mbranch-protection=pac-ret")
    endif ()
elseif (ENABLE_BTI)
    message (FATAL_ERROR "ENABLE_BTI requires AArch64 Linux without sanitizers")
endif()

# Puts a canary between the locals and the return address and checks it before returning, so that an
# overflow of a local buffer aborts instead of returning to an address the attacker wrote. 'strong'
# instruments only the functions that can be overflowed - a local array, an address-taken local, an
# alloca - which keeps the cost low enough to always enable.
# It goes into COMPILER_FLAGS rather than CMAKE_C_FLAGS/CMAKE_CXX_FLAGS so that it is in place before
# cmake/linux/default_libs.cmake adds libc++, libc++abi, libunwind, base/glibc-compatibility and
# base/harmful: a subdirectory sees the flags as they were when it was added.
# Three things stay out. contrib/compiler-rt-cmake resets the inherited flags to an allowlist. On x86-64
# the memcpy/memmove/memset entry points of contrib/libllvmlibc-cmake carry an explicit
# no_stack_protector so that their CPU dispatch stays a plain tail call. And `clickhouse_fuzzer` links
# every `src/` library plus the libFuzzer and Address Sanitizer runtimes into one image already just
# under the 2 GiB reach of `R_X86_64_PC32`, which the extra prologues push over; the fuzzers are never
# shipped, and Address Sanitizer reports stack buffer overflows earlier and in more detail than an abort.
# The Rust crates get the same canaries (see contrib/corrosion-cmake).
if (NOT ENABLE_FUZZING)
    set (COMPILER_FLAGS "${COMPILER_FLAGS} -fstack-protector-strong")
    list (APPEND RUSTFLAGS_ADD "-Zstack-protector=strong")
endif()

# Rust wraps integer overflow silently in release builds; panic instead, which the FFI boundaries catch.
list (APPEND RUSTFLAGS_ADD "-C" "overflow-checks=yes")

# Probe every page of a large stack allocation (big frames, `alloca`, VLAs) so that it cannot jump over
# the guard page into another mapping. Only functions with frames larger than a page pay for it.
# Clang ignores it (and `-Werror` turns the warning into an error) on Darwin, SunOS, Windows, WebAssembly and
# LoongArch. Windows does not need it: there the compiler already calls `__chkstk` to probe every page
# of a frame larger than one.
# Note: it's not enabled on RISC-V64 due to bugs in LLVM.
if (NOT OS_DARWIN AND NOT OS_SUNOS AND NOT OS_WINDOWS AND (ARCH_AMD64 OR ARCH_AARCH64 OR ARCH_PPC64LE OR ARCH_S390X))
    set (COMPILER_FLAGS "${COMPILER_FLAGS} -fstack-clash-protection")
endif ()

# LLVM before 24 sinks copies into exception landing pads after register allocation, which can overwrite the
# exception pointer, so `_Unwind_Resume` crashes (https://github.com/llvm/llvm-project/issues/224802).
if (CMAKE_CXX_COMPILER_VERSION VERSION_LESS 24)
    set (COMPILER_FLAGS "${COMPILER_FLAGS} -mllvm -disable-postra-machine-sink")
endif ()

# Trap when a value-returning C++ function reaches its end without a `return`. Not in sanitizer and fuzzer builds (the
# UBSan ones report it), nor with Emscripten, which links its UBSan runtime for any UBSan check.
if (NOT SANITIZE AND NOT ENABLE_FUZZING AND NOT OS_WASM)
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsanitize=return -fsanitize-trap=return")
endif ()

# Disable floating-point expression contraction in order to get consistent floating point calculation results across platforms
set (COMPILER_FLAGS "${COMPILER_FLAGS} -ffp-contract=off")

# Treat only a trailing `[]` member as a flexible array, so that the bounds of every other array are known to
# `-Warray-bounds` and `__builtin_object_size`. Not with Undefined Behavior Sanitizer: its `array-bounds` check would
# then reject the over-allocated `[0]` members of `uniqUpTo` and `histogram` states. Not on macOS: its SDK enables
# `_FORTIFY_SOURCE=2` for C, and the checked `strcpy` would then reject the over-allocated `char name[1]` of
# jemalloc's `prof_log.c`.
if (NOT OS_DARWIN AND NOT (SANITIZE STREQUAL "undefined" OR SANITIZE STREQUAL "address,undefined"))
    set (COMPILER_FLAGS "${COMPILER_FLAGS} -fstrict-flex-arrays=3")
endif ()

# Clang turns a call to `sincos` into the `llvm.sincos` intrinsic, and for a musl target LLVM lowers that intrinsic
# to separate `sin` and `cos` calls again (it assumes `sincos` only in glibc, Fuchsia and Android). Our musl links
# llvm-libc's `sincos`, which shares one argument reduction between the two, so keep the call as it is written.
#
# Under sanitizers compiler-rt intercepts `sincos`; `__real_sincos` is bound to llvm-libc's `sincos` as well
# (see contrib/libllvmlibc-cmake), so the bits match `sin` and `cos` in every build.
if (USE_MUSL)
    set (COMPILER_FLAGS "${COMPILER_FLAGS} -fno-builtin-sincos")
endif ()

# Do not maintain `errno` for math functions (`sqrt`, `log`, `pow`, ...). This changes no
# computed result - `errno` is the only observable difference and ClickHouse never reads it
# after a libm call - but it lets the compiler emit math instructions directly instead of
# guarding each call with a branch to a libm wrapper, which also unblocks vectorization.
# Clang's default on Linux is `-fmath-errno` (errno-setting), so this is not already implied.
set (COMPILER_FLAGS "${COMPILER_FLAGS} -fno-math-errno")

# `-fno-math-errno` lets the compiler fold, hoist, and eliminate libm calls. That can remove the
# last `src/`-side references to a libm function, leaving its only references in contrib objects
# (e.g. usearch) that are linked after our in-tree `glibc-compatibility` math archive. Since
# an archive member is pulled only to satisfy an already-undefined symbol, the in-tree object is
# never extracted and the reference binds to shared glibc's newer symbol version, which the
# compatibility check rejects (max allowed GLIBC version is 2.4 on amd64, 2.18 on aarch64). Force
# our in-tree `musl` implementations to be pulled from the static archive so they preempt glibc,
# in the same spirit as the explicit `memcpy` interposition in `clickhouse_add_executable` below.
#
# Both the single-precision functions (new glibc version `@GLIBC_2.27`) and the double-precision
# ones (`@GLIBC_2.29`) are pinned. The doubles matter when `ENABLE_LLVM_LIBC_MATH=OFF`: in that
# configuration llvm-libc does not provide them, so `exp`/`log`/`pow`/`exp2`/`log2` are available
# only from the earlier `glibc-compatibility` archive and a later contrib reference can otherwise
# bind to glibc's `@GLIBC_2.29` symbols above the floor. With llvm-libc on they are already pulled
# from it, so the extra `-u` requests are harmless no-ops.
#
# `lgammaf` is pinned for the same reason, but it is never provided by llvm-libc: its only in-tree
# implementation is `base/glibc-compatibility/musl/lgammaf.c`, and its only reference comes from a
# contrib (xgboost), so without the `-u` request nothing pulls the archive member and the reference
# binds to glibc's default version (`@GLIBC_2.23` and newer) above the floor.
if (GLIBC_COMPATIBILITY)
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-u,logf -Wl,-u,powf -Wl,-u,expf -Wl,-u,exp2f -Wl,-u,log2f -Wl,-u,log -Wl,-u,pow -Wl,-u,exp -Wl,-u,exp2 -Wl,-u,log2 -Wl,-u,lgammaf")
endif ()

set (DEBUG_INFO_FLAGS "-g")
if (DISABLE_ALL_DEBUG_SYMBOLS)
    set (DEBUG_INFO_FLAGS "-g0")
elseif (OS_WINDOWS)
    # No debug info in the PE image. A PE image cannot exceed 4 GiB - the field that holds its size
    # is 32 bits - and DWARF for a binary this large runs to several times that on its own; PE also
    # has no equivalent of the `.gnu_debuglink` arrangement the Linux packages use to carry it in a
    # separate file. A crash therefore symbolizes to module and offset rather than to file and line.
    set (DEBUG_INFO_FLAGS "-g0")
elseif (ENABLE_FUZZING)
    # Every fuzzer links its own copy of the debug info, and sanitizer and libFuzzer reports need
    # only the line tables.
    set (DEBUG_INFO_FLAGS "-g1")
endif()

# OMIT_HEAVY_DEBUG_SYMBOLS gives the heavy targets -g1, which comes after the build type's flags. In a build
# without debug info (Release, MinSizeRel, DISABLE_ALL_DEBUG_SYMBOLS) that would add line tables instead.
if (OMIT_HEAVY_DEBUG_SYMBOLS AND (DISABLE_ALL_DEBUG_SYMBOLS
    OR NOT (CMAKE_BUILD_TYPE_UC STREQUAL "RELWITHDEBINFO" OR CMAKE_BUILD_TYPE_UC STREQUAL "DEBUG")))
    set (OMIT_HEAVY_DEBUG_SYMBOLS OFF)
endif ()

if (OS_DARWIN)
    # On Darwin the optimizatiosns to reduce the debug size are off by default. `-fno-standalone-debug` enables them
    set (DEBUG_INFO_FLAGS "${DEBUG_INFO_FLAGS} -fno-standalone-debug")
endif()

# generate ranges for fast "addr2line" search
# Not when there is no debug info to index: `-gdwarf-aranges` is in the `-g` family and puts the
# debug level back to its default, undoing an earlier `-g0`.
if (NOT CMAKE_BUILD_TYPE_UC STREQUAL "RELEASE" AND NOT DEBUG_INFO_FLAGS STREQUAL "-g0")
    # NOTE: that clang has a bug because of it does not emit .debug_aranges
    # with ThinLTO, so custom ld.lld wrapper is shipped in docker images.
    set(DEBUG_INFO_FLAGS "${DEBUG_INFO_FLAGS} -gdwarf-aranges")
endif ()

# Compress DWARF debug sections (`.debug_*`) in object files with -gz=zlib to shrink the build dir
# (debug info dominates it). Compile-only via add_compile_options, so binaries stay uncompressed and
# the symbolizer is unaffected.
#
# The compiler is not probed for zlib. One built with it compresses (the toolchain of CI is:
# `LLVM_ENABLE_ZLIB=FORCE_ON` in ci/jobs/build_toolchain.py). One built without it ignores -gz and
# only warns; that warning is turned off, so the same command line works with both and the object
# files are just larger. The linked binary is the same either way (except for the fuzzers, which
# are also compressed at link time, see below).
option (COMPRESS_DEBUG_SECTIONS "Compress DWARF debug sections in object files with zlib (-gz); a compiler built without zlib ignores it" ON)

if (COMPRESS_DEBUG_SECTIONS)
    # Only C/C++ (and GNU-style ASM handled by clang) understand -gz; scope it away from other languages.
    add_compile_options ($<$<COMPILE_LANGUAGE:C,CXX,ASM>:-gz=zlib> $<$<COMPILE_LANGUAGE:C,CXX,ASM>:-Wno-debug-compression-unavailable>)
endif ()

# Disable omit frame pointer compiler optimization using -fno-omit-frame-pointer
option(DISABLE_OMIT_FRAME_POINTER "Disable omit frame pointer compiler optimization" OFF)

if (DISABLE_OMIT_FRAME_POINTER)
    set (CMAKE_CXX_FLAGS_ADD "${CMAKE_CXX_FLAGS_ADD} -fno-omit-frame-pointer -mno-omit-leaf-frame-pointer")
    set (CMAKE_C_FLAGS_ADD "${CMAKE_C_FLAGS_ADD} -fno-omit-frame-pointer -mno-omit-leaf-frame-pointer")
    set (CMAKE_ASM_FLAGS_ADD "${CMAKE_ASM_FLAGS_ADD} -fno-omit-frame-pointer -mno-omit-leaf-frame-pointer")
    list (APPEND RUSTFLAGS_ADD "-C" "force-frame-pointers=yes")
endif()

# Before you start hating your debugger because it refuses to show variables ('<optimized out>'), try building with -DDEBUG_O_LEVEL="0"
# https://stackoverflow.com/questions/63386189/whats-the-difference-between-a-compilers-o0-option-and-og-option/63386263#63386263
set(DEBUG_O_LEVEL "g" CACHE STRING "The -Ox level used for debug builds")

# x86-64 MSan builds use -O2: their instrumented code must stay within the 2 GiB reach of the small code model.
if (SANITIZE STREQUAL "memory" AND ARCH_AMD64 AND NOT ENABLE_FUZZING)
    set (RELWITHDEBINFO_OPT_LEVEL "-O2")
else ()
    set (RELWITHDEBINFO_OPT_LEVEL "-O3")
endif ()

set (CMAKE_CXX_FLAGS                     "${CMAKE_CXX_FLAGS} ${COMPILER_FLAGS} ${CMAKE_CXX_FLAGS_ADD}")
set (CMAKE_CXX_FLAGS_RELWITHDEBINFO      "${CMAKE_CXX_FLAGS_RELWITHDEBINFO} ${RELWITHDEBINFO_OPT_LEVEL} ${DEBUG_INFO_FLAGS} ${CMAKE_CXX_FLAGS_ADD}")
set (CMAKE_CXX_FLAGS_DEBUG               "${CMAKE_CXX_FLAGS_DEBUG} -O${DEBUG_O_LEVEL} ${DEBUG_INFO_FLAGS} ${CMAKE_CXX_FLAGS_ADD}")

set (CMAKE_C_FLAGS                       "${CMAKE_C_FLAGS} ${COMPILER_FLAGS} ${CMAKE_C_FLAGS_ADD}")
set (CMAKE_C_FLAGS_RELWITHDEBINFO        "${CMAKE_C_FLAGS_RELWITHDEBINFO} ${RELWITHDEBINFO_OPT_LEVEL} ${DEBUG_INFO_FLAGS} ${CMAKE_C_FLAGS_ADD}")
set (CMAKE_C_FLAGS_DEBUG                 "${CMAKE_C_FLAGS_DEBUG} -O${DEBUG_O_LEVEL} ${DEBUG_INFO_FLAGS} ${CMAKE_C_FLAGS_ADD}")

set (CMAKE_ASM_FLAGS                     "${CMAKE_ASM_FLAGS} ${COMPILER_FLAGS} ${CMAKE_ASM_FLAGS_ADD}")
set (CMAKE_ASM_FLAGS_RELWITHDEBINFO      "${CMAKE_ASM_FLAGS_RELWITHDEBINFO} ${RELWITHDEBINFO_OPT_LEVEL} ${DEBUG_INFO_FLAGS} ${CMAKE_ASM_FLAGS_ADD}")
set (CMAKE_ASM_FLAGS_DEBUG               "${CMAKE_ASM_FLAGS_DEBUG} -O${DEBUG_O_LEVEL} ${DEBUG_INFO_FLAGS} ${CMAKE_ASM_FLAGS_ADD}")

if (OS_DARWIN)
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-U,_inside_main")
endif()

# Display absolute paths in error messages. Otherwise KDevelop fails to navigate to correct file and opens a new file instead.
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fdiagnostics-absolute-paths")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fdiagnostics-absolute-paths")

# https://clang.llvm.org/docs/ThinLTO.html
# Applies to clang and linux only.
# Disabled by default; explicitly enabled in CI for release and performance builds.
option(ENABLE_THINLTO "Clang-specific link time optimization" OFF)

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fstrict-vtable-pointers")

# An `unreachable` instruction that remains after optimization is compiled into a trap instead of nothing, so that
# reaching it stops the program instead of running into the code that follows, as with
# https://github.com/llvm/llvm-project/issues/247718. No trap is added after a call to a `noreturn` function.
# Do not remove this after that bug is fixed: our own code reaches `unreachable` too when a place marked unreachable
# (`__builtin_unreachable`, `std::unreachable`) is reached by mistake, for example after a call that was expected not to
# return, and stopping there is better than continuing with wrong results.
# Compile-only: CMAKE_*_FLAGS also reach the link step, where clang warns that `-mllvm` is unused.
# The C/C++ code of Rust crates gets them in contrib/corrosion-cmake.
set (TRAP_UNREACHABLE_FLAGS "-mllvm -trap-unreachable -mllvm -no-trap-after-noreturn")
add_compile_options ("$<$<COMPILE_LANGUAGE:C,CXX>:SHELL:${TRAP_UNREACHABLE_FLAGS}>")

# CFI requires ThinLTO. Validate here, after ENABLE_THINLTO has been resolved by
# the option() call above. sanitize.cmake is included earlier (before the option()
# declaration) so the check must live here where ENABLE_THINLTO is fully defined.
if (ENABLE_CFI AND NOT ENABLE_THINLTO)
    message (FATAL_ERROR "ENABLE_CFI requires ENABLE_THINLTO. "
        "CFI needs -flto=thin and -fwhole-program-vtables which are only applied "
        "when ThinLTO is enabled. Current configuration has ENABLE_THINLTO=${ENABLE_THINLTO}.")
endif ()

if (ENABLE_CFI_DIAGNOSTICS AND NOT ENABLE_CFI)
    message (FATAL_ERROR "ENABLE_CFI_DIAGNOSTICS requires ENABLE_CFI.")
endif ()

# Both runtimes bundle `sanitizer_common`, so they cannot be linked together.
if (ENABLE_CFI_DIAGNOSTICS AND ENABLE_XRAY)
    message (FATAL_ERROR "ENABLE_CFI_DIAGNOSTICS is incompatible with ENABLE_XRAY.")
endif ()

# Rust std calls glibc's `__pthread_get_minstack` through a pointer from `dlsym`, which CFI rejects; the replacement
# that keeps the call inside the program is in base/glibc-compatibility.
if (ENABLE_CFI AND OS_LINUX AND NOT USE_MUSL AND NOT GLIBC_COMPATIBILITY)
    message (FATAL_ERROR "ENABLE_CFI requires GLIBC_COMPATIBILITY or USE_MUSL on Linux.")
endif ()

if (ENABLE_CFI AND ENABLE_TESTS)
    message (FATAL_ERROR "ENABLE_CFI is incompatible with ENABLE_TESTS. "
        "ThinLTO (required by CFI) is disabled when building tests. "
        "Build without tests (ENABLE_TESTS=0) to use CFI.")
endif ()

# CFI flags are wired into the RelWithDebInfo profile only (CMAKE_*_FLAGS_RELWITHDEBINFO).
# Other build types would configure successfully and print the CFI status message while
# silently producing a non-CFI binary, so reject them explicitly.
if (ENABLE_CFI AND NOT CMAKE_BUILD_TYPE_UC STREQUAL "RELWITHDEBINFO")
    message (FATAL_ERROR "ENABLE_CFI is only supported with CMAKE_BUILD_TYPE=RelWithDebInfo. "
        "Current configuration has CMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}.")
endif ()

# We cannot afford to use LTO when compiling unit tests, and it's not enough
# to only supply -fno-lto at the final linking stage. So we disable it
# completely.
if (ENABLE_THINLTO AND NOT ENABLE_TESTS AND NOT SANITIZE)
    # Link time optimization
    set (CMAKE_C_FLAGS_RELWITHDEBINFO "${CMAKE_C_FLAGS_RELWITHDEBINFO} -flto=thin -fwhole-program-vtables")
    set (CMAKE_CXX_FLAGS_RELWITHDEBINFO "${CMAKE_CXX_FLAGS_RELWITHDEBINFO} -flto=thin -fwhole-program-vtables")
    # Name each C++ module after its object file, so that units without external definitions are split for
    # ThinLTO instead of being optimized in one serial regular LTO module. The name must be unique in a link.
    string (APPEND CMAKE_CXX_COMPILE_OBJECT " -funique-source-file-names -funique-source-file-identifier=<OBJECT>")
    set (CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} -flto=thin -fwhole-program-vtables")

    if (LINKER_IS_LLD)
        # Do not verify every module with debug info again on each load and import; the LTO pipeline still verifies each module.
        set(CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} -Wl,-mllvm,-disable-auto-upgrade-debug-info")
        set(CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} -Wl,--lto-whole-program-visibility")
        # ThinLTO generates code in the linker, which does not see -falign-loops.
        set(CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} -Wl,-mllvm,-align-loops=32")
        if (ENABLE_READ_ONLY_AFTER_INIT AND ARCH_AARCH64)
            # Nor `-mno-global-merge`, see above.
            set(CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} -Wl,-mllvm,-aarch64-enable-global-merge=false")
        endif ()
        # Nor `-trap-unreachable`, see above. Shared libraries (`ENABLE_OPENSSL_DYNAMIC`) are generated by ThinLTO too.
        set(THINLTO_TRAP_UNREACHABLE_FLAGS "-Wl,-mllvm,-trap-unreachable -Wl,-mllvm,-no-trap-after-noreturn")
        set(CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} ${THINLTO_TRAP_UNREACHABLE_FLAGS}")
        set(CMAKE_SHARED_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_SHARED_LINKER_FLAGS_RELWITHDEBINFO} ${THINLTO_TRAP_UNREACHABLE_FLAGS}")
        # ThinLTO generates code in the linker, which does not see -mllvm -disable-postra-machine-sink either.
        if (CMAKE_CXX_COMPILER_VERSION VERSION_LESS 24)
            set(CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} -Wl,-mllvm,-disable-postra-machine-sink")
        endif ()
        # Merge the functions that are identical after the optimization: the `MergeFunctions` pass of LLVM at the end
        # of the ThinLTO backend of every module. These are mostly the instances of a template for types of the same
        # representation. The linker folds identical code as well (`--icf=all` above), but lld never folds a function
        # that has an exception table (it does not compare the tables), and about half of the functions have one.
        # The pass compares the functions together with their landing pads, so it merges these too.
        # What remains of a merged function depends on its linkage in the backend, where ThinLTO has made internal
        # every function that no other module refers to:
        # - an internal function is replaced by the remaining copy in its direct callers, and everywhere if it is a
        #   virtual method, a constructor or a destructor (clang marks their addresses as not significant). If the
        #   address of another function is taken, the function remains as a jump to the copy;
        # - a function that other modules refer to has to remain as a symbol, so it becomes a jump to the copy.
        #   Of two equal functions the pass keeps the one with the smaller mangled name;
        # - when both functions are instances of templates or inline functions, which other modules can define too,
        #   both become jumps to the common code, which has no name in the symbol table.
        # So a call of a merged function from another module can cost a jump. `AllocationInterceptors.cpp` is written
        # so that `operator new` and `operator delete` do not get one.
        # The cost in diagnostics is the one of `--icf=all`: a stack trace or a profile attributes a merged function
        # to the remaining copy, or to no function in the last case.
        option (ENABLE_MERGE_FUNCTIONS "Merge identical functions in the ThinLTO backend of lld" ON)
        # With `-mergefunc-use-aliases` the pass makes a merged function an alias of the remaining copy instead
        # of a jump to it, when the address of the function is not significant: constructors, destructors and
        # virtual methods. That removes most of the jumps (124 thousand functions -> 17 thousand), and the jumps
        # are not free: each one is one more line of the instruction cache in the code that runs once per block.
        # On aarch64 (Neoverse V2), in the queries with cheap blocks that the performance tests flagged, the binary
        # with the jumps needed 16-24% more cycles than the one without the merging for the same number of
        # instructions, and the binary with aliases 0-9%.
        # But lld 23 crashes in the pass with this option (https://github.com/ClickHouse/ClickHouse/issues/137457):
        # in the x86-64 build, and in the aarch64 build as well, where it failed every `Build (arm_release)` of
        # master and a third of the builds of pull requests. So the option is not used: x86-64 merges with the
        # jumps, and aarch64, where the jumps cost that much, does not merge until the crash is solved.
        if (ENABLE_MERGE_FUNCTIONS AND NOT ARCH_AARCH64)
            set(CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} -Wl,-mllvm,-enable-merge-functions")
        endif ()
        # lld runs one ThinLTO backend per physical core by default, which leaves the second thread of every core idle with SMT.
        set(CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} -Wl,--thinlto-jobs=all")
        # lld caches the native object of each ThinLTO backend job, so a later link optimizes only the modules whose inputs changed.
        option (ENABLE_THINLTO_CACHE "Cache the ThinLTO backend results of lld between links" ON)
        set (THINLTO_CACHE_DIR "${CMAKE_BINARY_DIR}/thinlto-cache" CACHE PATH "Directory of the ThinLTO cache")
        # lld removes the least recently used entries above this size after each link.
        set (THINLTO_CACHE_SIZE "20g" CACHE STRING "Maximum size of the ThinLTO cache, as the `cache_size_bytes` of lld: a number of bytes with an optional `k`, `m` or `g` suffix")
        if (ENABLE_THINLTO_CACHE)
            set (CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} -Wl,--thinlto-cache-dir=${THINLTO_CACHE_DIR} -Wl,--thinlto-cache-policy=prune_interval=0s:cache_size_bytes=${THINLTO_CACHE_SIZE}")
        endif ()
    endif()

    if (ENABLE_CFI)
        # All CFI checks, in trap mode: a violation executes an illegal instruction (SIGILL).
        # Clang checks (and devirtualizes) only classes with hidden LTO visibility, so C++ needs
        # `-fvisibility=hidden`; symbols that the shared libc must see are marked with default
        # visibility at their definitions. C has no classes, so it keeps the default visibility.
        # Libraries that put `visibility("default")` on their classes would exempt them from CFI.
        add_compile_definitions (_LIBCPP_DISABLE_VISIBILITY_ANNOTATIONS _LIBCXXABI_DISABLE_VISIBILITY_ANNOTATIONS)
        if (ENABLE_CFI_DIAGNOSTICS)
            set (CFI_FLAGS "-fsanitize=cfi -fsanitize-recover=cfi -fno-sanitize-trap=cfi")
            # For `__ubsan_default_options` in base/base/sanitizer_options.h.
            add_compile_definitions (CFI_DIAGNOSTICS=1)
        else ()
            set (CFI_FLAGS "-fsanitize=cfi -fno-sanitize-recover=cfi -fsanitize-trap=cfi")
        endif ()
        set (CFI_FLAGS "${CFI_FLAGS} -fno-sanitize-ignorelist -fsanitize-ignorelist=${PROJECT_SOURCE_DIR}/cmake/cfi-ignorelist.txt")
        # Encode integer types by size, as `-Zsanitizer-cfi-normalize-integers` does for Rust: the type ids of an
        # indirect call between C or C++ and Rust then match (the Rust code is checked in the same link, see
        # contrib/corrosion-cmake).
        set (CFI_FLAGS "${CFI_FLAGS} -fsanitize-cfi-icall-experimental-normalize-integers")
        set (CMAKE_C_FLAGS_RELWITHDEBINFO "${CMAKE_C_FLAGS_RELWITHDEBINFO} ${CFI_FLAGS} -fvisibility=default")
        set (CMAKE_CXX_FLAGS_RELWITHDEBINFO "${CMAKE_CXX_FLAGS_RELWITHDEBINFO} ${CFI_FLAGS} -fvisibility=hidden")
        set (CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} ${CFI_FLAGS} -fvisibility=hidden")
        # For the check in clickhouse_add_no_lto_sources, which every executable of clickhouse_add_executable depends on.
        ch_find_program (LLVM_DIS_PATH NAMES "llvm-dis-${COMPILER_VERSION_MAJOR}" "llvm-dis")
        if (NOT LLVM_DIS_PATH)
            message (FATAL_ERROR "ENABLE_CFI requires llvm-dis.")
        endif ()
        add_custom_target (check_no_lto_sources)
        if (GLIBC_COMPATIBILITY)
            # Rust std finds `__pthread_get_minstack` with `dlsym` (see base/glibc-compatibility/pthread_get_minstack.c).
            set (CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO "${CMAKE_EXE_LINKER_FLAGS_RELWITHDEBINFO} -Wl,--export-dynamic-symbol=__pthread_get_minstack")
        endif ()
    endif ()
elseif (ENABLE_THINLTO)
    message (${RECONFIGURE_MESSAGE_LEVEL} "Cannot enable ThinLTO")
endif ()

# Compiles the given sources of <target> without LTO. For sources that many modules import from and that change often:
# the key of a module in the ThinLTO cache includes the hash of every module it imports from, and native objects are
# not imported.
function (clickhouse_add_no_lto_sources target)
    if (NOT ENABLE_THINLTO OR ENABLE_TESTS OR SANITIZE)
        return ()
    endif ()
    set (options -fno-lto -fno-whole-program-vtables)
    if (ENABLE_CFI)
        # Clang has no CFI without LTO. The check below fails the build if the CFI bitcode of the sources has a CFI
        # check or a vtable, which compiling them without LTO would lose (cmake/check_no_lto_sources.cmake).
        list (APPEND options -fno-sanitize=cfi)
    endif ()
    set_source_files_properties (${ARGN} PROPERTIES COMPILE_OPTIONS "${options}")
    if (NOT ENABLE_CFI)
        return ()
    endif ()

    list (GET ARGN 0 first_source)
    get_filename_component (check "${first_source}" NAME_WE)
    set (check "no_lto_check_${check}")
    # The options of a source apply to every target in its directory, so the check compiles files that include it.
    set (check_sources)
    foreach (source IN LISTS ARGN)
        get_filename_component (path "${source}" ABSOLUTE)
        get_filename_component (name "${source}" NAME)
        file (CONFIGURE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/${check}/${name}" CONTENT "#include \"${path}\"\n")
        list (APPEND check_sources "${CMAKE_CURRENT_BINARY_DIR}/${check}/${name}")
    endforeach ()
    add_library (${check} OBJECT EXCLUDE_FROM_ALL ${check_sources})
    target_include_directories (${check} PRIVATE $<TARGET_PROPERTY:${target},INCLUDE_DIRECTORIES>)
    target_compile_definitions (${check} PRIVATE $<TARGET_PROPERTY:${target},COMPILE_DEFINITIONS>)
    # Here the include directories of <target> are not marked as system ones, and only the bitcode is used.
    target_compile_options (${check} PRIVATE -w)

    set (stamp "${CMAKE_CURRENT_BINARY_DIR}/${check}.stamp")
    set (script "${PROJECT_SOURCE_DIR}/cmake/check_no_lto_sources.cmake")
    add_custom_command (OUTPUT "${stamp}"
        COMMAND "${CMAKE_COMMAND}" "-DLLVM_DIS=${LLVM_DIS_PATH}" "-DOBJECTS=$<TARGET_OBJECTS:${check}>" "-DSTAMP=${stamp}" -P "${script}"
        DEPENDS ${check} $<TARGET_OBJECTS:${check}> "${script}"
        VERBATIM)
    add_custom_target (${check}_run DEPENDS "${stamp}")
    add_dependencies (check_no_lto_sources ${check}_run)
endfunction ()

set(MAX_COMPILER_MEMORY 2500)
set(MAX_LINKER_MEMORY 5000)
if (ENABLE_FUZZING)
    # Fuzzer builds produce many large ASan-instrumented binaries.
    # Each linker instance needs significantly more memory than the default.
    set(MAX_LINKER_MEMORY 16000)
endif()
include(cmake/limit_jobs.cmake)


# Turns on all external libs like s3, kafka, ODBC, ...
option(ENABLE_LIBRARIES "Enable all external libraries by default" ON)

# Increase stack size on Musl. We need big stack for our recursive-descend parser
# and for analyzer passes that recurse on deeply-nested join trees (e.g.
# 1000-join queries). Match glibc's 8 MiB default; musl reads this from
# PT_GNU_STACK and clamps it to DEFAULT_STACK_MAX (also 8 MiB). Our musl fork,
# like glibc, uses a finite RLIMIT_STACK soft limit instead, so this only
# applies when the limit is unlimited.
if (USE_MUSL)
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-z,stack-size=8388608")
endif ()

include(cmake/dbms_glob_sources.cmake)

# Position independent code is enabled on every amd64 and aarch64 build:
# 1. Position independent binaries and libraries have no limit for maximum size of relocation. It allows to avoid
# multiple sophisticated problems like linking with sanitizers or linking of rust.
# 2. -flto=thin leads to some other way of linkage. For example for rust libraries build
# we don't see any relocation-related errors without -fPIC, but with enabled -flto=thin. While without
# -flto=thin we have relocation errors like:
# rust-lld: error: relocation R_X86_64_32S cannot be used against symbol 'SEED_encrypt'; recompile with -fPIC
#
# For some sophisticated platforms we have different issues with fPIC:
# For example riscv toolchain itself compiled without fPIC
#
# The code is compiled with -fPIE, not -fPIC: it is linked into an executable, where the symbol
# interposition that -fPIC pays for (GOT loads, TLS descriptors) never happens.
#
# This has to be configured before the first targets are created, in particular before
# cmake/linux/default_libs.cmake adds the C++ runtime libraries from contrib: CMake copies the flags
# into each subdirectory when add_subdirectory is called, so targets created earlier would silently
# compile without -fPIE. That only breaks with compilers that do not default to PIE
# (clang with CLANG_DEFAULT_PIE_ON_LINUX=OFF, as configured by some distributions), because then the
# non-relocatable objects of those libraries cannot be linked into the PIE executable.
if (ARCH_AMD64 OR ARCH_AARCH64)
    set(ENABLE_POSITION_INDEPENDENT_BINARY 1)

    # -fPIE only makes the code relocatable; whether the executable itself is position independent is
    # the compiler driver's default unless the linker is asked explicitly, so ask it.
    # musl links with -static-pie instead (see cmake/linux/default_libs.cmake).
    # The FreeBSD sysroot carries no PIC startup objects (Scrt1.o).
    # Mach-O needs no startup objects for it, so only the linker is asked.
    if (OS_LINUX AND NOT USE_MUSL)
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -pie -Wl,-pie")
    elseif (OS_DARWIN)
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-pie")
    endif()
endif()

if (ENABLE_POSITION_INDEPENDENT_BINARY)
    set (CMAKE_POSITION_INDEPENDENT_CODE OFF)
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fPIE")
    set (CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fPIE")
endif()

add_library(global-group INTERFACE)
if (OS_LINUX OR OS_ANDROID)
    include(cmake/linux/default_libs.cmake)
elseif (OS_DARWIN)
    include(cmake/darwin/default_libs.cmake)
elseif (OS_FREEBSD)
    include(cmake/freebsd/default_libs.cmake)
elseif (OS_SUNOS)
    include(cmake/sunos/default_libs.cmake)
elseif (OS_WINDOWS)
    include(cmake/windows/default_libs.cmake)
elseif (OS_WASM)
    include(cmake/wasm/default_libs.cmake)
endif ()

link_libraries(global-group)
target_link_libraries(global-group INTERFACE $<TARGET_PROPERTY:global-libs,INTERFACE_LINK_LIBRARIES>)

option (ENABLE_LIBFIU "Enable libfiu" ON)

option(WERROR "Enable -Werror compiler option" ON)

if (WERROR)
    # Don't pollute CMAKE_CXX_FLAGS with -Werror as it will break some CMake checks.
    # Instead, adopt modern cmake usage requirement.
    # TODO: Set CMAKE_COMPILE_WARNING_AS_ERROR (cmake 3.24)
    target_compile_options(global-group INTERFACE "-Werror")
endif ()

# Make this extra-checks for correct library dependencies.
if (OS_LINUX AND NOT SANITIZE)
    target_link_options(global-group INTERFACE "LINKER:--no-undefined")
endif ()

######################################
### Add targets below this comment ###
######################################

set (CMAKE_POSTFIX_VARIABLE "CMAKE_${CMAKE_BUILD_TYPE_UC}_POSTFIX")

if (NOT OS_ANDROID AND OS_LINUX AND NOT ARCH_S390X AND NOT SANITIZE AND NOT ENABLE_POSITION_INDEPENDENT_BINARY)
    # Using '-no-pie' builds executables with fixed addresses, resulting in slightly more efficient code
    # and keeping binary addresses constant even with ASLR enabled.
    # Disabled on Android as it requires PIE: https://source.android.com/docs/security/enhancements#android-5
    # Disabled on IBM S390X due to build issues with 'no-pie'
    # Disabled with sanitizers to avoid issues with maximum relocation size: https://github.com/ClickHouse/ClickHouse/pull/49145
    set (CMAKE_CXX_FLAGS_RELWITHDEBINFO "${CMAKE_CXX_FLAGS_RELWITHDEBINFO} -fno-pie")
    set (CMAKE_C_FLAGS_RELWITHDEBINFO "${CMAKE_C_FLAGS_RELWITHDEBINFO} -fno-pie")
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -no-pie -Wl,-no-pie")
endif ()

# Full RELRO (relocation read-only): '-z now' resolves all dynamic relocations at startup and '-z relro'
# then maps the global offset table read-only, so an arbitrary write cannot redirect a call through it.
# Resolving everything at startup costs nothing here because we link statically (musl) or dynamically
# only against libc, and we forbid dlopen (see programs/main.cpp).
# Not on Darwin: ld64 does not accept '-z' options.
# The native SunOS linker supports '-z now' but not '-z relro'; LLD supports both.
# Not on Windows either: '-z' is an ELF concept, and the PE/COFF driver of lld rejects it outright.
if (NOT OS_DARWIN AND NOT OS_WINDOWS)
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-z,now")
    if (NOT LINKER_IS_SOLARIS)
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-z,relro")
    endif ()
endif ()

# Keep read-only data out of executable pages, so its bytes cannot serve as ROP gadgets.
# Not on Darwin (no '-z' options in ld64), not on WebAssembly (no ELF segments), and not on Windows
# (the PE/COFF driver of lld rejects '-z').
# The native SunOS linker does not support '-z separate-code'.
if (NOT OS_DARWIN AND NOT OS_WASM AND NOT OS_WINDOWS AND NOT LINKER_IS_SOLARIS)
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-z,separate-code")
endif ()

# Keep the stack non-executable even if an input object asks for an executable one (for GNU ld, an assembly source
# without a `.note.GNU-stack` section does), and forbid loading the executable with `dlopen`. Same exclusions as above.
if (NOT OS_DARWIN AND NOT OS_WASM AND NOT OS_WINDOWS AND NOT LINKER_IS_SOLARIS)
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-z,noexecstack -Wl,-z,nodlopen")
endif ()

# Keep the static initializers (`.text.startup`) and the code the compiler marks cold (`.text.unlikely`) in
# their own groups instead of next to their translation units all over `.text`. Startup then reads a few
# hundred contiguous pages instead of thousands scattered over the binary, which matters most when the
# binary is not in the page cache. Supported by lld and mold; same exclusions as above.
if (NOT OS_DARWIN AND NOT OS_WASM AND NOT OS_WINDOWS AND NOT LINKER_IS_SOLARIS)
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-z,keep-text-section-prefix")
endif ()

if (ENABLE_TESTS)
    message (STATUS "Unit tests are enabled")
else()
    message(STATUS "Unit tests are disabled")
endif ()

enable_testing() # Enable for tests without binary

set(ENABLE_OPENSSL_DYNAMIC_DEFAULT OFF)
option(ENABLE_OPENSSL_DYNAMIC "This option removes SSL from ClickHouse and will link to the OpenSSL version supplied by OS." ${ENABLE_OPENSSL_DYNAMIC_DEFAULT})

# A shared libcrypto calls back into ClickHouse (e.g. certificate verification callbacks), and Clang CFI rejects every
# call that crosses into or out of a library that is not part of the same link.
if (ENABLE_CFI AND ENABLE_OPENSSL_DYNAMIC)
    message (FATAL_ERROR "ENABLE_CFI is incompatible with ENABLE_OPENSSL_DYNAMIC.")
endif ()

message (STATUS "Building for: ${CMAKE_SYSTEM} ${CMAKE_SYSTEM_PROCESSOR} ${CMAKE_LIBRARY_ARCHITECTURE}")

# With cross-compiling, all targets are built for the target platform which usually different from the host
# platform. This is problematic if a build artifact X (e.g. a file or an executable) is generated by running
# another executable Y previously produced in the build. This is solved by compiling and running Y for/on
# the host platform. Add target to the list:
#    add_native_target(<target> ...)
set_property (GLOBAL PROPERTY NATIVE_BUILD_TARGETS)
function (add_native_target TARGET)
    set_property (GLOBAL APPEND PROPERTY NATIVE_BUILD_TARGETS "--target" ${TARGET})
endfunction (add_native_target)

add_subdirectory (contrib EXCLUDE_FROM_ALL)

# We can only include XRay flags and defines once we know that we're building LLVM
if (ENABLE_XRAY)
    include (cmake/xray_instrumentation.cmake)
endif()

# Sets dummy launchers to suppress linking. Used for clang-tidy builds.
enable_dummy_launchers_if_needed()

if (NOT ENABLE_JEMALLOC AND NOT SANITIZE)
    message (WARNING "Non default allocator is disabled. This is not recommended for production builds.")
endif ()

macro (clickhouse_add_executable target)
    if (FUZZER AND FUZZERS_SINGLE_BINARY AND NOT FUZZER_OWN_BINARY AND "${target}" MATCHES "^[a-z0-9_]+_fuzzer$")
        # A target of `clickhouse-fuzzers`: object files whose libFuzzer hooks are named after the target.
        add_library (${target} OBJECT ${ARGN})
        target_compile_definitions (${target} PRIVATE
            LLVMFuzzerTestOneInput=${target}_LLVMFuzzerTestOneInput
            LLVMFuzzerInitialize=${target}_LLVMFuzzerInitialize
            LLVMFuzzerCustomMutator=${target}_LLVMFuzzerCustomMutator
            LLVMFuzzerCustomCrossOver=${target}_LLVMFuzzerCustomCrossOver)
    else ()
        # invoke built-in add_executable
        # explicitly acquire and interpose malloc symbols by clickhouse_malloc
        # Note: for musl builds (-nostartfiles), the CRT startup files are added to every
        # executable through the link flags, see cmake/linux/default_libs.cmake.
        add_executable (${ARGV} $<TARGET_OBJECTS:clickhouse_malloc>)

        get_target_property (type ${target} TYPE)
        if (${type} STREQUAL EXECUTABLE)
            target_link_libraries (${target} PUBLIC clickhouse_new_delete)
            if (TARGET pthread_get_minstack)
                target_sources (${target} PRIVATE $<TARGET_OBJECTS:pthread_get_minstack>)
            endif ()
            if (TARGET check_no_lto_sources)
                add_dependencies (${target} check_no_lto_sources)
            endif ()

            # In case of static jemalloc, because zone_register() is located in zone.c and
            # is never used outside (it is declared as constructor) it is omitted
            # by the linker, and so jemalloc will not be registered as system
            # allocator under osx [1], and clickhouse will SIGSEGV.
            #
            #   [1]: https://github.com/jemalloc/jemalloc/issues/708
            #
            # About symbol name:
            # - _zone_register not zone_register due to Mach-O binary format,
            # - _je_zone_register due to JEMALLOC_PRIVATE_NAMESPACE=je_ under OS X.
            # - but jemalloc-cmake does not run private_namespace.sh
            #   so symbol name should be _zone_register
            if (ENABLE_JEMALLOC AND OS_DARWIN)
                set_property(TARGET ${target} APPEND PROPERTY LINK_OPTIONS -u_zone_register)
            endif()
        endif()
    endif ()
endmacro()

set(CONFIG_INCLUDE_PATH ${CMAKE_CURRENT_BINARY_DIR}/includes/configs CACHE INTERNAL "Path to generated configuration files.")
include_directories(${CONFIG_INCLUDE_PATH})

# Add as many warnings as possible for our own code.
include (cmake/warnings.cmake)

# Forbid printing of pointers in our own code with `fmt`, `std::format` and iostreams (see the patches in the `fmtlib` and `llvm-project` submodules).
# Memory addresses are internal state and must not leak into exception messages, logs or query results.
# If an address is really needed (e.g. in a stack trace), convert it to an integer explicitly.
add_compile_definitions (FMT_DISALLOW_POINTERS=1 _LIBCPP_DISALLOW_PRINTING_POINTERS=1)

include (cmake/print_flags.cmake)

if (ENABLE_RUST)
    # With LTO Rust adds few symbols with global visibility, the most common is
    # rust_eh_personality. And this leads to linking errors because multiple
    # Rust libraries contains the same symbol.
    #
    # If it was shared library, that we could use version script for linker to
    # hide this symbols, but libraries are static.
    #
    # we could in theory compile everything to one library but this will be a
    # mess
    #
    # But this should be OK since CI has lots of other builds that are done
    # without LTO and it will find multiple definitions if there will be any.
    #
    # More information about this behaviour in Rust can be found here
    # - https://github.com/rust-lang/rust/issues/44322
    # - https://alanwu.space/post/symbol-hygiene/
    if (ENABLE_THINLTO)
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--allow-multiple-definition")
    endif()
endif()

# $CACHE{}: the option is shadowed to OFF above in builds without debug info.
if (CMAKE_BUILD_TYPE_UC STREQUAL "RELWITHDEBINFO"
    AND NOT SANITIZE AND NOT ENABLE_FUZZING
    AND $CACHE{OMIT_HEAVY_DEBUG_SYMBOLS} AND OS_LINUX AND (ARCH_AMD64 OR ARCH_AARCH64))
    set(CHECK_LARGE_OBJECT_SIZES_DEFAULT ON)
else ()
    set(CHECK_LARGE_OBJECT_SIZES_DEFAULT OFF)
endif ()
option(CHECK_LARGE_OBJECT_SIZES "Check that there are no large object files after build." ${CHECK_LARGE_OBJECT_SIZES_DEFAULT})

add_subdirectory (base)
add_subdirectory (src)
if (LEXER_STANDALONE_BUILD)
    add_subdirectory(tests/lexer)
endif ()
add_subdirectory (programs)
add_subdirectory (utils)

if (FUZZER)
    # The .options files reference all.dict. OSS-Fuzz builds fuzzer targets
    # individually and copies tests/fuzz/*.dict, so the `fuzzers` POST_BUILD
    # step below never runs for it: generate the source-derived fallback here,
    # before any target is built. The nightly libFuzzer job overwrites it with
    # the authoritative binary-derived one (tests/fuzz/update_dict.sh).
    execute_process(
        COMMAND "${CMAKE_SOURCE_DIR}/tests/fuzz/generate_source_dict.sh" "${CMAKE_SOURCE_DIR}" "${CMAKE_SOURCE_DIR}/tests/fuzz/all.dict"
        RESULT_VARIABLE FUZZER_SOURCE_DICT_RESULT
        OUTPUT_VARIABLE FUZZER_SOURCE_DICT_OUTPUT
        ERROR_VARIABLE FUZZER_SOURCE_DICT_OUTPUT)
    string (STRIP "${FUZZER_SOURCE_DICT_OUTPUT}" FUZZER_SOURCE_DICT_OUTPUT)
    # Fail here: consumers copy tests/fuzz/*.dict, a glob the committed
    # per-target dictionaries satisfy even when all.dict is missing.
    if (NOT FUZZER_SOURCE_DICT_RESULT EQUAL 0)
        message (FATAL_ERROR "Failed to generate tests/fuzz/all.dict: ${FUZZER_SOURCE_DICT_OUTPUT}")
    endif()
    if (NOT EXISTS "${CMAKE_SOURCE_DIR}/tests/fuzz/all.dict")
        message (FATAL_ERROR "tests/fuzz/all.dict is missing after generation")
    endif()
    message (STATUS "${FUZZER_SOURCE_DICT_OUTPUT}")

    # Bundle fuzzers target
    add_custom_target(fuzzers)
    # Instrument all targets fuzzer and link with libfuzzer
    get_all_targets(all_targets)
    foreach(target ${all_targets})
        if (NOT(target STREQUAL "_fuzzer" OR target STREQUAL "_fuzzer_no_main"))
            get_target_property(target_type ${target} TYPE)
            if (NOT(target_type STREQUAL "INTERFACE_LIBRARY" OR target_type STREQUAL "UTILITY"))
                # Targets compiled with -fno-sanitize=all must never be instrumented:
                # a later -fsanitize=fuzzer-no-link overrides it and re-enables
                # SanitizerCoverage. That is fatal for the in-tree libc and sanitizer
                # runtimes (musl, clang_rt_*): their startup code (rcrt1 self-relocation,
                # __init_libc) runs before relocations are applied and before any
                # coverage runtime exists, so every executable would crash at startup.
                #
                # The PC table that -fsanitize=fuzzer-no-link implies is left out. `clickhouse_fuzzer`
                # links every `src/` library into a single image that keeps outgrowing the 2 GiB reach of
                # the small code model's `R_X86_64_PC32` relocations, and the link fails with `relocation
                # R_X86_64_PC32 out of range`. The table takes 16 bytes per instrumented edge - about a
                # quarter of the instrumented `.text` - in a writable section that the linker places
                # between `.text` and `.bss`, right in that range. libFuzzer does not need it to fuzz:
                # coverage feedback comes from the inline 8-bit counters, and the table only serves
                # reporting (`cov:` in the progress lines - `ft:` stays - `NEW_FUNC`, `-print_pcs`,
                # `-print_coverage`, `-print_funcs`) and `-focus_function`.
                get_target_property(target_compile_options ${target} COMPILE_OPTIONS)
                if (NOT target_compile_options MATCHES "-fno-sanitize=all")
                    target_compile_options(${target} PRIVATE "-fsanitize=fuzzer-no-link" "-fno-sanitize-coverage=pc-table")
                    # Coverage-only fuzzer builds have no sanitizer runtime in their global
                    # link flags. Link the no-main libFuzzer runtime into ordinary executables
                    # so instrumented host tools resolve their SanitizerCoverage callbacks.
                    if (WITH_COVERAGE AND NOT SANITIZE AND target_type STREQUAL "EXECUTABLE" AND NOT target MATCHES ".+_fuzzer")
                        set_property(TARGET ${target} APPEND PROPERTY LINK_LIBRARIES ch_contrib::fuzzer_no_main)
                    endif()
                endif()
            endif()
            if (target_type STREQUAL "EXECUTABLE" AND target MATCHES ".+_fuzzer")
                message(STATUS "${target} instrumented with fuzzer")
                target_link_libraries(${target} PUBLIC ch_contrib::fuzzer)
                # Every fuzzer statically links the whole of ClickHouse with its own copy of the
                # DWARF (line tables, see `DEBUG_INFO_FLAGS`), so keep the debug sections compressed
                # in the linked binary (the object files are already `-gz=zlib`, gated by the same
                # option). `llvm-symbolizer`, which ASan and
                # libFuzzer use for reports, reads compressed sections transparently; the in-process
                # `Dwarf` reader skips them, which only costs line numbers in ClickHouse's own traces.
                # Unlike the compiler, a linker built without zlib does not ignore the option, it fails:
                # configure the fuzzers with -DCOMPRESS_DEBUG_SECTIONS=OFF for such a toolchain.
                if (LINKER_IS_LLD AND COMPRESS_DEBUG_SECTIONS AND NOT STRIP_DEBUG_SYMBOLS_AT_LINK)
                    target_link_options(${target} PRIVATE "-Wl,--compress-debug-sections=zlib")
                endif ()
                # Add to fuzzers bundle
                add_dependencies(fuzzers ${target})
                get_target_filename(${target} target_bin_name)
                get_target_property(target_bin_dir ${target} BINARY_DIR)
                add_custom_command(TARGET fuzzers POST_BUILD COMMAND mv "${target_bin_dir}/${target_bin_name}" "${CMAKE_CURRENT_BINARY_DIR}/programs/" VERBATIM)
            endif()
        endif()
    endforeach()
    if (FUZZERS_SINGLE_BINARY)
        # One binary for the fuzzer targets, so that ClickHouse is linked once and not once per target. It runs the
        # target named by the basename of argv[0] (a symlink), which libFuzzer keeps when it re-executes itself.
        set (fuzzer_targets)
        foreach (target ${all_targets})
            get_target_property (target_type ${target} TYPE)
            if (target_type STREQUAL "OBJECT_LIBRARY" AND target MATCHES "^[a-z0-9_]+_fuzzer$")
                list (APPEND fuzzer_targets ${target})
            endif ()
        endforeach ()
        list (SORT fuzzer_targets)
        set (fuzzer_targets_header "")
        foreach (target ${fuzzer_targets})
            string (APPEND fuzzer_targets_header "FUZZER_TARGET(${target})\n")
        endforeach ()
        string (REPLACE ";" "\n" fuzzer_targets_list "${fuzzer_targets}")
        file (CONFIGURE OUTPUT "${CMAKE_BINARY_DIR}/src/Fuzzers/fuzzer_targets.h" CONTENT "${fuzzer_targets_header}" @ONLY)
        file (CONFIGURE OUTPUT "${CMAKE_BINARY_DIR}/programs/clickhouse-fuzzers.list" CONTENT "${fuzzer_targets_list}\n" @ONLY)

        clickhouse_add_executable (clickhouse-fuzzers src/Fuzzers/main.cpp)
        target_include_directories (clickhouse-fuzzers PRIVATE "${CMAKE_BINARY_DIR}/src/Fuzzers")
        target_include_directories (clickhouse-fuzzers SYSTEM PRIVATE "${ClickHouse_SOURCE_DIR}/contrib/llvm-project/compiler-rt/lib/fuzzer")
        target_link_libraries (clickhouse-fuzzers PRIVATE ch_contrib::fuzzer_no_main ${fuzzer_targets})
        set_target_properties (clickhouse-fuzzers PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/programs")
        if (LINKER_IS_LLD AND COMPRESS_DEBUG_SECTIONS AND NOT STRIP_DEBUG_SYMBOLS_AT_LINK)
            target_link_options (clickhouse-fuzzers PRIVATE "-Wl,--compress-debug-sections=zlib")
        endif ()
        add_dependencies (fuzzers clickhouse-fuzzers)
    endif ()
    add_custom_command(TARGET fuzzers POST_BUILD COMMAND SRC=${CMAKE_SOURCE_DIR} BIN=${CMAKE_BINARY_DIR} OUT=${CMAKE_BINARY_DIR}/programs ${CMAKE_SOURCE_DIR}/tests/fuzz/build.sh VERBATIM)
endif()

include (cmake/sanitize_targets.cmake)

# Build native targets if necessary
get_property(NATIVE_BUILD_TARGETS GLOBAL PROPERTY NATIVE_BUILD_TARGETS)
if (NATIVE_BUILD_TARGETS
    AND NOT(
        CMAKE_HOST_SYSTEM_NAME STREQUAL CMAKE_SYSTEM_NAME
        AND CMAKE_HOST_SYSTEM_PROCESSOR STREQUAL CMAKE_SYSTEM_PROCESSOR
    )
)
    message (STATUS "Building native targets: ${NATIVE_BUILD_TARGETS}")

    set (NATIVE_BUILD_DIR "${PROJECT_BINARY_DIR}/native")

    execute_process(
        COMMAND ${CMAKE_COMMAND} -E make_directory "${NATIVE_BUILD_DIR}"
        COMMAND_ECHO STDOUT
        COMMAND_ERROR_IS_FATAL ANY
    )

    disable_dummy_launchers_if_needed()

    # The nested build adds the launcher for relative source paths itself, after its compiler cache.
    set (NATIVE_C_COMPILER_LAUNCHER ${CMAKE_C_COMPILER_LAUNCHER})
    set (NATIVE_CXX_COMPILER_LAUNCHER ${CMAKE_CXX_COMPILER_LAUNCHER})
    if (RELATIVE_SOURCE_PATH_LAUNCHER)
        list (REMOVE_ITEM NATIVE_C_COMPILER_LAUNCHER "${RELATIVE_SOURCE_PATH_LAUNCHER}")
        list (REMOVE_ITEM NATIVE_CXX_COMPILER_LAUNCHER "${RELATIVE_SOURCE_PATH_LAUNCHER}")
    endif ()

    execute_process(
        COMMAND ${CMAKE_COMMAND}
            "-G${CMAKE_GENERATOR}"
            "-DCMAKE_MAKE_PROGRAM=${CMAKE_MAKE_PROGRAM}"
            "-DCMAKE_C_COMPILER=${CMAKE_C_COMPILER}"
            "-DCMAKE_CXX_COMPILER=${CMAKE_CXX_COMPILER}"
            "-DCMAKE_C_COMPILER_LAUNCHER=${NATIVE_C_COMPILER_LAUNCHER}"
            "-DCMAKE_CXX_COMPILER_LAUNCHER=${NATIVE_CXX_COMPILER_LAUNCHER}"
            "-DCMAKE_BUILD_TYPE=Release"
            # Avoid overriding .cargo/config.toml with native toolchain.
            "-DENABLE_RUST=OFF"
            "-DENABLE_CLICKHOUSE_SELF_EXTRACTING=${ENABLE_CLICKHOUSE_SELF_EXTRACTING}"
            "-DUSE_BINARY_HASH=${USE_BINARY_HASH}"
            "-DSPLIT_DEBUG_SYMBOLS=${SPLIT_DEBUG_SYMBOLS}"
            "-DSYMBOL_SECTIONS=${SYMBOL_SECTIONS}"
        ${PROJECT_SOURCE_DIR}
        WORKING_DIRECTORY "${NATIVE_BUILD_DIR}"
        COMMAND_ECHO STDOUT
        COMMAND_ERROR_IS_FATAL ANY
    )

    enable_dummy_launchers_if_needed()

    execute_process(
        COMMAND ${CMAKE_COMMAND} --build "${NATIVE_BUILD_DIR}" ${NATIVE_BUILD_TARGETS}
        COMMAND_ECHO STDOUT
        COMMAND_ERROR_IS_FATAL ANY
    )
endif ()

if (OS_WINDOWS)
    # Defines the `clickhouse-windows-ported` aggregate target that CI builds while the
    # Windows port is in progress. Must come after every `add_subdirectory` so that it can
    # see the targets.
    include (cmake/windows/ported_targets.cmake)
endif ()

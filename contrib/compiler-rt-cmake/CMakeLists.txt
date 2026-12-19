# Build compiler-rt (builtins, sanitizer runtimes, XRay) for ClickHouse.
#
# Replaces the external CMake invocation that previously lived in
# cmake/build_clang_builtin.cmake with direct add_library() targets,
# following the same pattern as contrib/llvm-project-cmake/ for LLVM.
#
# Targets created:
#   * clang_rt_builtins             — always
#   * clang_rt_asan / asan_static / asan_cxx — if SANITIZE matches address
#   * clang_rt_msan / msan_cxx               — if SANITIZE = memory
#   * clang_rt_tsan / tsan_cxx               — if SANITIZE = thread
#   * clang_rt_ubsan_standalone / ubsan_standalone_cxx — if SANITIZE = undefined
#   * clang_rt_xray                          — if ENABLE_XRAY
#   * clang_rt_profile                       — if WITH_COVERAGE or ENABLE_CLICKHOUSE_PGO_GENERATE

set(COMPILER_RT_DIR     "${ClickHouse_SOURCE_DIR}/contrib/llvm-project/compiler-rt")
set(BUILTINS_SOURCE_DIR "${COMPILER_RT_DIR}/lib/builtins")
set(SANCOMMON_DIR       "${COMPILER_RT_DIR}/lib/sanitizer_common")
set(INTERCEPTION_DIR    "${COMPILER_RT_DIR}/lib/interception")
set(LSAN_DIR            "${COMPILER_RT_DIR}/lib/lsan")
set(UBSAN_DIR           "${COMPILER_RT_DIR}/lib/ubsan")
set(ASAN_DIR            "${COMPILER_RT_DIR}/lib/asan")
set(MSAN_DIR            "${COMPILER_RT_DIR}/lib/msan")
set(TSAN_DIR            "${COMPILER_RT_DIR}/lib/tsan/rtl")
set(TYSAN_DIR           "${COMPILER_RT_DIR}/lib/tysan")
set(XRAY_DIR            "${COMPILER_RT_DIR}/lib/xray")

if (NOT IS_DIRECTORY "${BUILTINS_SOURCE_DIR}")
    message(WARNING "compiler-rt source not found at ${COMPILER_RT_DIR}, skipping")
    return()
endif()

# Only Linux, FreeBSD and Windows wire our in-tree compiler-rt into the link.
# SunOS uses -lgcc_s (see cmake/sunos/default_libs.cmake), Darwin relies on
# Apple's bundled compiler-rt. Building our targets unconditionally would
# create unused archives on those platforms — and linking them via global-libs
# would risk duplicate-runtime conflicts.
#
# Windows needs it for the same reason Linux does: cmake/windows/default_libs.cmake
# links with -nodefaultlibs, which drops the -lgcc/-lgcc_s that clang's mingw driver
# would otherwise add, so the builtins have to come from here. Building them
# ourselves also keeps the cross-build from depending on a compiler-rt for the
# mingw target being installed next to the host clang, which it usually is not.
if (NOT (OS_LINUX OR OS_FREEBSD OR OS_WINDOWS))
    return()
endif()

#
# Reset inherited compiler flags so the compiler-rt sources get a clean,
# Release-style baseline. The runtime cannot inherit:
#   * -fsanitize=...        — runtime would be instrumented by the sanitizer it implements
#   * -fxray-instrument...  — runtime would be instrumented by xray
#   * -flto / -fwhole-program-vtables — runtime is built standalone, can't be LTO'd
#   * -fprofile-instr-generate / -fcoverage-mapping — coverage instrumentation
#   * project-specific warning, hardening, debug-info flags — irrelevant here
#
# The previous external-cmake build (cmake/build_clang_builtin.cmake) avoided
# this entirely by spawning a separate cmake invocation with only the toolchain
# file and CMAKE_BUILD_TYPE=Release. Now that we build in-process, we have to
# strip those flags explicitly. We keep:
#   * --gcc-toolchain= / --no-default-config (toolchain bits from cmake/linux/toolchain-*.cmake)
#   * -isystem +<path> (musl/sysroot header paths added by the USE_MUSL toolchain)
#   * -nostdlibinc (the same toolchain drops the sysroot glibc headers from the default
#     search path; without it the sanitizer platform-limits files could silently read glibc
#     declarations for anything musl does not provide)
#   * -march= / -mcpu= / -mtune= (target microarchitecture from cmake/cpu_features.cmake)
#   * -mpclmul / -maltivec (explicit ISA features added by cmake/cpu_features.cmake)
#   * -mbranch-protection= (return address signing, so the RTL is protected like the rest of the binary)
#   * -fdebug-compilation-dir= / -ffile-prefix-map= (ENABLE_BUILD_PATH_MAPPING: the objects do not depend on the checkout)
# The --target= flag is applied automatically by cmake from CMAKE_<LANG>_COMPILER_TARGET.
#
# Keeping the -march/-m* ISA bits aligns the RTL with the rest of the build:
# the RTL is then free to use the same baseline instructions as the main
# binary (where useful). Note this does NOT eliminate vzeroupper insertion at
# the boundary: LLVM's X86VZeroUpperInserter pass is purely caller-side and
# does not consult callee target-features, so an AVX2-using caller still
# emits a vzeroupper before any external call regardless of how the callee
# was built (see contrib/llvm-project/llvm/lib/Target/X86/X86InsertVZeroUpper.cpp).
# Eliminating that overhead requires either dropping the upper-half live
# state in the caller (e.g. -fsanitize-memory-track-origins=1 for MSan
# drops the hot __msan_chain_origin calls; see cmake/sanitize.cmake),
# or LTO so the inserter can see across the call boundary.
set(_compiler_rt_keep_re "(--gcc-toolchain=[^ ]+|--no-default-config|-isystem +[^ ]+|-nostdlibinc|-march=[^ ]+|-mcpu=[^ ]+|-mtune=[^ ]+|-mpclmul|-maltivec|-mbranch-protection=[^ ]+|-fdebug-compilation-dir=[^ ]+|-ffile-prefix-map=[^ ]+)")
foreach (lang C CXX ASM)
    string(REGEX MATCHALL "${_compiler_rt_keep_re}" _kept "${CMAKE_${lang}_FLAGS}")
    string(JOIN " " CMAKE_${lang}_FLAGS ${_kept})
    foreach (cfg DEBUG RELEASE RELWITHDEBINFO MINSIZEREL)
        set(CMAKE_${lang}_FLAGS_${cfg} "")
    endforeach()
endforeach()

# Use Release-style optimisation everywhere. The original external-cmake build
# passed -DCMAKE_BUILD_TYPE=Release, so this matches that behaviour.
add_compile_options(-O3 -DNDEBUG)

include(sources/builtins.cmake)

#
# Helper: prepend a directory to each item in a list of relative paths.
#
function(_prepend_dir out_var dir)
    set(result "")
    foreach (item ${ARGN})
        if (IS_ABSOLUTE "${item}")
            list(APPEND result "${item}")
        else()
            list(APPEND result "${dir}/${item}")
        endif()
    endforeach()
    set(${out_var} "${result}" PARENT_SCOPE)
endfunction()

#
# ============================================================
# 1. Builtins
# ============================================================
#
if (ARCH_AMD64)
    set(BUILTINS_ARCH_SOURCES
        ${BUILTINS_GENERIC_SOURCES}
        ${BUILTINS_GENERIC_TF_SOURCES}
        ${BUILTINS_X86_80_BIT_SOURCES}
        cpu_model/x86.c
        i386/fp_mode.c
        x86_64/floatdidf.c
        x86_64/floatdisf.c
        x86_64/floatundidf.S
        x86_64/floatundisf.S
        x86_64/floatdixf.c
        x86_64/floatundixf.S
    )
    if (OS_WINDOWS)
        # `___chkstk_ms`, the stack-probe helper for frames larger than a page. GCC emits calls
        # to it and normally supplies it from libgcc, so mingw-w64's own CRT objects reference
        # it; with -nodefaultlibs we provide it from compiler-rt instead. Matches what upstream
        # compiler-rt does for WIN32 (see llvm-project/compiler-rt/lib/builtins/CMakeLists.txt).
        list (APPEND BUILTINS_ARCH_SOURCES x86_64/chkstk.S)
    endif ()
elseif (ARCH_AARCH64)
    set(BUILTINS_ARCH_SOURCES
        ${BUILTINS_GENERIC_SOURCES}
        ${BUILTINS_GENERIC_TF_SOURCES}
        cpu_model/aarch64.c
        aarch64/fp_mode.c
        aarch64/emupac.cpp
    )

    # Generate outline atomics helpers from lse.S
    set(_oa_dir "${CMAKE_CURRENT_BINARY_DIR}/outline_atomic_helpers.dir")
    file(MAKE_DIRECTORY "${_oa_dir}")
    foreach (pat cas swp ldadd ldclr ldeor ldset)
        foreach (size 1 2 4 8 16)
            foreach (model 1 2 3 4 5)
                if (pat STREQUAL "cas" OR NOT size STREQUAL "16")
                    set(_helper "${_oa_dir}/outline_atomic_${pat}${size}_${model}.S")
                    add_custom_command(
                        OUTPUT  "${_helper}"
                        COMMAND ${CMAKE_COMMAND} -E create_symlink
                                "${BUILTINS_SOURCE_DIR}/aarch64/lse.S" "${_helper}"
                        DEPENDS "${BUILTINS_SOURCE_DIR}/aarch64/lse.S"
                    )
                    set_source_files_properties("${_helper}" PROPERTIES
                        COMPILE_DEFINITIONS "L_${pat};SIZE=${size};MODEL=${model}"
                        INCLUDE_DIRECTORIES "${BUILTINS_SOURCE_DIR}"
                    )
                    list(APPEND BUILTINS_ARCH_SOURCES "${_helper}")
                endif()
            endforeach()
        endforeach()
    endforeach()
elseif (ARCH_PPC64LE)
    set(BUILTINS_ARCH_SOURCES
        ${BUILTINS_GENERIC_SOURCES}
        ppc/divtc3.c   ppc/fixtfdi.c    ppc/fixtfti.c    ppc/fixunstfdi.c
        ppc/fixunstfti.c ppc/floatditf.c ppc/floattitf.c ppc/floatunditf.c
        ppc/gcc_qadd.c ppc/gcc_qdiv.c   ppc/gcc_qmul.c   ppc/gcc_qsub.c
        ppc/multc3.c
    )
elseif (ARCH_RISCV64)
    set(BUILTINS_ARCH_SOURCES
        ${BUILTINS_GENERIC_SOURCES}
        ${BUILTINS_GENERIC_TF_SOURCES}
        cpu_model/riscv.c
        riscv/fp_mode.c
        riscv/save.S
        riscv/restore.S
        riscv/muldi3.S
    )
elseif (ARCH_S390X)
    set(BUILTINS_ARCH_SOURCES
        ${BUILTINS_GENERIC_SOURCES}
        ${BUILTINS_GENERIC_TF_SOURCES}
    )
elseif (ARCH_LOONGARCH64)
    set(BUILTINS_ARCH_SOURCES
        ${BUILTINS_GENERIC_SOURCES}
        ${BUILTINS_GENERIC_TF_SOURCES}
        loongarch/fp_mode.c
    )
elseif (ARCH_E2K)
    # MCST Elbrus 2000 — no architecture-specific builtins in upstream
    # compiler-rt, so we use the generic set (this matches the previous
    # external-cmake build, which used GENERIC_SOURCES + GENERIC_TF_SOURCES
    # via the e2k-linux-gnu target triple).
    set(BUILTINS_ARCH_SOURCES
        ${BUILTINS_GENERIC_SOURCES}
        ${BUILTINS_GENERIC_TF_SOURCES}
    )
else()
    message(FATAL_ERROR "Unsupported architecture for compiler-rt builtins")
endif()

# Filter: arch-specific sources (in subdirectories) replace any same-name generic .c
foreach (src ${BUILTINS_ARCH_SOURCES})
    get_filename_component(_dir "${src}" DIRECTORY)
    if (NOT "${_dir}" STREQUAL "")
        get_filename_component(_name "${src}" NAME)
        string(REGEX REPLACE "\\.S$"   ".c" _cname "${_name}")
        string(REGEX REPLACE "\\.cpp$" ".c" _cname "${_cname}")
        if (EXISTS "${BUILTINS_SOURCE_DIR}/${_cname}")
            list(REMOVE_ITEM BUILTINS_ARCH_SOURCES "${_cname}")
        endif()
    endif()
endforeach()

# BFloat16 builtin support depends on the compiler having a `__bf16` type for
# the target ABI. On x86_64 and aarch64 this is true since clang 15 (we use
# clang 21+). On ppc64le and s390x clang refuses `__bf16` ("not supported on
# this target") so we omit BF16 sources — no compiler-generated code on those
# arches will reference them.
if (ARCH_AMD64 OR ARCH_AARCH64)
    list(APPEND BUILTINS_ARCH_SOURCES ${BUILTINS_BF16_SOURCES})
endif()

_prepend_dir(BUILTINS_SOURCES "${BUILTINS_SOURCE_DIR}" ${BUILTINS_ARCH_SOURCES})

add_library(clang_rt_builtins STATIC ${BUILTINS_SOURCES})
target_include_directories(clang_rt_builtins PRIVATE
    "${BUILTINS_SOURCE_DIR}"
    "${ClickHouse_SOURCE_DIR}/contrib/llvm-project/third-party/siphash/include"
)
target_compile_options(clang_rt_builtins PRIVATE
    # These flags mirror BUILTIN_CFLAGS in
    # contrib/llvm-project/compiler-rt/lib/builtins/CMakeLists.txt
    # (see the "if (APPLE) ... else()" branch starting around line 894):
    #   * -fPIC                 ← COMPILER_RT_BUILTINS_ENABLE_PIC default ON
    #   * -fno-builtin          ← COMPILER_RT_HAS_FNO_BUILTIN_FLAG
    #   * -fvisibility=hidden   ← COMPILER_RT_BUILTINS_HIDE_SYMBOLS default ON
    #   * -fomit-frame-pointer  ← release builds (NOT COMPILER_RT_DEBUG)
    #   * -nostdinc++           ← COMPILER_RT_HAS_NOSTDINCXX_FLAG
    -fPIC
    -fno-builtin
    -fvisibility=hidden
    -fomit-frame-pointer
    -nostdinc++
    # Never instrument the builtins: they are called from arbitrary contexts,
    # including libc startup and sanitizer-runtime internals. Also marks the
    # target for the top-level FUZZER loop, which skips targets carrying
    # -fno-sanitize=all instead of appending -fsanitize=fuzzer-no-link.
    -fno-sanitize=all
    # Suppress all warnings — these are external sources we don't audit.
    -w
)
target_compile_definitions(clang_rt_builtins PRIVATE VISIBILITY_HIDDEN)
set_target_properties(clang_rt_builtins PROPERTIES
    C_STANDARD 11 CXX_STANDARD 17
    C_STANDARD_REQUIRED ON CXX_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF CXX_EXTENSIONS OFF
    ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}"
    OUTPUT_NAME "clang_rt_builtins"
)
add_library(ch_contrib::builtins ALIAS clang_rt_builtins)

# Add builtins to global-libs for build-order dependency. The actual --whole-archive
# linking is configured in cmake/linux/default_libs.cmake via CMAKE_EXE_LINKER_FLAGS,
# because $<LINK_LIBRARY:WHOLE_ARCHIVE,...> does not propagate through
# global-group's $<TARGET_PROPERTY:global-libs,INTERFACE_LINK_LIBRARIES> indirection.
target_link_libraries(global-libs INTERFACE clang_rt_builtins)

#
# ============================================================
# 2. Sanitizer / XRay common build setup
# ============================================================
#
# We only build sanitizer/XRay components when actually needed. Each runtime
# is a STATIC library bundling its own sources plus the relevant compiler-rt
# common-helper sources, matching the upstream layout (libclang_rt.asan.a,
# libclang_rt.msan.a, ...).

# $CACHE{}: contrib/CMakeLists.txt shadows WITH_COVERAGE to OFF in this scope,
# so read the cache-level option instead.
if (NOT (SANITIZE OR ENABLE_XRAY OR ENABLE_CFI_DIAGNOSTICS OR $CACHE{WITH_COVERAGE} OR ENABLE_CLICKHOUSE_PGO_GENERATE))
    return()
endif()

include(sources/sanitizer_common.cmake)
include(sources/interception.cmake)
include(sources/lsan.cmake)
include(sources/ubsan.cmake)
include(sources/asan.cmake)
include(sources/msan.cmake)
include(sources/tsan.cmake)
include(sources/tysan.cmake)
include(sources/xray.cmake)

# Common include directories shared by every sanitizer.
set(SANITIZER_INCLUDE_DIRS
    "${COMPILER_RT_DIR}/lib"
    "${COMPILER_RT_DIR}/include"
    "${ClickHouse_SOURCE_DIR}/contrib/llvm-project/third-party/siphash/include"
)

# Per-CFG flags shared by every sanitizer/XRay component.
#
# These mirror SANITIZER_COMMON_CFLAGS as constructed in
# contrib/llvm-project/compiler-rt/CMakeLists.txt (the block starting
# "Provide some common commandline flags for Sanitizer runtimes" near line 380),
# combined with SANITIZER_CFLAGS additions from
# contrib/llvm-project/compiler-rt/lib/sanitizer_common/CMakeLists.txt.
# Per-component additions (-fPIE, -ffreestanding, -msse4.2, RTTI for ubsan_cxx,
# ...) are applied separately on each target below — exactly as the upstream
# XYZ_CFLAGS variables in each lib/<component>/CMakeLists.txt do.
set(SANITIZER_COMMON_FLAGS
    # COMPILER_RT_HAS_FPIC_FLAG / COMPILER_RT_HAS_FNO_BUILTIN_FLAG / ...
    -fPIC
    -fno-builtin
    -fno-exceptions
    # RTTI is disabled by default in compiler-rt
    # (lib/sanitizer_common/CMakeLists.txt sets RTTI OFF; ubsan_cxx overrides).
    -fno-rtti
    # The query profiler uses frame-pointer-based stack unwinding under sanitizers
    # (via abseil), so sanitizer runtime frames (e.g. TSan interceptors) need frame
    # pointers too. Override compiler-rt's default -fomit-frame-pointer.
    -fno-omit-frame-pointer
    -funwind-tables
    # From upstream SANITIZER_COMMON_CFLAGS (compiler-rt/CMakeLists.txt): the runtimes run before thread
    # local storage is set up and inside interceptors and signal handlers, where reading the canary from
    # %fs is not safe and __stack_chk_fail is itself interposable.
    -fno-stack-protector
    -fvisibility=hidden
    # A sanitizer runtime must never itself be instrumented: it would recurse
    # into itself, and its early-init code runs before instrumentation runtimes
    # exist. This also marks the target for the top-level FUZZER loop, which
    # skips targets carrying -fno-sanitize=all instead of appending
    # -fsanitize=fuzzer-no-link (that would override this flag and re-enable
    # SanitizerCoverage).
    -fno-sanitize=all
    # Suppress all warnings — these are external sources we don't audit.
    -w
)

set(SANITIZER_COMMON_DEFS HAVE_RPC_XDR_H=0)

# Static musl: REAL() binds to renamed __real_* libc symbols at link time
# instead of dlsym() (see lib/interception/interception.h and the renaming
# step at the bottom of this file). A compile flag rather than a DEF so it
# reaches every runtime target, including the ones without SANITIZER_COMMON_DEFS.
if (USE_MUSL)
    list(APPEND SANITIZER_COMMON_FLAGS -DSANITIZER_STATIC_LIBC_INTERCEPTION=1)
endif()

#
# add_compiler_rt_runtime(<NAME> SOURCE_DIR <dir> SOURCES <files...>
#                          [CFLAGS <extra-cflags...>] [DEFS <extra-defs...>]
#                          [INCLUDE_DIRS <extra-include-dirs...>])
#
# Builds a STATIC library named clang_rt_<NAME> with our standard flags +
# extras. Sources are paths relative to SOURCE_DIR.
#
function(add_compiler_rt_runtime name)
    cmake_parse_arguments(ARG "" "SOURCE_DIR" "SOURCES;CFLAGS;DEFS;INCLUDE_DIRS" ${ARGN})

    if (NOT ARG_SOURCE_DIR OR NOT ARG_SOURCES)
        message(FATAL_ERROR "add_compiler_rt_runtime(${name}): SOURCE_DIR and SOURCES are required")
    endif()

    _prepend_dir(_full_sources "${ARG_SOURCE_DIR}" ${ARG_SOURCES})

    set(_target clang_rt_${name})
    add_library(${_target} STATIC ${_full_sources})

    target_include_directories(${_target} PRIVATE
        ${SANITIZER_INCLUDE_DIRS} ${ARG_INCLUDE_DIRS}
    )
    target_compile_options(${_target} PRIVATE
        ${SANITIZER_COMMON_FLAGS} ${ARG_CFLAGS}
    )
    target_compile_definitions(${_target} PRIVATE
        ${SANITIZER_COMMON_DEFS} ${ARG_DEFS}
    )
    set_target_properties(${_target} PROPERTIES
        C_STANDARD 11 CXX_STANDARD 17
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}"
        OUTPUT_NAME "${_target}"
    )
    # Add to global-libs so ninja knows the .a must exist before any executable
    # is linked. The .a path is also referenced from cmake/linux/default_libs.cmake's
    # CMAKE_EXE_LINKER_FLAGS so it gets the --whole-archive treatment; the link
    # libraries here are redundant for symbol resolution but cheap (the linker
    # deduplicates archive members) and necessary for build-order correctness.
    target_link_libraries(global-libs INTERFACE ${_target})
endfunction()

# Helper used by inline target definitions below (we don't go through
# add_compiler_rt_runtime when sources come from multiple lib/<X>/ directories).
function(_register_compiler_rt_target target)
    target_link_libraries(global-libs INTERFACE ${target})
endfunction()

#
# ============================================================
# 3. ASan
# ============================================================
#
if (SANITIZE STREQUAL "address" OR SANITIZE STREQUAL "address,undefined")
    # Combined sources for the main asan archive: preinit + main + sanitizer_common
    # + interception + lsan_common + ubsan helpers, all flat in one archive so
    # everything resolves with --whole-archive and no inter-archive ordering.
    #
    # Bundle list mirrors the OBJECT_LIBS list passed to add_compiler_rt_runtime
    # for clang_rt.asan in contrib/llvm-project/compiler-rt/lib/asan/CMakeLists.txt
    # (the "STATIC, NOT WIN32" branch):
    #   RTAsan_preinit, RTAsan, RTInterception, RTSanitizerCommon[+Libc/Coverage/
    #   Symbolizer], RTLSanCommon, RTUbsan.
    # asan_cxx is a separate archive for symbol-resolution reasons (a process
    # that overrides operator new/delete itself can skip linking asan_cxx).
    # asan_static is a separate archive holding only the static helpers
    # (asan_rtl_static.cpp + asan_rtl_x86_64.S) that the compiler emits direct
    # references to from instrumented code.
    set(_asan_combined
        # asan main runtime
        ${ASAN_PREINIT_SOURCES}
        ${ASAN_SOURCES}
    )
    if (NOT WIN32 AND NOT APPLE)
        list(APPEND _asan_combined ${ASAN_ASM_SOURCES})
    endif()
    set(_asan_combined_full "")
    foreach (s ${_asan_combined})
        list(APPEND _asan_combined_full "${ASAN_DIR}/${s}")
    endforeach()
    foreach (s ${SANITIZER_COMMON_SOURCES} ${SANITIZER_COMMON_LIBC_SOURCES}
                ${SANITIZER_COMMON_COVERAGE_SOURCES} ${SANITIZER_COMMON_SYMBOLIZER_SOURCES})
        list(APPEND _asan_combined_full "${SANCOMMON_DIR}/${s}")
    endforeach()
    foreach (s ${INTERCEPTION_SOURCES})
        list(APPEND _asan_combined_full "${INTERCEPTION_DIR}/${s}")
    endforeach()
    foreach (s ${LSAN_COMMON_SOURCES})
        list(APPEND _asan_combined_full "${LSAN_DIR}/${s}")
    endforeach()
    foreach (s ${UBSAN_SOURCES})
        list(APPEND _asan_combined_full "${UBSAN_DIR}/${s}")
    endforeach()

    add_library(clang_rt_asan STATIC ${_asan_combined_full})
    target_include_directories(clang_rt_asan PRIVATE ${SANITIZER_INCLUDE_DIRS})
    target_compile_options(clang_rt_asan PRIVATE ${SANITIZER_COMMON_FLAGS})
    target_compile_definitions(clang_rt_asan PRIVATE ${SANITIZER_COMMON_DEFS})
    set_target_properties(clang_rt_asan PROPERTIES
        C_STANDARD 11 CXX_STANDARD 17
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_asan)
    set(_interceptor_runtime clang_rt_asan)

    # asan_static — separate archive.
    set(_asan_static_full "${ASAN_DIR}/${ASAN_STATIC_SOURCES}")
    if (ARCH_AMD64)
        list(APPEND _asan_static_full "${ASAN_DIR}/${ASAN_STATIC_X86_64_ASM_SOURCES}")
    endif()
    add_library(clang_rt_asan_static STATIC ${_asan_static_full})
    target_include_directories(clang_rt_asan_static PRIVATE ${SANITIZER_INCLUDE_DIRS})
    target_compile_options(clang_rt_asan_static PRIVATE ${SANITIZER_COMMON_FLAGS})
    set_target_properties(clang_rt_asan_static PROPERTIES
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_asan_static)

    # asan_cxx — only asan_new_delete.cpp, RTTI disabled (matches upstream).
    add_library(clang_rt_asan_cxx STATIC "${ASAN_DIR}/${ASAN_CXX_SOURCES}")
    target_include_directories(clang_rt_asan_cxx PRIVATE ${SANITIZER_INCLUDE_DIRS})
    target_compile_options(clang_rt_asan_cxx PRIVATE ${SANITIZER_COMMON_FLAGS})
    set_target_properties(clang_rt_asan_cxx PROPERTIES
        CXX_STANDARD 17
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_asan_cxx)
endif()

#
# ============================================================
# 4. MSan
# ============================================================
#
if (SANITIZE STREQUAL "memory")
    # MSan main archive: msan + sanitizer_common + interception + ubsan helpers.
    #
    # Bundle list matches the SOURCES + $<TARGET_OBJECTS:...> entries for
    # clang_rt.msan (STATIC) in
    # contrib/llvm-project/compiler-rt/lib/msan/CMakeLists.txt:
    #   MSAN_RTL_SOURCES + RTInterception + RTSanitizerCommon[+Libc/Coverage/
    #   Symbolizer] + RTUbsan.
    # msan_cxx is a separate archive (matches clang_rt.msan_cxx upstream).
    set(_msan_combined_full "")
    foreach (s ${MSAN_SOURCES})
        list(APPEND _msan_combined_full "${MSAN_DIR}/${s}")
    endforeach()
    foreach (s ${SANITIZER_COMMON_SOURCES} ${SANITIZER_COMMON_LIBC_SOURCES}
                ${SANITIZER_COMMON_COVERAGE_SOURCES} ${SANITIZER_COMMON_SYMBOLIZER_SOURCES})
        list(APPEND _msan_combined_full "${SANCOMMON_DIR}/${s}")
    endforeach()
    foreach (s ${INTERCEPTION_SOURCES})
        list(APPEND _msan_combined_full "${INTERCEPTION_DIR}/${s}")
    endforeach()
    foreach (s ${UBSAN_SOURCES})
        list(APPEND _msan_combined_full "${UBSAN_DIR}/${s}")
    endforeach()

    add_library(clang_rt_msan STATIC ${_msan_combined_full})
    target_include_directories(clang_rt_msan PRIVATE ${SANITIZER_INCLUDE_DIRS})
    target_compile_options(clang_rt_msan PRIVATE
        ${SANITIZER_COMMON_FLAGS}
        # MSan-specific flags from MSAN_RTL_CFLAGS in
        # contrib/llvm-project/compiler-rt/lib/msan/CMakeLists.txt:
        #   * -fPIE         (NOT FreeBSD branch; required by MSan's shadow-memory
        #                    layout, which assumes a fixed, predictable PIE map)
        #   * -ffreestanding (avoids the compiler emitting calls to libc
        #                    functions that MSan needs to intercept)
        -fPIE
        -ffreestanding
        # -ffreestanding also turns off clang's default asynchronous unwind tables, which an unwind
        # started from a signal handler needs (musl-cmake pairs the two flags the same way).
        -fasynchronous-unwind-tables
    )
    target_compile_definitions(clang_rt_msan PRIVATE ${SANITIZER_COMMON_DEFS})
    set_target_properties(clang_rt_msan PROPERTIES
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_msan)
    set(_interceptor_runtime clang_rt_msan)

    add_library(clang_rt_msan_cxx STATIC "${MSAN_DIR}/${MSAN_CXX_SOURCES}")
    target_include_directories(clang_rt_msan_cxx PRIVATE ${SANITIZER_INCLUDE_DIRS})
    target_compile_options(clang_rt_msan_cxx PRIVATE
        ${SANITIZER_COMMON_FLAGS} -fPIE -ffreestanding -fasynchronous-unwind-tables
    )
    set_target_properties(clang_rt_msan_cxx PROPERTIES
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_msan_cxx)
endif()

#
# ============================================================
# 5. TSan
# ============================================================
#
if (SANITIZE STREQUAL "thread")
    # TSan main archive: tsan + per-arch low-level asm + sanitizer_common +
    # interception + ubsan helpers.
    #
    # Bundle list matches the SOURCES + $<TARGET_OBJECTS:...> entries for
    # clang_rt.tsan (STATIC) in
    # contrib/llvm-project/compiler-rt/lib/tsan/rtl/CMakeLists.txt:
    #   TSAN_SOURCES + TSAN_ASM_SOURCES + TSAN_PREINIT_SOURCES +
    #   RTInterception + RTSanitizerCommon[+Libc/Coverage/Symbolizer] + RTUbsan.
    # tsan_cxx is a separate archive (matches clang_rt.tsan_cxx upstream).
    set(_tsan_arch_asm "")
    if (ARCH_AMD64)
        set(_tsan_arch_asm ${TSAN_X86_64_ASM_SOURCES})
    elseif (ARCH_AARCH64)
        set(_tsan_arch_asm ${TSAN_AARCH64_ASM_SOURCES})
    elseif (ARCH_PPC64LE)
        set(_tsan_arch_asm ${TSAN_PPC64LE_ASM_SOURCES})
    elseif (ARCH_LOONGARCH64)
        set(_tsan_arch_asm ${TSAN_LOONGARCH64_ASM_SOURCES})
    elseif (ARCH_RISCV64)
        set(_tsan_arch_asm ${TSAN_RISCV64_ASM_SOURCES})
    elseif (ARCH_S390X)
        set(_tsan_arch_asm ${TSAN_S390X_ASM_SOURCES})
    endif()

    set(_tsan_combined_full "")
    foreach (s ${TSAN_SOURCES} ${TSAN_PREINIT_SOURCES} ${_tsan_arch_asm})
        list(APPEND _tsan_combined_full "${TSAN_DIR}/${s}")
    endforeach()
    foreach (s ${SANITIZER_COMMON_SOURCES} ${SANITIZER_COMMON_LIBC_SOURCES}
                ${SANITIZER_COMMON_COVERAGE_SOURCES} ${SANITIZER_COMMON_SYMBOLIZER_SOURCES})
        list(APPEND _tsan_combined_full "${SANCOMMON_DIR}/${s}")
    endforeach()
    foreach (s ${INTERCEPTION_SOURCES})
        list(APPEND _tsan_combined_full "${INTERCEPTION_DIR}/${s}")
    endforeach()
    foreach (s ${UBSAN_SOURCES})
        list(APPEND _tsan_combined_full "${UBSAN_DIR}/${s}")
    endforeach()

    # TSan-specific flag from TSAN_RTL_CFLAGS in
    # contrib/llvm-project/compiler-rt/lib/tsan/rtl/CMakeLists.txt:
    #   * -msse4.2 — gated by COMPILER_RT_HAS_MSSE4_2_FLAG; tsan_md5 / hash
    #                routines use SSE 4.2 intrinsics directly. Only meaningful
    #                on x86_64 — the flag is rejected by the compiler on other
    #                architectures, so gate it explicitly.
    set(_tsan_extra_flags "")
    if (ARCH_AMD64)
        list(APPEND _tsan_extra_flags -msse4.2)
    endif()

    add_library(clang_rt_tsan STATIC ${_tsan_combined_full})
    target_include_directories(clang_rt_tsan PRIVATE ${SANITIZER_INCLUDE_DIRS})
    target_compile_options(clang_rt_tsan PRIVATE ${SANITIZER_COMMON_FLAGS} ${_tsan_extra_flags})
    target_compile_definitions(clang_rt_tsan PRIVATE ${SANITIZER_COMMON_DEFS})
    set_target_properties(clang_rt_tsan PROPERTIES
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_tsan)
    set(_interceptor_runtime clang_rt_tsan)

    add_library(clang_rt_tsan_cxx STATIC "${TSAN_DIR}/${TSAN_CXX_SOURCES}")
    target_include_directories(clang_rt_tsan_cxx PRIVATE ${SANITIZER_INCLUDE_DIRS})
    target_compile_options(clang_rt_tsan_cxx PRIVATE ${SANITIZER_COMMON_FLAGS} ${_tsan_extra_flags})
    set_target_properties(clang_rt_tsan_cxx PROPERTIES
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_tsan_cxx)
endif()

#
# ============================================================
# 5a. TySan
# ============================================================
#
if (SANITIZE STREQUAL "type")
    # TySan archive: tysan + sanitizer_common + interception + ubsan helpers.
    #
    # Bundle list matches the SOURCES + OBJECT_LIBS entries for clang_rt.tysan
    # (STATIC, the non-Apple branch) in
    # contrib/llvm-project/compiler-rt/lib/tysan/CMakeLists.txt:
    #   TYSAN_SOURCES + RTInterception + RTSanitizerCommon[+Libc/Coverage/
    #   Symbolizer] + RTUbsan.
    set(_tysan_combined_full "")
    foreach (s ${TYSAN_SOURCES})
        list(APPEND _tysan_combined_full "${TYSAN_DIR}/${s}")
    endforeach()
    foreach (s ${SANITIZER_COMMON_SOURCES} ${SANITIZER_COMMON_LIBC_SOURCES}
                ${SANITIZER_COMMON_COVERAGE_SOURCES} ${SANITIZER_COMMON_SYMBOLIZER_SOURCES})
        list(APPEND _tysan_combined_full "${SANCOMMON_DIR}/${s}")
    endforeach()
    foreach (s ${INTERCEPTION_SOURCES})
        list(APPEND _tysan_combined_full "${INTERCEPTION_DIR}/${s}")
    endforeach()
    foreach (s ${UBSAN_SOURCES})
        list(APPEND _tysan_combined_full "${UBSAN_DIR}/${s}")
    endforeach()
    # tysan_aligned_alloc.cpp (ours) adds the interceptors of `aligned_alloc` and `memalign`
    # that the upstream runtime always compiles out.
    list(APPEND _tysan_combined_full "${CMAKE_CURRENT_SOURCE_DIR}/tysan_aligned_alloc.cpp")

    add_library(clang_rt_tysan STATIC ${_tysan_combined_full})
    target_include_directories(clang_rt_tysan PRIVATE ${SANITIZER_INCLUDE_DIRS})
    target_compile_options(clang_rt_tysan PRIVATE
        ${SANITIZER_COMMON_FLAGS}
        # TySan-specific flags from TYSAN_CFLAGS in
        # contrib/llvm-project/compiler-rt/lib/tysan/CMakeLists.txt, the same as for MSan:
        # -fPIE, and -ffreestanding so that the compiler emits no calls to the libc functions
        # that TySan intercepts.
        -fPIE
        -ffreestanding
        # -ffreestanding also turns off clang's default asynchronous unwind tables, which an unwind
        # started from a signal handler needs (musl-cmake pairs the two flags the same way).
        -fasynchronous-unwind-tables
    )
    target_compile_definitions(clang_rt_tysan PRIVATE ${SANITIZER_COMMON_DEFS})
    set_target_properties(clang_rt_tysan PROPERTIES
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_tysan)
    set(_interceptor_runtime clang_rt_tysan)
endif()

#
# ============================================================
# 6. UBSan (standalone)
# ============================================================
#
if (SANITIZE STREQUAL "undefined" OR ENABLE_CFI_DIAGNOSTICS)
    # UBSan standalone archive: ubsan + ubsan_standalone + preinit +
    # sanitizer_common + interception. Bundle list matches the OBJECT_LIBS for
    # clang_rt.ubsan_standalone (STATIC) in
    # contrib/llvm-project/compiler-rt/lib/ubsan/CMakeLists.txt:
    #   RTSanitizerCommon[+Libc/Coverage/Symbolizer] + RTUbsan +
    #   RTUbsan_standalone + RTInterception + ubsan_init_standalone_preinit.cpp.
    # ubsan_standalone_cxx is a separate archive (matches upstream).
    set(_ubsan_combined_full "")
    foreach (s ${UBSAN_SOURCES} ${UBSAN_STANDALONE_SOURCES} ubsan_init_standalone_preinit.cpp)
        list(APPEND _ubsan_combined_full "${UBSAN_DIR}/${s}")
    endforeach()
    foreach (s ${SANITIZER_COMMON_SOURCES} ${SANITIZER_COMMON_LIBC_SOURCES}
                ${SANITIZER_COMMON_COVERAGE_SOURCES} ${SANITIZER_COMMON_SYMBOLIZER_SOURCES})
        list(APPEND _ubsan_combined_full "${SANCOMMON_DIR}/${s}")
    endforeach()
    foreach (s ${INTERCEPTION_SOURCES})
        list(APPEND _ubsan_combined_full "${INTERCEPTION_DIR}/${s}")
    endforeach()

    add_library(clang_rt_ubsan_standalone STATIC ${_ubsan_combined_full})
    target_include_directories(clang_rt_ubsan_standalone PRIVATE ${SANITIZER_INCLUDE_DIRS})
    target_compile_options(clang_rt_ubsan_standalone PRIVATE ${SANITIZER_COMMON_FLAGS})
    target_compile_definitions(clang_rt_ubsan_standalone PRIVATE ${SANITIZER_COMMON_DEFS})
    set_target_properties(clang_rt_ubsan_standalone PROPERTIES
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_ubsan_standalone)

    set(_ubsan_cxx_full "")
    foreach (s ${UBSAN_CXX_SOURCES})
        list(APPEND _ubsan_cxx_full "${UBSAN_DIR}/${s}")
    endforeach()
    add_library(clang_rt_ubsan_standalone_cxx STATIC ${_ubsan_cxx_full})
    target_include_directories(clang_rt_ubsan_standalone_cxx PRIVATE ${SANITIZER_INCLUDE_DIRS})
    # ubsan_cxx is the only sanitizer component compiled with RTTI: it inspects
    # std::type_info at runtime to format type-mismatch reports. This matches
    # UBSAN_CXXFLAGS in contrib/llvm-project/compiler-rt/lib/ubsan/CMakeLists.txt
    # ("set_property(SOURCE ... PROPERTY COMPILE_FLAGS -frtti)" / "RTTI ON").
    set(_ubsan_cxx_flags ${SANITIZER_COMMON_FLAGS})
    list(REMOVE_ITEM _ubsan_cxx_flags -fno-rtti)
    list(APPEND _ubsan_cxx_flags -frtti)
    target_compile_options(clang_rt_ubsan_standalone_cxx PRIVATE ${_ubsan_cxx_flags})
    set_target_properties(clang_rt_ubsan_standalone_cxx PROPERTIES
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_ubsan_standalone_cxx)
endif()

#
# ============================================================
# 7. XRay
# ============================================================
#
if (ENABLE_XRAY)
    # XRay archive: common runtime + per-arch trampolines + sanitizer_common
    # (XRay reuses sanitizer_common's allocator and printing helpers).
    #
    # The logging modes (FDR, basic, profiling) are deliberately NOT bundled:
    # ClickHouse compiles with -fxray-modes=none (see
    # cmake/xray_instrumentation.cmake) and drives instrumentation through
    # custom handlers only. This archive is linked --whole-archive (the
    # runtime's init lives in a preinit_array entry nothing references), so
    # bundling a mode would run its static initializers in every executable;
    # xray_fdr_logging's initializer crashes at startup on musl.
    #
    # xray_reject_modes.cpp (ours) makes a request for one of the dropped modes
    # through XRAY_OPTIONS fail at startup instead of silently doing nothing.
    set(_xray_arch_cpp "")
    set(_xray_arch_asm "")
    if     (ARCH_AMD64)
        set(_xray_arch_cpp ${XRAY_X86_64_SOURCES})
        set(_xray_arch_asm ${XRAY_X86_64_ASM_SOURCES})
    elseif (ARCH_AARCH64)
        set(_xray_arch_cpp ${XRAY_AARCH64_SOURCES})
        set(_xray_arch_asm ${XRAY_AARCH64_ASM_SOURCES})
    elseif (ARCH_PPC64LE)
        set(_xray_arch_cpp ${XRAY_PPC64LE_SOURCES})
        set(_xray_arch_asm ${XRAY_PPC64LE_ASM_SOURCES})
    elseif (ARCH_RISCV64)
        set(_xray_arch_cpp ${XRAY_RISCV64_SOURCES})
        set(_xray_arch_asm ${XRAY_RISCV64_ASM_SOURCES})
    elseif (ARCH_S390X)
        set(_xray_arch_cpp ${XRAY_S390X_SOURCES})
        set(_xray_arch_asm ${XRAY_S390X_ASM_SOURCES})
    elseif (ARCH_LOONGARCH64)
        set(_xray_arch_cpp ${XRAY_LOONGARCH64_SOURCES})
        set(_xray_arch_asm ${XRAY_LOONGARCH64_ASM_SOURCES})
    endif()

    set(_xray_combined_full "")
    foreach (s ${XRAY_COMMON_SOURCES} ${_xray_arch_cpp} ${_xray_arch_asm})
        list(APPEND _xray_combined_full "${XRAY_DIR}/${s}")
    endforeach()
    foreach (s ${SANITIZER_COMMON_SOURCES} ${SANITIZER_COMMON_LIBC_SOURCES})
        list(APPEND _xray_combined_full "${SANCOMMON_DIR}/${s}")
    endforeach()
    list(APPEND _xray_combined_full "${CMAKE_CURRENT_SOURCE_DIR}/xray_reject_modes.cpp")

    add_library(clang_rt_xray STATIC ${_xray_combined_full})
    target_include_directories(clang_rt_xray PRIVATE ${SANITIZER_INCLUDE_DIRS})
    target_compile_options(clang_rt_xray PRIVATE ${SANITIZER_COMMON_FLAGS})
    # XRay-specific defines from XRAY_COMMON_DEFINITIONS in
    # contrib/llvm-project/compiler-rt/lib/xray/CMakeLists.txt:
    #   * SANITIZER_COMMON_NO_REDEFINE_BUILTINS — XRay reuses sanitizer_common
    #     but doesn't intercept libc; this disables the redefinitions.
    #   * XRAY_HAS_EXCEPTIONS=1 — enables EH-aware logging code paths.
    #   * XRAY_SUPPORTED=1 — gates the per-arch entry points.
    target_compile_definitions(clang_rt_xray PRIVATE
        ${SANITIZER_COMMON_DEFS}
        SANITIZER_COMMON_NO_REDEFINE_BUILTINS
        XRAY_HAS_EXCEPTIONS=1
        XRAY_SUPPORTED=1
    )
    set_target_properties(clang_rt_xray PROPERTIES
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    _register_compiler_rt_target(clang_rt_xray)
endif()

#
# ============================================================
# 8. Profile (coverage and PGO instrumentation runtime)
# ============================================================
#
# Source list mirrors PROFILE_SOURCES in
# contrib/llvm-project/compiler-rt/lib/profile/CMakeLists.txt (the
# non-baremetal, non-Windows branch). The COMPILER_RT_HAS_* defines replace
# upstream's configure-time probes - all four hold on Linux.
#
# The instrumented build for PGO (ENABLE_CLICKHOUSE_PGO_GENERATE) uses the same
# runtime. It puts -fprofile-generate into the flags of every target, and the
# runtime must not be instrumented itself (upstream does the same for an
# instrumented build of LLVM), hence -fno-profile-generate.
if ($CACHE{WITH_COVERAGE} OR ENABLE_CLICKHOUSE_PGO_GENERATE)
    add_compiler_rt_runtime(profile
        SOURCE_DIR "${COMPILER_RT_DIR}/lib/profile"
        SOURCES
            GCDAProfiling.c
            InstrProfiling.c
            InstrProfilingInternal.c
            InstrProfilingBuffer.c
            InstrProfilingFile.c
            InstrProfilingMerge.c
            InstrProfilingMergeFile.c
            InstrProfilingNameVar.c
            InstrProfilingVersionVar.c
            InstrProfilingWriter.c
            InstrProfilingPlatformAIX.c
            InstrProfilingPlatformDarwin.c
            InstrProfilingPlatformFuchsia.c
            InstrProfilingPlatformLinux.c
            InstrProfilingPlatformOther.c
            InstrProfilingPlatformWindows.c
            InstrProfilingRuntime.cpp
            InstrProfilingUtil.c
            InstrProfilingValue.c
        CFLAGS
            -fno-profile-generate
        DEFS
            COMPILER_RT_HAS_ATOMICS=1
            COMPILER_RT_HAS_FCNTL_LCK=1
            COMPILER_RT_HAS_FLOCK=1
            COMPILER_RT_HAS_UNAME=1
    )

    # `LLVM_PROFILE_FILE`: where the profile is written. Every coverage job in CI and the collection of
    # the profiles for PGO set it, and without it all processes write to `default.profraw` (`default_%m.profraw`
    # for PGO) in their current directory. Also `LLVM_PROFILE_VERBOSE`,
    # `LLVM_VP_*`, `GCOV_PREFIX` and `TMPDIR` for the `%t` pattern.
    clickhouse_allow_getenv(
        "${COMPILER_RT_DIR}/lib/profile/InstrProfilingFile.c"
        "${COMPILER_RT_DIR}/lib/profile/InstrProfilingUtil.c"
        "${COMPILER_RT_DIR}/lib/profile/InstrProfilingValue.c"
    )
endif()

#
# ============================================================
# 9. Static libc interception (musl)
# ============================================================
#
# In a static binary there is no dlsym() for the sanitizer runtime to find the
# real libc functions behind its interceptors. The runtimes above are compiled
# with SANITIZER_STATIC_LIBC_INTERCEPTION: REAL(func) binds to __real_<func> at
# link time, and (since there is no dynamic loader to patch call sites) the
# runtime also defines the bare intercepted name (e.g. `close`) itself, so that
# any reference to it - from application code or from musl internals - resolves
# to the interceptor at static link time. Here a copy of the musl archive is
# produced with the same names renamed to __real_<func>, so musl's own
# definitions stop competing with the runtime's and are only reachable through
# REAL(func). The renamed names are the union of two signals extracted from the
# runtime: its weak undefined __real_<func> references (every REAL(func) use)
# and its own strongly-defined bare names that also exist in musl. Most
# functions are covered by both (a normal INTERCEPTOR defines the bare name and
# uses REAL()), but a few are covered by only one side: TSan's
# setjmp/sigsetjmp on aarch64 are strongly defined without ever going through
# REAL() (an internal ASSIGN_REAL(setjmp, _setjmp) reuses another symbol's real
# pointer), while their _setjmp/__sigsetjmp counterparts are the reverse - used
# via REAL() in InitializeLongjmpXorKey through a bare DECLARE_REAL with no
# matching strong definition of their own. Missing either signal either leaves
# REAL(func) null or leaves musl's copy of the bare name in the archive to
# collide with the runtime's own definition at link time. References inside
# musl are renamed too, so libc-internal calls bypass the interceptors - the
# same binding behaviour as dynamic musl, where libc-internal calls are
# non-interposable.
#
# That "libc-internal calls bypass interceptors" behaviour is wrong for the
# plain allocation primitives (malloc/calloc/realloc/free and friends):
# unlike a purely-internal helper (e.g. printf calling strlen), the pointer
# they return escapes to the application - getline/getdelim allocate their
# buffer via musl's own internal realloc() call and hand it to the caller,
# who then frees it through the ordinary, interposed free(). Renaming these
# two references independently isn't possible (objcopy --redefine-syms
# renames every occurrence of a symbol name across the whole archive,
# definitions and call sites alike, with no way to rename musl's own
# malloc.c but leave getdelim.c's call to realloc alone), so instead these
# names are excluded from renaming entirely: TSan's runtime already strongly
# defines the bare names and never calls REAL() for any of them (it manages
# its own memory via direct mmap, not musl's allocator), so leaving musl's
# copies unrenamed means their defining objects are simply never extracted
# from the archive (nothing needs them - TSan's own definition already
# satisfies the bare name), while every musl-internal call site - getdelim,
# strdup, asprintf, realpath, or anything else - keeps resolving to the same
# interposed allocator the application will later call to free() the result.
# `sincos` is excluded as well, for a different reason: `sin` and `cos` are not
# intercepted and come from llvm-libc, so `__real_sincos` must be llvm-libc's
# `sincos` too (defined in contrib/libllvmlibc-cmake/math/real_sincos.cpp), or
# `sincos(x)` would disagree with `sin(x)` and `cos(x)` in the last bit. Its
# strong reference is still emitted, so that the llvm-libc member is linked.
#
# TySan is the exception: it keeps the allocator of the libc and its interceptors
# call REAL() for every one of these functions, so they are renamed like all the
# others. A musl-internal allocation (getdelim) then bypasses the interceptor and
# keeps the stale types of the memory, which TySan only sees through `char`
# accesses, and those never report.
# The linked libc is switched to the renamed archive in
# cmake/linux/default_libs.cmake (MUSL_LIBC_TARGET).
if (USE_MUSL AND _interceptor_runtime)
    if (SANITIZE STREQUAL "type")
        set(_musl_not_renamed "sincos")
    else()
        set(_musl_not_renamed "malloc|calloc|realloc|reallocarray|free|posix_memalign|aligned_alloc|valloc|pvalloc|memalign|sincos")
    endif()
    set(_musl_renames "${CMAKE_CURRENT_BINARY_DIR}/musl_interceptor_renames.txt")
    set(_musl_intercepted "${CMAKE_CURRENT_BINARY_DIR}/libmusl_intercepted.a")
    set(_musl_real_refs "${CMAKE_CURRENT_BINARY_DIR}/musl_real_refs.o")
    # The runtime's REAL() pointers reference __real_<func> weakly, and weak
    # references do not extract archive members. musl_real_refs.o carries a
    # strong reference to every renamed function so that the linker pulls them
    # in; the section itself is dropped again by --gc-sections.
    add_custom_command(
        OUTPUT "${_musl_intercepted}" "${_musl_real_refs}"
        COMMAND sh -c "set -e;\
            nm='${CMAKE_NM}';\
            $nm $<TARGET_FILE:${_interceptor_runtime}> | awk '$1 == \"w\" && $2 ~ /^__real_/ {print $2}' | sed -e 's/^__real_//' > real_refs.txt;\
            $nm --defined-only $<TARGET_FILE:${_interceptor_runtime}> | awk '$2 == \"T\" {print $3}' > strong_defs.txt;\
            cat real_refs.txt strong_defs.txt | sort -u > intercepted.txt;\
            $nm --defined-only $<TARGET_FILE:musl> | awk '{print $NF}' | sort -u > musl_defined.txt;\
            comm -12 intercepted.txt musl_defined.txt | grep -vx -E '${_musl_not_renamed}' > names.txt;\
            sed -e 's/.*/& __real_&/' names.txt > ${_musl_renames};\
            { echo '.section .rodata.musl_real_refs,\"a\"'; sed -e 's/.*/.quad __real_&/' names.txt; echo '.quad __real_sincos'; } > musl_real_refs.s;\
            ${CMAKE_C_COMPILER} --target=${CMAKE_C_COMPILER_TARGET} -c musl_real_refs.s -o ${_musl_real_refs}"
        # llvm-objcopy writes the members of a thin archive back to the files they point to, so it renames a regular copy.
        COMMAND ${CMAKE_COMMAND} -E rm -f musl_regular.a
        COMMAND ${CMAKE_AR} qcL musl_regular.a $<TARGET_FILE:musl>
        COMMAND ${CMAKE_OBJCOPY} --redefine-syms=${_musl_renames} musl_regular.a ${_musl_intercepted}
        COMMAND ${CMAKE_COMMAND} -E rm -f musl_regular.a
        DEPENDS musl ${_interceptor_runtime}
        WORKING_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}"
        COMMENT "Renaming intercepted libc functions to __real_* in the musl archive"
        VERBATIM
    )
    # The custom target only materializes the rule; it is deliberately NOT wired
    # into musl_intercepted via add_dependencies - that would form a target-level
    # cycle through global-libs (every static library links it). Consumers reach
    # the rule through the file-level dependency on the archive.
    add_custom_target(musl-intercepted-archive DEPENDS "${_musl_intercepted}")
    add_library(musl_intercepted STATIC IMPORTED GLOBAL)
    # Carry over musl's usage requirements: consumers get the headers and
    # definitions from the interface of this target, not from `musl`.
    get_target_property(_musl_includes musl INTERFACE_INCLUDE_DIRECTORIES)
    get_target_property(_musl_definitions musl INTERFACE_COMPILE_DEFINITIONS)
    set_target_properties(musl_intercepted PROPERTIES
        IMPORTED_LOCATION "${_musl_intercepted}"
        INTERFACE_LINK_LIBRARIES "${_musl_real_refs}"
        INTERFACE_INCLUDE_DIRECTORIES "${_musl_includes}"
        INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${_musl_includes}"
        INTERFACE_COMPILE_DEFINITIONS "${_musl_definitions}"
    )
endif()

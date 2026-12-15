# Experimental, for benchmarks only: build ClickHouse with an allocator other than jemalloc.
#
#   -DENABLE_JEMALLOC=0 -DALT_ALLOCATOR=<mimalloc|tcmalloc|snmalloc|rpmalloc|fibmalloc> -DALT_ALLOCATOR_SOURCE_DIR=<checkout of the allocator>
#
# The sources of the allocator are not in the repository: point ALT_ALLOCATOR_SOURCE_DIR to a checkout
# (for fibmalloc: to the directory made by its `scripts/standalone.py --headers-only --prefix <dir>`).
# The allocator is called through `alt_allocator.h` from `AllocationInterceptors.h`, `memory.h` and `malloc.cpp`
# in the same way as jemalloc: its functions are called directly, with memory tracking around them.

set (ALT_ALLOCATOR "" CACHE STRING "Alternative allocator for benchmarks: mimalloc, tcmalloc, snmalloc, rpmalloc or fibmalloc")
set (ALT_ALLOCATOR_SOURCE_DIR "" CACHE PATH "Checkout of the alternative allocator")
set (ALT_ALLOCATOR_DEFINES "" CACHE STRING "Extra compile definitions for the alternative allocator (a list)")

if (NOT ALT_ALLOCATOR)
    return ()
endif ()

if (ENABLE_JEMALLOC)
    message (FATAL_ERROR "ALT_ALLOCATOR requires -DENABLE_JEMALLOC=0")
endif ()
if (NOT EXISTS "${ALT_ALLOCATOR_SOURCE_DIR}")
    message (FATAL_ERROR "ALT_ALLOCATOR_SOURCE_DIR (${ALT_ALLOCATOR_SOURCE_DIR}) does not exist")
endif ()

set (SRC "${ALT_ALLOCATOR_SOURCE_DIR}")
set (SHIM_INCLUDE "${CMAKE_CURRENT_SOURCE_DIR}/include")

if (ALT_ALLOCATOR STREQUAL "mimalloc")
    set (ALT_MIMALLOC_STATS 1 CACHE STRING "mimalloc statistics level (MI_STATS): 0 is the default of a release build of mimalloc")
    # The single translation unit build, as in the static library of mimalloc's own CMake, with its defaults for a release build.
    add_library (_alt_allocator STATIC "${SRC}/src/static.c")
    target_include_directories (_alt_allocator SYSTEM PUBLIC "${SRC}/include")
    target_compile_definitions (_alt_allocator PRIVATE
        MI_BUILD_RELEASE MI_CMAKE_BUILD_TYPE=release MI_STATIC_LIB NDEBUG=1
        MI_DEFAULT_ALLOW_THP=2 MI_GUARDED=0 MI_HAS_UNISTDH=1 MI_PROFILE=1 MI_STATS=${ALT_MIMALLOC_STATS})
    if (USE_MUSL)
        target_compile_definitions (_alt_allocator PRIVATE MI_LIBC_MUSL=1)
    else ()
        target_compile_definitions (_alt_allocator PRIVATE MI_HAS_EXECINFOH=1)
    endif ()
    target_compile_options (_alt_allocator PRIVATE -O3 -fvisibility=hidden)
    if (ARCH_AARCH64)
        target_compile_options (_alt_allocator PRIVATE -mno-outline)
    endif ()
    target_compile_definitions (_alt_allocator PUBLIC ALT_ALLOCATOR_MIMALLOC=1)

elseif (ALT_ALLOCATOR STREQUAL "tcmalloc")
    enable_language (ASM)
    file (GLOB TCMALLOC_SOURCES "${SRC}/tcmalloc/*.cc" "${SRC}/tcmalloc/internal/*.cc")
    list (FILTER TCMALLOC_SOURCES EXCLUDE REGEX
        "(_test|_benchmark|_fuzz|_test_helper|test_util|_testing)\\.cc$|/mock_|/want_|/fake_|profile_marshaler|profile_builder|dump_cpu_slab|delay_injection|enable_heap_partitioning_default_on|malloc_hook_sanitizer")
    list (APPEND TCMALLOC_SOURCES "${SRC}/tcmalloc/internal/percpu_rseq_asm.S")
    list (APPEND TCMALLOC_SOURCES "${CMAKE_CURRENT_SOURCE_DIR}/tcmalloc_glue.cc")
    # Options of the allocator that upstream chooses by linking small "want_*" libraries.
    foreach (want ${ALT_TCMALLOC_WANT})
        list (APPEND TCMALLOC_SOURCES "${SRC}/tcmalloc/want_${want}.cc")
    endforeach ()

    add_library (_alt_allocator STATIC ${TCMALLOC_SOURCES})
    set_target_properties (_alt_allocator PROPERTIES CXX_STANDARD 17)
    target_include_directories (_alt_allocator SYSTEM PRIVATE "${SRC}")
    # Only the `TCMallocInternal*` functions: `malloc`, `free`, `operator new` and the others are defined by ClickHouse.
    set (ALT_TCMALLOC_PAGES "8K" CACHE STRING "tcmalloc logical page size: 8K (default), 32K or 256K")
    target_compile_definitions (_alt_allocator PRIVATE TCMALLOC_INTERNAL_METHODS_ONLY TCMALLOC_INTERNAL_${ALT_TCMALLOC_PAGES}_PAGES NDEBUG=1)
    target_compile_options (_alt_allocator PRIVATE -O2)
    target_link_options (_alt_allocator INTERFACE -Wl,--undefined=tcmallocGlueAnchor)
    target_link_libraries (_alt_allocator PRIVATE
        absl::base absl::bits absl::btree absl::cleanup absl::config absl::core_headers absl::dynamic_annotations
        absl::fixed_array absl::flat_hash_map absl::flat_hash_set absl::function_ref absl::hash absl::inlined_vector
        absl::int128 absl::malloc_internal absl::memory absl::nullability absl::optional absl::span absl::stacktrace
        absl::str_format absl::string_view absl::strings absl::symbolize absl::synchronization absl::time)
    target_compile_definitions (_alt_allocator PUBLIC ALT_ALLOCATOR_TCMALLOC=1)

elseif (ALT_ALLOCATOR STREQUAL "snmalloc")
    add_library (_alt_allocator STATIC "${CMAKE_CURRENT_SOURCE_DIR}/snmalloc_shim.cpp")
    target_include_directories (_alt_allocator SYSTEM PRIVATE "${SRC}/src")
    # As in snmalloc's own CMake for a static library in a release build.
    target_compile_definitions (_alt_allocator PRIVATE
        NDEBUG=1 SNMALLOC_STATIC_LIBRARY SNMALLOC_USE_PTHREAD_DESTRUCTORS SNMALLOC_USE_WAIT_ON_ADDRESS=1 SNMALLOC_HAS_LINUX_FUTEX_H
        SNMALLOC_HAS_LINUX_RANDOM_H SNMALLOC_PLATFORM_HAS_GETENTROPY SNMALLOC_NO_REALLOCARRAY SNMALLOC_NO_REALLOCARR)
    target_compile_options (_alt_allocator PRIVATE -O3 -fno-exceptions -fno-rtti -fomit-frame-pointer -ftls-model=initial-exec)
    target_compile_definitions (_alt_allocator PUBLIC ALT_ALLOCATOR_SNMALLOC=1)

elseif (ALT_ALLOCATOR STREQUAL "rpmalloc")
    add_library (_alt_allocator STATIC "${SRC}/rpmalloc/rpmalloc.c")
    target_include_directories (_alt_allocator SYSTEM PUBLIC "${SRC}/rpmalloc")
    target_compile_definitions (_alt_allocator PRIVATE NDEBUG=1 ENABLE_OVERRIDE=0 ENABLE_PRELOAD=0 _GNU_SOURCE=1)
    target_compile_options (_alt_allocator PRIVATE -O3)
    target_compile_definitions (_alt_allocator PUBLIC ALT_ALLOCATOR_RPMALLOC=1)

elseif (ALT_ALLOCATOR STREQUAL "fibmalloc")
    # Header-only, on top of the `micron` library of the same author. The directory is the standalone include tree:
    # `micron` at the commit that fibmalloc pins, with fibmalloc in `micron/memory/allocation/abcmalloc`.
    if (NOT EXISTS "${SRC}/include/fibmalloc.hpp")
        message (FATAL_ERROR "ALT_ALLOCATOR_SOURCE_DIR must be made by `scripts/standalone.py --headers-only --prefix <dir>` of fibmalloc")
    endif ()
    add_library (_alt_allocator STATIC "${CMAKE_CURRENT_SOURCE_DIR}/fibmalloc_shim.cpp")
    set_target_properties (_alt_allocator PROPERTIES CXX_STANDARD 23)
    target_include_directories (_alt_allocator SYSTEM PRIVATE "${SRC}/include")
    # `ABCMALLOC_DISABLE`: without the weak `malloc`, `free` and the others of fibmalloc, which ClickHouse defines itself.
    target_compile_definitions (_alt_allocator PRIVATE NDEBUG=1 ABCMALLOC_DISABLE)
    target_compile_options (_alt_allocator PRIVATE -O3 -fomit-frame-pointer -ftls-model=initial-exec)
    target_compile_definitions (_alt_allocator PUBLIC ALT_ALLOCATOR_FIBMALLOC=1)

else ()
    message (FATAL_ERROR "Unknown ALT_ALLOCATOR=${ALT_ALLOCATOR}")
endif ()

if (ALT_ALLOCATOR_DEFINES)
    target_compile_definitions (_alt_allocator PRIVATE ${ALT_ALLOCATOR_DEFINES})
endif ()

# The allocator must not be instrumented or go through wrappers that allocate.
if (WITHOUT_COVERAGE_FLAGS_LIST)
    target_compile_options (_alt_allocator PRIVATE ${WITHOUT_COVERAGE_FLAGS_LIST})
endif ()
# Bypass the `ThreadFuzzer` wrappers of the mutex functions with musl, as for jemalloc.
if (USE_MUSL)
    target_compile_definitions (_alt_allocator PRIVATE
        pthread_mutex_lock=__pthread_mutex_lock
        pthread_mutex_unlock=__pthread_mutex_unlock)
endif ()

target_include_directories (_alt_allocator SYSTEM PUBLIC "${SHIM_INCLUDE}")
add_library (ch_contrib::alt_allocator ALIAS _alt_allocator)
message (STATUS "Using the alternative allocator ${ALT_ALLOCATOR} from ${ALT_ALLOCATOR_SOURCE_DIR}")

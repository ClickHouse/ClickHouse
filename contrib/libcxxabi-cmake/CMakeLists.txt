set(LIBCXXABI_SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/llvm-project/libcxxabi")

set(SRCS
"${LIBCXXABI_SOURCE_DIR}/src/abort_message.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_aux_runtime.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_default_handlers.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_demangle.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_exception.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_exception_storage.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_guard.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_handlers.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_personality.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_thread_atexit.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_vector.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/cxa_virtual.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/fallback_malloc.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/private_typeinfo.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/stdlib_exception.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/stdlib_new_delete.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/stdlib_stdexcept.cpp"
"${LIBCXXABI_SOURCE_DIR}/src/stdlib_typeinfo.cpp"
)

if (OS_COSMOPOLITAN)
    # Cosmopolitan Libc has its own `__cxa_thread_atexit`, which its thread exit code calls into.
    list (REMOVE_ITEM SRCS "${LIBCXXABI_SOURCE_DIR}/src/cxa_thread_atexit.cpp")
endif ()

add_library(cxxabi ${SRCS})
set_target_properties(cxxabi PROPERTIES FOLDER "contrib/libcxxabi-cmake")

# Third party library may have substandard code.
target_compile_options(cxxabi PRIVATE -w)

target_include_directories(cxxabi SYSTEM BEFORE
    PUBLIC $<BUILD_INTERFACE:${LIBCXXABI_SOURCE_DIR}/include>
    PRIVATE $<BUILD_INTERFACE:${LIBCXXABI_SOURCE_DIR}/../libcxx/include>
    PRIVATE $<BUILD_INTERFACE:${LIBCXXABI_SOURCE_DIR}/../libcxx/src>
)
target_compile_definitions(cxxabi PRIVATE -D_LIBCPP_BUILDING_LIBRARY -DHAS_THREAD_LOCAL)
# If we don't disable UBSan, infinite recursion happens in dynamic_cast.
target_compile_options(cxxabi PRIVATE -nostdinc++ -fno-sanitize=undefined -Wno-macro-redefined)
# Demangling is very slow under MSan due to frame-pointers, it is OK to omit them for cxxabi anyway
target_compile_options(cxxabi PRIVATE -fomit-frame-pointer -momit-leaf-frame-pointer)
# We sacrifice origins tracking here to make demangling faster (unlikely that the origin will be here anyway)
if (SANITIZE STREQUAL "memory")
    target_compile_options(cxxabi PRIVATE -fno-sanitize-memory-track-origins)
endif()
target_link_libraries(cxxabi PUBLIC unwind)

# Enable capturing stack traces for all exceptions.
if (OS_WINDOWS)
    # Must match `contrib/libcxx-cmake`: without it `__cxa_guard_acquire` is compiled against
    # libc++'s Win32 threading API and asks for `__libcpp_mutex_lock(void **)`, which the rest of
    # the build - compiled against the pthread API that winpthreads provides - never defines.
    target_compile_definitions(cxxabi PRIVATE -D_LIBCPP_HAS_THREAD_API_PTHREAD=1)

    # `getentropy` for `cxa_thread_atexit.cpp`, see the header.
    set_source_files_properties("${LIBCXXABI_SOURCE_DIR}/src/cxa_thread_atexit.cpp" PROPERTIES
        COMPILE_OPTIONS "-include;${CMAKE_CURRENT_SOURCE_DIR}/getentropy_windows.h")
    target_link_libraries(cxxabi PRIVATE advapi32)
endif ()

if (OS_COSMOPOLITAN)
    # Must match `contrib/libcxx-cmake`, where the reasons are.
    target_compile_definitions(cxxabi PRIVATE -D_LIBCPP_HAS_THREAD_API_PTHREAD=1 -D_LIBCPP_PROVIDES_DEFAULT_RUNE_TABLE)
    target_include_directories(cxxabi SYSTEM BEFORE PRIVATE "${ClickHouse_SOURCE_DIR}/contrib/libcxx-cmake/cosmopolitan")
endif ()

target_compile_definitions(cxxabi PUBLIC -DSTD_EXCEPTION_HAS_STACK_TRACE=1)

if (USE_MUSL)
    target_compile_definitions(cxxabi PUBLIC -D_LIBCPP_HAS_MUSL_LIBC)
    add_dependencies(cxxabi musl-headers)
    # The arch dirs are not in the toolchain flags to avoid include order issues in musl's own build.
    target_include_directories(cxxabi SYSTEM BEFORE PRIVATE
        "${ClickHouse_SOURCE_DIR}/contrib/musl/arch/${MUSL_ARCH}"
        "${ClickHouse_SOURCE_DIR}/contrib/musl/arch/generic"
    )
endif()

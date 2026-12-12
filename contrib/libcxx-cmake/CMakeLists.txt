set(LIBCXX_SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/llvm-project/libcxx")
set(LIBCXX_BINARY_DIR "${ClickHouse_BINARY_DIR}/contrib/llvm-project/libcxx")
set(LIBCXX_GENERATED_INCLUDE_DIR "${LIBCXX_BINARY_DIR}/include/c++/v1")
set(LIBC_DIR "${ClickHouse_SOURCE_DIR}/contrib/llvm-project/libc")

set(SRCS
"${LIBCXX_SOURCE_DIR}/src/algorithm.cpp"
"${LIBCXX_SOURCE_DIR}/src/any.cpp"
"${LIBCXX_SOURCE_DIR}/src/atomic.cpp"
"${LIBCXX_SOURCE_DIR}/src/expected.cpp"
"${LIBCXX_SOURCE_DIR}/src/barrier.cpp"
"${LIBCXX_SOURCE_DIR}/src/bind.cpp"
"${LIBCXX_SOURCE_DIR}/src/call_once.cpp"
"${LIBCXX_SOURCE_DIR}/src/charconv.cpp"
"${LIBCXX_SOURCE_DIR}/src/chrono.cpp"
"${LIBCXX_SOURCE_DIR}/src/condition_variable.cpp"
"${LIBCXX_SOURCE_DIR}/src/condition_variable_destructor.cpp"
"${LIBCXX_SOURCE_DIR}/src/error_category.cpp"
"${LIBCXX_SOURCE_DIR}/src/exception.cpp"
"${LIBCXX_SOURCE_DIR}/src/experimental/keep.cpp"
"${LIBCXX_SOURCE_DIR}/src/filesystem/directory_entry.cpp"
"${LIBCXX_SOURCE_DIR}/src/filesystem/directory_iterator.cpp"
"${LIBCXX_SOURCE_DIR}/src/filesystem/filesystem_clock.cpp"
"${LIBCXX_SOURCE_DIR}/src/filesystem/filesystem_error.cpp"
"${LIBCXX_SOURCE_DIR}/src/filesystem/int128_builtins.cpp"
"${LIBCXX_SOURCE_DIR}/src/filesystem/operations.cpp"
"${LIBCXX_SOURCE_DIR}/src/filesystem/path.cpp"
"${LIBCXX_SOURCE_DIR}/src/fstream.cpp"
"${LIBCXX_SOURCE_DIR}/src/functional.cpp"
"${LIBCXX_SOURCE_DIR}/src/future.cpp"
"${LIBCXX_SOURCE_DIR}/src/hash.cpp"
"${LIBCXX_SOURCE_DIR}/src/ios.cpp"
"${LIBCXX_SOURCE_DIR}/src/ios.instantiations.cpp"
"${LIBCXX_SOURCE_DIR}/src/iostream.cpp"
"${LIBCXX_SOURCE_DIR}/src/locale.cpp"
"${LIBCXX_SOURCE_DIR}/src/memory.cpp"
"${LIBCXX_SOURCE_DIR}/src/memory_resource.cpp"
"${LIBCXX_SOURCE_DIR}/src/mutex.cpp"
"${LIBCXX_SOURCE_DIR}/src/mutex_destructor.cpp"
"${LIBCXX_SOURCE_DIR}/src/new.cpp"
"${LIBCXX_SOURCE_DIR}/src/new_handler.cpp"
"${LIBCXX_SOURCE_DIR}/src/new_helpers.cpp"
"${LIBCXX_SOURCE_DIR}/src/optional.cpp"
"${LIBCXX_SOURCE_DIR}/src/ostream.cpp"
"${LIBCXX_SOURCE_DIR}/src/print.cpp"
"${LIBCXX_SOURCE_DIR}/src/random.cpp"
"${LIBCXX_SOURCE_DIR}/src/random_shuffle.cpp"
"${LIBCXX_SOURCE_DIR}/src/regex.cpp"
"${LIBCXX_SOURCE_DIR}/src/ryu/d2fixed.cpp"
"${LIBCXX_SOURCE_DIR}/src/ryu/d2s.cpp"
"${LIBCXX_SOURCE_DIR}/src/ryu/f2s.cpp"
"${LIBCXX_SOURCE_DIR}/src/shared_mutex.cpp"
"${LIBCXX_SOURCE_DIR}/src/stdexcept.cpp"
"${LIBCXX_SOURCE_DIR}/src/string.cpp"
"${LIBCXX_SOURCE_DIR}/src/strstream.cpp"
"${LIBCXX_SOURCE_DIR}/src/system_error.cpp"
"${LIBCXX_SOURCE_DIR}/src/text_encoding.cpp"
"${LIBCXX_SOURCE_DIR}/src/thread.cpp"
"${LIBCXX_SOURCE_DIR}/src/typeinfo.cpp"
"${LIBCXX_SOURCE_DIR}/src/valarray.cpp"
"${LIBCXX_SOURCE_DIR}/src/variant.cpp"
"${LIBCXX_SOURCE_DIR}/src/vector.cpp"
"${LIBCXX_SOURCE_DIR}/src/verbose_abort.cpp"
)

# std::text_encoding is a C++26 feature; upstream builds libcxx sources with a newer standard
# than the project-wide one, so this file needs the standard raised explicitly.
set_source_files_properties("${LIBCXX_SOURCE_DIR}/src/text_encoding.cpp" PROPERTIES COMPILE_OPTIONS "-std=c++26")

configure_file("${LIBCXX_SOURCE_DIR}/include/__assertion_handler" "${LIBCXX_GENERATED_INCLUDE_DIR}/__assertion_handler" COPYONLY)
configure_file("${LIBCXX_SOURCE_DIR}/include/__config_site" "${LIBCXX_GENERATED_INCLUDE_DIR}/__config_site" COPYONLY)

set(_all_includes "${LIBCXX_GENERATED_INCLUDE_DIR}/__config_site" "${LIBCXX_GENERATED_INCLUDE_DIR}/__assertion_handler")

add_custom_target(generate-cxx-headers ALL DEPENDS ${_all_includes})

add_library(cxx-headers INTERFACE)
add_dependencies(cxx-headers generate-cxx-headers)
target_include_directories(cxx-headers INTERFACE ${LIBCXX_GENERATED_INCLUDE_DIR} ${LIBC_DIR})

if (OS_WINDOWS)
    # Windows-only pieces of libc++. `locale_win32.cpp` provides the `*_l` locale-aware CRT
    # functions (`strtoll_l`, `snprintf_l`, ...) that the Windows CRT does not have, and
    # `support.cpp` the `asprintf`/`vasprintf` used by `std::locale`'s number formatting.
    # `thread_win32.cpp` is deliberately absent - see the threading backend selected below.
    list (APPEND SRCS
        "${LIBCXX_SOURCE_DIR}/src/support/win32/locale_win32.cpp"
        "${LIBCXX_SOURCE_DIR}/src/support/win32/support.cpp"
    )
    # Like `text_encoding.cpp` above: it tests a `std::from_chars_result` as a `bool`, which is C++26.
    set_source_files_properties("${LIBCXX_SOURCE_DIR}/src/support/win32/locale_win32.cpp" PROPERTIES COMPILE_OPTIONS "-std=c++26")
endif ()

add_library(cxx ${SRCS})
set_target_properties(cxx PROPERTIES FOLDER "contrib/libcxx-cmake")

set(LIBC_NAMESPACE "__llvm_libc")

target_include_directories(cxx SYSTEM BEFORE PRIVATE $<BUILD_INTERFACE:${LIBCXX_SOURCE_DIR}/src>)
target_include_directories(cxx SYSTEM BEFORE PUBLIC  $<$<COMPILE_LANGUAGE:CXX>:$<BUILD_INTERFACE:${LIBCXX_SOURCE_DIR}/include>>)
target_compile_definitions(cxx PRIVATE -D_LIBCPP_BUILDING_LIBRARY -DLIBCXX_BUILDING_LIBCXXABI -DLIBC_NAMESPACE=${LIBC_NAMESPACE})
target_compile_definitions(cxx PUBLIC -D_LIBCPP_REMOVE_TRANSITIVE_INCLUDES=1)

if (OS_WINDOWS)
    # On Windows libc++ would otherwise default to its Win32 threading backend. Select the
    # pthread one instead, implemented by mingw-w64's winpthreads: ClickHouse calls pthread
    # interfaces directly in a number of places (thread naming, stack sizes,
    # `pthread_getattr_np`, ...), and with this backend `std::thread::native_handle()` is a
    # `pthread_t`, so those calls and the standard library agree on what a thread is. It also
    # keeps `src/support/win32/thread_win32.cpp` out of the build.
    #
    # PUBLIC, and not a line in `__config_site`, because every translation unit that includes a
    # libc++ header has to agree on the backend - it changes the layout of `std::thread` - and
    # `__config_site` lives in the `llvm-project` submodule, which we keep at upstream.
    target_compile_definitions(cxx PUBLIC -D_LIBCPP_HAS_THREAD_API_PTHREAD=1)
endif ()

if (OS_COSMOPOLITAN)
    # libc++ recognizes its platform by macros such as `__linux__`, and Cosmopolitan Libc defines none
    # of them: say what it would otherwise find out. PUBLIC for the same reason as on Windows above.
    #
    # Threads are pthreads, and the tables of `std::ctype<char>` are the ones of libc++.
    target_compile_definitions(cxx PUBLIC -D_LIBCPP_HAS_THREAD_API_PTHREAD=1 -D_LIBCPP_PROVIDES_DEFAULT_RUNE_TABLE)
    # `std::chrono::steady_clock` is `clock_gettime(CLOCK_MONOTONIC)`: libc++ looks for `_POSIX_TIMERS`,
    # which Cosmopolitan does not define (it has no `timer_create`).
    target_compile_definitions(cxx PRIVATE -D_LIBCPP_HAS_CLOCK_GETTIME)
    # The locale backend, see the header in this directory. It has to precede the headers of libc++.
    target_include_directories(cxx SYSTEM BEFORE PUBLIC $<$<COMPILE_LANGUAGE:CXX>:$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/cosmopolitan>>)
endif ()

# Enable capturing stack traces for all exceptions.
target_compile_definitions(cxx PUBLIC -DSTD_EXCEPTION_HAS_STACK_TRACE=1)

if (USE_MUSL)
    target_compile_definitions(cxx PUBLIC -D_LIBCPP_HAS_MUSL_LIBC=1)
    add_dependencies(cxx musl-headers)
    # The arch dirs are not in the toolchain flags to avoid include order issues in musl's own build.
    target_include_directories(cxx SYSTEM BEFORE PRIVATE
        "${ClickHouse_SOURCE_DIR}/contrib/musl/arch/${MUSL_ARCH}"
        "${ClickHouse_SOURCE_DIR}/contrib/musl/arch/generic"
    )
endif ()

target_compile_options(cxx PUBLIC $<$<COMPILE_LANGUAGE:CXX>:-nostdinc++>)

# Third party library may have substandard code.
target_compile_options(cxx PRIVATE -w)

# Enable support for Clang-Thread-Safety-Analysis in libcxx
target_compile_definitions(cxx PUBLIC -D_LIBCPP_ENABLE_THREAD_SAFETY_ANNOTATIONS)

target_link_libraries(cxx PUBLIC cxx-headers)
target_link_libraries(cxx PUBLIC cxxabi)

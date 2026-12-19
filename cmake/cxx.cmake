# Enable libcxx hardening, see https://libcxx.llvm.org/Hardening.html
if (CMAKE_BUILD_TYPE_UC STREQUAL "DEBUG")
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -D_LIBCPP_HARDENING_MODE=_LIBCPP_HARDENING_MODE_EXTENSIVE")
else ()
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -D_LIBCPP_HARDENING_MODE=_LIBCPP_HARDENING_MODE_FAST")
endif ()

set (SILK_SUPPORTED OFF)
if (OS_LINUX AND (ARCH_AARCH64 OR (ARCH_AMD64 AND X86_ARCH_LEVEL VERSION_GREATER_EQUAL 2)))
    set (SILK_SUPPORTED ON)
endif ()

set (ENABLE_SILK_DEFAULT OFF)
if (SILK_SUPPORTED AND ENABLE_LIBRARIES)
    set (ENABLE_SILK_DEFAULT ON)
endif ()
option (ENABLE_SILK "Use the Silk fiber library" ${ENABLE_SILK_DEFAULT})

if (ENABLE_SILK AND NOT SILK_SUPPORTED)
    message (FATAL_ERROR "ENABLE_SILK requires Linux on x86-64-v2 or AArch64")
endif ()

if (ENABLE_SILK AND NOT EXISTS "${ClickHouse_SOURCE_DIR}/contrib/silk/include")
    message (FATAL_ERROR "ENABLE_SILK requires the contrib/silk submodule, pass -DENABLE_SILK=0 to build without Silk")
endif ()

if (ENABLE_SILK)
    # _LIBCPP_HAS_THREAD_API_PTHREAD=0 disables libc++abi's recursive static initialization check: it compares OS thread ids, which fibers share.
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -D_LIBCPP_HAS_THREAD_API_EXTERNAL=1 -D_LIBCPP_HAS_THREAD_API_PTHREAD=0 -isystem ${ClickHouse_SOURCE_DIR}/base/libcxx-external-threading")
endif ()

# The ClickHouse libc++ can stop <vector>, <ostream>, <thread> and <chrono> from including the std::format machinery.
# A file that uses std::format, std::print or operator<< of a std::chrono type then includes <format>.
option (LIBCXX_NO_TRANSITIVE_FORMAT_INCLUDE "Do not include std::format machinery from <vector>, <ostream>, <thread> and <chrono>" ON)
if (LIBCXX_NO_TRANSITIVE_FORMAT_INCLUDE)
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -D_LIBCPP_NO_TRANSITIVE_FORMAT_INCLUDE")
endif ()

disable_dummy_launchers_if_needed()
add_subdirectory(contrib/libcxxabi-cmake)
add_subdirectory(contrib/libcxx-cmake)
enable_dummy_launchers_if_needed()

# Exception handling library is embedded into libcxxabi.

target_link_libraries(global-libs INTERFACE cxx cxxabi)

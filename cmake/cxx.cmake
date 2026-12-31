# Enable libcxx hardening, see https://libcxx.llvm.org/Hardening.html
if (CMAKE_BUILD_TYPE_UC STREQUAL "DEBUG")
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -D_LIBCPP_HARDENING_MODE=_LIBCPP_HARDENING_MODE_EXTENSIVE")
else ()
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -D_LIBCPP_HARDENING_MODE=_LIBCPP_HARDENING_MODE_FAST")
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

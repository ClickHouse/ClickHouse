include("${ClickHouse_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")

# The implementation of DEFLATE and of the zlib and gzip formats: the replacement of `zlib-ng` and `libdeflate`.
# It depends only on the headers from `base`, so the third-party libraries can link with it.
add_headers_and_sources(clickhouse_deflate .)
add_headers_and_sources(clickhouse_deflate compat)

function (add_deflate_library name)
    add_library(${name} ${ARGN} ${clickhouse_deflate_headers} ${clickhouse_deflate_sources})
    target_include_directories(${name}
        PRIVATE
            "${ClickHouse_SOURCE_DIR}/src"
            "${ClickHouse_SOURCE_DIR}/base")
    # The header of the API of zlib is in C, and it follows zlib in every name and type.
    target_include_directories(${name} SYSTEM PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/compat")
endfunction ()

if (ENABLE_FUZZING)
    add_subdirectory (fuzzers)
endif ()

# The API of zlib (`compat/zlib.h`) for the third-party libraries is the target `ch_contrib::zlib`:
# see `contrib/CMakeLists.txt`.
#
# In the clang-tidy build, a library defined under `src` is analyzed and not compiled (see `cmake/clang_tidy.cmake`).
# This one cannot be such a library, because the third-party code links with it:
# - the code generators `protoc` and `grpc_cpp_plugin` do, and they are really linked and run;
# - CMake makes every command that generates a source of a target wait for all libraries the target links with
#   (the gRPC services, the protocol of Arrow Flight), so generating the sources would run clang-tidy on this library,
#   and the clang-tidy check of the merge queue refuses that
#   (see `assert_no_clang_tidy` in `ci/jobs/scripts/clang_tidy_changed_files.py`).
# So in the clang-tidy build the library is compiled and not analyzed, as the third-party zlib was,
# and the analysis is done on a second target with the same sources, which nothing links with.
#
# It has to be the last thing in this file: the rest of the directory is switched to the original launchers.
if (USE_CLANG_TIDY)
    add_deflate_library(clickhouse_deflate_clang_tidy OBJECT)
    unset (CMAKE_CXX_CLANG_TIDY)
    disable_dummy_launchers_if_needed()
endif ()

add_deflate_library(clickhouse_deflate)

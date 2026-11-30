include("${ClickHouse_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")

# The implementation of DEFLATE and of the zlib and gzip formats: the replacement of `zlib-ng` and `libdeflate`.
# It depends only on the headers from `base`, so the third-party libraries can link with it.
add_headers_and_sources(clickhouse_deflate .)
add_headers_and_sources(clickhouse_deflate compat)

add_library(clickhouse_deflate ${clickhouse_deflate_headers} ${clickhouse_deflate_sources})
target_include_directories(clickhouse_deflate
    PRIVATE
        "${ClickHouse_SOURCE_DIR}/src"
        "${ClickHouse_SOURCE_DIR}/base")
# The header of the API of zlib is in C, and it follows zlib in every name and type.
target_include_directories(clickhouse_deflate SYSTEM PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/compat")

# The API of zlib (`compat/zlib.h`) for the third-party libraries is the target `ch_contrib::zlib`:
# see `contrib/CMakeLists.txt`.

if (ENABLE_FUZZING)
    add_subdirectory (fuzzers)
endif ()

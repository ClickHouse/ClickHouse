include("${ClickHouse_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")

# The implementation of the bzip2 format: the replacement of `libbzip2`.
# It depends only on the headers from `base` and on the checksums of `clickhouse_deflate`,
# so the third-party libraries can link with it.
add_headers_and_sources(clickhouse_bzip2 .)
add_headers_and_sources(clickhouse_bzip2 compat)

add_library(clickhouse_bzip2 ${clickhouse_bzip2_headers} ${clickhouse_bzip2_sources})
target_include_directories(clickhouse_bzip2
    PRIVATE
        "${ClickHouse_SOURCE_DIR}/src"
        "${ClickHouse_SOURCE_DIR}/base")
# The header of the API of libbzip2 is in C, and it follows libbzip2 in every name and type.
target_include_directories(clickhouse_bzip2 SYSTEM PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/compat")
target_link_libraries(clickhouse_bzip2 PRIVATE clickhouse_deflate)

# The API of libbzip2 for the third-party libraries written against it: `libarchive` and Boost.Iostreams in `avro`.
add_library(clickhouse_bzip2_compat INTERFACE)
target_include_directories(clickhouse_bzip2_compat SYSTEM INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}/compat")
target_link_libraries(clickhouse_bzip2_compat INTERFACE clickhouse_bzip2)

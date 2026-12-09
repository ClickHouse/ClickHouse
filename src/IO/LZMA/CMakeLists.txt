include("${ClickHouse_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")

# The implementation of LZMA, LZMA2 and the `.xz` format.
# It depends only on the headers from `base`, so the third-party libraries can link with it.
add_headers_and_sources(clickhouse_lzma .)
add_headers_and_sources(clickhouse_lzma compat)

add_library(clickhouse_lzma ${clickhouse_lzma_headers} ${clickhouse_lzma_sources})
target_include_directories(clickhouse_lzma
    PRIVATE
        "${ClickHouse_SOURCE_DIR}/src"
        "${ClickHouse_SOURCE_DIR}/base"
        "${CMAKE_CURRENT_SOURCE_DIR}/compat")

# The API of liblzma for the third-party libraries written in C: `libarchive`, `minizip-ng`, and Boost.Iostreams in `avro`.
add_library(clickhouse_lzma_compat INTERFACE)
target_include_directories(clickhouse_lzma_compat SYSTEM INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}/compat")
target_link_libraries(clickhouse_lzma_compat INTERFACE clickhouse_lzma)

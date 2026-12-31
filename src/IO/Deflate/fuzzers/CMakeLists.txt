# The fuzzers of the library link only with it, not with the rest of ClickHouse, so they keep their own binaries.
set (FUZZER_OWN_BINARY ON)

clickhouse_add_executable (deflate_decompress_fuzzer deflate_decompress_fuzzer.cpp)
target_link_libraries (deflate_decompress_fuzzer PRIVATE ch_contrib::zlib)
target_include_directories (deflate_decompress_fuzzer PRIVATE "${ClickHouse_SOURCE_DIR}/src" "${ClickHouse_SOURCE_DIR}/base")

clickhouse_add_executable (deflate_compress_fuzzer deflate_compress_fuzzer.cpp)
target_link_libraries (deflate_compress_fuzzer PRIVATE ch_contrib::zlib)
target_include_directories (deflate_compress_fuzzer PRIVATE "${ClickHouse_SOURCE_DIR}/src" "${ClickHouse_SOURCE_DIR}/base")

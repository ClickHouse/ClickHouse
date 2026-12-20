# The fuzzers of the bzip2 library link only with it, not with the rest of ClickHouse.
clickhouse_add_executable (bzip2_decompress_fuzzer bzip2_decompress_fuzzer.cpp)
target_link_libraries (bzip2_decompress_fuzzer PRIVATE clickhouse_bzip2)
target_include_directories (bzip2_decompress_fuzzer PRIVATE "${ClickHouse_SOURCE_DIR}/src" "${ClickHouse_SOURCE_DIR}/base")

clickhouse_add_executable (bzip2_compress_fuzzer bzip2_compress_fuzzer.cpp)
target_link_libraries (bzip2_compress_fuzzer PRIVATE clickhouse_bzip2)
target_include_directories (bzip2_compress_fuzzer PRIVATE "${ClickHouse_SOURCE_DIR}/src" "${ClickHouse_SOURCE_DIR}/base")

clickhouse_add_executable (lzma_decompress_fuzzer lzma_decompress_fuzzer.cpp)
target_link_libraries (lzma_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (protobuf_wire_fuzzer protobuf_wire_fuzzer.cpp)
target_link_libraries (protobuf_wire_fuzzer PRIVATE dbms)

clickhouse_add_executable (zip_archive_reader_fuzzer zip_archive_reader_fuzzer.cpp)
target_link_libraries (zip_archive_reader_fuzzer PRIVATE dbms)

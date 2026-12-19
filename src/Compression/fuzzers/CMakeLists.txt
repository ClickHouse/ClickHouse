clickhouse_add_executable (compressed_buffer_fuzzer compressed_buffer_fuzzer.cpp)
target_link_libraries (compressed_buffer_fuzzer PRIVATE dbms)

clickhouse_add_executable (lz4_decompress_fuzzer lz4_decompress_fuzzer.cpp)
target_link_libraries (lz4_decompress_fuzzer PUBLIC dbms ch_contrib::lz4)

clickhouse_add_executable (lz4_compress_fuzzer lz4_compress_fuzzer.cpp)
target_link_libraries (lz4_compress_fuzzer PUBLIC dbms ch_contrib::lz4)

clickhouse_add_executable (delta_decompress_fuzzer delta_decompress_fuzzer.cpp)
target_link_libraries (delta_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (double_delta_decompress_fuzzer double_delta_decompress_fuzzer.cpp)
target_link_libraries (double_delta_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (encrypted_decompress_fuzzer encrypted_decompress_fuzzer.cpp)
target_link_libraries (encrypted_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (gcd_decompress_fuzzer gcd_decompress_fuzzer.cpp)
target_link_libraries (gcd_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (byte_stream_split_decompress_fuzzer byte_stream_split_decompress_fuzzer.cpp)
target_link_libraries (byte_stream_split_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (gorilla_decompress_fuzzer gorilla_decompress_fuzzer.cpp)
target_link_libraries (gorilla_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (t64_decompress_fuzzer t64_decompress_fuzzer.cpp)
target_link_libraries (t64_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (fpc_decompress_fuzzer fpc_decompress_fuzzer.cpp)
target_link_libraries (fpc_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (multiple_decompress_fuzzer multiple_decompress_fuzzer.cpp)
target_link_libraries (multiple_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (alp_decompress_fuzzer alp_decompress_fuzzer.cpp)
target_link_libraries (alp_decompress_fuzzer PRIVATE dbms)

# The fuzzer calls getCompressionCodecSZ3, which is only compiled when SZ3 is enabled (USE_SZ3), so only
# build this target when the SZ3 contrib is available - otherwise the build would fail to link with SZ3 off.
if (TARGET ch_contrib::sz3)
    clickhouse_add_executable (sz3_decompress_fuzzer sz3_decompress_fuzzer.cpp)
    target_link_libraries (sz3_decompress_fuzzer PRIVATE dbms)
endif ()

clickhouse_add_executable (wallaby_decompress_fuzzer wallaby_decompress_fuzzer.cpp)
target_link_libraries (wallaby_decompress_fuzzer PRIVATE dbms)

clickhouse_add_executable (minlz_fuzzer minlz_fuzzer.cpp)
target_link_libraries (minlz_fuzzer PRIVATE dbms)

clickhouse_add_executable (pco_decompress_fuzzer pco_decompress_fuzzer.cpp)
target_link_libraries (pco_decompress_fuzzer PRIVATE dbms)

# One target for the codecs that a method byte selects; the nightly job runs an instance per codec, see `CODEC_FUZZER_METHODS`.
clickhouse_add_executable (codec_by_method_fuzzer codec_by_method_fuzzer.cpp)
target_link_libraries (codec_by_method_fuzzer PRIVATE dbms)

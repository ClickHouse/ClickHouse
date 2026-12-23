
clickhouse_add_executable (mergetree_checksum_fuzzer mergetree_checksum_fuzzer.cpp)
target_link_libraries (mergetree_checksum_fuzzer PRIVATE dbms)

clickhouse_add_executable (columns_description_fuzzer columns_description_fuzzer.cpp)
target_link_libraries (columns_description_fuzzer PRIVATE dbms)

clickhouse_add_executable (skip_index_granule_fuzzer skip_index_granule_fuzzer.cpp)
target_link_libraries (skip_index_granule_fuzzer PRIVATE clickhouse_functions dbms)

clickhouse_add_executable (replication_log_fuzzer replication_log_fuzzer.cpp)
target_link_libraries (replication_log_fuzzer PRIVATE dbms)

# `src/Storages` is added before the target `clickhouse_pulsar_proto` is defined.
if (USE_PULSAR)
    clickhouse_add_executable (pulsar_frame_fuzzer pulsar_frame_fuzzer.cpp)
    target_link_libraries (pulsar_frame_fuzzer PRIVATE dbms clickhouse_pulsar_proto)
endif()

if (USE_HDFS)
    clickhouse_add_executable (hdfs_rpc_fuzzer hdfs_rpc_fuzzer.cpp)
    target_link_libraries (hdfs_rpc_fuzzer PRIVATE dbms)
endif()

# The Kafka protocol client is compiled everywhere except Windows, regardless of `USE_KAFKA` (see `src/CMakeLists.txt`).
if (NOT OS_WINDOWS)
    clickhouse_add_executable (kafka_response_fuzzer kafka_response_fuzzer.cpp)
    target_link_libraries (kafka_response_fuzzer PRIVATE dbms)

    clickhouse_add_executable (kafka_record_batch_fuzzer kafka_record_batch_fuzzer.cpp)
    target_link_libraries (kafka_record_batch_fuzzer PRIVATE dbms)
endif()

# The Iceberg reader is compiled only with Avro.
if (USE_AVRO)
    clickhouse_add_executable (iceberg_metadata_fuzzer iceberg_metadata_fuzzer.cpp)
    target_link_libraries (iceberg_metadata_fuzzer PRIVATE clickhouse_functions dbms)

    clickhouse_add_executable (iceberg_manifest_fuzzer iceberg_manifest_fuzzer.cpp)
    target_link_libraries (iceberg_manifest_fuzzer PRIVATE clickhouse_functions dbms)
endif()

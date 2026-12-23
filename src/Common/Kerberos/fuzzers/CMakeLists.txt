# The Kerberos code is in `clickhouse_common_io`, so the fuzzer links only with it.
clickhouse_add_executable (kerberos_fuzzer kerberos_fuzzer.cpp)
target_link_libraries (kerberos_fuzzer PRIVATE clickhouse_common_io)

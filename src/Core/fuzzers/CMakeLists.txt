clickhouse_add_executable (names_and_types_fuzzer names_and_types_fuzzer.cpp)
target_link_libraries (names_and_types_fuzzer PRIVATE dbms)

clickhouse_add_executable (mysql_protocol_fuzzer mysql_protocol_fuzzer.cpp)
target_link_libraries (mysql_protocol_fuzzer PRIVATE dbms)

clickhouse_add_executable (postgres_protocol_fuzzer postgres_protocol_fuzzer.cpp)
target_link_libraries (postgres_protocol_fuzzer PRIVATE dbms)

clickhouse_add_executable (mssql_values_fuzzer mssql_values_fuzzer.cpp)
target_link_libraries (mssql_values_fuzzer PRIVATE dbms)

clickhouse_add_executable (mssql_tokens_fuzzer mssql_tokens_fuzzer.cpp)
target_link_libraries (mssql_tokens_fuzzer PRIVATE dbms)

clickhouse_add_executable (oracle_session_fuzzer oracle_session_fuzzer.cpp)
target_link_libraries (oracle_session_fuzzer PRIVATE dbms)

clickhouse_add_executable (oracle_values_fuzzer oracle_values_fuzzer.cpp)
target_link_libraries (oracle_values_fuzzer PRIVATE dbms)

clickhouse_add_executable (native_hello_fuzzer native_hello_fuzzer.cpp)
target_link_libraries (native_hello_fuzzer PRIVATE dbms)

if (USE_MONGODB)
    clickhouse_add_executable (bson_fuzzer bson_fuzzer.cpp)
    target_link_libraries (bson_fuzzer PRIVATE dbms)

    clickhouse_add_executable (mongodb_reply_fuzzer mongodb_reply_fuzzer.cpp)
    target_link_libraries (mongodb_reply_fuzzer PRIVATE dbms)
endif()

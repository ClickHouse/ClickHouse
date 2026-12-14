clickhouse_add_executable (names_and_types_fuzzer names_and_types_fuzzer.cpp)
target_link_libraries (names_and_types_fuzzer PRIVATE dbms)

if (USE_MONGODB)
    clickhouse_add_executable (bson_fuzzer bson_fuzzer.cpp)
    target_link_libraries (bson_fuzzer PRIVATE dbms)

    clickhouse_add_executable (mongodb_reply_fuzzer mongodb_reply_fuzzer.cpp)
    target_link_libraries (mongodb_reply_fuzzer PRIVATE dbms)
endif()

clickhouse_add_executable (native_hello_fuzzer native_hello_fuzzer.cpp)
target_link_libraries (native_hello_fuzzer PRIVATE dbms)

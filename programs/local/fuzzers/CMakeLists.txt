# Own binaries, not targets of `clickhouse-fuzzers`: `clickhouse_fuzzer.cpp` sets the sanitizer default options
# (base/base/sanitizer_options.h), which apply to the whole binary, and replaces `ClientBase::runLibFuzzer`.
set (FUZZER_OWN_BINARY ON)

set (LOGICAL_ERROR_REPORTER "${ClickHouse_SOURCE_DIR}/src/Fuzzers/LogicalErrorReporter.cpp")

clickhouse_add_executable(clickhouse_fuzzer clickhouse_fuzzer.cpp ${LOGICAL_ERROR_REPORTER})
# Runs `clickhouse local` like `clickhouse_fuzzer`, with the hooks of `clickhouse_fuzzer.cpp` defined.
clickhouse_add_executable(mergetree_part_fuzzer clickhouse_fuzzer.cpp mergetree_part_fuzzer.cpp ${LOGICAL_ERROR_REPORTER})

foreach (target clickhouse_fuzzer mergetree_part_fuzzer)
    target_include_directories (${target} PRIVATE ..)

    target_link_libraries(${target} PRIVATE clickhouse-local-lib)

    target_link_libraries(${target} PRIVATE common dbms)

    # `clickhouse_fuzzer.cpp` shuts the server down before `exit` destroys the static objects.
    target_link_options(${target} PRIVATE -Wl,--wrap=exit -Wl,--wrap=main)

    if (TARGET ch_contrib::jemalloc)
        target_link_libraries(${target} PRIVATE ch_contrib::jemalloc)
    endif()
endforeach()

include("${ClickHouse_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")

add_headers_and_sources(clickhouse_parsers .)
add_headers_and_sources(clickhouse_parsers ./Access)
add_headers_and_sources(clickhouse_parsers ./Kusto)
add_headers_and_sources(clickhouse_parsers ./MySQL)
add_headers_and_sources(clickhouse_parsers ./PRQL)
add_headers_and_sources(clickhouse_parsers ./Polyglot)
add_headers_and_sources(clickhouse_parsers ./Trino)
add_headers_and_sources(clickhouse_parsers ./Prometheus)
add_headers_and_sources(clickhouse_parsers ./LogsQL)
add_headers_and_sources(clickhouse_parsers ./WhatIf)

add_library(clickhouse_parsers ${clickhouse_parsers_headers} ${clickhouse_parsers_sources})
target_link_libraries(clickhouse_parsers PUBLIC clickhouse_common_io clickhouse_common_access Poco::JSON)

if (TARGET ch_rust::prql)
    target_link_libraries(clickhouse_parsers PRIVATE ch_rust::prql)
endif ()

if (TARGET ch_rust::polyglot)
    target_link_libraries(clickhouse_parsers PRIVATE ch_rust::polyglot)
endif ()

if (TARGET clickhouse_antlr4_grammars)
    target_link_libraries(clickhouse_parsers PRIVATE clickhouse_antlr4_grammars)
endif ()

if(ENABLE_EXAMPLES)
    add_subdirectory(examples)
endif()

if (ENABLE_FUZZING)
    add_subdirectory(fuzzers)
endif()

if (ENABLE_LEXER_TEST)
    set(LEXER_STANDALONE_BUILD ON CACHE BOOL "Enable standalone lexer build")
endif ()

# Lexer standalone library
if (LEXER_STANDALONE_BUILD)
    add_library(lexer-c Lexer.cpp)
    target_include_directories(lexer-c PRIVATE ..)
    target_compile_options(lexer-c PRIVATE -Os -fno-exceptions -fno-rtti -nostdlib -DLEXER_STANDALONE_BUILD)

    # Check that Lexer compiles to WASM. See the usage in programs/server/play.html
    add_custom_command(
        OUTPUT ${CMAKE_CURRENT_BINARY_DIR}/Lexer.wasm
        COMMAND ${CMAKE_CXX_COMPILER}
        -Os -fno-exceptions -fno-rtti -DLEXER_STANDALONE_BUILD --target=wasm32 -flto -nostdlib
        -I${CMAKE_SOURCE_DIR}/src
        -Wl,--no-entry -Wl,--export-all
        ${CMAKE_CURRENT_SOURCE_DIR}/Lexer.cpp
        -o ${CMAKE_CURRENT_BINARY_DIR}/Lexer.wasm
        DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/Lexer.cpp
        COMMENT "Building Lexer.wasm"
    )

    add_custom_target(lexer_wasm ALL
        DEPENDS ${CMAKE_CURRENT_BINARY_DIR}/Lexer.wasm
    )
endif ()


# Not for merging: the benchmark behind the numbers of PR #144035, and the unit test of the memo as a target of its own,
# to build it without the unit tests of the project.
clickhouse_add_executable(incremental_parser_bench_local examples/incremental_parser_bench_local.cpp)
target_link_libraries(incremental_parser_bench_local PRIVATE clickhouse_parsers dbms)
add_library(local_gtest STATIC ${ClickHouse_SOURCE_DIR}/contrib/googletest/googletest/src/gtest-all.cc ${ClickHouse_SOURCE_DIR}/contrib/googletest/googletest/src/gtest_main.cc)
target_include_directories(local_gtest SYSTEM PUBLIC ${ClickHouse_SOURCE_DIR}/contrib/googletest/googletest/include)
target_include_directories(local_gtest SYSTEM PRIVATE ${ClickHouse_SOURCE_DIR}/contrib/googletest/googletest)
target_compile_options(local_gtest PUBLIC -U_LIBCPP_DISALLOW_PRINTING_POINTERS -UFMT_DISALLOW_POINTERS)
target_compile_options(local_gtest PRIVATE -w)
clickhouse_add_executable(parse_memo_gtest tests/gtest_parse_memo.cpp)
target_link_libraries(parse_memo_gtest PRIVATE local_gtest clickhouse_parsers dbms)

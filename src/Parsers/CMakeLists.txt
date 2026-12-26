include("${ClickHouse_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")

# The ClickHouse dialect.
add_headers_and_sources(clickhouse_parsers .)
add_headers_and_sources(clickhouse_parsers ./Access)
add_headers_and_sources(clickhouse_parsers ./WhatIf)
# The settings of a `TimeSeries` table in a `CREATE` query belong to the ClickHouse dialect, not to PromQL.
set(time_series_create_query_sources Prometheus/CreateQueryTimeSeriesSettings.cpp)
list(APPEND clickhouse_parsers_sources ${time_series_create_query_sources})

add_library(clickhouse_parsers ${clickhouse_parsers_headers} ${clickhouse_parsers_sources})
target_link_libraries(clickhouse_parsers PUBLIC clickhouse_common_io clickhouse_common_access Poco::JSON)

# Foreign dialects. Each one is a library of its own, so that `clickhouse_parsers` holds only the ClickHouse dialect
# and nothing in it can call a dialect. `clickhouse_parsers_dialects` links all of them.
add_library(clickhouse_parsers_dialects INTERFACE)
foreach (dialect Kusto LogsQL MySQL Polyglot PRQL Prometheus Trino)
    string(TOLOWER ${dialect} dialect_lower)
    set(dialect_library clickhouse_parsers_${dialect_lower})
    add_headers_and_sources(${dialect_library} ./${dialect})
    list(REMOVE_ITEM ${dialect_library}_sources ${time_series_create_query_sources})
    add_library(${dialect_library} ${${dialect_library}_headers} ${${dialect_library}_sources})
    target_link_libraries(${dialect_library} PUBLIC clickhouse_parsers)
    target_link_libraries(clickhouse_parsers_dialects INTERFACE ${dialect_library})
endforeach ()

# The Mongo dialect is built on rapidjson, so it is only available when rapidjson is.
if (TARGET ch_contrib::rapidjson)
    add_headers_and_sources(clickhouse_parsers_mongo ./Mongo)
    add_library(clickhouse_parsers_mongo ${clickhouse_parsers_mongo_headers} ${clickhouse_parsers_mongo_sources})
    target_link_libraries(clickhouse_parsers_mongo PUBLIC clickhouse_parsers PRIVATE ch_contrib::rapidjson)
    target_link_libraries(clickhouse_parsers_dialects INTERFACE clickhouse_parsers_mongo)
endif ()

if (TARGET ch_rust::prql)
    target_link_libraries(clickhouse_parsers_prql PRIVATE ch_rust::prql)
endif ()

if (TARGET ch_rust::polyglot)
    target_link_libraries(clickhouse_parsers_polyglot PRIVATE ch_rust::polyglot)
endif ()

if (TARGET clickhouse_antlr4_grammars)
    target_link_libraries(clickhouse_parsers_prometheus PRIVATE clickhouse_antlr4_grammars)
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


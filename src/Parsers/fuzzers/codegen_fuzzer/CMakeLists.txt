set (CURRENT_DIR_IN_SOURCES "${ClickHouse_SOURCE_DIR}/src/Parsers/fuzzers/codegen_fuzzer")
set (CURRENT_DIR_IN_BINARY "${ClickHouse_BINARY_DIR}/src/Parsers/fuzzers/codegen_fuzzer")

# Copy scripts and template file to build directory to generate .proto and .cpp file from them
configure_file(
    "${CURRENT_DIR_IN_SOURCES}/gen.py"
    "${CURRENT_DIR_IN_BINARY}/gen.py"
    COPYONLY)
configure_file(
    "${CURRENT_DIR_IN_SOURCES}/update.sh"
    "${CURRENT_DIR_IN_BINARY}/update.sh"
    COPYONLY)

configure_file(
    "${CURRENT_DIR_IN_SOURCES}/clickhouse-template.g"
    "${CURRENT_DIR_IN_BINARY}/clickhouse-template.g"
    COPYONLY)

# The grammar is embedded at build time, when no runnable binary exists yet, so
# the binary-derived all.dict (see tests/fuzz/update_dict.sh) is not available
# here. Seed it from a dictionary derived from the sources instead: parser
# keywords, function and data type names extracted from their registration
# code, merged with the committed curated dictionary. It regenerates with the
# sources, so it cannot drift the way a committed snapshot does.
# The dictionary is derived from the registration code, so an incremental
# build must rerun it when any scanned source changes, not only when the
# script itself does. The generator greps its trees with no suffix filter, so
# the trees are globbed whole here: this list and the trees and files that
# generate_source_dict.sh scans are the same set.
file(GLOB_RECURSE CODEGEN_DICT_SCANNED_SOURCES CONFIGURE_DEPENDS
    "${ClickHouse_SOURCE_DIR}/src/Functions/*"
    "${ClickHouse_SOURCE_DIR}/src/AggregateFunctions/*"
    "${ClickHouse_SOURCE_DIR}/src/TableFunctions/*"
    "${ClickHouse_SOURCE_DIR}/src/DataTypes/*"
    "${ClickHouse_SOURCE_DIR}/src/Formats/*"
    "${ClickHouse_SOURCE_DIR}/src/WindowFunctions/*"
)
list(APPEND CODEGEN_DICT_SCANNED_SOURCES
    "${ClickHouse_SOURCE_DIR}/src/Storages/ObjectStorage/StorageObjectStorageDefinitions.h"
    "${ClickHouse_SOURCE_DIR}/src/Core/Streaming/StreamColumns.cpp"
)

add_custom_command(
    OUTPUT
        "${CURRENT_DIR_IN_BINARY}/codegen.dict"
    COMMAND "${ClickHouse_SOURCE_DIR}/tests/fuzz/generate_source_dict.sh" "${ClickHouse_SOURCE_DIR}" "${CURRENT_DIR_IN_BINARY}/codegen.dict"
    DEPENDS
        "${ClickHouse_SOURCE_DIR}/tests/fuzz/generate_source_dict.sh"
        "${ClickHouse_SOURCE_DIR}/src/Parsers/CommonParsers.h"
        "${ClickHouse_SOURCE_DIR}/tests/fuzz/dictionaries/old.dict"
        ${CODEGEN_DICT_SCANNED_SOURCES}
)

# The script and the template it prepends are inputs like the dictionary is:
# a command only reruns for a file named in its DEPENDS, so without them an
# edit to either leaves the grammar as it was.
add_custom_command(
    OUTPUT
        "${CURRENT_DIR_IN_BINARY}/clickhouse.g"
    COMMAND ./update.sh "${CURRENT_DIR_IN_BINARY}/codegen.dict"
    DEPENDS
        "${CURRENT_DIR_IN_BINARY}/codegen.dict"
        "${CURRENT_DIR_IN_BINARY}/update.sh"
        "${CURRENT_DIR_IN_BINARY}/clickhouse-template.g"
)

add_custom_command(
    OUTPUT
        "${CURRENT_DIR_IN_BINARY}/out.cpp"
        "${CURRENT_DIR_IN_BINARY}/out.proto"
    COMMAND python3 gen.py clickhouse.g out.cpp out.proto
    DEPENDS
        "${CURRENT_DIR_IN_BINARY}/clickhouse.g"
        "${CURRENT_DIR_IN_BINARY}/gen.py"
)

set(PROTOBUF_GENERATE_CPP_APPEND_PATH TRUE)
protobuf_generate_cpp(PROTO_SRCS PROTO_HDRS "${CURRENT_DIR_IN_BINARY}/out.proto")
set(FUZZER_SRCS codegen_select_fuzzer.cpp "${CURRENT_DIR_IN_BINARY}/out.cpp" ${PROTO_SRCS} ${PROTO_HDRS})

set(CMAKE_INCLUDE_CURRENT_DIR TRUE)

clickhouse_add_executable(codegen_select_fuzzer ${FUZZER_SRCS})

set_source_files_properties("${PROTO_SRCS}" "out.cpp" PROPERTIES COMPILE_FLAGS "-Wno-reserved-identifier -Wno-extra-semi-stmt -Wno-used-but-marked-unused -Wno-unreachable-code-return -Wno-nullability-extension -Wno-missing-prototypes")

# contrib/libprotobuf-mutator/src/libfuzzer/libfuzzer_macro.h:143:44: error: no newline at end of file [-Werror,-Wnewline-eof]
# The DEFINE_BINARY_PROTO_FUZZER macro expands to functions (LLVMFuzzerCustomMutator, etc.) without prior declarations.
target_compile_options (codegen_select_fuzzer PRIVATE -Wno-newline-eof -Wno-missing-prototypes)

# The generated out.pb.h trips the `lifetime-safety-*` lifetimebound diagnostics introduced in clang 23:
# it returns references to fields from accessors whose declarations lack the `lifetimebound` attribute.
if (CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 23)
    target_compile_options (codegen_select_fuzzer PRIVATE -Wno-lifetime-safety-lifetimebound-violation -Wno-lifetime-safety-intra-tu-misplaced-lifetimebound)
endif ()

target_link_libraries(protoc ch_contrib::fuzzer)

target_include_directories(codegen_select_fuzzer SYSTEM BEFORE PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(codegen_select_fuzzer PRIVATE ch_contrib::protobuf_mutator ch_contrib::protobuf clickhouse_functions dbms)

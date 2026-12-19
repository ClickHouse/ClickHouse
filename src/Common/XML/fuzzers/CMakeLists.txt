# The fuzzer of the library links only with it, not with the rest of ClickHouse.
clickhouse_add_executable (xml_parser_fuzzer xml_parser_fuzzer.cpp)
target_link_libraries (xml_parser_fuzzer PRIVATE clickhouse_xml)

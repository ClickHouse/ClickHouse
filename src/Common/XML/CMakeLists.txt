include("${ClickHouse_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")

# The parser of XML: the replacement of `expat`.
# It depends only on the headers from `base` and on the header-only parts of `src/Common`,
# so the libraries from `base` (`Poco::XML`) can link with it.
add_headers_and_sources(clickhouse_xml .)

add_library(clickhouse_xml ${clickhouse_xml_headers} ${clickhouse_xml_sources})
target_include_directories(clickhouse_xml
    PUBLIC
        "${ClickHouse_SOURCE_DIR}/src"
    PRIVATE
        "${ClickHouse_SOURCE_DIR}/base")

if (ENABLE_FUZZING)
    add_subdirectory (fuzzers)
endif ()

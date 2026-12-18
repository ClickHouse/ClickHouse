# The file StorageSystemContributors.cpp is generated at release time and committed to the source tree.
# You can also regenerate it manually this way:
# execute_process(COMMAND "${CMAKE_CURRENT_SOURCE_DIR}/StorageSystemContributors.sh")

get_property(TZDATA_VERSION GLOBAL PROPERTY TZDATA_VERSION_PROP)
get_property(OPENSSL_VERSION GLOBAL PROPERTY OPENSSL_VERSION_PROP)

function(generate_system_build_options)
    include(${ClickHouse_SOURCE_DIR}/src/configure_config.cmake)
    configure_file(StorageSystemBuildOptions.cpp.in StorageSystemBuildOptions.generated.cpp)
endfunction()

generate_system_build_options()

include("${ClickHouse_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")
add_headers_and_sources(storages_system .)
list (APPEND storages_system_sources StorageSystemBuildOptions.generated.cpp)
# Changes with every commit.
clickhouse_add_no_lto_sources(clickhouse_storages_system ${CMAKE_CURRENT_BINARY_DIR}/StorageSystemBuildOptions.generated.cpp)

if (NOT TARGET ch_contrib::icu)
    list(REMOVE_ITEM storages_system_sources StorageSystemUnicode.cpp)
endif()

add_custom_target(generate-contributors
    ./StorageSystemContributors.sh
    SOURCES StorageSystemContributors.sh
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
    # BYPRODUCTS StorageSystemContributors.generated.cpp
)

if(NOT TARGET generate-source)
    add_custom_target(generate-source)
endif()

add_dependencies(generate-source generate-contributors)

set(GENERATED_LICENSES_SRC "${CMAKE_CURRENT_BINARY_DIR}/StorageSystemLicenses.generated.cpp")

# The data of system.changelog is generated from CHANGELOG.md.
set(GENERATED_CHANGELOG_SRC "${CMAKE_CURRENT_BINARY_DIR}/StorageSystemChangelog.generated.cpp")
set(CHANGELOG_MD "${ClickHouse_SOURCE_DIR}/CHANGELOG.md")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
    ${CHANGELOG_MD} ${CMAKE_CURRENT_SOURCE_DIR}/StorageSystemChangelog.sh)

# Generate license and changelog data at configure time to avoid creating a build-time dependency
# that blocks all downstream targets (table_functions, server-lib, etc.) via the
# CMake order-only dependency chain.
# The commands of one `execute_process` run at the same time, as a pipeline. The changelog generator writes
# nothing to its standard output, so nothing goes through the pipe, and the licenses go to OUTPUT_FILE.
execute_process(
    COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/StorageSystemChangelog.sh ${CHANGELOG_MD} ${GENERATED_CHANGELOG_SRC}.tmp
    COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/StorageSystemLicenses.sh "${CMAKE_SOURCE_DIR}"
    OUTPUT_FILE ${GENERATED_LICENSES_SRC}.tmp
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
    RESULTS_VARIABLE GENERATORS_RESULTS)
list(GET GENERATORS_RESULTS 0 CHANGELOG_RESULT)
list(GET GENERATORS_RESULTS 1 LICENSES_RESULT)
if (NOT CHANGELOG_RESULT EQUAL 0)
    file(REMOVE ${GENERATED_CHANGELOG_SRC}.tmp ${GENERATED_LICENSES_SRC}.tmp)
    message(FATAL_ERROR "Failed to generate StorageSystemChangelog.generated.cpp (it requires python3)")
endif()
if (NOT LICENSES_RESULT EQUAL 0)
    file(REMOVE ${GENERATED_CHANGELOG_SRC}.tmp ${GENERATED_LICENSES_SRC}.tmp)
    message(FATAL_ERROR "Failed to generate StorageSystemLicenses.generated.cpp")
endif()
# Keep the timestamps of unchanged files, so that a CMake re-run does not recompile them.
file(COPY_FILE ${GENERATED_LICENSES_SRC}.tmp ${GENERATED_LICENSES_SRC} ONLY_IF_DIFFERENT)
file(COPY_FILE ${GENERATED_CHANGELOG_SRC}.tmp ${GENERATED_CHANGELOG_SRC} ONLY_IF_DIFFERENT)
file(REMOVE ${GENERATED_LICENSES_SRC}.tmp ${GENERATED_CHANGELOG_SRC}.tmp)

list (APPEND storages_system_sources ${GENERATED_LICENSES_SRC})

# Overlength strings
set_source_files_properties(${GENERATED_LICENSES_SRC} PROPERTIES COMPILE_FLAGS -w)

# A copy in the source tree may remain from the time when the file was committed.
list (REMOVE_ITEM storages_system_sources StorageSystemChangelog.generated.cpp)
list (APPEND storages_system_sources ${GENERATED_CHANGELOG_SRC})
set_source_files_properties(${GENERATED_CHANGELOG_SRC} PROPERTIES COMPILE_FLAGS -Wno-overlength-strings)

list (SORT storages_system_sources) # Reproducible build
add_library(clickhouse_storages_system ${storages_system_sources})

target_link_libraries(clickhouse_storages_system PRIVATE
    dbms
    common
    clickhouse_common_zookeeper_base
    clickhouse_common_zookeeper
    clickhouse_parsers
    Poco::JSON
)

if (TARGET ch_contrib::icu)
    target_link_libraries(clickhouse_storages_system PRIVATE ch_contrib::icu)
    target_compile_definitions(clickhouse_storages_system PRIVATE U_HIDE_DEPRECATED_API)
endif()

if (TARGET ch_rust::vortex)
    target_include_directories(clickhouse_storages_system PRIVATE $<TARGET_PROPERTY:ch_rust::vortex,INTERFACE_INCLUDE_DIRECTORIES>)
endif()

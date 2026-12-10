option (ENABLE_AHO_CORASICK "Enable Aho-Corasick multi-pattern search" ${ENABLE_LIBRARIES})
if (NOT ENABLE_AHO_CORASICK)
    message(STATUS "Not using aho_corasick")
    return()
endif()

clickhouse_add_rust_member(_ch_rust_aho_corasick FEATURE aho_corasick)
target_include_directories(_ch_rust_aho_corasick INTERFACE include)
add_library(ch_rust::aho_corasick ALIAS _ch_rust_aho_corasick)

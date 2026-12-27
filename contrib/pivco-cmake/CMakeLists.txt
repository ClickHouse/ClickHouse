option (ENABLE_PIVCO "Enable PIVCO compression codec" ${ENABLE_LIBRARIES})
if (NOT ENABLE_PIVCO)
    message(STATUS "Not using pivco")
    return()
endif()

clickhouse_add_rust_member(_ch_rust_pivco FEATURE pivco)
target_include_directories(_ch_rust_pivco INTERFACE include)
add_library(ch_rust::pivco ALIAS _ch_rust_pivco)

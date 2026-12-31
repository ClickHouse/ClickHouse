option (ENABLE_DRAIN3 "Enable drain3 (log template mining)" ${ENABLE_LIBRARIES})
if (NOT ENABLE_DRAIN3)
    message(STATUS "Not using drain3")
    return()
endif()

clickhouse_add_rust_member(_ch_rust_drain3 FEATURE drain3)
target_include_directories(_ch_rust_drain3 INTERFACE include)
add_library(ch_rust::drain3 ALIAS _ch_rust_drain3)

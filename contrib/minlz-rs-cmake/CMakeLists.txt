option (ENABLE_MINLZ "Enable MinLZ compression codec" ${ENABLE_LIBRARIES})
if (NOT ENABLE_MINLZ)
    message(STATUS "Not using MinLZ")
    return()
endif()

clickhouse_add_rust_member(_ch_rust_minlz FEATURE minlz)
target_include_directories(_ch_rust_minlz INTERFACE include)
add_library(ch_rust::minlz ALIAS _ch_rust_minlz)

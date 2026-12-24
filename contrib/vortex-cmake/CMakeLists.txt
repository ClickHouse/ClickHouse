option (ENABLE_VORTEX "Enable the Vortex file format" ${ENABLE_LIBRARIES})

# `vortex-array` requires a little-endian target.
if (CMAKE_CXX_BYTE_ORDER STREQUAL "BIG_ENDIAN")
    set (ENABLE_VORTEX OFF)
endif()

# Instrumented for MSan this library grows enough that linking `unit_tests_dbms` runs out of
# `R_X86_64_PC32` relocations - the binary no longer fits the 2 GiB the small code model allows.
if (SANITIZE STREQUAL "memory")
    set (ENABLE_VORTEX OFF)
endif()

# Schema exchange and writing use the Arrow C data interface from the native Arrow IPC code.
if (NOT ENABLE_VORTEX OR NOT TARGET ch_contrib::arrow_ipc_metadata)
    message(STATUS "Not using vortex")
    return()
endif()

clickhouse_add_rust_member(_ch_rust_vortex FEATURE vortex)
target_include_directories(_ch_rust_vortex INTERFACE include)
add_library(ch_rust::vortex ALIAS _ch_rust_vortex)

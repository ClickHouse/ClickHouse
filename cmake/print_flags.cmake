set (FULL_C_FLAGS "${CMAKE_C_FLAGS} ${CMAKE_C_FLAGS_${CMAKE_BUILD_TYPE_UC}}")
set (FULL_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${CMAKE_CXX_FLAGS_${CMAKE_BUILD_TYPE_UC}}")
set (FULL_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${CMAKE_EXE_LINKER_FLAGS_${CMAKE_BUILD_TYPE_UC}}")

message (STATUS "compiler C   = ${CMAKE_C_COMPILER} ${FULL_C_FLAGS}")
message (STATUS "compiler CXX = ${CMAKE_CXX_COMPILER} ${FULL_CXX_FLAGS}")
message (STATUS "LINKER_FLAGS = ${FULL_EXE_LINKER_FLAGS}")

# Reproducible builds: the resource directory of the compiler (see `COMPILER_RESOURCE_DIR` in CMakeLists.txt) is written as
# `<clang-resource-dir>`, the build directory (first, as it is usually in the source directory) as `./build`, and the source
# directory as `.`.
foreach (_flags FULL_C_FLAGS FULL_CXX_FLAGS FULL_EXE_LINKER_FLAGS)
    set (${_flags}_NORMALIZED "${${_flags}}")
    if (COMPILER_RESOURCE_DIR)
        string (REPLACE "${COMPILER_RESOURCE_DIR}" "<clang-resource-dir>" ${_flags}_NORMALIZED "${${_flags}_NORMALIZED}")
    endif ()
    string (REPLACE "${CMAKE_BINARY_DIR}" "./build" ${_flags}_NORMALIZED "${${_flags}_NORMALIZED}")
    string (REPLACE "${PROJECT_SOURCE_DIR}" "." ${_flags}_NORMALIZED "${${_flags}_NORMALIZED}")
endforeach ()

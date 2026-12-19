if (ARCH_AMD64 OR ARCH_AARCH64)
    option (ENABLE_ASMJIT "Enable the asmjit backend of the JIT compilation of expressions" ${ENABLE_LIBRARIES})
elseif (ENABLE_ASMJIT)
    message (${RECONFIGURE_MESSAGE_LEVEL} "asmjit is supported on x86_64 and aarch64 only")
endif ()

if (NOT ENABLE_ASMJIT)
    message (STATUS "Not using asmjit")
    return ()
endif ()

set (LIBRARY_DIR "${ClickHouse_SOURCE_DIR}/contrib/asmjit")

file (GLOB SRCS
    "${LIBRARY_DIR}/asmjit/core/*.cpp"
    "${LIBRARY_DIR}/asmjit/x86/*.cpp"
    "${LIBRARY_DIR}/asmjit/arm/*.cpp"
    "${LIBRARY_DIR}/asmjit/ujit/*.cpp"
    "${LIBRARY_DIR}/asmjit/axl/*.cpp")
list (FILTER SRCS EXCLUDE REGEX "_test\\.cpp$")

add_library (_asmjit ${SRCS})
target_include_directories (_asmjit SYSTEM PUBLIC "${LIBRARY_DIR}")
# Only the backend of the host architecture is built: the generated code runs on the machine that generates it.
target_compile_definitions (_asmjit PUBLIC ASMJIT_STATIC ASMJIT_NO_FOREIGN ASMJIT_NO_SHM_OPEN)
target_compile_options (_asmjit PRIVATE -w)
add_library (ch_contrib::asmjit ALIAS _asmjit)

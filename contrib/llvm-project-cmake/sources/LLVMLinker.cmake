# Source files for LLVMLinker
set(LLVMLINKER_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Linker/IRMover.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends, but the other backends can use them.
if (NOT (ARCH_AMD64 OR ARCH_AARCH64))
    list(APPEND LLVMLINKER_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Linker/LinkModules.cpp
    )
endif()

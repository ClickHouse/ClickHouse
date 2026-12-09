# Source files for LLVMLinker
set(LLVMLINKER_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Linker/IRMover.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends without assertions (see LLVM_SKIP_UNUSED_SOURCES).
if (NOT LLVM_SKIP_UNUSED_SOURCES)
    list(APPEND LLVMLINKER_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Linker/LinkModules.cpp
    )
endif()

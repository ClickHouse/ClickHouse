# Source files for LLVMFrontendOpenMP
set(LLVMFRONTENDOPENMP_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Frontend/OpenMP/OMPIRBuilder.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends without assertions (see LLVM_SKIP_UNUSED_SOURCES).
if (NOT LLVM_SKIP_UNUSED_SOURCES)
    list(APPEND LLVMFRONTENDOPENMP_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Frontend/OpenMP/DirectiveNameParser.cpp
        ${LLVM_SOURCE_DIR}/lib/Frontend/OpenMP/OMP.cpp
        ${LLVM_SOURCE_DIR}/lib/Frontend/OpenMP/OMPContext.cpp
    )
endif()

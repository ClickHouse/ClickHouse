# Source files for LLVMFrontendOpenMP
set(LLVMFRONTENDOPENMP_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Frontend/OpenMP/OMPIRBuilder.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends, but the other backends can use them.
if (NOT (ARCH_AMD64 OR ARCH_AARCH64))
    list(APPEND LLVMFRONTENDOPENMP_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Frontend/OpenMP/DirectiveNameParser.cpp
        ${LLVM_SOURCE_DIR}/lib/Frontend/OpenMP/OMP.cpp
        ${LLVM_SOURCE_DIR}/lib/Frontend/OpenMP/OMPContext.cpp
    )
endif()

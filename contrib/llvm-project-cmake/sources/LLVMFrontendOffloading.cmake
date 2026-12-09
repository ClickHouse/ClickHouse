# Source files for LLVMFrontendOffloading
set(LLVMFRONTENDOFFLOADING_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Frontend/Offloading/Utility.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends, but the other backends can use them.
if (NOT (ARCH_AMD64 OR ARCH_AARCH64))
    list(APPEND LLVMFRONTENDOFFLOADING_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Frontend/Offloading/OffloadWrapper.cpp
        ${LLVM_SOURCE_DIR}/lib/Frontend/Offloading/PropertySet.cpp
    )
endif()

# Source files for LLVMFrontendOffloading
set(LLVMFRONTENDOFFLOADING_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Frontend/Offloading/Utility.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends without assertions (see LLVM_SKIP_UNUSED_SOURCES).
if (NOT LLVM_SKIP_UNUSED_SOURCES)
    list(APPEND LLVMFRONTENDOFFLOADING_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Frontend/Offloading/OffloadWrapper.cpp
        ${LLVM_SOURCE_DIR}/lib/Frontend/Offloading/PropertySet.cpp
    )
endif()

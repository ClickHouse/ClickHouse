# Source files for LLVMPasses
set(LLVMPASSES_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Passes/PassBuilder.cpp
    ${LLVM_SOURCE_DIR}/lib/Passes/PassBuilderPipelines.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends, but the other backends can use them.
if (NOT (ARCH_AMD64 OR ARCH_AARCH64))
    list(APPEND LLVMPASSES_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Passes/CodeGenPassBuilder.cpp
        ${LLVM_SOURCE_DIR}/lib/Passes/PassBuilderBindings.cpp
        ${LLVM_SOURCE_DIR}/lib/Passes/StandardInstrumentations.cpp
    )
endif()

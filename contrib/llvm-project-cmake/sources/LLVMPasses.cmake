# Source files for LLVMPasses
set(LLVMPASSES_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Passes/PassBuilder.cpp
    ${LLVM_SOURCE_DIR}/lib/Passes/PassBuilderPipelines.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends without assertions (see LLVM_SKIP_UNUSED_SOURCES).
if (NOT LLVM_SKIP_UNUSED_SOURCES)
    list(APPEND LLVMPASSES_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Passes/CodeGenPassBuilder.cpp
        ${LLVM_SOURCE_DIR}/lib/Passes/PassBuilderBindings.cpp
        ${LLVM_SOURCE_DIR}/lib/Passes/StandardInstrumentations.cpp
    )
endif()

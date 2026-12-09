# Source files for LLVMExecutionEngine
set(LLVMEXECUTIONENGINE_SOURCES
)

# Not linked into ClickHouse with the X86 and AArch64 backends, but the other backends can use them.
if (NOT (ARCH_AMD64 OR ARCH_AARCH64))
    list(APPEND LLVMEXECUTIONENGINE_SOURCES
        ${LLVM_SOURCE_DIR}/lib/ExecutionEngine/ExecutionEngineBindings.cpp
        ${LLVM_SOURCE_DIR}/lib/ExecutionEngine/ExecutionEngine.cpp
        ${LLVM_SOURCE_DIR}/lib/ExecutionEngine/GDBRegistrationListener.cpp
        ${LLVM_SOURCE_DIR}/lib/ExecutionEngine/SectionMemoryManager.cpp
        ${LLVM_SOURCE_DIR}/lib/ExecutionEngine/TargetSelect.cpp
    )
endif()

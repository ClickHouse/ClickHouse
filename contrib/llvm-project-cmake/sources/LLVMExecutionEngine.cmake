# Source files for LLVMExecutionEngine
set(LLVMEXECUTIONENGINE_SOURCES
)

# Not linked into ClickHouse with the X86 and AArch64 backends without assertions (see LLVM_SKIP_UNUSED_SOURCES).
if (NOT LLVM_SKIP_UNUSED_SOURCES)
    list(APPEND LLVMEXECUTIONENGINE_SOURCES
        ${LLVM_SOURCE_DIR}/lib/ExecutionEngine/ExecutionEngineBindings.cpp
        ${LLVM_SOURCE_DIR}/lib/ExecutionEngine/ExecutionEngine.cpp
        ${LLVM_SOURCE_DIR}/lib/ExecutionEngine/GDBRegistrationListener.cpp
        ${LLVM_SOURCE_DIR}/lib/ExecutionEngine/SectionMemoryManager.cpp
        ${LLVM_SOURCE_DIR}/lib/ExecutionEngine/TargetSelect.cpp
    )
endif()

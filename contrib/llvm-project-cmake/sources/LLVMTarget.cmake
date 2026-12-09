# Source files for LLVMTarget
set(LLVMTARGET_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Target/RegisterTargetPassConfigCallback.cpp
    ${LLVM_SOURCE_DIR}/lib/Target/TargetLoweringObjectFile.cpp
    ${LLVM_SOURCE_DIR}/lib/Target/TargetMachine.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends without assertions (see LLVM_SKIP_UNUSED_SOURCES).
if (NOT LLVM_SKIP_UNUSED_SOURCES)
    list(APPEND LLVMTARGET_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Target/Target.cpp
        ${LLVM_SOURCE_DIR}/lib/Target/TargetMachineC.cpp
    )
endif()

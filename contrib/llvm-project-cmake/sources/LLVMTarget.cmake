# Source files for LLVMTarget
set(LLVMTARGET_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Target/RegisterTargetPassConfigCallback.cpp
    ${LLVM_SOURCE_DIR}/lib/Target/TargetLoweringObjectFile.cpp
    ${LLVM_SOURCE_DIR}/lib/Target/TargetMachine.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends, but the other backends can use them.
if (NOT (ARCH_AMD64 OR ARCH_AARCH64))
    list(APPEND LLVMTARGET_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Target/Target.cpp
        ${LLVM_SOURCE_DIR}/lib/Target/TargetMachineC.cpp
    )
endif()

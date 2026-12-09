# Source files for LLVMBitWriter
set(LLVMBITWRITER_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Bitcode/Writer/BitcodeWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/Bitcode/Writer/BitcodeWriterPass.cpp
    ${LLVM_SOURCE_DIR}/lib/Bitcode/Writer/ValueEnumerator.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends, but the other backends can use them.
if (NOT (ARCH_AMD64 OR ARCH_AARCH64))
    list(APPEND LLVMBITWRITER_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Bitcode/Writer/BitWriter.cpp
    )
endif()

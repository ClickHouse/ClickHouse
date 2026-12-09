# Source files for LLVMBitWriter
set(LLVMBITWRITER_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Bitcode/Writer/BitcodeWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/Bitcode/Writer/BitcodeWriterPass.cpp
    ${LLVM_SOURCE_DIR}/lib/Bitcode/Writer/ValueEnumerator.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends without assertions (see LLVM_SKIP_UNUSED_SOURCES).
if (NOT LLVM_SKIP_UNUSED_SOURCES)
    list(APPEND LLVMBITWRITER_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Bitcode/Writer/BitWriter.cpp
    )
endif()

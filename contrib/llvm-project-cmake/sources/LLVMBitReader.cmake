# Source files for LLVMBitReader
set(LLVMBITREADER_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Bitcode/Reader/BitcodeReader.cpp
    ${LLVM_SOURCE_DIR}/lib/Bitcode/Reader/MetadataLoader.cpp
    ${LLVM_SOURCE_DIR}/lib/Bitcode/Reader/ValueList.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends without assertions (see LLVM_SKIP_UNUSED_SOURCES).
if (NOT LLVM_SKIP_UNUSED_SOURCES)
    list(APPEND LLVMBITREADER_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Bitcode/Reader/BitcodeAnalyzer.cpp
        ${LLVM_SOURCE_DIR}/lib/Bitcode/Reader/BitReader.cpp
    )
endif()

# Source files for LLVMMCDisassembler
set(LLVMMCDISASSEMBLER_SOURCES
)

# Not linked into ClickHouse with the X86 and AArch64 backends without assertions (see LLVM_SKIP_UNUSED_SOURCES).
if (NOT LLVM_SKIP_UNUSED_SOURCES)
    list(APPEND LLVMMCDISASSEMBLER_SOURCES
        ${LLVM_SOURCE_DIR}/lib/MC/MCDisassembler/Disassembler.cpp
        ${LLVM_SOURCE_DIR}/lib/MC/MCDisassembler/MCDisassembler.cpp
        ${LLVM_SOURCE_DIR}/lib/MC/MCDisassembler/MCExternalSymbolizer.cpp
        ${LLVM_SOURCE_DIR}/lib/MC/MCDisassembler/MCRelocationInfo.cpp
        ${LLVM_SOURCE_DIR}/lib/MC/MCDisassembler/MCSymbolizer.cpp
    )
endif()

# Source files for LLVMMCDisassembler
set(LLVMMCDISASSEMBLER_SOURCES
)

# Not linked into ClickHouse with the X86 and AArch64 backends, but the other backends can use them.
if (NOT (ARCH_AMD64 OR ARCH_AARCH64))
    list(APPEND LLVMMCDISASSEMBLER_SOURCES
        ${LLVM_SOURCE_DIR}/lib/MC/MCDisassembler/Disassembler.cpp
        ${LLVM_SOURCE_DIR}/lib/MC/MCDisassembler/MCDisassembler.cpp
        ${LLVM_SOURCE_DIR}/lib/MC/MCDisassembler/MCExternalSymbolizer.cpp
        ${LLVM_SOURCE_DIR}/lib/MC/MCDisassembler/MCRelocationInfo.cpp
        ${LLVM_SOURCE_DIR}/lib/MC/MCDisassembler/MCSymbolizer.cpp
    )
endif()

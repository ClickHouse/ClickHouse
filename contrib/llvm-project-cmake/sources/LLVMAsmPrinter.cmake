# Source files for LLVMAsmPrinter
set(LLVMASMPRINTER_SOURCES
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/AIXException.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/ARMException.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/AsmPrinter.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/AsmPrinterDwarf.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/AsmPrinterInlineAsm.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/DIE.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/DwarfCFIException.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/EHStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/PseudoProbePrinter.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/WasmException.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/WinCFGuard.cpp
    ${LLVM_SOURCE_DIR}/lib/CodeGen/AsmPrinter/WinException.cpp
)

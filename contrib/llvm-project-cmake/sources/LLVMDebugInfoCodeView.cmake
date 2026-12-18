# Source files for LLVMDebugInfoCodeView
set(LLVMDEBUGINFOCODEVI_SOURCES)

# The CodeView writer in `AsmPrinter` is compiled out of the trimmed JIT.
if (NOT LLVM_TRIM_FOR_JIT)
    list(APPEND LLVMDEBUGINFOCODEVI_SOURCES
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/CodeViewError.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/CodeViewRecordIO.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/ContinuationRecordBuilder.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/CVTypeVisitor.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/EnumTables.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/GlobalTypeTableBuilder.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/Line.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/RecordName.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/RecordSerialization.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/SimpleTypeSerializer.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/SymbolRecordMapping.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/TypeHashing.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/TypeIndex.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/TypeIndexDiscovery.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/TypeRecordMapping.cpp
        ${LLVM_SOURCE_DIR}/lib/DebugInfo/CodeView/TypeTableCollection.cpp
    )
endif()

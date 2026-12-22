# Source files for LLVMMC
set(LLVMMC_SOURCES
    ${LLVM_SOURCE_DIR}/lib/MC/ConstantPools.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/DXContainerInfo.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/ELFObjectWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/GOFFObjectWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MachObjectWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCAsmBackend.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCAsmInfoCOFF.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCAsmInfo.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCAsmInfoDarwin.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCAsmInfoELF.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCAsmInfoXCOFF.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCAsmMacro.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCAsmStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCAssembler.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCCodeEmitter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCCodeView.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCContext.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCDwarf.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCDXContainerStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCDXContainerWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCELFObjectTargetWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCELFStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCExpr.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCFragment.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCGOFFStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCInst.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCInstPrinter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCInstrAnalysis.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCInstrDesc.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCLFI.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCLFIRewriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCLinkerOptimizationHint.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCMachObjectTargetWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCMachOStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCNullStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCObjectFileInfo.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCObjectStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCObjectWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCPseudoProbe.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCRegisterInfo.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCSchedule.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCSection.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCSectionMachO.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCSFrame.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCSPIRVStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCSubtargetInfo.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCSymbol.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCSymbolELF.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCSymbolGOFF.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCSymbolXCOFF.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCTargetOptions.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCWasmStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCWin64EH.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCWinCOFFStreamer.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/MCWinEH.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/SPIRVObjectWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/StringTableBuilder.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/TargetRegistry.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/WasmObjectWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/WinCOFFObjectWriter.cpp
    ${LLVM_SOURCE_DIR}/lib/MC/XCOFFObjectWriter.cpp
)

# The PowerPC backend registers the XCOFF streamer even on Linux.
if (ARCH_PPC64LE)
    list(APPEND LLVMMC_SOURCES
        ${LLVM_SOURCE_DIR}/lib/MC/MCXCOFFObjectTargetWriter.cpp
        ${LLVM_SOURCE_DIR}/lib/MC/MCXCOFFStreamer.cpp
    )
endif()

# The SystemZ assembler info factory supports both ELF and GOFF.
if (ARCH_S390X)
    list(APPEND LLVMMC_SOURCES ${LLVM_SOURCE_DIR}/lib/MC/MCAsmInfoGOFF.cpp)
endif()

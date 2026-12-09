# Source files for LLVMFrontendHLSL
set(LLVMFRONTENDHLSL_SOURCES
    ${LLVM_SOURCE_DIR}/lib/Frontend/HLSL/HLSLBinding.cpp
    ${LLVM_SOURCE_DIR}/lib/Frontend/HLSL/HLSLResource.cpp
)

# Not linked into ClickHouse with the X86 and AArch64 backends, but the other backends can use them.
if (NOT (ARCH_AMD64 OR ARCH_AARCH64))
    list(APPEND LLVMFRONTENDHLSL_SOURCES
        ${LLVM_SOURCE_DIR}/lib/Frontend/HLSL/CBuffer.cpp
        ${LLVM_SOURCE_DIR}/lib/Frontend/HLSL/HLSLRootSignature.cpp
        ${LLVM_SOURCE_DIR}/lib/Frontend/HLSL/RootSignatureMetadata.cpp
        ${LLVM_SOURCE_DIR}/lib/Frontend/HLSL/RootSignatureValidations.cpp
    )
endif()

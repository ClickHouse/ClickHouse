include("${ClickHouse_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")
add_headers_and_sources(clickhouse_functions .)
add_headers_and_sources(clickhouse_functions AI)
add_headers_and_sources(clickhouse_functions Kusto)

# These files are moved from clickhouse_functions into dbms to make dbms self-contained (not depend on clickhouse_functions)
# This allows less dependency and linker work (specially important when building many example executables)
set(DBMS_FUNCTIONS
    ComparisonOrderDomain.cpp # ComparisonOrderDomain::operator== (Used by LogicalExpressionOptimizerPass.cpp)
    IFunction.cpp # IFunctionOverloadResolver::getLambdaArgumentTypes, IExecutableFunction::execute... (Many AST visitors, analyzer passes, some storages...)
    IFunctionAdaptors.cpp # FunctionToFunctionBaseAdaptor (Used by FunctionFactory.cpp)
    FunctionDynamicAdaptor.cpp # IFunctionOverloadResolver::getLambdaArgumentTypes, IExecutableFunction::execute... (Many AST visitors, analyzer passes, some storages...)
    FunctionVariantAdaptor.cpp # IFunctionOverloadResolver::build, IExecutableFunction::execute... (For Variant type support)
    FunctionFixedArrayAdaptor.cpp # IFunctionOverloadResolver::build (For FixedArray type support)
    TypeMismatchStrictness.cpp # shouldThrowOnVariantTypeMismatch, shouldThrowOnDynamicTypeMismatch (Used by the Variant/Dynamic adaptors above)
    FunctionFactory.cpp # FunctionFactory::instance() (Many AST visitors, analyzer passes, some storages...)
    FunctionHelpers.cpp # convertConstTupleToConstantElements, checkAndGetColumnConstStringOrFixedString, checkAndGetNestedArrayOffset ...)
    FunctionsLogical.cpp # createInternalFunctionAndOverloadResolve / createInternalFunctionOrOverloadResolver ... (Multiple)
    if.cpp # createInternalFunctionIfOverloadResolver (Used by MultiIfToIfPass.cpp)
    multiIf.cpp # createInternalMultiIfOverloadResolver (Used by IfChainToMultiIfPass.cpp)
    checkHyperscanRegexp.cpp # checkHyperscanRegexp (Used by MultiMatchAnyImpl.h, multiMatchAny.cpp)
    CastOverloadResolver.cpp # createInternalCast (Used by WindowTransform.cpp, KeyCondition.cpp...)
    FunctionsConversion.cpp # createFunctionBaseCast (Used by CastOverloadResolver.cpp)
    FunctionsConversionCastToDateTime.cpp
    FunctionsConversionCastToNumber.cpp
    FunctionsConversion_impl00.cpp
    FunctionsConversion_impl01.cpp
    FunctionsConversion_impl02.cpp
    FunctionsConversion_impl03.cpp
    FunctionsConversion_impl04.cpp
    FunctionsConversion_impl05.cpp
    FunctionsConversion_impl06.cpp
    FunctionsConversion_impl07.cpp
    FunctionsConversion_impl08.cpp
    FunctionsConversion_impl09.cpp
    FunctionsConversion_impl10.cpp
    FunctionsConversion_impl11.cpp
    FunctionsConversion_impl12.cpp
    FunctionsConversion_impl13.cpp
    FunctionsConversion_impl14.cpp
    FunctionsConversion_impl15.cpp
    FunctionsConversion_impl16.cpp
    FunctionsConversion_impl17.cpp
    FunctionsConversion_impl18.cpp
    FunctionsConversion_impl19.cpp
    FunctionsConversion_impl20.cpp
    FunctionsConversion_impl21.cpp
    FunctionsConversion_impl22.cpp
    FunctionsConversion_impl23.cpp
    FunctionsConversion_impl24.cpp
    FunctionsConversion_impl25.cpp
    FunctionsConversion_impl26.cpp
    FunctionsConversion_impl27.cpp
    FunctionsConversion_impl28.cpp
    FunctionsConversion_impl1.cpp
    FunctionsConversion_impl2.cpp
    FunctionsConversion_impl3.cpp
    FunctionTopKFilter.cpp # createInternalFunctionTopKFilterResolver used from optimizeTopK.cpp
    productQuantization.cpp # createInternalFunctionPQDistanceResolver used from useVectorSearchWithQuantizedCodes.cpp
    vectorQuantization.cpp # createInternalFunctionQuantizeDistanceResolver used from useVectorSearchWithQuantizedCodes.cpp
    extractTimeZoneFromFunctionArguments.cpp # extractTimeZoneFromFunctionArguments (DateTimeTransforms.h, FunctionsConversion.cpp)
    EinsumModel.cpp # EinsumModel (Used by array/einsum.cpp)
    EinsumSpec.cpp # parseEinsumSpec (Used by GPUTensorStep.cpp)
    TensorEngine.cpp # recordMemory (Used by GPUTensorStep.cpp)
    TensorGraph.cpp # createTensorGraphFunction (Used by ActionsDAG::fuseTensorFunctions)
    TensorLoop.cpp # createTensorLoopFunction (Used by ActionsDAG::fuseTensorFunctions)
    TensorLayout.cpp # tryGetTensorLayout (Used by GPUTensorStep.cpp)
    TensorModel.cpp # runTensorModel (Used by TensorLoop.cpp)
    generateSnowflakeID.cpp
    FunctionGenerateRandomStructure.cpp # FunctionGenerateRandomStructure::generateRandomDataType (Used by StorageGenerateRandom.cpp)
    extractKeyValuePairs.cpp # KeyValuePairExtractor (Used by HivePartitioningUtils.cpp)
    indexHint.cpp # FunctionIndexHint::createImplied, FunctionIndexHint::tryGet (Used by LogicalExpressionOptimizerPass.cpp, ActionsDAG.cpp, filterPushDown.cpp...)
    FunctionStreamColumnAccessor.cpp # FunctionStreamColumnAccessor (Used by resolveFunction.cpp, StreamColumnsUtils.cpp)
)
extract_into_parent_list(clickhouse_functions_sources dbms_sources ${DBMS_FUNCTIONS})
extract_into_parent_list(clickhouse_functions_headers dbms_headers
    ComparisonOrderDomain.h
    IFunction.h
    FunctionFactory.h
    FunctionHelpers.h
    extractTimeZoneFromFunctionArguments.h
    FunctionsLogical.h
    CastOverloadResolver.h
    extractKeyValuePairs.h
)

add_library(clickhouse_functions_obj OBJECT ${clickhouse_functions_headers} ${clickhouse_functions_sources})
if (OMIT_HEAVY_DEBUG_SYMBOLS)
    target_compile_options(clickhouse_functions_obj PRIVATE "-g1")
endif()

list (APPEND OBJECT_LIBS $<TARGET_OBJECTS:clickhouse_functions_obj>)

list (APPEND PUBLIC_LIBS
        ch_contrib::cityhash
        ch_contrib::farmhash
        clickhouse_dictionaries
        clickhouse_dictionaries_embedded
        clickhouse_parsers
        ch_contrib::consistent_hashing
        common
        dbms
        ch_contrib::metrohash
        ch_contrib::murmurhash
        ch_contrib::morton_nd
)

list (APPEND PRIVATE_LIBS
        ch_contrib::zlib
        boost::filesystem
        ch_contrib::libdivide
        ch_contrib::xxHash
)

list (APPEND PUBLIC_LIBS OpenSSL::Crypto)

if (TARGET ch_contrib::icu)
    list (APPEND PRIVATE_LIBS ch_contrib::icu)
endif ()

if (TARGET ch_contrib::fastops)
    list (APPEND PRIVATE_LIBS ch_contrib::fastops)
endif ()

if (TARGET ch_contrib::llvm)
    list (APPEND PRIVATE_LIBS ch_contrib::llvm)
endif ()

if (TARGET ch_contrib::bech32)
    list (APPEND PRIVATE_LIBS ch_contrib::bech32)
endif()

if (TARGET ch_contrib::simdutf)
    list (APPEND PRIVATE_LIBS ch_contrib::simdutf)
endif()

if (ENABLE_NLP)
    list (APPEND PRIVATE_LIBS ch_contrib::cld2)
endif()

if (TARGET ch_contrib::idna)
    list (APPEND PRIVATE_LIBS ch_contrib::idna)
endif()

if (TARGET ch_contrib::h3)
    list (APPEND PRIVATE_LIBS ch_contrib::h3)
endif()

if (TARGET ch_contrib::vectorscan)
    list (APPEND PRIVATE_LIBS ch_contrib::vectorscan)
endif()

if (TARGET ch_contrib::simdjson)
    list (APPEND PRIVATE_LIBS ch_contrib::simdjson)
endif()

if (TARGET ch_contrib::rapidjson)
    list (APPEND PRIVATE_LIBS ch_contrib::rapidjson)
endif()

if (TARGET ch_contrib::pocketfft)
    list (APPEND PRIVATE_LIBS ch_contrib::pocketfft)
endif()

if (TARGET ch_rust::tensor_engine)
    list (APPEND PRIVATE_LIBS ch_rust::tensor_engine)
endif()

add_subdirectory(GatherUtils)
list (APPEND PRIVATE_LIBS clickhouse_functions_gatherutils)

add_subdirectory(URL)
list (APPEND OBJECT_LIBS $<TARGET_OBJECTS:clickhouse_functions_url>)

add_subdirectory(array)
list (APPEND OBJECT_LIBS $<TARGET_OBJECTS:clickhouse_functions_array>)

add_subdirectory(TimeSeries)
list (APPEND OBJECT_LIBS $<TARGET_OBJECTS:clickhouse_functions_time_series>)

if (TARGET ch_contrib::datasketches)
    add_subdirectory(UniqTheta)
    list (APPEND OBJECT_LIBS $<TARGET_OBJECTS:clickhouse_functions_uniqtheta>)
endif()

add_subdirectory(JSONPath)
list (APPEND PRIVATE_LIBS clickhouse_functions_jsonpath)

# TODO: at v3 these wrapper TUs regress because the SLP vectorizer / SIMD-aware codegen
# fires inside the per-row dispatch (YMM scratch zero-init in `stringJaccardIndex`,
# YMM `ColumnString` prologue forcing `vzeroupper` around `randomString`'s `getUInt`,
# longer BMI2 encodings in `XXH3`'s short-input fast path crossing a 16-byte fetch boundary).
# Compiling at v2 restores master codegen; the actual AVX2 kernels they call live in other TUs.
if (ARCH_AMD64 AND X86_ARCH_LEVEL VERSION_GREATER_EQUAL 3)
    set_source_files_properties(FunctionsStringDistance.cpp PROPERTIES COMPILE_FLAGS "-march=x86-64-v2")
    set_source_files_properties(randomString.cpp PROPERTIES COMPILE_FLAGS "-march=x86-64-v2")
    set_source_files_properties(FunctionsHashingMisc.cpp PROPERTIES COMPILE_FLAGS "-march=x86-64-v2")
endif()

if (OPENSSL_SHA256_ASM_IS_EXTERNAL)
    set_source_files_properties(FunctionSHA256.cpp PROPERTIES COMPILE_DEFINITIONS CLICKHOUSE_OPENSSL_SHA256_ASM=1)
endif()

if (USE_GPERF)
    # Only for regenerating
    add_custom_target(generate-html-char-ref-gperf ./HTMLCharacterReference.sh
            SOURCES ./HTMLCharacterReference.sh
            WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
            BYPRODUCTS "${CMAKE_CURRENT_SOURCE_DIR}/HTMLCharacterReference.gperf"
            )
    add_custom_target(generate-html-char-ref ${GPERF} -t HTMLCharacterReference.gperf --output-file=HTMLCharacterReference.generated.cpp
            && clang-format -i HTMLCharacterReference.generated.cpp
            # for clang-tidy, since string.h is deprecated
            && sed -i 's/\#include <string.h>/\#include <cstring>/g' HTMLCharacterReference.generated.cpp
            # the table must be constexpr for the compile-time entity-expansion static_assert in the .gperf
            && sed -i 's/static const struct NameAndGlyph wordlist/static constexpr struct NameAndGlyph wordlist/g' HTMLCharacterReference.generated.cpp
            SOURCES HTMLCharacterReference.gperf
            WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
            )
    add_dependencies(generate-html-char-ref generate-html-char-ref-gperf)
    if (NOT TARGET generate-source)
        add_custom_target(generate-source)
    endif ()
    add_dependencies(generate-source generate-html-char-ref)
endif ()

# Update after all the includes
set(dbms_sources "${dbms_sources}" PARENT_SCOPE)
set(dbms_headers "${dbms_headers}" PARENT_SCOPE)

target_link_libraries(clickhouse_functions_obj PUBLIC ${PUBLIC_LIBS} PRIVATE ${PRIVATE_LIBS})

# Used to forward the linking information to the final binaries such as clickhouse / unit_tests_dbms,
# since such information are lost after we convert to OBJECT target
add_library(clickhouse_functions INTERFACE)
target_link_libraries(clickhouse_functions INTERFACE ${OBJECT_LIBS} ${PUBLIC_LIBS} ${PRIVATE_LIBS})

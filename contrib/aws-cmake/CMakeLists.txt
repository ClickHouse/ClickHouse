set(ENABLE_AWS_S3_DEFAULT OFF)

if(ENABLE_LIBRARIES AND (OS_LINUX OR OS_DARWIN) AND TARGET OpenSSL::Crypto)
    set(ENABLE_AWS_S3_DEFAULT ON)
endif()

option(ENABLE_AWS_S3 "Enable AWS S3" ${ENABLE_AWS_S3_DEFAULT})

if(ENABLE_AWS_S3)
    if(NOT TARGET OpenSSL::Crypto)
        message (${RECONFIGURE_MESSAGE_LEVEL} "Can't use AWS SDK without OpenSSL")
    elseif(NOT (OS_LINUX OR OS_DARWIN))
        message (${RECONFIGURE_MESSAGE_LEVEL} "Can't use AWS SDK with platform ${CMAKE_SYSTEM_NAME}")
    endif()
endif()

if(NOT ENABLE_AWS_S3)
    message(STATUS "Not using AWS S3")
    return()
endif()


# Utilities.
include("${ClickHouse_SOURCE_DIR}/contrib/aws-cmake/AwsFeatureTests.cmake")
include("${ClickHouse_SOURCE_DIR}/contrib/aws-cmake/AwsThreadAffinity.cmake")
include("${ClickHouse_SOURCE_DIR}/contrib/aws-cmake/AwsThreadName.cmake")
include("${ClickHouse_SOURCE_DIR}/contrib/aws-cmake/AwsSIMD.cmake")
include("${ClickHouse_SOURCE_DIR}/contrib/aws-cmake/AwsGetVersion.cmake")

set (AWS_STUBS "${ClickHouse_SOURCE_DIR}/contrib/aws-cmake/aws_stubs.cpp")


# Gather sources and options.
set(AWS_SOURCES)
set(AWS_PUBLIC_INCLUDES)
set(AWS_PRIVATE_INCLUDES)
set(AWS_PUBLIC_COMPILE_DEFS)
set(AWS_PRIVATE_COMPILE_DEFS)
set(AWS_PRIVATE_LIBS)

list(APPEND AWS_PRIVATE_COMPILE_DEFS "-DINTEL_NO_ITTNOTIFY_API")

if (CMAKE_BUILD_TYPE_UC STREQUAL "DEBUG")
    list(APPEND AWS_PRIVATE_COMPILE_DEFS "-DDEBUG_BUILD")
endif()

if (OS_LINUX)
    list(APPEND AWS_PRIVATE_COMPILE_DEFS "-DAWS_ENABLE_EPOLL")
elseif (OS_DARWIN)
    list(APPEND AWS_PRIVATE_COMPILE_DEFS "-DAWS_ENABLE_KQUEUE")
endif()

set(ENABLE_OPENSSL_ENCRYPTION ON)
if (ENABLE_OPENSSL_ENCRYPTION)
    list(APPEND AWS_PRIVATE_COMPILE_DEFS "-DENABLE_OPENSSL_ENCRYPTION")
endif()


# Directories.
SET(AWS_SDK_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws")
SET(AWS_SDK_CORE_DIR "${AWS_SDK_DIR}/src/aws-cpp-sdk-core")
SET(AWS_SDK_S3_DIR "${AWS_SDK_DIR}/generated/src/aws-cpp-sdk-s3")
SET(AWS_SDK_KMS_DIR "${AWS_SDK_DIR}/generated/src/aws-cpp-sdk-kms")
SET(AWS_SDK_GLUE_DIR "${AWS_SDK_DIR}/generated/src/aws-cpp-sdk-glue")

SET(AWS_AUTH_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-c-auth")
SET(AWS_CAL_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-c-cal")
SET(AWS_CHECKSUMS_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-checksums")
SET(AWS_COMMON_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-c-common")
SET(AWS_COMPRESSION_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-c-compression")
SET(AWS_CRT_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-crt-cpp")
SET(AWS_EVENT_STREAM_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-c-event-stream")
SET(AWS_HTTP_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-c-http")
SET(AWS_IO_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-c-io")
SET(AWS_MQTT_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-c-mqtt")
SET(AWS_S3_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-c-s3")
SET(AWS_SDKUTILS_DIR "${ClickHouse_SOURCE_DIR}/contrib/aws-c-sdkutils")


# aws-cpp-sdk-core
file(GLOB AWS_SDK_CORE_SRC
    "${AWS_SDK_CORE_DIR}/source/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/auth/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/auth/bearer-token-provider/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/auth/signer-provider/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/auth/signer/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/client/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/config/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/config/defaults/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/endpoint/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/endpoint/internal/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/external/cjson/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/external/tinyxml2/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/http/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/http/crt/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/http/standard/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/internal/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/monitoring/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/net/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/net/linux-shared/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/platform/linux-shared/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/smithy/client/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/smithy/client/schema/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/smithy/identity/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/smithy/tracing/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/base64/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/cbor/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/checksum/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/component-registry/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/crypto/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/crypto/crt/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/crypto/factory/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/event/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/json/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/local/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/local/stream/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/logging/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/memory/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/memory/stl/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/stream/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/threading/*.cpp"
    "${AWS_SDK_CORE_DIR}/source/utils/xml/*.cpp"
)

if(OS_LINUX OR OS_DARWIN)
    file(GLOB AWS_SDK_CORE_NET_SRC "${AWS_SDK_CORE_DIR}/source/net/linux-shared/*.cpp")
    file(GLOB AWS_SDK_CORE_PLATFORM_SRC "${AWS_SDK_CORE_DIR}/source/platform/linux-shared/*.cpp")
else()
    file(GLOB AWS_SDK_CORE_NET_SRC "${AWS_SDK_CORE_DIR}/source/net/*.cpp")
    set(AWS_SDK_CORE_PLATFORM_SRC)
endif()

set(USE_AWS_MEMORY_MANAGEMENT ON)
configure_file("${AWS_SDK_CORE_DIR}/include/aws/core/SDKConfig.h.in"
    "${CMAKE_CURRENT_BINARY_DIR}/include/aws/core/SDKConfig.h" @ONLY)

aws_get_version(AWS_CRT_CPP_VERSION_MAJOR AWS_CRT_CPP_VERSION_MINOR AWS_CRT_CPP_VERSION_PATCH FULL_VERSION GIT_HASH)
set(FULL_VERSION "${AWS_CRT_CPP_VERSION_MAJOR}.${AWS_CRT_CPP_VERSION_MINOR}.${AWS_CRT_CPP_VERSION_PATCH}-clickhouse")
# Config.h.in takes the version from the project() of aws-crt-cpp, which is not used here.
block()
    set(PROJECT_VERSION_MAJOR ${AWS_CRT_CPP_VERSION_MAJOR})
    set(PROJECT_VERSION_MINOR ${AWS_CRT_CPP_VERSION_MINOR})
    set(PROJECT_VERSION_PATCH ${AWS_CRT_CPP_VERSION_PATCH})
    configure_file("${AWS_CRT_DIR}/include/aws/crt/Config.h.in" "${CMAKE_CURRENT_BINARY_DIR}/include/aws/crt/Config.h" @ONLY)
endblock()

list(APPEND AWS_SOURCES ${AWS_SDK_CORE_SRC} ${AWS_SDK_CORE_NET_SRC} ${AWS_SDK_CORE_PLATFORM_SRC})

list(APPEND AWS_PUBLIC_INCLUDES
    "${AWS_SDK_CORE_DIR}/include/"
    "${CMAKE_CURRENT_BINARY_DIR}/include"
)

# aws-cpp-sdk-s3
file(GLOB AWS_SDK_S3_SRC
    "${AWS_SDK_S3_DIR}/source/*.cpp"
    "${AWS_SDK_S3_DIR}/source/model/*.cpp"
)

list(APPEND AWS_SOURCES ${AWS_SDK_S3_SRC})
list(APPEND AWS_PUBLIC_INCLUDES "${AWS_SDK_S3_DIR}/include/")


if(CLICKHOUSE_CLOUD)
    # aws-cpp-sdk-kms
    file(GLOB AWS_SDK_KMS_SRC
        "${AWS_SDK_KMS_DIR}/source/*.cpp"
        "${AWS_SDK_KMS_DIR}/source/model/*.cpp"
    )

    list(APPEND AWS_SOURCES ${AWS_SDK_KMS_SRC})
    list(APPEND AWS_PUBLIC_INCLUDES "${AWS_SDK_KMS_DIR}/include/")
endif()

# aws-c-auth
file(GLOB AWS_AUTH_SRC
    "${AWS_AUTH_DIR}/source/*.c"
)

list(APPEND AWS_SOURCES ${AWS_AUTH_SRC})
list(APPEND AWS_PUBLIC_INCLUDES "${AWS_AUTH_DIR}/include/")


# aws-c-cal
file(GLOB AWS_CAL_SRC
    "${AWS_CAL_DIR}/source/*.c"
    "${AWS_CAL_DIR}/source/shared/*.c"
)

if (ENABLE_OPENSSL_ENCRYPTION)
    if (OS_LINUX)
        file(GLOB AWS_CAL_OS_SRC
            "${AWS_CAL_DIR}/source/unix/*.c"
        )
    else (OS_DARWIN)
        file(GLOB AWS_CAL_OS_SRC
            "${AWS_CAL_DIR}/source/darwin/*.c"
        )
    endif()
    list(APPEND AWS_PRIVATE_LIBS OpenSSL::Crypto)
endif()

list(APPEND AWS_SOURCES ${AWS_CAL_SRC} ${AWS_CAL_OS_SRC})
list(APPEND AWS_PRIVATE_INCLUDES "${AWS_CAL_DIR}/include/")


# aws-c-event-stream
file(GLOB AWS_EVENT_STREAM_SRC
    "${AWS_EVENT_STREAM_DIR}/source/*.c"
)

list(APPEND AWS_SOURCES ${AWS_EVENT_STREAM_SRC})
list(APPEND AWS_PRIVATE_INCLUDES "${AWS_EVENT_STREAM_DIR}/include/")


# aws-c-common
file(GLOB AWS_COMMON_SRC
    "${AWS_COMMON_DIR}/source/*.c"
    "${AWS_COMMON_DIR}/source/external/*.c"
    "${AWS_COMMON_DIR}/source/posix/*.c"
    "${AWS_COMMON_DIR}/source/linux/*.c"
    "${AWS_COMMON_DIR}/source/external/libcbor/*.c"
    "${AWS_COMMON_DIR}/source/external/libcbor/cbor/*.c"
    "${AWS_COMMON_DIR}/source/external/libcbor/cbor/internal/*.c"
)

file(GLOB AWS_COMMON_ARCH_SRC
    "${AWS_COMMON_DIR}/source/arch/generic/*.c"
)

if (AWS_ARCH_INTEL)
    file(GLOB AWS_COMMON_ARCH_SRC
        "${AWS_COMMON_DIR}/source/arch/intel/cpuid.c"
        "${AWS_COMMON_DIR}/source/arch/intel/asm/*.c"
    )
elseif (AWS_ARCH_ARM64 OR AWS_ARCH_ARM32)
    if (OS_LINUX)
        file(GLOB AWS_COMMON_ARCH_SRC
            "${AWS_COMMON_DIR}/source/arch/arm/auxv/cpuid.c"
        )
    elseif(OS_DARWIN)
        file(GLOB AWS_COMMON_ARCH_SRC
            "${AWS_COMMON_DIR}/source/arch/arm/darwin/cpuid.c"
        )
    endif()
endif()

set(AWS_COMMON_AVX2_SRC)
if (HAVE_AVX2_INTRINSICS)
    list(APPEND AWS_PRIVATE_COMPILE_DEFS "-DUSE_SIMD_ENCODING")
    set(AWS_COMMON_AVX2_SRC "${AWS_COMMON_DIR}/source/arch/intel/encoding_avx2.c")
    set_source_files_properties(${AWS_COMMON_AVX2_SRC} PROPERTIES COMPILE_FLAGS "${AVX2_CFLAGS}")
endif()

configure_file("${AWS_COMMON_DIR}/include/aws/common/config.h.in"
    "${CMAKE_CURRENT_BINARY_DIR}/include/aws/common/config.h" @ONLY)

list(APPEND AWS_SOURCES ${AWS_COMMON_SRC} ${AWS_COMMON_ARCH_SRC} ${AWS_COMMON_AVX2_SRC})

list(APPEND AWS_PUBLIC_INCLUDES
    "${AWS_COMMON_DIR}/include/"
    "${CMAKE_CURRENT_BINARY_DIR}/include"
)

list(APPEND AWS_PRIVATE_INCLUDES
    "${AWS_COMMON_DIR}/source/external/libcbor/cbor/"
    "${AWS_COMMON_DIR}/source/external/libcbor/"
)


# aws-checksums
file(GLOB AWS_CHECKSUMS_SRC
    "${AWS_CHECKSUMS_DIR}/source/*.c"
)

if(AWS_ARCH_INTEL AND AWS_HAVE_GCC_INLINE_ASM)
    file(GLOB AWS_CHECKSUMS_ARCH_SRC
            "${AWS_CHECKSUMS_DIR}/source/intel/*.c"
            "${AWS_CHECKSUMS_DIR}/source/intel/asm/*.c"
    )
endif()

if (AWS_ARCH_ARM64)
    file(GLOB AWS_CHECKSUMS_ARCH_SRC
        "${AWS_CHECKSUMS_DIR}/source/arm/*.c"
    )
    set_source_files_properties("${AWS_CHECKSUMS_DIR}/source/arm/crc32c_arm.c" PROPERTIES COMPILE_FLAGS -march=armv8-a+crc)
elseif (AWS_ARCH_ARM32)
    if (AWS_ARM32_CRC)
        file(GLOB AWS_CHECKSUMS_ARCH_SRC
            "${AWS_CHECKSUMS_DIR}/source/arm/*.c"
            "${AWS_CHECKSUMS_DIR}/source/arm/asm/*.c"
        )
        set_source_files_properties(source/arm/crc32c_arm.c PROPERTIES COMPILE_FLAGS -march=armv8-a+crc)
    endif()
endif()

list(APPEND AWS_SOURCES ${AWS_CHECKSUMS_SRC} ${AWS_CHECKSUMS_ARCH_SRC})
list(APPEND AWS_PRIVATE_INCLUDES "${AWS_CHECKSUMS_DIR}/include/")


# aws-c-io
file(GLOB AWS_IO_SRC
    "${AWS_IO_DIR}/source/*.c"
)

if (OS_LINUX)
    file(GLOB AWS_IO_OS_SRC
        "${AWS_IO_DIR}/source/linux/*.c"
        "${AWS_IO_DIR}/source/posix/*.c"
    )
elseif (OS_DARWIN)
    file(GLOB AWS_IO_OS_SRC
        "${AWS_IO_DIR}/source/bsd/*.c"
        "${AWS_IO_DIR}/source/posix/*.c"
    )
endif()

list(APPEND AWS_SOURCES ${AWS_IO_SRC} ${AWS_IO_OS_SRC})
list(APPEND AWS_PUBLIC_INCLUDES "${AWS_IO_DIR}/include/")

# Since aws-c-io 0.27 the TLS channel handler installs a backend vtable at library init and aborts
# ("No TLS implementation available.") when neither s2n, SecureTransport nor SChannel is compiled in.
# ClickHouse does TLS through Poco (PocoHTTPClientFactory, tlsConnectionOptions_create_fn returns nullptr),
# so build this one file in BYO_CRYPTO mode: init/cleanup become no-ops and the TLS context/handler
# constructors are never reached. The remaining TLS symbols come from aws_stubs.cpp.
set_source_files_properties("${AWS_IO_DIR}/source/tls_channel_handler.c" PROPERTIES COMPILE_DEFINITIONS BYO_CRYPTO)


# aws-crt-cpp
file(GLOB AWS_CRT_SRC
    "${AWS_CRT_DIR}/source/*.cpp"
    "${AWS_CRT_DIR}/source/auth/*.cpp"
    "${AWS_CRT_DIR}/source/crypto/*.cpp"
    "${AWS_CRT_DIR}/source/endpoints/*.cpp"
    "${AWS_CRT_DIR}/source/external/*.cpp"
    "${AWS_CRT_DIR}/source/http/*.cpp"
    "${AWS_CRT_DIR}/source/io/*.cpp"
    "${AWS_CRT_DIR}/source/cbor/*.cpp"
    "${AWS_CRT_DIR}/source/checksum/*.cpp"
)

list(APPEND AWS_SOURCES ${AWS_CRT_SRC})
list(APPEND AWS_PUBLIC_INCLUDES "${AWS_CRT_DIR}/include/")


# aws-c-mqtt
list(APPEND AWS_PUBLIC_INCLUDES "${AWS_MQTT_DIR}/include/")


# aws-c-http
file(GLOB AWS_HTTP_SRC
    "${AWS_HTTP_DIR}/source/*.c"
)

list(APPEND AWS_SOURCES ${AWS_HTTP_SRC})
list(APPEND AWS_PRIVATE_INCLUDES "${AWS_HTTP_DIR}/include/")


# aws-c-compression
file(GLOB AWS_COMPRESSION_SRC
    "${AWS_COMPRESSION_DIR}/source/*.c"
)

list(APPEND AWS_SOURCES ${AWS_COMPRESSION_SRC})
list(APPEND AWS_PRIVATE_INCLUDES "${AWS_COMPRESSION_DIR}/include/")


# aws-c-s3
file(GLOB AWS_S3_SRC
    "${AWS_S3_DIR}/source/*.c"
)

list(APPEND AWS_SOURCES ${AWS_S3_SRC})
list(APPEND AWS_PRIVATE_INCLUDES "${AWS_S3_DIR}/include/")


# aws-c-sdkutils
file(GLOB AWS_SDKUTILS_SRC
    "${AWS_SDKUTILS_DIR}/source/*.c"
)

list(APPEND AWS_SOURCES ${AWS_SDKUTILS_SRC})
list(APPEND AWS_PUBLIC_INCLUDES "${AWS_SDKUTILS_DIR}/include/")

# aws glue
file(GLOB AWS_SDK_GLUE_SRC
    "${AWS_SDK_GLUE_DIR}/source/*.cpp"
    "${AWS_SDK_GLUE_DIR}/source/model/*.cpp"
)

list(APPEND AWS_SOURCES ${AWS_SDK_GLUE_SRC})
list(APPEND AWS_PUBLIC_INCLUDES "${AWS_SDK_GLUE_DIR}/include/")

list(APPEND AWS_SOURCES ${AWS_STUBS})

# Sources that the globs above pick up but nothing in ClickHouse links: models of the S3 and Glue operations
# that ClickHouse never calls, the CRT S3 client, and unused parts of the other libraries.
list(REMOVE_ITEM AWS_SOURCES
    ${AWS_SDK_GLUE_DIR}/source/model/AssociateGlossaryTermsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/AuthenticationConfigurationInput.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/AuthorizationCodeProperties.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BasicAuthenticationCredentials.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BasicAuthenticationProperties.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchCreatePartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchDeleteConnectionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchDeletePartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchDeleteTableRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchDeleteTableVersionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetBlueprintsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetCrawlersRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetCustomEntityTypesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetDataQualityResultRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetDataQualityResultV2Request.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetDataQualityRulesetEvaluationRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetDevEndpointsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetIterableFormsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetJobsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetPartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetTableOptimizerEntry.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetTableOptimizerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetTriggersRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchGetWorkflowsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchPutDataQualityStatisticAnnotationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchStopJobRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchUpdatePartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/BatchUpdatePartitionRequestEntry.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CancelDataQualityRuleRecommendationRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CancelDataQualityRulesetEvaluationRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CancelMLTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CancelStatementRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CatalogEntry.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CatalogInput.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CatalogProperties.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CheckSchemaVersionValidityRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ClientCredentialsProperties.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/Comparator.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ConnectionInput.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ConnectionPropertiesConfiguration.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ConnectorAuthenticationConfiguration.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ConnectorAuthorizationCodeProperties.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ConnectorOAuth2GrantType.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ConnectorOAuth2Properties.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ContentType.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CrawlsFilter.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateBlueprintRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateCatalogRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateColumnStatisticsTaskSettingsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateConnectionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateCrawlerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateCsvClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateCustomEntityTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateDataQualityEvaluationConfigRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateDataQualityRulesetRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateDevEndpointRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateGlossaryRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateGlossaryTermRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateGlueIdentityCenterConfigurationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateGrokClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateIntegrationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateIntegrationResourcePropertyRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateIntegrationTablePropertiesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateJobRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateJsonClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateMLTransformRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreatePartitionIndexRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreatePartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateRegistryRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateSchemaRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateScriptRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateSecurityConfigurationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateSessionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateTableOptimizerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateTriggerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateUsageProfileRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateUserDefinedFunctionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateWorkflowRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CreateXMLClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/CustomAuthenticationProperties.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DataLakeAccessProperties.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DataQualityConfigurationV2.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DataQualityEngine.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DataQualityResultFilterCriteria.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DataQualityResultsV2FilterCriteria.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DataQualityRuleRecommendationRunFilter.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DataQualityRulesetEvaluationRunFilter.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DataQualityRulesetFilterCriteria.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DataQualityTelemetry.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DatapointInclusionAnnotation.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteAssetRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteAssetTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteAttachmentRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteBlueprintRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteCatalogRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteColumnStatisticsForPartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteColumnStatisticsForTableRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteColumnStatisticsTaskSettingsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteConnectionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteConnectionTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteCrawlerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteCustomEntityTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteDataQualityEvaluationConfigRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteDataQualityRulesetRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteDatabaseRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteDevEndpointRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteFormTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteGlossaryRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteGlossaryTermRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteGlueIdentityCenterConfigurationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteIntegrationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteIntegrationResourcePropertyRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteIntegrationTablePropertiesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteJobRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteMLTransformRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeletePartitionIndexRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeletePartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteRegistryRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteResourcePolicyRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteSchemaRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteSchemaVersionsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteSecurityConfigurationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteSessionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteTableOptimizerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteTableVersionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteTriggerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteUsageProfileRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteUserDefinedFunctionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DeleteWorkflowRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DescribeConnectionTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DescribeEntityRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DescribeInboundIntegrationsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DescribeIntegrationsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DevEndpointCustomLibraries.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/DisassociateGlossaryTermsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/EnableHybridValues.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ExistCondition.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/FieldName.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/FilterOperator.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetAssetRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetAssetTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetBlueprintRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetBlueprintRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetBlueprintRunsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetCatalogImportStatusRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetCatalogRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetCatalogsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetClassifiersRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetColumnStatisticsForPartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetColumnStatisticsForTableRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetColumnStatisticsTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetColumnStatisticsTaskRunsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetColumnStatisticsTaskSettingsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetConnectionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetConnectionsFilter.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetConnectionsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetCrawlerMetricsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetCrawlerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetCrawlersRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetCustomEntityTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDashboardUrlRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataCatalogEncryptionSettingsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataCatalogExportConfigurationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataQualityEvaluationConfigRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataQualityModelRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataQualityModelResultRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataQualityResultRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataQualityResultV2Request.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataQualityRuleRecommendationRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataQualityRulesetEvaluationRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataQualityRulesetRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDataflowGraphRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDevEndpointRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetDevEndpointsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetEntityRecordsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetFormTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetGlossaryRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetGlossaryTermRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetGlueIdentityCenterConfigurationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetIntegrationResourcePropertyRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetIntegrationTablePropertiesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetJobBookmarkRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetJobRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetJobRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetJobRunsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetJobUpgradeAnalysisRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetJobsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetMLTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetMLTaskRunsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetMLTransformRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetMLTransformsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetMappingRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetMaterializedViewRefreshTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetPartitionIndexesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetPartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetPartitionsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetPlanRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetRegistryRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetResourcePoliciesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetResourcePolicyRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetSchemaByDefinitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetSchemaRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetSchemaVersionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetSchemaVersionsDiffRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetSecurityConfigurationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetSecurityConfigurationsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetSessionEndpointRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetSessionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetStatementRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetSystemLogsForJobRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetSystemLogsForSessionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetTableOptimizerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetTableVersionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetTableVersionsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetTagsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetTriggerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetTriggersRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetUnfilteredPartitionMetadataRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetUnfilteredPartitionsMetadataRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetUnfilteredTableMetadataRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetUsageProfileRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetUserDefinedFunctionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetUserDefinedFunctionsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetWorkflowRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetWorkflowRunPropertiesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetWorkflowRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GetWorkflowRunsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/GlueResourceType.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/IcebergOptimizationProperties.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ImportCatalogToGlueRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/IntegrationFilter.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/IntegrationResourcePropertyFilter.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/IntegrationTablePropertiesFilter.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/IntegrationType.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/JWTBearerProperties.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/JobUpdate.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/Language.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListAssetTypesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListBlueprintsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListColumnStatisticsTaskRunsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListConnectionTypesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListCrawlersRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListCrawlsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListCustomEntityTypesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListDataQualityEvaluationConfigsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListDataQualityResultsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListDataQualityResultsV2Request.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListDataQualityRuleRecommendationRunsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListDataQualityRulesetEvaluationRunsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListDataQualityRulesetsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListDataQualityStatisticAnnotationsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListDataQualityStatisticsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListDevEndpointsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListEntitiesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListFormTypesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListGlossariesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListGlossaryTermsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListIntegrationResourcePropertiesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListIntegrationTablePropertiesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListIterableFormsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListJobsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListMLTransformsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListMaterializedViewRefreshTaskRunsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListRegistriesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListSchemaVersionsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListSchemasRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListSessionsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListStatementsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListTableOptimizerRunsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListTriggersRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListUsageProfilesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ListWorkflowsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/Location.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/MetadataKeyValuePair.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ModifyIntegrationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/OAuth2Credentials.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/OAuth2PropertiesInput.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/OverwriteChildResourcePermissionsWithDefaultEnum.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PartitionInput.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PermissionType.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PropertyPredicate.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PublishDataQualityResultV2Request.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PutAssetRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PutAssetTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PutAttachmentRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PutDataCatalogEncryptionSettingsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PutDataCatalogExportConfigurationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PutDataQualityProfileAnnotationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PutFormTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PutResourcePolicyRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PutSchemaVersionMetadataRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/PutWorkflowRunPropertiesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/QuerySchemaVersionMetadataRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/QuerySessionContext.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/RegisterConnectionTypeRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/RegisterSchemaVersionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/RegistryId.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/RemoveSchemaVersionMetadataRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ResetJobBookmarkRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/ResumeWorkflowRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/RunStatementRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SchemaDiffType.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SchemaVersionNumber.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SearchAssetsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SearchAttributeFilter.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SearchFilterClause.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SearchFilterOperator.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SearchFilterValue.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SearchMapFilter.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SearchMapFilterValue.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SearchSort.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SearchSortOrder.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SearchTablesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/Segment.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/Sort.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SortCriterion.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SortDirectionType.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartBlueprintRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartColumnStatisticsTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartColumnStatisticsTaskRunScheduleRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartCrawlerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartCrawlerScheduleRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartDataQualityRuleRecommendationRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartDataQualityRulesetEvaluationRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartExportLabelsTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartImportLabelsTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartJobRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartJobUpgradeAnalysisRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartMLEvaluationTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartMLLabelingSetGenerationTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartMaterializedViewRefreshTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartTriggerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StartWorkflowRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StopColumnStatisticsTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StopColumnStatisticsTaskRunScheduleRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StopCrawlerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StopCrawlerScheduleRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StopJobUpgradeAnalysisRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StopMaterializedViewRefreshTaskRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StopSessionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StopTriggerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/StopWorkflowRunRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/SupportedDialect.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TagResourceRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TaskRunFilterCriteria.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TaskRunSortColumnType.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TaskRunSortCriteria.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TestConnectionInput.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TestConnectionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TimestampFilter.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TransformFilterCriteria.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TransformSortColumnType.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TransformSortCriteria.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/TriggerUpdate.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UntagResourceRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateAssetRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateBlueprintRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateCatalogRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateColumnStatisticsForPartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateColumnStatisticsForTableRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateColumnStatisticsTaskSettingsRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateConnectionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateCrawlerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateCrawlerScheduleRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateCsvClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateDataQualityEvaluationConfigRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateDataQualityRulesetRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateDatabaseRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateDevEndpointRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateGlossaryRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateGlossaryTermRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateGlueIdentityCenterConfigurationRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateGrokClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateIntegrationResourcePropertyRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateIntegrationTablePropertiesRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateJobFromSourceControlRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateJobRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateJsonClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateMLTransformRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdatePartitionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateRegistryRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateSchemaRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateSourceControlFromJobRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateTableOptimizerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateTriggerRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateUsageProfileRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateUserDefinedFunctionRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateWorkflowRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpdateXMLClassifierRequest.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UpgradeConsent.cpp
    ${AWS_SDK_GLUE_DIR}/source/model/UserDefinedFunctionInput.cpp
    ${AWS_SDK_S3_DIR}/source/model/AccelerateConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/AccessControlPolicy.cpp
    ${AWS_SDK_S3_DIR}/source/model/AnnotationTableConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/AnnotationTableConfigurationUpdates.cpp
    ${AWS_SDK_S3_DIR}/source/model/BucketCannedACL.cpp
    ${AWS_SDK_S3_DIR}/source/model/BucketInfo.cpp
    ${AWS_SDK_S3_DIR}/source/model/BucketLifecycleConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/BucketLoggingStatus.cpp
    ${AWS_SDK_S3_DIR}/source/model/BucketNamespace.cpp
    ${AWS_SDK_S3_DIR}/source/model/BucketType.cpp
    ${AWS_SDK_S3_DIR}/source/model/CORSConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/CSVInput.cpp
    ${AWS_SDK_S3_DIR}/source/model/CSVOutput.cpp
    ${AWS_SDK_S3_DIR}/source/model/CloudFunctionConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/CompressionType.cpp
    ${AWS_SDK_S3_DIR}/source/model/CreateBucketConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/CreateBucketMetadataConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/CreateBucketMetadataTableConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/CreateBucketRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DataRedundancy.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketAnalyticsConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketCorsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketEncryptionRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketIntelligentTieringConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketInventoryConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketLifecycleRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketMetadataConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketMetadataTableConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketMetricsConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketOwnershipControlsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketPolicyRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketReplicationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketTaggingRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteBucketWebsiteRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteObjectAnnotationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeleteObjectTaggingRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/DeletePublicAccessBlockRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/Encryption.cpp
    ${AWS_SDK_S3_DIR}/source/model/ExpressionType.cpp
    ${AWS_SDK_S3_DIR}/source/model/FileHeaderInfo.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketAbacRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketAccelerateConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketAclRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketAnalyticsConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketCorsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketEncryptionRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketIntelligentTieringConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketInventoryConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketLifecycleConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketLocationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketLoggingRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketMetadataConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketMetadataTableConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketMetricsConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketNotificationConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketOwnershipControlsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketPolicyRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketPolicyStatusRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketReplicationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketRequestPaymentRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketTaggingRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketVersioningRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetBucketWebsiteRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetObjectAclRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetObjectAnnotationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetObjectAttributesRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetObjectLegalHoldRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetObjectLockConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetObjectRetentionRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetObjectTorrentRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GetPublicAccessBlockRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/GlacierJobParameters.cpp
    ${AWS_SDK_S3_DIR}/source/model/InputSerialization.cpp
    ${AWS_SDK_S3_DIR}/source/model/InventoryTableConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/InventoryTableConfigurationUpdates.cpp
    ${AWS_SDK_S3_DIR}/source/model/JSONInput.cpp
    ${AWS_SDK_S3_DIR}/source/model/JSONOutput.cpp
    ${AWS_SDK_S3_DIR}/source/model/JSONType.cpp
    ${AWS_SDK_S3_DIR}/source/model/JournalTableConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/JournalTableConfigurationUpdates.cpp
    ${AWS_SDK_S3_DIR}/source/model/LifecycleConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/ListBucketAnalyticsConfigurationsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/ListBucketIntelligentTieringConfigurationsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/ListBucketInventoryConfigurationsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/ListBucketMetricsConfigurationsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/ListBucketsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/ListDirectoryBucketsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/ListMultipartUploadsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/ListObjectAnnotationsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/ListObjectVersionsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/ListPartsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/LocationInfo.cpp
    ${AWS_SDK_S3_DIR}/source/model/MFADelete.cpp
    ${AWS_SDK_S3_DIR}/source/model/MetadataConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/MetadataEntry.cpp
    ${AWS_SDK_S3_DIR}/source/model/MetadataTableConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/MetadataTableEncryptionConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/NotificationConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/NotificationConfigurationDeprecated.cpp
    ${AWS_SDK_S3_DIR}/source/model/ObjectAttributes.cpp
    ${AWS_SDK_S3_DIR}/source/model/ObjectEncryption.cpp
    ${AWS_SDK_S3_DIR}/source/model/OutputLocation.cpp
    ${AWS_SDK_S3_DIR}/source/model/OutputSerialization.cpp
    ${AWS_SDK_S3_DIR}/source/model/ParquetInput.cpp
    ${AWS_SDK_S3_DIR}/source/model/Progress.cpp
    ${AWS_SDK_S3_DIR}/source/model/ProgressEvent.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketAbacRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketAccelerateConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketAclRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketAnalyticsConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketCorsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketEncryptionRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketIntelligentTieringConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketInventoryConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketLifecycleConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketLoggingRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketMetricsConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketNotificationConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketOwnershipControlsRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketPolicyRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketReplicationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketRequestPaymentRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketTaggingRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketVersioningRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutBucketWebsiteRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutObjectAclRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutObjectAnnotationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutObjectLegalHoldRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutObjectLockConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutObjectRetentionRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/PutPublicAccessBlockRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/QueueConfigurationDeprecated.cpp
    ${AWS_SDK_S3_DIR}/source/model/QuoteFields.cpp
    ${AWS_SDK_S3_DIR}/source/model/RenameObjectRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/RequestPaymentConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/RequestProgress.cpp
    ${AWS_SDK_S3_DIR}/source/model/RestoreObjectRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/RestoreRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/RestoreRequestType.cpp
    ${AWS_SDK_S3_DIR}/source/model/Rule.cpp
    ${AWS_SDK_S3_DIR}/source/model/S3Location.cpp
    ${AWS_SDK_S3_DIR}/source/model/S3TablesDestination.cpp
    ${AWS_SDK_S3_DIR}/source/model/SSEKMSEncryption.cpp
    ${AWS_SDK_S3_DIR}/source/model/ScanRange.cpp
    ${AWS_SDK_S3_DIR}/source/model/SelectObjectContentHandler.cpp
    ${AWS_SDK_S3_DIR}/source/model/SelectObjectContentInitialResponse.cpp
    ${AWS_SDK_S3_DIR}/source/model/SelectObjectContentRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/SelectParameters.cpp
    ${AWS_SDK_S3_DIR}/source/model/Stats.cpp
    ${AWS_SDK_S3_DIR}/source/model/StatsEvent.cpp
    ${AWS_SDK_S3_DIR}/source/model/TableSseAlgorithm.cpp
    ${AWS_SDK_S3_DIR}/source/model/Tier.cpp
    ${AWS_SDK_S3_DIR}/source/model/TopicConfigurationDeprecated.cpp
    ${AWS_SDK_S3_DIR}/source/model/UpdateBucketMetadataAnnotationTableConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/UpdateBucketMetadataInventoryTableConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/UpdateBucketMetadataJournalTableConfigurationRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/UpdateObjectEncryptionRequest.cpp
    ${AWS_SDK_S3_DIR}/source/model/VersioningConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/WebsiteConfiguration.cpp
    ${AWS_SDK_S3_DIR}/source/model/WriteGetObjectResponseRequest.cpp
    ${AWS_SDK_CORE_DIR}/source/auth/bearer-token-provider/DefaultBearerTokenProviderChain.cpp
    ${AWS_SDK_CORE_DIR}/source/auth/signer-provider/BearerTokenAuthSignerProvider.cpp
    ${AWS_SDK_CORE_DIR}/source/client/AWSRpcV2CborClient.cpp
    ${AWS_SDK_CORE_DIR}/source/client/AsyncCallerContext.cpp
    ${AWS_SDK_CORE_DIR}/source/client/GenericClientConfiguration.cpp
    ${AWS_SDK_CORE_DIR}/source/endpoint/DefaultEndpointProvider.cpp
    ${AWS_SDK_CORE_DIR}/source/endpoint/EndpointProviderBase.cpp
    ${AWS_SDK_CORE_DIR}/source/http/crt/CRTHttpClient.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/AwsSmithyClientBase.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/CborShapeDeserializer.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/CborShapeSerializer.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/ClientProtocol.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/Codec.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/Document.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/JsonShapeDeserializer.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/JsonShapeSerializer.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/JsonWriteUtils.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/QueryShapeSerializer.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/Schema.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/SerializableStruct.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/TraitKey.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/XmlShapeDeserializer.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/client/schema/XmlShapeSerializer.cpp
    ${AWS_SDK_CORE_DIR}/source/smithy/identity/AuthSchemeOption.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/FileSystemUtils.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/GetTheLights.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/TempFile.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/crypto/Cipher.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/crypto/ContentCryptoMaterial.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/crypto/ContentCryptoScheme.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/crypto/CryptoBuf.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/crypto/CryptoStream.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/crypto/EncryptionMaterials.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/crypto/KeyWrapAlgorithm.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/event/EventEncoderStream.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/event/EventStreamEncoder.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/event/EventStreamErrors.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/local/stream/CloseableStreamBuf.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/logging/ConsoleLogSystem.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/logging/LogLevel.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/memory/stl/SimpleStringStream.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/stream/ConcurrentStreamBuf.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/stream/HttpWriteDataStreamBuf.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/stream/SimpleStreamBuf.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/threading/PooledThreadExecutor.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/threading/SameThreadExecutor.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/threading/ThreadTask.cpp
    ${AWS_SDK_CORE_DIR}/source/utils/threading/WaitGroup.cpp
    ${AWS_AUTH_DIR}/source/credentials_provider_sso.c
    ${AWS_AUTH_DIR}/source/signable_chunk.c
    ${AWS_AUTH_DIR}/source/signable_trailer.c
    ${AWS_AUTH_DIR}/source/sso_token_utils.c
    ${AWS_AUTH_DIR}/source/token_provider_sso_profile.c
    ${AWS_AUTH_DIR}/source/token_provider_sso_session.c
    ${AWS_CAL_DIR}/source/ed25519.c
    ${AWS_CAL_DIR}/source/hkdf.c
    ${AWS_CAL_DIR}/source/rsa.c
    ${AWS_CAL_DIR}/source/shared/ed25519.c
    ${AWS_CAL_DIR}/source/shared/ed25519_noop.c
    ${AWS_CAL_DIR}/source/shared/ref_hkdf.c
    ${AWS_CAL_DIR}/source/unix/openssl_rsa.c
    ${AWS_COMMON_DIR}/source/codegen.c
    ${AWS_COMMON_DIR}/source/command_line_parser.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/arrays.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/bytestrings.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/callbacks.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/common.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/floats_ctrls.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/internal/builder_callbacks.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/internal/memory_utils.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/internal/stack.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/internal/unicode.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/ints.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/maps.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/serialization.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/strings.c
    ${AWS_COMMON_DIR}/source/external/libcbor/cbor/tags.c
    ${AWS_COMMON_DIR}/source/lifo_cache.c
    ${AWS_COMMON_DIR}/source/linux/file_direct_io.c
    ${AWS_COMMON_DIR}/source/math.c
    ${AWS_COMMON_DIR}/source/memtrace.c
    ${AWS_COMMON_DIR}/source/posix/cross_process_lock.c
    ${AWS_COMMON_DIR}/source/posix/rw_lock.c
    ${AWS_COMMON_DIR}/source/posix/system_resource_utils.c
    ${AWS_COMMON_DIR}/source/ring_buffer.c
    ${AWS_COMMON_DIR}/source/thread_scheduler.c
    ${AWS_COMPRESSION_DIR}/source/huffman_testing.c
    ${AWS_CRT_DIR}/source/ByteBufUtils.cpp
    ${AWS_CRT_DIR}/source/ImdsClient.cpp
    ${AWS_CRT_DIR}/source/UUID.cpp
    ${AWS_CRT_DIR}/source/crypto/HKDF.cpp
    ${AWS_CRT_DIR}/source/http/HttpConnectionManager.cpp
    ${AWS_CRT_DIR}/source/http/HttpProxyStrategy.cpp
    ${AWS_CRT_DIR}/source/io/L4Proxy.cpp
    ${AWS_CRT_DIR}/source/io/Pkcs11.cpp
    ${AWS_CRT_DIR}/source/io/Socks5.cpp
    ${AWS_CRT_DIR}/source/io/Uri.cpp
    ${AWS_EVENT_STREAM_DIR}/source/event_stream_channel_handler.c
    ${AWS_EVENT_STREAM_DIR}/source/event_stream_rpc.c
    ${AWS_EVENT_STREAM_DIR}/source/event_stream_rpc_client.c
    ${AWS_EVENT_STREAM_DIR}/source/event_stream_rpc_server.c
    ${AWS_HTTP_DIR}/source/http2_stream_manager.c
    ${AWS_HTTP_DIR}/source/random_access_set.c
    ${AWS_HTTP_DIR}/source/websocket.c
    ${AWS_HTTP_DIR}/source/websocket_bootstrap.c
    ${AWS_HTTP_DIR}/source/websocket_decoder.c
    ${AWS_HTTP_DIR}/source/websocket_encoder.c
    ${AWS_IO_DIR}/source/adaptive_retry_strategy.c
    ${AWS_IO_DIR}/source/async_stream.c
    ${AWS_IO_DIR}/source/no_retry_strategy.c
    ${AWS_IO_DIR}/source/pkcs11_lib.c
    ${AWS_IO_DIR}/source/pkcs11_tls_op_handler.c
    ${AWS_IO_DIR}/source/posix/shared_library.c
    ${AWS_IO_DIR}/source/rate_limiter.c
    ${AWS_S3_DIR}/source/s3_auto_ranged_get.c
    ${AWS_S3_DIR}/source/s3_auto_ranged_put.c
    ${AWS_S3_DIR}/source/s3_buffer_pool.c
    ${AWS_S3_DIR}/source/s3_checksum_context.c
    ${AWS_S3_DIR}/source/s3_checksum_stream.c
    ${AWS_S3_DIR}/source/s3_checksums.c
    ${AWS_S3_DIR}/source/s3_chunk_stream.c
    ${AWS_S3_DIR}/source/s3_client.c
    ${AWS_S3_DIR}/source/s3_copy_object.c
    ${AWS_S3_DIR}/source/s3_default_buffer_pool.c
    ${AWS_S3_DIR}/source/s3_default_meta_request.c
    ${AWS_S3_DIR}/source/s3_endpoint.c
    ${AWS_S3_DIR}/source/s3_list_objects.c
    ${AWS_S3_DIR}/source/s3_list_parts.c
    ${AWS_S3_DIR}/source/s3_meta_request.c
    ${AWS_S3_DIR}/source/s3_paginator.c
    ${AWS_S3_DIR}/source/s3_parallel_input_stream.c
    ${AWS_S3_DIR}/source/s3_part_streaming_input_stream.c
    ${AWS_S3_DIR}/source/s3_request.c
    ${AWS_S3_DIR}/source/s3_request_messages.c
    ${AWS_S3_DIR}/source/s3_util.c
    ${AWS_S3_DIR}/source/s3express_credentials_provider.c
    ${AWS_SDKUTILS_DIR}/source/aws_chunked_decoder.c
)

# Add library.
add_library(_aws ${AWS_SOURCES})

# `Aws::Environment::GetEnv`, the function through which the SDK, and our code on top of it, reads the `AWS_*`
# variables: the credentials and the region (`use_environment_credentials`), the web identity token of a Kubernetes
# service account, the credentials of an ECS task, the location of the profile files, `AWS_EC2_METADATA_DISABLED`.
clickhouse_allow_getenv("${AWS_SDK_CORE_DIR}/source/platform/linux-shared/Environment.cpp")

target_include_directories(_aws SYSTEM BEFORE PUBLIC ${AWS_PUBLIC_INCLUDES})
target_include_directories(_aws SYSTEM BEFORE PRIVATE ${AWS_PRIVATE_INCLUDES})
target_compile_definitions(_aws PUBLIC ${AWS_PUBLIC_COMPILE_DEFS})
target_compile_definitions(_aws PRIVATE ${AWS_PRIVATE_COMPILE_DEFS})

if (OS_DARWIN)
    target_link_libraries(_aws PRIVATE "-framework CoreFoundation")
    target_link_libraries(_aws PRIVATE "-framework Security")
endif()

target_link_libraries(_aws PRIVATE ${AWS_PRIVATE_LIBS})

aws_set_thread_affinity_method(_aws)
aws_set_thread_name_method(_aws)

# The library is large - avoid bloat.
if (OMIT_HEAVY_DEBUG_SYMBOLS)
    target_compile_options (_aws PRIVATE -g1)
endif()

add_library(ch_contrib::aws_s3 ALIAS _aws)

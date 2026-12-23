if(NOT ENABLE_GOOGLE_CLOUD_CPP)
    message(STATUS "Not using Google Cloud Cpp")
    return()
endif()

if(CLICKHOUSE_CLOUD)
    set(ENABLE_GOOGLE_CLOUD_CPP_KMS_DEFAULT ON)
endif()

option(ENABLE_GOOGLE_CLOUD_CPP_KMS "Enable Google Cloud Cpp KMS" ${ENABLE_GOOGLE_CLOUD_CPP_KMS_DEFAULT})

if(NOT ENABLE_GRPC)
    message(${RECONFIGURE_MESSAGE_LEVEL} "Can't use Google Cloud Cpp without gRPC")
    return()
endif()
if(NOT ENABLE_PROTOBUF)
    message(${RECONFIGURE_MESSAGE_LEVEL} "Can't use Google Cloud Cpp without protobuf")
    return()
endif()

# Gather sources and options.
set(GOOGLE_CLOUD_CPP_SOURCES)
set(GOOGLE_CLOUD_CPP_PUBLIC_INCLUDES)
set(GOOGLE_CLOUD_CPP_PRIVATE_INCLUDES)
set(GOOGLE_CLOUD_CPP_PRIVATE_LIBS)

# Directories.
SET(GOOGLE_CLOUD_CPP_DIR "${ClickHouse_SOURCE_DIR}/contrib/google-cloud-cpp" )
list(APPEND GOOGLE_CLOUD_CPP_PRIVATE_INCLUDES "${GOOGLE_CLOUD_CPP_DIR}")
list(APPEND CMAKE_MODULE_PATH "${ClickHouse_SOURCE_DIR}/contrib/google-cloud-cpp-cmake/cmake")

# Set the PROJECT_SOURCE_DIR so that all Google Cloud cmake files work
set(PROJECT_SOURCE_DIR_BAK ${PROJECT_SOURCE_DIR})
set(PROJECT_SOURCE_DIR ${GOOGLE_CLOUD_CPP_DIR})

# Building this target results in all protobufs being compiled.
add_custom_target(google-cloud-cpp-protos)

include(GoogleCloudCppLibrary)

# Set some variables required for googleapis CMakeLists.txt to work.
set(GOOGLE_CLOUD_CPP_ENABLE_GRPC ON)
set(PROJECT_VERSION "1")
set(PROJECT_VERSION_MAJOR "1")
set(PROTO_INCLUDE_DIR "${ClickHouse_SOURCE_DIR}/contrib/google-protobuf/src")

if (NOT CMAKE_HOST_SYSTEM_NAME STREQUAL CMAKE_SYSTEM_NAME OR NOT CMAKE_HOST_SYSTEM_PROCESSOR STREQUAL CMAKE_SYSTEM_PROCESSOR)
    set(Protobuf_PROTOC_EXECUTABLE "${PROJECT_BINARY_DIR}/native/contrib/google-protobuf-cmake/protoc")
    set(GOOGLE_CLOUD_CPP_GRPC_PLUGIN_EXECUTABLE "${PROJECT_BINARY_DIR}/native/contrib/grpc-cmake/grpc_cpp_plugin")
else ()
    set(Protobuf_PROTOC_EXECUTABLE $<TARGET_FILE:protoc>)
    set(GOOGLE_CLOUD_CPP_GRPC_PLUGIN_EXECUTABLE $<TARGET_FILE:grpc_cpp_plugin>)
endif()

include(GoogleApis)

add_library(gRPC::grpc++ ALIAS _ch_contrib_grpc)
add_library(gRPC::grpc ALIAS _ch_contrib_grpc)

include(google_cloud_cpp_common)

# `google::cloud::internal::GetEnv`, the function through which the SDK reads its variables: `GOOGLE_APPLICATION_CREDENTIALS`
# and the location of the `gcloud` configuration (the Application Default Credentials, documented as what GCS uses when no
# credentials are given), the endpoint of an emulator, `GOOGLE_CLOUD_UNIVERSE_DOMAIN`.
clickhouse_allow_getenv("${GOOGLE_CLOUD_CPP_DIR}/google/cloud/internal/getenv.cc")
include(google_cloud_cpp_grpc_utils)

# KMS
if(ENABLE_GOOGLE_CLOUD_CPP_KMS)
    google_cloud_cpp_add_library_protos(kms)

    SET(GOOGLE_CLOUD_CPP_KMS_DIR "${GOOGLE_CLOUD_CPP_DIR}/google/cloud/kms")

    file(GLOB GOOGLE_CLOUD_CPP_KMS_SRC
        "${GOOGLE_CLOUD_CPP_KMS_DIR}/v1/*.cc"
        "${GOOGLE_CLOUD_CPP_KMS_DIR}/v1/internal/*.cc"
        "${GOOGLE_CLOUD_CPP_KMS_DIR}/inventory/v1/*.cc"
    )
endif()

# Storage
google_cloud_cpp_add_library_protos(storage)

# Storage needs rest_internal, and both need nlohmann_json

# The API of Google's library `crc32c` on top of the CRC32C of `src/IO/Deflate`.
add_library(_crc32c "${CMAKE_CURRENT_SOURCE_DIR}/crc32c/crc32c.cpp")
target_include_directories(_crc32c PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}")
target_include_directories(_crc32c PRIVATE "${ClickHouse_SOURCE_DIR}/src" "${ClickHouse_SOURCE_DIR}/base")
target_link_libraries(_crc32c PRIVATE clickhouse_deflate)
add_library(Crc32c::crc32c ALIAS _crc32c)
add_library(nlohmann_json::nlohmann_json ALIAS _nlohmann_json)

include(google_cloud_cpp_rest_internal)
include(google_cloud_cpp_storage)

# BigQuery Storage Read API: only the protocol, that is, the messages and the gRPC stub of the service generated from
# the protos of `googleapis`. The client is implemented in ClickHouse (`src/Storages/BigQuery`) on top of gRPC and
# the native Arrow IPC reader, so the client library `google/cloud/bigquery` is not built.
set(BIGQUERY_STORAGE_PROTO_DIR "${EXTERNAL_GOOGLEAPIS_SOURCE}/google/cloud/bigquery/storage/v1")
google_cloud_cpp_grpcpp_library(
    google_cloud_cpp_bigquery_storage_protos
    "${BIGQUERY_STORAGE_PROTO_DIR}/arrow.proto"
    "${BIGQUERY_STORAGE_PROTO_DIR}/avro.proto"
    "${BIGQUERY_STORAGE_PROTO_DIR}/protobuf.proto"
    "${BIGQUERY_STORAGE_PROTO_DIR}/storage.proto"
    "${BIGQUERY_STORAGE_PROTO_DIR}/stream.proto"
    "${BIGQUERY_STORAGE_PROTO_DIR}/table.proto"
    PROTO_PATH_DIRECTORIES
    "${EXTERNAL_GOOGLEAPIS_SOURCE}"
    "${PROTO_INCLUDE_DIR}")
external_googleapis_set_version_and_alias(bigquery_storage_protos)
target_link_libraries(google_cloud_cpp_bigquery_storage_protos PUBLIC
    google-cloud-cpp::api_annotations_protos
    google-cloud-cpp::api_client_protos
    google-cloud-cpp::api_field_behavior_protos
    google-cloud-cpp::api_resource_protos
    google-cloud-cpp::rpc_status_protos)
add_library(ch_contrib::bigquery_storage_protos ALIAS google_cloud_cpp_bigquery_storage_protos)

# Common
list(APPEND GOOGLE_CLOUD_CPP_PUBLIC_INCLUDES "${GOOGLE_CLOUD_CPP_DIR}" "${CMAKE_CURRENT_BINARY_DIR}")

# `poco_rest_options.h`: options of the Poco-based REST transport that ClickHouse substitutes for the
# libcurl-based one. Public, because the code building the client options has to name them.
list(APPEND GOOGLE_CLOUD_CPP_PUBLIC_INCLUDES "${CMAKE_CURRENT_SOURCE_DIR}")

set(GRPC_INCLUDE_DIR "${ClickHouse_SOURCE_DIR}/contrib/grpc")
list(APPEND GOOGLE_CLOUD_CPP_PUBLIC_INCLUDES "${GRPC_INCLUDE_DIR}/include" "${GRPC_INCLUDE_DIR}/spm-cpp-include")

# Restore the PROJECT_SOURCE_DIR.
set(PROJECT_SOURCE_DIR ${PROJECT_SOURCE_DIR_BAK})

# Link against external libraries.
list(APPEND GOOGLE_CLOUD_CPP_PRIVATE_LIBS
    google_cloud_cpp_common
    google_cloud_cpp_rest_internal
    google_cloud_cpp_storage
    google_cloud_cpp_storage_protos
    google_cloud_cpp_bigquery_storage_protos
)

list(APPEND GOOGLE_CLOUD_CPP_PRIVATE_LIBS_EXTRA
    ch_contrib::nlohmann_json
)

if(ENABLE_GOOGLE_CLOUD_CPP_KMS)
    list(APPEND GOOGLE_CLOUD_CPP_SOURCES ${GOOGLE_CLOUD_CPP_KMS_SRC})
    add_library(_google_cloud_cpp_kms ${GOOGLE_CLOUD_CPP_SOURCES})
    set(GOOGLE_CLOUD_CPP_KMS_DEPS google_cloud_cpp_grpc_utils google_cloud_cpp_kms_protos google_cloud_cpp_iam_v1_iam_policy_protos google_cloud_cpp_cloud_location_locations_protos)

    add_dependencies(_google_cloud_cpp_kms ${GOOGLE_CLOUD_CPP_KMS_DEPS})
    list(APPEND GOOGLE_CLOUD_CPP_PRIVATE_LIBS _google_cloud_cpp_kms ${GOOGLE_CLOUD_CPP_KMS_DEPS})

    target_include_directories(_google_cloud_cpp_kms SYSTEM PRIVATE ${GOOGLE_CLOUD_CPP_PRIVATE_INCLUDES})
    target_include_directories(_google_cloud_cpp_kms SYSTEM PUBLIC ${GOOGLE_CLOUD_CPP_PUBLIC_INCLUDES})
    target_link_libraries(_google_cloud_cpp_kms absl::optional ch_contrib::protobuf)
endif()

add_library(_gcloud INTERFACE)
target_include_directories(_gcloud SYSTEM INTERFACE ${GOOGLE_CLOUD_CPP_PUBLIC_INCLUDES})
target_link_libraries(_gcloud INTERFACE ${GOOGLE_CLOUD_CPP_PRIVATE_LIBS} ${GOOGLE_CLOUD_CPP_PRIVATE_LIBS_EXTRA})

# The library is large - avoid bloat.
if(OMIT_HEAVY_DEBUG_SYMBOLS)
    foreach(lib ${GOOGLE_CLOUD_CPP_PRIVATE_LIBS})
        target_compile_options(${lib} PRIVATE -g1)
    endforeach()
endif()

add_library(ch_contrib::google_cloud_cpp ALIAS _gcloud)

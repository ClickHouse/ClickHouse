add_compile_options("$<$<OR:$<COMPILE_LANGUAGE:C>,$<COMPILE_LANGUAGE:CXX>>:${COVERAGE_FLAGS}>")

if (USE_INCLUDE_WHAT_YOU_USE)
    set (CMAKE_CXX_INCLUDE_WHAT_YOU_USE ${IWYU_PATH})
endif ()

if (USE_CLANG_TIDY)
    set (CMAKE_CXX_CLANG_TIDY "${CLANG_TIDY_PATH}")
endif ()

include (../cmake/version.cmake)
message (STATUS "Will build ${VERSION_FULL} revision ${VERSION_REVISION} ${VERSION_OFFICIAL}")
# Must precede configure_config.cmake, which sets USE_ANTLR4_GRAMMARS if the grammar target exists.
add_subdirectory (Parsers/Prometheus/grammar)
include (configure_config.cmake)
configure_file (Common/config.h.in ${CONFIG_INCLUDE_PATH}/config.h)
configure_file (Common/config_version.cpp.in ${CONFIG_INCLUDE_PATH}/config_version.cpp)

# ClickHouse developers may use platform-dependent code under some macro (e.g. `#ifdef ENABLE_MULTITARGET`).
# If turned ON, this option defines such macro.
# See `src/Common/TargetSpecific.h`
option(ENABLE_MULTITARGET_CODE "Enable platform-dependent code" ON)

if (ARCH_AMD64 AND NOT X86_ARCH_LEVEL VERSION_EQUAL 3)
    # Multi-target dispatch (see `src/Common/TargetSpecific.h`) is only useful at
    # the default x86-64-v3 level, where the default code uses AVX2 and the v4
    # variants add AVX-512.  At other levels it causes problems:
    #  - Below v3: FORCE_INLINE in DECLARE_*_SPECIFIC_CODE blocks leaks higher
    #    ISA requirements into generic code.
    #  - Above v3 (e.g. v4): the default code already includes AVX-512, and
    #    multi-target macros may conflict with third-party libraries that do
    #    their own ISA detection (e.g. StringZilla, see #99172).
    set(ENABLE_MULTITARGET_CODE OFF)
endif()

if (ENABLE_MULTITARGET_CODE)
    add_definitions(-DENABLE_MULTITARGET_CODE=1)
else()
    add_definitions(-DENABLE_MULTITARGET_CODE=0)
endif()

set(dbms_headers)
set(dbms_sources)

# Unit-test builds compile microbenchmark translation units to catch source regressions without
# linking the comparatively expensive benchmark executables. ENABLE_BENCHMARKS additionally builds
# those executables as part of the default build.
if (ENABLE_TESTS OR ENABLE_BENCHMARKS)
    add_custom_target (clickhouse-microbenchmarks-objects ALL)

    if (ENABLE_BENCHMARKS)
        add_custom_target (clickhouse-microbenchmarks ALL)
    endif ()

    function (clickhouse_add_microbenchmark target)
        cmake_parse_arguments (MICROBENCHMARK "" "" "SOURCES;LIBRARIES" ${ARGN})
        if (NOT MICROBENCHMARK_SOURCES OR MICROBENCHMARK_UNPARSED_ARGUMENTS)
            message (FATAL_ERROR "clickhouse_add_microbenchmark requires SOURCES and accepts optional LIBRARIES")
        endif ()

        set (object_target "${target}_objects")
        add_library (${object_target} OBJECT ${MICROBENCHMARK_SOURCES})
        set_property (TARGET ${object_target} PROPERTY EXCLUDE_FROM_ALL TRUE)
        target_link_libraries (${object_target} PRIVATE
            ch_contrib::gbenchmark_headers
            ${MICROBENCHMARK_LIBRARIES})
        add_dependencies (clickhouse-microbenchmarks-objects ${object_target})

        if (ENABLE_BENCHMARKS)
            clickhouse_add_executable (${target} EXCLUDE_FROM_ALL $<TARGET_OBJECTS:${object_target}>)
            target_link_libraries (${target} PRIVATE
                ch_contrib::gbenchmark_all
                ${MICROBENCHMARK_LIBRARIES})
            # Retaining debug sections from ClickHouse dependencies can make each executable several GiB.
            # Strip only the final executable; benchmark code generation still follows the configured build type.
            target_link_options (${target} PRIVATE "LINKER:-S")
            add_dependencies (clickhouse-microbenchmarks ${target})
        endif ()
    endfunction ()
endif ()

add_subdirectory (Access)
add_subdirectory (Backups)
add_subdirectory (Columns)
add_subdirectory (Common)
add_subdirectory (Core)
add_subdirectory (QueryPipeline)
add_subdirectory (DataTypes)
add_subdirectory (Dictionaries)
add_subdirectory (Disks)
add_subdirectory (Storages)
add_subdirectory (Parsers)
add_subdirectory (IO)
add_subdirectory (Functions)
add_subdirectory (Analyzer)
add_subdirectory (Planner)
add_subdirectory (Interpreters)
add_subdirectory (AggregateFunctions)
add_subdirectory (Client)
add_subdirectory (TableFunctions)
add_subdirectory (Processors)
add_subdirectory (Compression)
add_subdirectory (Server)
add_subdirectory (Coordination)

if (ENABLE_CLICKHOUSE_DISTRIBUTED_CACHE)
    message(STATUS "ClickHouse distributed cache is enabled, will build with it")
    add_subdirectory (DistributedCache)
else()
    message(STATUS "ClickHouse distributed cache is disabled, will build without it")
endif()

add_subdirectory (Daemon)
add_subdirectory (Loggers)
add_subdirectory (Formats)

if (ENABLE_GPU)
    add_subdirectory (GPU)

    add_headers_and_sources(dbms GPU)
endif ()

if (ENABLE_EXAMPLES)
    add_subdirectory (Examples)
endif()

if (OMIT_HEAVY_DEBUG_SYMBOLS)
    # Files inherited via extract_into_parent_list that would be marked to remove heavy symbols otherwise
    set_source_files_properties(
        Functions/IFunction.cpp
        Functions/FunctionFactory.cpp
        Functions/FunctionHelpers.cpp
        Functions/FunctionsLogical.cpp
        Functions/if.cpp
        Functions/multiIf.cpp
        Functions/multiMatchAny.cpp
        Functions/checkHyperscanRegexp.cpp
        Functions/CastOverloadResolver.cpp
        Functions/FunctionsConversion.cpp
        Functions/extractTimeZoneFromFunctionArguments.cpp
        Functions/GatherUtils/createArraySource.cpp
        Functions/GatherUtils/createValueSource.cpp
        Functions/GatherUtils/createArraySink.cpp
        Functions/GatherUtils/resizeConstantSize.cpp
        Functions/GatherUtils/resizeDynamicSize.cpp
        PROPERTIES COMPILE_FLAGS -g1)
endif()

add_headers_and_sources(clickhouse_common_io Common)
# Without LTO these lists (and their data) are not imported into other modules, so adding an entry does not
# invalidate the ThinLTO cache entries of the modules that use them.
clickhouse_add_no_lto_sources(clickhouse_common_io
    Common/ProfileEvents.cpp Common/CurrentMetrics.cpp Common/ErrorCodes.cpp Common/FailPoint.cpp)
add_headers_and_sources(clickhouse_common_io Common/RegexpJIT)
add_headers_and_sources(clickhouse_common_io Common/Crypto)
add_headers_and_sources(clickhouse_common_io Common/JSONParsers)
add_headers_and_sources(clickhouse_common_io Common/HashTable)
add_headers_and_sources(clickhouse_common_io Common/Geometry)
add_headers_and_sources(clickhouse_common_io Common/Scheduler)
add_headers_and_sources(clickhouse_common_io Common/Scheduler/Nodes)
add_headers_and_sources(clickhouse_common_io Common/Silk)
add_headers_and_sources(clickhouse_common_io Common/Scheduler/Nodes/SpaceShared)
add_headers_and_sources(clickhouse_common_io Common/Scheduler/Nodes/TimeShared)
add_headers_and_sources(clickhouse_common_io IO)
add_headers_and_sources(clickhouse_common_io IO/Archives)
add_headers_and_sources(clickhouse_common_io IO/HTTP)
add_headers_and_sources(clickhouse_common_io IO/Protobuf)
add_headers_and_sources(clickhouse_common_io IO/S3)
add_headers_and_sources(clickhouse_common_io IO/AzureBlobStorage)
add_headers_and_sources(clickhouse_common_io Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage)
list (REMOVE_ITEM clickhouse_common_io_sources Common/malloc.cpp Common/AllocationInterceptors.cpp)
list (REMOVE_ITEM clickhouse_common_io_sources Common/ExceptionExt.cpp)


add_headers_and_sources(clickhouse_compression Compression)
add_headers_and_sources(clickhouse_compression Compression/Adaptive)
add_library(clickhouse_compression ${clickhouse_compression_headers} ${clickhouse_compression_sources})

if (TARGET ch_contrib::sz3)
    target_link_libraries (clickhouse_compression PUBLIC ch_contrib::sz3)
endif()

add_headers_and_sources(dbms Disks/IO)
add_headers_and_sources(dbms Disks/DiskObjectStorage)
add_headers_and_sources(dbms Disks/DiskObjectStorage/Replication)
add_headers_and_sources(dbms Disks/DiskObjectStorage/ObjectStorages)
add_headers_and_sources(dbms Disks/DiskObjectStorage/MetadataStorages)
add_headers_and_sources(dbms Disks/DiskObjectStorage/MetadataStorages/Cache)
add_headers_and_sources(dbms Disks/DiskObjectStorage/MetadataStorages/Local)
add_headers_and_sources(dbms Disks/DiskObjectStorage/MetadataStorages/Memory)
add_headers_and_sources(dbms Disks/DiskObjectStorage/MetadataStorages/Plain)
add_headers_and_sources(dbms Disks/DiskObjectStorage/MetadataStorages/PlainRewritable)
add_headers_and_sources(dbms Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata)
add_headers_and_sources(dbms Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Transactions)
add_headers_and_sources(dbms Disks/DiskObjectStorage/MetadataStorages/Web)
if (TARGET ch_contrib::sqlite)
    add_headers_and_sources(dbms Databases/SQLite)
endif()

if (USE_KAFKA)
    add_headers_and_sources(dbms Storages/Kafka)
endif()

# The Kafka protocol client; compiled regardless of `USE_KAFKA` (it needs only the libraries that are always built).
# Its record-batch codec links the always-built compression codecs below (snappy is
# optional and guarded by USE_SNAPPY in the sources).
# Not on Windows: its transport is written for POSIX sockets (it waits with `poll` on a socket together
# with a pipe), and the table engines that use it are switched off there, see `cmake/target.cmake`.
if (NOT OS_WINDOWS)
    add_headers_and_sources(dbms Storages/Kafka/Clients)
    add_headers_and_sources(dbms Storages/Kafka/Clients/Net)
    add_headers_and_sources(dbms Storages/Kafka/Clients/Protocol)
    add_headers_and_sources(dbms Storages/Kafka/Clients/Protocol/Messages)
endif ()

if (USE_NATS)
    add_headers_and_sources(dbms Storages/NATS)
endif()

if (USE_PULSAR)
    add_subdirectory(Storages/Pulsar/Client/Proto)
    add_headers_and_sources(dbms Storages/Pulsar)
    add_headers_and_sources(dbms Storages/Pulsar/Client)
endif()

add_headers_and_sources(dbms Storages/ObjectStorage)
add_headers_and_sources(dbms Storages/ObjectStorage/Azure)
add_headers_and_sources(dbms Storages/ObjectStorage/S3)
add_headers_and_sources(dbms Storages/ObjectStorage/HDFS)
add_headers_and_sources(dbms Storages/ObjectStorage/Local)
add_headers_and_sources(dbms Storages/ObjectStorage/Web)
add_headers_and_sources(dbms Storages/ObjectStorage/DataLakes)
add_headers_and_sources(dbms Storages/ObjectStorage/DataLakes/Common)
add_headers_and_sources(dbms Storages/ObjectStorage/DataLakes/Iceberg)
add_headers_and_sources(dbms Storages/ObjectStorage/DataLakes/DeltaLake)
add_headers_and_sources(dbms Storages/ObjectStorage/DataLakes/Paimon)
add_headers_and_sources(dbms Common/ColumnsHashing)
add_headers_and_sources(dbms Common/NamedCollections)
add_headers_and_sources(dbms Common/SQLDefinedHandlers)
add_headers_and_sources(dbms Common/OOMCanary)
add_headers_and_sources(dbms Common/Scheduler/Workload)


add_headers_and_sources(dbms Core/YTsaurus)
add_headers_and_sources(dbms Storages/YTsaurus)
add_headers_and_sources(dbms Core/Oracle)
add_headers_and_sources(dbms Storages/Oracle)
add_headers_and_sources(dbms Storages/BigQuery)
add_headers_and_sources(dbms Storages/Elasticsearch)
add_headers_and_sources(dbms Core/MSSQL)
add_headers_and_sources(dbms Storages/MSSQL)

add_headers_and_sources(dbms Core/Streaming)
add_headers_and_sources(dbms Storages/Streaming)
add_headers_and_sources(dbms Storages/MergeTree/Streaming)
add_headers_and_sources(dbms Storages/MergeTree/Streaming/Cursors)
add_headers_and_sources(dbms Storages/MergeTree/Streaming/ReadingPlan)
add_headers_and_sources(dbms Storages/MergeTree/Streaming/Subscription)

if (USE_RABBITMQ)
    add_headers_and_sources(dbms Storages/RabbitMQ)
endif()

if (USE_MONGODB)
    add_headers_and_sources(dbms Core/MongoDB)
endif()

if (USE_LIBPQXX)
    add_headers_and_sources(dbms Core/PostgreSQL)
    add_headers_and_sources(dbms Databases/PostgreSQL)
    add_headers_and_sources(dbms Storages/PostgreSQL)
endif()

if (TARGET ch_contrib::rocksdb)
    add_headers_and_sources(dbms Storages/RocksDB)
endif()

if (TARGET ch_contrib::aws_s3)
    add_headers_and_sources(dbms Common/S3)
    add_headers_and_sources(dbms Disks/DiskObjectStorage/ObjectStorages/S3)
endif()

if (TARGET ch_contrib::azure_sdk)
    add_headers_and_sources(dbms Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage)
    add_headers_and_sources(dbms IO/AzureBlobStorage)
endif()

if (TARGET ch_contrib::google_cloud_cpp)
    add_headers_and_sources(dbms Disks/DiskObjectStorage/ObjectStorages/GCS)
    add_headers_and_sources(dbms Storages/ObjectStorage/GCS)
endif()

if (USE_HDFS)
    add_headers_and_sources(dbms Disks/DiskObjectStorage/ObjectStorages/HDFS)
    add_headers_and_sources(dbms Storages/ObjectStorage/HDFS/Client)
endif()

add_headers_and_sources(dbms Databases/DataLake)

add_headers_and_sources(dbms Disks/DiskObjectStorage/ObjectStorages/Cached)
add_headers_and_sources(dbms Disks/DiskObjectStorage/ObjectStorages/Local)
add_headers_and_sources(dbms Disks/DiskObjectStorage/ObjectStorages/Web)

add_headers_and_sources(dbms Storages/Cache)
if (TARGET ch_contrib::hivemetastore)
    add_headers_and_sources(dbms Storages/Hive)
endif()

if (ENABLE_BUZZHOUSE)
    add_subdirectory(Client/BuzzHouse/Proto)

    add_headers_and_sources(dbms Client/BuzzHouse/AST)
    add_headers_and_sources(dbms Client/BuzzHouse/Generator)
    add_headers_and_sources(dbms Client/BuzzHouse/Utils)
endif()

if (ENABLE_CLIENT_AI)
    add_headers_and_sources(dbms Client/AI)
endif()

if (OS_LINUX OR OS_DARWIN)
    add_headers_and_sources(dbms Storages/FileLog)
else()
    message(STATUS "StorageFileLog is only supported on Linux and macOS")
endif ()

list(APPEND clickhouse_common_io_sources ${CONFIG_INCLUDE_PATH}/config_version.cpp)
# Changes with every commit.
clickhouse_add_no_lto_sources(clickhouse_common_io ${CONFIG_INCLUDE_PATH}/config_version.cpp)

if (NOT ENABLE_SSL)
    list (REMOVE_ITEM clickhouse_common_io_sources Common/OpenSSLHelpers.cpp)
    list (REMOVE_ITEM clickhouse_common_io_headers Common/OpenSSLHelpers.h)
endif ()

add_library(clickhouse_common_io ${clickhouse_common_io_headers} ${clickhouse_common_io_sources})

if (ENABLE_CLICKHOUSE_DISTRIBUTED_CACHE)
    target_compile_definitions(clickhouse_common_io PUBLIC ENABLE_DISTRIBUTED_CACHE=1)
else()
    target_compile_definitions(clickhouse_common_io PUBLIC ENABLE_DISTRIBUTED_CACHE=0)
endif()

# Origin tracking dominates the QueryLog flush hot path under MSan. Both the per-element
# helpers (SettingsImpl::dumpToMapColumn in Core/Settings.cpp,
# ProfileEvents::dumpToMapColumn in Interpreters/ProfileEventsExt.cpp) and the per-row
# LogElement::appendToBlock functions walk hundreds of values and do tight column inserts in
# a loop, so the per-call __msan_set_alloca_origin / __msan_chain_origin cost adds up to
# seconds per `SYSTEM FLUSH LOGS query_log`. With x86-64-v3 AVX2 codegen these flushes push
# the MSan stateless check over the 600s/180s timeouts.
#
# Origin tracking is still on globally; these files are leaf helpers where MSan checks
# don't carry uninit values into user code, so dropping origin tracking here is safe.
# History: Core/Settings.cpp got this treatment in #92716. The QueryLog flush path
# (Interpreters/ProfileEventsExt.cpp, Interpreters/SystemLog.cpp, and the LogElement files
# Interpreters/QueryLog.cpp / QueryThreadLog.cpp / MetricLog.cpp / QueryMetricLog.cpp) was
# added when the same pattern surfaced under v3.
if (SANITIZE STREQUAL "memory")
    set_source_files_properties(
        Core/Settings.cpp
        Interpreters/ProfileEventsExt.cpp
        Interpreters/SystemLog.cpp
        Interpreters/QueryLog.cpp
        Interpreters/QueryThreadLog.cpp
        Interpreters/MetricLog.cpp
        Interpreters/QueryMetricLog.cpp
        PROPERTIES COMPILE_FLAGS "-fno-sanitize-memory-track-origins"
    )
endif ()

# ThreadFuzzer's injection() shows up in perf top of mutex-heavy code paths. Omitting the
# frame pointer here shaves a couple of instructions off each call (almost a 2x speedup of
# the ThreadFuzzer test); see commit d5825ec8 / azat 2024-03-04.
set_source_files_properties(Common/ThreadFuzzer.cpp PROPERTIES COMPILE_FLAGS "-fomit-frame-pointer -momit-leaf-frame-pointer")

# RocksDB EmbeddedRocksDB full scan hits a pointer-overflow when a corrupted slice size
# causes pointer arithmetic to overflow. Pre-existing bug: https://github.com/ClickHouse/ClickHouse/issues/99862
if (SANITIZE STREQUAL "address,undefined")
    set_source_files_properties(
        ${CMAKE_CURRENT_SOURCE_DIR}/Storages/RocksDB/StorageEmbeddedRocksDB.cpp
        PROPERTIES COMPILE_FLAGS "-fno-sanitize=pointer-overflow")
endif ()

add_library (clickhouse_malloc OBJECT Common/malloc.cpp)
set_source_files_properties(Common/malloc.cpp PROPERTIES COMPILE_FLAGS "-fno-builtin")
if (TARGET ch_contrib::jemalloc)
    target_link_libraries (clickhouse_malloc PRIVATE ch_contrib::jemalloc clickhouse_common_io)
endif()

add_library (clickhouse_new_delete STATIC Common/AllocationInterceptors.cpp)
target_link_libraries (clickhouse_new_delete PRIVATE clickhouse_common_io)
if (TARGET ch_contrib::jemalloc)
    target_link_libraries (clickhouse_new_delete PRIVATE ch_contrib::jemalloc)
    target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::jemalloc)
    target_link_libraries (clickhouse_storages_system PRIVATE ch_contrib::jemalloc)
endif()

if (TARGET ch_contrib::azure_sdk)
    target_link_libraries(clickhouse_storages_system PRIVATE ch_contrib::azure_sdk)
endif()

target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::sparsehash)
target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::stringzilla)
target_link_libraries (clickhouse_common_io PRIVATE ch_contrib::heks)
if (TARGET ch_contrib::consistent_hashing)
    target_link_libraries (clickhouse_common_io PRIVATE ch_contrib::consistent_hashing)
endif()

add_subdirectory(Access/Common)
add_subdirectory(Common/ZooKeeper)
add_subdirectory(Common/Config)

macro(add_object_library name common_path)
    add_headers_and_sources(dbms ${common_path})
endmacro()

add_object_library(clickhouse_access Access)
if (TARGET ch_contrib::ssh)
    add_object_library(clickhouse_access_ssh Access/SSH)
endif()
add_object_library(clickhouse_backups Backups)

add_object_library(clickhouse_core Core)
list (APPEND dbms_sources Common/ExceptionExt.cpp)

add_object_library(clickhouse_core_mysql Core/MySQL)
add_object_library(clickhouse_querypipeline QueryPipeline)
add_object_library(clickhouse_datatypes DataTypes)
add_object_library(clickhouse_datatypes_serializations DataTypes/Serializations)
add_object_library(clickhouse_datatypes_time_series DataTypes/TimeSeries)
add_object_library(clickhouse_databases Databases)
add_object_library(clickhouse_databases_mysql Databases/MySQL)
add_object_library(clickhouse_disks Disks)
add_object_library(clickhouse_analyzer Analyzer)
add_object_library(clickhouse_analyzer_passes Analyzer/Passes)
add_object_library(clickhouse_analyzer_passes Analyzer/Resolve)
add_object_library(clickhouse_planner Planner)
add_object_library(clickhouse_interpreters Interpreters)
add_object_library(clickhouse_interpreters_cache Interpreters/Cache)
add_object_library(clickhouse_interpreters_filecache Interpreters/FileCache)
add_object_library(clickhouse_interpreters_hash_join Interpreters/HashJoin)
add_object_library(clickhouse_interpreters_adaptive_aggregation Interpreters/AdaptiveAggregation)
add_object_library(clickhouse_interpreters_adaptive_aggregation_combining Interpreters/AdaptiveAggregation/Combining)
add_object_library(clickhouse_interpreters_adaptive_aggregation_top_k Interpreters/AdaptiveAggregation/TopK)
add_object_library(clickhouse_interpreters_disk_set Interpreters/DiskSet)
add_object_library(clickhouse_interpreters_access Interpreters/Access)
add_object_library(clickhouse_interpreters_whatif Interpreters/WhatIf)
add_object_library(clickhouse_interpreters_mysql Interpreters/MySQL)
add_object_library(clickhouse_interpreters_clusterproxy Interpreters/ClusterProxy)
add_object_library(clickhouse_interpreters_jit Interpreters/JIT)
add_object_library(clickhouse_interpreters_wasm Interpreters/WebAssembly)
add_object_library(clickhouse_interpreters_merge_tree_transaction Interpreters/MergeTreeTransaction)
add_object_library(clickhouse_interpreters_streaming Interpreters/Streaming)
add_object_library(clickhouse_columns Columns)
add_object_library(clickhouse_storages Storages)

# TODO: at v3 SLP-emitted YMM zero-stores in column construction add `vzeroupper`s around the
# per-block dispatch and regress `generate_table_function #0/#1/#5` ~18% with no real win.
if (ARCH_AMD64 AND X86_ARCH_LEVEL VERSION_GREATER_EQUAL 3)
    set_source_files_properties(Storages/StorageGenerateRandom.cpp PROPERTIES COMPILE_FLAGS "-march=x86-64-v2")
endif()

add_object_library(clickhouse_storages_mysql Storages/MySQL)
add_object_library(clickhouse_storages_distributed Storages/Distributed)
add_object_library(clickhouse_storages_mergetree Storages/MergeTree)
add_object_library(clickhouse_storages_mergetree_unique_key Storages/MergeTree/UniqueKey)
add_object_library(clickhouse_storages_mergetree_compaction Storages/MergeTree/Compaction)
add_object_library(clickhouse_storages_mergetree_compaction_merge_predicates Storages/MergeTree/Compaction/MergePredicates)
add_object_library(clickhouse_storages_mergetree_compaction_merge_selectors Storages/MergeTree/Compaction/MergeSelectors)
add_object_library(clickhouse_storages_mergetree_compaction_parts_collectors Storages/MergeTree/Compaction/PartsCollectors)
add_object_library(clickhouse_storages_mergetree_compaction_parts_finders Storages/MergeTree/Compaction/PartsFinders)
add_object_library(clickhouse_storages_mergetree_patch_parts Storages/MergeTree/PatchParts)
add_object_library(clickhouse_storages_mergetree_projection_index Storages/MergeTree/ProjectionIndex)
add_object_library(clickhouse_storages_mergetree_whatif Storages/MergeTree/WhatIf)
add_object_library(clickhouse_storages_statistics Storages/Statistics)
add_object_library(clickhouse_storages_s3queue Storages/ObjectStorageQueue)
add_object_library(clickhouse_storages_materializedview Storages/MaterializedView)
add_object_library(clickhouse_storages_time_series Storages/TimeSeries)
add_object_library(clickhouse_storages_time_series_prometheus_query_to_sql Storages/TimeSeries/PrometheusQueryToSQL)
add_object_library(clickhouse_storages_arrowflight Storages/ArrowFlight)
add_object_library(clickhouse_client Client)
# Always compile this file with the highest possible level of optimizations, even in Debug builds.
# https://github.com/ClickHouse/ClickHouse/issues/65745
set_source_files_properties(Client/ClientApplicationBaseParser.cpp PROPERTIES COMPILE_FLAGS "-O3")
add_object_library(clickhouse_bridge BridgeHelper)

if (ENABLE_CLICKHOUSE_DISTRIBUTED_CACHE)
    add_object_library(clickhouse_distributed_cache DistributedCache)
    add_object_library(clickhouse_server_distributed_cache Server/DistributedCache)
endif()

add_object_library(clickhouse_server Server)
add_object_library(clickhouse_server_http Server/HTTP)
add_object_library(clickhouse_server_iceberg_rest_catalog Server/IcebergRESTCatalog)

# Track dependencies for #embed directives so that changes to embedded files trigger recompilation.
set_source_files_properties(Interpreters/Lemmatizers.cpp PROPERTIES OBJECT_DEPENDS
    "${CMAKE_CURRENT_SOURCE_DIR}/Interpreters/LemmatizerModels/en.bin")

set_source_files_properties(Server/IndexRequestHandler.cpp PROPERTIES OBJECT_DEPENDS
    "${CMAKE_SOURCE_DIR}/programs/server/index.html")

set_source_files_properties(Server/WebTerminalRequestHandler.cpp PROPERTIES OBJECT_DEPENDS
    "${CMAKE_SOURCE_DIR}/programs/server/webterminal.html")

set_source_files_properties(Server/KeeperDashboardRequestHandler.cpp PROPERTIES OBJECT_DEPENDS
    "${CMAKE_SOURCE_DIR}/programs/keeper/dashboard.html")

set_source_files_properties(Server/KeeperJemallocHandler.cpp PROPERTIES OBJECT_DEPENDS
    "${CMAKE_SOURCE_DIR}/programs/server/jemalloc.html")

set_source_files_properties(Storages/System/attachInformationSchemaTables.cpp PROPERTIES OBJECT_DEPENDS
    "${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/schemata.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/tables.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/views.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/columns.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/key_column_usage.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/referential_constraints.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/statistics.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/engines.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/character_sets.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/collations.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/user_privileges.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/schema_privileges.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/table_privileges.sql;\
${CMAKE_CURRENT_SOURCE_DIR}/Storages/System/information_schema/column_privileges.sql")

if (ENABLE_SSL)
    add_object_library(clickhouse_server_acme Server/ACME)
endif()
if (TARGET ch_contrib::ssh)
    add_object_library(clickhouse_server_ssh Server/SSH)
endif()
if (TARGET ch_contrib::arrow_flight_proto)
    add_object_library(clickhouse_server_arrowflight Server/ArrowFlight)
endif()
add_object_library(clickhouse_server_embedded_client Server/ClientEmbedded)
add_object_library(clickhouse_server_statelessworker Server/StatelessWorker)
add_object_library(clickhouse_server_distributedquery Server/DistributedQuery)
add_object_library(clickhouse_formats Formats)
add_object_library(clickhouse_processors Processors)
add_object_library(clickhouse_processors_executors Processors/Executors)
add_object_library(clickhouse_processors_formats Processors/Formats)
add_object_library(clickhouse_processors_formats_framing Processors/Formats/Framing)
add_object_library(clickhouse_processors_formats_impl Processors/Formats/Impl)
add_object_library(clickhouse_processors_transforms Processors/Transforms)
add_object_library(clickhouse_processors_transforms_window Processors/Transforms/Window)
add_object_library(clickhouse_window_functions WindowFunctions)
add_object_library(clickhouse_window_functions_common WindowFunctions/Common)
add_object_library(clickhouse_window_functions_general WindowFunctions/General)
add_object_library(clickhouse_window_functions_aggregate WindowFunctions/Aggregate)
add_object_library(clickhouse_processors_sources Processors/Sources)
add_object_library(clickhouse_processors_sinks Processors/Sinks)
add_object_library(clickhouse_processors_merges Processors/Merges)
add_object_library(clickhouse_processors_ttl Processors/TTL)
add_object_library(clickhouse_processors_merges_algorithms Processors/Merges/Algorithms)
add_object_library(clickhouse_processors_streaming Processors/Streaming)
add_object_library(clickhouse_processors_queryplan Processors/QueryPlan)
add_object_library(clickhouse_processors_queryplan_fragments Processors/QueryPlan/Fragments)
add_object_library(clickhouse_processors_queryplan_optimizations Processors/QueryPlan/Optimizations)
add_object_library(clickhouse_processors_queryplan_profiling_execution Processors/QueryPlan/Profiling/Execution)
add_object_library(clickhouse_processors_queryplan_profiling_metrics Processors/QueryPlan/Profiling/Metrics)
add_object_library(clickhouse_processors_queryplan_profiling_time Processors/QueryPlan/Profiling/Time)
add_object_library(clickhouse_processors_queryplan_profiling_analysis Processors/QueryPlan/Profiling/Analysis)
add_object_library(clickhouse_processors_queryplan_profiling_render Processors/QueryPlan/Profiling/Render)
add_object_library(clickhouse_processors_queryplan_profiling_capture Processors/QueryPlan/Profiling/Capture)
add_object_library(clickhouse_processors_queryplan_streaming Processors/QueryPlan/Streaming)
add_object_library(clickhouse_processors_queryplan_optimizations_cascades Processors/QueryPlan/Optimizations/Cascades)
add_object_library(clickhouse_processors_queryplan_optimizations_cascades_rules Processors/QueryPlan/Optimizations/Cascades/Rules)

# Work around LLVM x86 backend bug https://github.com/llvm/llvm-project/issues/191800
# At -Og with AVX2+ targets, the compiler miscompiles functions that combine
# floating-point return values with ymm-based memset zero-initialization.
# Force -O2 for these files in debug x86 builds to avoid the buggy codegen.
if (CMAKE_BUILD_TYPE_UC STREQUAL "DEBUG" AND ARCH_AMD64)
    set_source_files_properties(
        Processors/QueryPlan/Optimizations/joinOrder.cpp
        Processors/QueryPlan/Optimizations/joinOrderBitSet.cpp
        Processors/QueryPlan/Optimizations/joinOrderDP.cpp
        Processors/QueryPlan/Optimizations/joinOrderDPHyp.cpp
        Processors/QueryPlan/Optimizations/joinOrderDPSize.cpp
        Processors/QueryPlan/Optimizations/joinOrderDPSub.cpp
        Processors/QueryPlan/Optimizations/joinOrderGreedy.cpp
        PROPERTIES COMPILE_FLAGS "-O2")
endif()
add_object_library(clickhouse_user_defined_functions Functions/UserDefined)

if (USE_PARQUET)
    add_object_library(clickhouse_processors_formats_impl_parquet Processors/Formats/Impl/Parquet)
elseif (USE_AVRO OR USE_ORC)
    # The Avro and ORC input formats read Iceberg variants with the Parquet variant decoder.
    list (APPEND dbms_sources Processors/Formats/Impl/Parquet/VariantEncoding.cpp)
    list (APPEND dbms_headers Processors/Formats/Impl/Parquet/VariantEncoding.h)
endif()

# Unconditional: when USE_VORTEX is off, the sources compile to the registration stubs.
add_object_library(clickhouse_processors_formats_impl_vortex Processors/Formats/Impl/Vortex)
add_object_library(clickhouse_processors_formats_impl_puffin Processors/Formats/Impl/Puffin)

if (USE_ARROW)
    add_object_library(clickhouse_processors_formats_impl_arrow_ipc Processors/Formats/Impl/ArrowIPC)
endif()

if (USE_ORC)
    add_object_library(clickhouse_processors_formats_impl_orc Processors/Formats/Impl/ORC)
endif()

if (TARGET ch_contrib::nuraft)
    add_object_library(clickhouse_coordination Coordination)
    add_object_library(clickhouse_coordination_storage Coordination/Storage)
endif()

add_library (dbms STATIC ${dbms_headers} ${dbms_sources})

# The pipeline runtime is not part of dbms: it is compiled three times, over std, with the Wyrd adversary and under the Wyrd simulation.
add_headers_and_sources(clickhouse_runtime Processors/Executors/Runtime)
add_headers_and_sources(clickhouse_runtime Processors/Executors/Runtime/V1)
add_headers_and_sources(clickhouse_runtime Processors/Executors/Runtime/V2)
add_headers_and_sources(clickhouse_runtime Processors/Executors/Runtime/V2/Engine)
add_headers_and_sources(clickhouse_runtime Processors/Executors/Runtime/V2/Engine/Queues)
add_headers_and_sources(clickhouse_runtime Processors/Executors/Runtime/V2/Pipeline)
add_headers_and_sources(clickhouse_runtime Processors/Executors/Runtime/V2/Pipeline/Updates)
add_headers_and_sources(clickhouse_runtime Processors/Executors/Runtime/Wyrd)
add_headers_and_sources(clickhouse_runtime Processors/Executors/Runtime/Wyrd/Facade)
add_headers_and_sources(clickhouse_runtime_adversary Processors/Executors/Runtime/Wyrd/Strategies/Adversary)
add_headers_and_sources(clickhouse_runtime_simulation Processors/Executors/Runtime/Wyrd/Strategies/Simulation)

add_library (clickhouse_runtime STATIC ${clickhouse_runtime_headers} ${clickhouse_runtime_sources})
add_library (clickhouse_runtime_adversary STATIC ${clickhouse_runtime_headers} ${clickhouse_runtime_sources} ${clickhouse_runtime_adversary_sources})
add_library (clickhouse_runtime_simulation STATIC ${clickhouse_runtime_headers} ${clickhouse_runtime_sources} ${clickhouse_runtime_simulation_sources})
target_compile_definitions (clickhouse_runtime_adversary PRIVATE WYRD_ADVERSARY=1)
target_compile_definitions (clickhouse_runtime_simulation PRIVATE WYRD_SIMULATION=1)
foreach (runtime clickhouse_runtime clickhouse_runtime_adversary clickhouse_runtime_simulation)
    target_link_libraries (${runtime} PUBLIC dbms)
endforeach ()
target_link_libraries (clickhouse_runtime_simulation PUBLIC boost::context)
target_link_libraries (dbms PUBLIC "$<IF:$<STREQUAL:$<TARGET_PROPERTY:CLICKHOUSE_RUNTIME>,>,clickhouse_runtime,$<TARGET_PROPERTY:CLICKHOUSE_RUNTIME>>")

target_link_libraries (dbms PRIVATE ch_contrib::libdivide daemon)

if (ENABLE_GPU)
    target_link_libraries (dbms PRIVATE clickhouse_gpu_cudf ch_gpu::cudart ch_contrib::nvcomp)

    # The streams are named as `rmm::cuda_stream_view`, which holds a `cudaStream_t` and nothing
    # of either standard library. Only the headers are taken: linking the island's targets would
    # bring their libstdc++ build with them.
    target_include_directories (dbms SYSTEM BEFORE PRIVATE
        "$<TARGET_PROPERTY:_cccl,INTERFACE_INCLUDE_DIRECTORIES>"
        "$<TARGET_PROPERTY:_rmm,INTERFACE_INCLUDE_DIRECTORIES>")
endif ()
# The pages, scripts and styles of the Web UI are embedded into the binary compressed: see `Server/WebUIRequestHandler.cpp`.
include ("${ClickHouse_SOURCE_DIR}/cmake/embed_compressed_resources.cmake")
add_embedded_compressed_resources (web_ui_resources
    NAMESPACE "DB::WebUI"
    HEADER "WebUIResources.generated.h"
    SOURCE_DIR "${ClickHouse_SOURCE_DIR}/programs/server"
    FILES
        binary.html
        dashboard.html
        docs.html
        jemalloc.html
        merges.html
        play.html
        processors_profile.html
        schema.html
        js/addon-fit.min.js
        js/addon-web-links.min.js
        js/katex.min.css
        js/katex.min.js
        js/leaflet.css
        js/leaflet.js
        js/lz-string.js
        js/marked.min.js
        js/uplot.js
        js/uplot.min.css
        js/viz-standalone.js
        js/xterm.min.css
        js/xterm.min.js)
target_link_libraries (dbms PRIVATE web_ui_resources)
target_link_libraries (dbms PRIVATE ch_contrib::sql_console_resources)
target_link_libraries (dbms PRIVATE ch_contrib::clickstack_resources)
target_link_libraries (dbms PRIVATE ch_contrib::xxHash)
if (TARGET ch_contrib::jemalloc)
    target_link_libraries (dbms PRIVATE ch_contrib::jemalloc)
endif()
if (TARGET ch_contrib::silk_fibers)
    target_link_libraries (dbms PRIVATE ch_contrib::silk_fibers)
endif()

target_include_directories (dbms PUBLIC "${ClickHouse_SOURCE_DIR}/src" "${ClickHouse_BINARY_DIR}/src")
target_include_directories (clickhouse_common_io PUBLIC "${ClickHouse_SOURCE_DIR}/src" "${ClickHouse_BINARY_DIR}/src")

if (TARGET ch_contrib::llvm)
    target_link_libraries (dbms PUBLIC ch_contrib::llvm)
    target_link_libraries (clickhouse_compression PUBLIC ch_contrib::llvm)
endif ()

# Otherwise it will slow down stack traces printing too much.
set (SYMBOLIZER_SOURCES
        Common/Elf.cpp
        Common/Dwarf.cpp
        Common/MachO.cpp
        Common/SymbolIndex.cpp
        Common/ThreadFuzzer.cpp)
if ("${CMAKE_BUILD_TYPE_UC}" STREQUAL "DEBUG")
    set_source_files_properties(${SYMBOLIZER_SOURCES} PROPERTIES COMPILE_FLAGS "-O2 ${WITHOUT_COVERAGE_FLAGS}")
elseif (WITH_COVERAGE)
    set_property(SOURCE ${SYMBOLIZER_SOURCES} APPEND PROPERTY COMPILE_OPTIONS ${WITHOUT_COVERAGE_FLAGS_LIST})
endif()

target_link_libraries (clickhouse_common_io
        PRIVATE
            widechar_width
            ${LINK_LIBRARIES_ONLY_ON_X86_64}
        PUBLIC
            common
            ch_contrib::double_conversion
            ch_contrib::zmij
            ch_contrib::libdivide
)


target_link_libraries (clickhouse_compression
        PUBLIC
            pcg_random
            clickhouse_parsers
        PRIVATE
            ch_contrib::lz4
            ch_contrib::gdeflate
            ch_contrib::zxc
            ch_contrib::roaring
)
if (TARGET ch_contrib::fastpfor)
    target_link_libraries (clickhouse_compression PRIVATE ch_contrib::fastpfor)
endif()

if (TARGET ch_rust::pco)
    target_include_directories(clickhouse_compression PRIVATE $<TARGET_PROPERTY:ch_rust::pco,INTERFACE_INCLUDE_DIRECTORIES>)
    target_link_libraries(clickhouse_compression PUBLIC ch_rust::pco)
endif()

target_link_libraries(clickhouse_common_io
        PUBLIC
            boost::program_options
            boost::system
            boost::context
            ch_contrib::cityhash
            ch_contrib::re2
            ch_contrib::zlib
            pcg_random
            Poco::Foundation
)

if (TARGET ch_contrib::libfiu)
    target_link_libraries(clickhouse_common_io PUBLIC ch_contrib::libfiu)
endif()

if (TARGET ch_contrib::silk_fibers)
    target_link_libraries(clickhouse_common_io PUBLIC ch_contrib::silk_fibers)
endif()

if (TARGET ch_contrib::crc32-vpmsum)
    target_link_libraries(clickhouse_common_io PUBLIC ch_contrib::crc32-vpmsum)
 endif()

if (TARGET ch_contrib::jwt-cpp)
    target_link_libraries(clickhouse_common_io PUBLIC ch_contrib::jwt-cpp)
endif()

if (TARGET ch_contrib::ssh)
    target_link_libraries(clickhouse_common_io PUBLIC ch_contrib::ssh)
endif()

target_link_libraries(dbms PUBLIC ch_contrib::abseil_swiss_tables)
target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::abseil_swiss_tables)
target_link_libraries (clickhouse_common_io PUBLIC absl::stacktrace)

# Make dbms depend on roaring instead of clickhouse_common_io so that roaring itself can depend on clickhouse_common_io
# That way we we can redirect malloc/free functions avoiding circular dependencies
target_link_libraries(dbms PUBLIC ch_contrib::roaring)
if (TARGET ch_contrib::fastpfor)
    target_link_libraries(dbms PUBLIC ch_contrib::fastpfor)
endif()

if (TARGET ch_contrib::krb5)
    target_link_libraries(dbms PRIVATE ch_contrib::krb5)
    target_link_libraries(clickhouse_compression PRIVATE ch_contrib::krb5)
endif()

if (TARGET ch_contrib::nuraft)
    target_link_libraries(dbms PUBLIC ch_contrib::nuraft)
    target_link_libraries(clickhouse_compression PUBLIC ch_contrib::nuraft)
endif()

target_link_libraries(
    dbms
    PRIVATE
        boost::filesystem
        boost::program_options
        clickhouse_common_config
        clickhouse_common_zookeeper_base
        clickhouse_common_zookeeper
        clickhouse_dictionaries_embedded
        clickhouse_parsers
        ch_contrib::lz4
        Poco::JSON
    PUBLIC
        boost::system
        clickhouse_compression
        clickhouse_common_io
)

if (TARGET ch_contrib::jwt-cpp)
    target_link_libraries(clickhouse_common_io PUBLIC ch_contrib::jwt-cpp)
endif()

if (TARGET ch::mysqlxx)
    target_link_libraries(dbms PUBLIC ch::mysqlxx)
endif()

target_link_libraries(
    dbms
    PUBLIC
        boost::circular_buffer
        boost::heap
        boost::iostreams)

target_link_libraries(clickhouse_common_io PUBLIC
    ch_contrib::miniselect
    ch_contrib::pdqsort
    ch_contrib::ipnsort
    ch_contrib::driftsort)
target_link_libraries(dbms PUBLIC
    ch_contrib::miniselect
    ch_contrib::pdqsort
    ch_contrib::ipnsort
    ch_contrib::driftsort)

target_link_libraries(dbms PRIVATE ch_contrib::zstd)
# gzip support of the Kafka protocol client (Storages/Kafka/Clients/Protocol/Compression.cpp).
target_link_libraries(dbms PRIVATE ch_contrib::zlib)

if (TARGET ch_contrib::simdcomp)
    target_link_libraries (dbms PRIVATE ch_contrib::simdcomp)
endif()

target_link_libraries(clickhouse_common_io PUBLIC ch_contrib::zstd)
target_link_libraries(clickhouse_common_io PUBLIC clickhouse_lzma)

if (TARGET ch_contrib::pocketfft)
    target_link_libraries(clickhouse_common_io PUBLIC ch_contrib::pocketfft)
endif ()

if (TARGET ch_contrib::jieba)
    target_link_libraries(dbms PUBLIC ch_contrib::jieba)
endif()

if (TARGET ch_contrib::icu)
    target_link_libraries(dbms PRIVATE ch_contrib::icu)
endif ()

if (TARGET ch_contrib::mecab)
    target_link_libraries(dbms PRIVATE ch_contrib::mecab)
endif ()

if (TARGET ch_contrib::capnp)
    target_link_libraries(dbms PRIVATE ch_contrib::capnp)
endif ()

if (TARGET ch_contrib::parquet_format)
    target_link_libraries(dbms PRIVATE ch_contrib::parquet_format)
endif ()

# Native Arrow IPC reader/writer needs only the FlatBuffers-generated metadata headers, not the Arrow runtime.
if (TARGET ch_contrib::arrow_ipc_metadata)
    target_link_libraries(dbms PUBLIC ch_contrib::arrow_ipc_metadata)
endif ()

if (TARGET ch_contrib::avrocpp)
    target_link_libraries(dbms PRIVATE ch_contrib::avrocpp)
endif ()

if (TARGET ch_rust::dwarf)
    target_link_libraries(dbms PRIVATE ch_rust::dwarf)
    set_source_files_properties(
        Processors/Formats/Impl/DWARFBlockInputFormat.cpp
        PROPERTIES INCLUDE_DIRECTORIES "${ClickHouse_SOURCE_DIR}/contrib/dwarf-cmake/include"
    )
endif ()

set_source_files_properties(Common/CaresPTRResolver.cpp PROPERTIES COMPILE_FLAGS -Wno-reserved-identifier)
target_link_libraries (clickhouse_common_io PRIVATE ch_contrib::c-ares)

if (TARGET OpenSSL::Crypto)
    target_link_libraries(dbms PRIVATE OpenSSL::Crypto)
    target_link_libraries (clickhouse_common_io PRIVATE OpenSSL::Crypto)
endif ()

if (ENABLE_CLIENT_AI AND TARGET ch_contrib::ai-sdk-cpp)
    target_link_libraries(dbms PUBLIC ch_contrib::ai-sdk-cpp)
endif()

if (TARGET ch_contrib::ldap)
    target_link_libraries(dbms PRIVATE ch_contrib::ldap ch_contrib::lber)
    target_link_libraries (clickhouse_compression PRIVATE ch_contrib::ldap ch_contrib::lber)
endif ()
target_link_libraries(dbms PUBLIC ch_contrib::sparsehash)

if (TARGET ch_contrib::protobuf)
    target_link_libraries(dbms PRIVATE ch_contrib::protobuf)
    target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::protobuf)
endif ()

if (TARGET clickhouse_grpc_protos)
    target_link_libraries(dbms PUBLIC clickhouse_grpc_protos)
endif()

if (USE_HDFS)
    # For the checksums of the HDFS data transfer protocol.
    target_link_libraries(dbms PRIVATE ch_contrib::crc32c)
endif()

if (TARGET ch_contrib::hivemetastore)
    target_link_libraries(dbms PRIVATE ch_contrib::hivemetastore)
endif()


if (TARGET ch_contrib::aws_s3)
    target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::aws_s3)
endif()

if (TARGET ch_contrib::azure_sdk)
    target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::azure_sdk)
    target_link_libraries(dbms PRIVATE ch_contrib::azure_sdk)
endif()

if (TARGET ch_contrib::s2)
    target_link_libraries(dbms PUBLIC ch_contrib::s2)
endif()

if (TARGET ch_contrib::vectorscan)
    target_link_libraries(dbms PRIVATE ch_contrib::vectorscan)
endif()

if (TARGET ch_contrib::simsimd)
    target_link_libraries(dbms PRIVATE ch_contrib::simsimd)
endif()

if (TARGET ch_contrib::brotli)
    target_link_libraries (clickhouse_common_io PRIVATE ch_contrib::brotli)
endif()

# `crc32c` is always built (see contrib/CMakeLists.txt); the snappy framing format and
# the Kafka protocol client (Storages/Kafka/Clients) depend on it.
target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::crc32c)

if (TARGET ch_contrib::snappy)
    target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::snappy)
endif()

if (TARGET ch_contrib::sqlite)
    target_link_libraries(dbms PUBLIC ch_contrib::sqlite)
endif()

if (TARGET ch_contrib::msgpack)
    target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::msgpack)
endif()

if (TARGET ch_contrib::liburing)
    target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::liburing)
    target_include_directories (clickhouse_common_io SYSTEM BEFORE PUBLIC ${LIBURING_COMPAT_INCLUDE_DIR} ${LIBURING_INCLUDE_DIR})
endif()

target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::fast_float)

if (TARGET ch_contrib::rocksdb)
    target_link_libraries(dbms PUBLIC ch_contrib::rocksdb)
endif()

if (TARGET ch_contrib::libpqxx)
    target_link_libraries(dbms PUBLIC ch_contrib::libpqxx)
endif()

if (TARGET ch_contrib::datasketches)
    target_link_libraries(dbms PUBLIC ch_contrib::datasketches)
endif ()

target_link_libraries (clickhouse_common_io PRIVATE ch_contrib::lz4)

target_link_libraries(clickhouse_common_io PUBLIC boost::context)
target_link_libraries(dbms PUBLIC boost::context)

if (TARGET ch_contrib::stemmer)
    target_link_libraries(dbms PUBLIC ch_contrib::stemmer)
endif()

if (TARGET ch_contrib::ulid)
    target_link_libraries(dbms PUBLIC ch_contrib::ulid)
endif()

if (TARGET ch_contrib::bzip2)
    target_link_libraries (clickhouse_common_io PRIVATE ch_contrib::bzip2)
endif()

if (TARGET ch_contrib::simdutf)
    target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::simdutf)
endif()

if (TARGET ch_contrib::libarchive)
    target_link_libraries (clickhouse_common_io PUBLIC ch_contrib::libarchive)
endif()

if (TARGET ch_contrib::simdjson)
    target_link_libraries(clickhouse_common_io PUBLIC ch_contrib::simdjson)
    target_link_libraries(dbms PRIVATE ch_contrib::simdjson)
endif()

if (TARGET ch_contrib::rapidjson)
    target_link_libraries(dbms PRIVATE ch_contrib::rapidjson)
endif()

target_link_libraries(dbms PUBLIC ch_contrib::consistent_hashing)

if (TARGET ch_contrib::usearch)
    target_link_libraries(dbms PUBLIC ch_contrib::usearch)
endif()

if (TARGET ch_contrib::prometheus_protobufs)
    target_link_libraries(dbms PUBLIC ch_contrib::prometheus_protobufs)
endif()


if (TARGET ch_contrib::google_cloud_cpp)
    target_link_libraries(dbms PUBLIC ch_contrib::google_cloud_cpp)
endif()

if (TARGET ch_rust::delta_kernel_rs)
    # FIXME: This is a temporary hack to force cmake put delta_kernel_rs at the
    # end of the dependencies list, so that the linker will use symbols from it
    # only if there were no such symbols before.
    #
    # Without it some symbols for lz4/zstd can be used from crates instead of our contrib.
    target_link_libraries(clickhouse_common_io PRIVATE ch_rust::delta_kernel_rs)
    target_link_libraries(dbms PRIVATE ch_rust::delta_kernel_rs)
endif ()

if (TARGET ch_rust::vortex)
    # Last in the link line for the same reason as delta_kernel_rs above: the crate carries its own
    # zstd and our contrib has to win.
    target_include_directories(dbms PRIVATE $<TARGET_PROPERTY:ch_rust::vortex,INTERFACE_INCLUDE_DIRECTORIES>)
    target_link_libraries(clickhouse_common_io PRIVATE ch_rust::vortex)
    target_link_libraries(dbms PRIVATE ch_rust::vortex)
endif ()

if (TARGET ch_contrib::arrow_flight_proto)
    target_link_libraries(dbms PUBLIC ch_contrib::arrow_flight_proto)
endif()



if (ENABLE_BUZZHOUSE)
    target_link_libraries(dbms PRIVATE clickhouse_buzzhouse_proto)
endif()

if (USE_PULSAR)
    target_link_libraries(dbms PRIVATE clickhouse_pulsar_proto)
endif()

if (TARGET ch_rust::wasmtime)
    # FIXME: same as for ch_rust::delta_kernel_rs above
    target_link_libraries(clickhouse_common_io PRIVATE ch_rust::wasmtime)
    target_link_libraries(dbms PRIVATE ch_rust::wasmtime)
endif()

if (ENABLE_TESTS)
    macro (grep_gtest_sources BASE_DIR DST_VAR)
        # Cold match files that are not in tests/ directories
        file(GLOB_RECURSE "${DST_VAR}" CONFIGURE_DEPENDS RELATIVE "${BASE_DIR}" "gtest*.cpp")
    endmacro()

    # Wyrd tests and helpers compile three times: into unit_tests_dbms over the std aliases, and into the two binaries
    # below, each on its own runtime flavour.
    set(wyrd_dir Processors/Executors/Runtime/Wyrd)
    add_headers_and_sources(wyrd_helpers ${wyrd_dir}/Testing)
    add_headers_and_sources(wyrd_helpers Processors/Executors/Runtime/V2/tests/Toolkit)
    file(GLOB wyrd_tests CONFIGURE_DEPENDS ${wyrd_dir}/tests/gtest*.cpp Processors/Executors/Runtime/V2/tests/gtest*.cpp)

    # attach all dbms gtest sources
    grep_gtest_sources("${ClickHouse_SOURCE_DIR}/src" dbms_gtest_sources)
    clickhouse_add_executable(unit_tests_dbms ${dbms_gtest_sources} ${wyrd_helpers_sources})
    add_dependencies (unit_tests_dbms clickhouse-microbenchmarks-objects)

    # gtest framework has substandard code
    target_compile_options(unit_tests_dbms PRIVATE
        -Wno-sign-compare
        # gtest prints pointers in its assertion messages, so the ban on printing of pointers (see the root CMakeLists.txt) is lifted for tests.
        -UFMT_DISALLOW_POINTERS
        -U_LIBCPP_DISALLOW_PRINTING_POINTERS
    )

    target_compile_definitions(unit_tests_dbms PRIVATE
        CLICKHOUSE_TESTS_CONFIG_DIR="${ClickHouse_SOURCE_DIR}/tests/config"
    )

    target_link_libraries(unit_tests_dbms PRIVATE
        ch_contrib::gmock_all
        ch_contrib::gtest
        clickhouse_functions
        clickhouse_aggregate_functions
        clickhouse_parsers
        clickhouse_storages_system
        clickhouse_wyrd
        dbms
        clickhouse_common_zookeeper_base
        clickhouse_common_config
        clickhouse_common_zookeeper
        # `ConnectionParameters` (exercised by a gtest) pulls in `readpassphrase` for the
        # interactive password prompt, so the unit test executable must link it too.
        readpassphrase
        # `gtest_lz4_decompress_branchless` includes `<lz4.h>` directly; the include path only
        # propagates transitively in full-library builds, so declare the dependency explicitly.
        ch_contrib::lz4
        ch_contrib::heks)

    foreach (flavour adversary simulation)
        set(executor_tests executor_${flavour}_tests)
        string(TOUPPER ${flavour} flavour_flag)
        clickhouse_add_executable(${executor_tests} ${wyrd_helpers_sources} ${wyrd_tests})
        set_target_properties(${executor_tests} PROPERTIES CLICKHOUSE_RUNTIME clickhouse_runtime_${flavour})
        target_compile_definitions(${executor_tests} PRIVATE WYRD_${flavour_flag}=1)
        target_compile_options(${executor_tests} PRIVATE -Wno-sign-compare)
        target_link_libraries(${executor_tests} PRIVATE
            ch_contrib::gmock_all
            ch_contrib::gtest
            clickhouse_functions
            clickhouse_aggregate_functions
            clickhouse_parsers
            clickhouse_storages_system
            dbms
            clickhouse_common_zookeeper_base
            clickhouse_common_config
            clickhouse_common_zookeeper)
    endforeach ()

    if (USE_PULSAR)
        target_link_libraries(unit_tests_dbms PRIVATE clickhouse_pulsar_proto)
    endif()

    # `gtest_memchr_strlen_page_boundary` calls every x86_64 `memchr` / `strlen` tier directly.
    if (TARGET libllvmlibc_str_test_candidates)
        target_link_libraries(unit_tests_dbms PRIVATE libllvmlibc_str_test_candidates)
    endif()

    if (TARGET ch_contrib::krb5)
        target_link_libraries(unit_tests_dbms PRIVATE ch_contrib::krb5)
    endif()

    if (TARGET ch_contrib::brotli)
        target_link_libraries(unit_tests_dbms PRIVATE ch_contrib::brotli)
    endif()

    if (TARGET ch_contrib::simdjson)
        target_link_libraries(unit_tests_dbms PRIVATE ch_contrib::simdjson)
    endif()

    if (TARGET ch_contrib::simdcomp)
        target_link_libraries(unit_tests_dbms PRIVATE ch_contrib::simdcomp)
    endif()

    if (TARGET ch_contrib::yaml_cpp)
        target_link_libraries(unit_tests_dbms PRIVATE ch_contrib::yaml_cpp)
    endif()

    if (TARGET ch_rust::delta_kernel_rs)
        target_link_libraries(unit_tests_dbms PRIVATE ch_rust::delta_kernel_rs)
    endif ()

    if (TARGET ch_contrib::azure_sdk)
        target_link_libraries(unit_tests_dbms PRIVATE ch_contrib::azure_sdk)
    endif()

    if (TARGET ch_contrib::parquet_format)
        target_link_libraries(unit_tests_dbms PRIVATE ch_contrib::parquet_format)
    endif()

    if (TARGET ch_contrib::arrow_ipc_metadata)
        target_link_libraries(unit_tests_dbms PRIVATE ch_contrib::arrow_ipc_metadata)
    endif()

    if (TARGET ch_contrib::silk_fibers)
        target_link_libraries(unit_tests_dbms PRIVATE ch_contrib::silk_fibers)
    endif()
endif ()

if (ENABLE_TESTS)
    # attach all wyrd gtest sources. They are a subset of `dbms_gtest_sources`, so it saves another recursive glob
    # over `src`, here and in the check of globs that runs at every build.
    set(wyrd_gtest_sources ${dbms_gtest_sources})
    list(FILTER wyrd_gtest_sources INCLUDE REGEX "(^|/)gtest_wyrd[^/]*\\.cpp$")
    clickhouse_add_executable(unit_tests_wyrd ${wyrd_gtest_sources})

    # `dbms` references symbols defined in `clickhouse_functions` and `clickhouse_storages_system`
    # (e.g. `StorageSystemNumbers`, `clearPointInPolygonCache`). Builds without function and data
    # sections (the coverage build) cannot drop these references, so the libraries must be linked.
    target_link_libraries(unit_tests_wyrd PRIVATE
        clickhouse_wyrd_enabled
        clickhouse_functions
        clickhouse_storages_system
        dbms
    )
endif ()

if (TARGET ch_contrib::jwt-cpp)
    add_object_library(clickhouse_client_jwt Client/jwt)
endif()

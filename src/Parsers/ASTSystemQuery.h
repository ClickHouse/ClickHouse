#pragma once

#include <Core/Types_fwd.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/IAST.h>

namespace Poco::JSON { class Object; }
#include <Parsers/SyncReplicaMode.h>
#include <Common/ServerType.h>
#include <base/EnumReflection.h>

#include "config.h"

#if USE_XRAY
#include <Parsers/InstrumentationTypes.h>
#include <variant>
#include <Common/VectorWithMemoryTracking.h>
#endif

namespace DB
{

class ASTSystemQuery : public IAST, public ASTQueryWithOnCluster
{
public:
    enum class Type : UInt64
    {
        UNKNOWN,
        SHUTDOWN,
        KILL,
        SUSPEND,
        CLEAR_DNS_CACHE,
        CLEAR_CONNECTIONS_CACHE,
        PREWARM_MARK_CACHE,
        PREWARM_PRIMARY_INDEX_CACHE,
        PREWARM_VECTOR_SIMILARITY_INDEX_CACHE,
        CLEAR_MARK_CACHE,
        CLEAR_PRIMARY_INDEX_CACHE,
        CLEAR_STATISTICS_CACHE,
        CLEAR_UNCOMPRESSED_CACHE,
        CLEAR_INDEX_MARK_CACHE,
        CLEAR_INDEX_UNCOMPRESSED_CACHE,
        CLEAR_VECTOR_SIMILARITY_INDEX_CACHE,
        CLEAR_TEXT_INDEX_TOKENS_CACHE,
        CLEAR_TEXT_INDEX_HEADER_CACHE,
        CLEAR_TEXT_INDEX_POSTINGS_CACHE,
        CLEAR_TEXT_INDEX_CACHES,
        CLEAR_COLUMNS_CACHE,
        CLEAR_MMAP_CACHE,
        CLEAR_QUERY_CONDITION_CACHE,
        CLEAR_AUTOMATIC_PARALLEL_REPLICAS_CACHES,
        CLEAR_AI_CALL_RESULT_CACHE,
        CLEAR_ENCRYPTION_HEADERS_CACHE,
        CLEAR_QUERY_CACHE,
        CLEAR_COMPILED_EXPRESSION_CACHE,
        CLEAR_ICEBERG_METADATA_CACHE,
        CLEAR_PAIMON_METADATA_CACHE,
        CLEAR_PARQUET_METADATA_CACHE,
        CLEAR_VORTEX_METADATA_CACHE,
        CLEAR_POINT_IN_POLYGON_CACHE,
        CLEAR_FILESYSTEM_CACHE,
        CLEAR_DISTRIBUTED_CACHE,
        CLEAR_DISK_METADATA_CACHE,
        CLEAR_PAGE_CACHE,
        CLEAR_SCHEMA_CACHE,
        CLEAR_FORMAT_SCHEMA_CACHE,
        CLEAR_AVRO_SCHEMA_CACHE,
        CLEAR_S3_CLIENT_CACHE,
        CLEAR_TIME_SERIES_CACHES,
        STOP_LISTEN,
        START_LISTEN,
        RESTART_REPLICAS,
        RESTART_REPLICA,
        RESTORE_REPLICA,
        RESTORE_DATABASE_REPLICA,
        WAIT_LOADING_PARTS,
        WAIT_QUERY_RUNNER,
        DROP_REPLICA,
        DROP_DATABASE_REPLICA,
        DROP_CATALOG_REPLICA,
        DROP_AMBER_NODE,
        ALLOCATE_AMBER_VOLUME,
        CREATE_AMBER_VOLUME,
        DROP_AMBER_VOLUME,
        JEMALLOC_PURGE,
        JEMALLOC_ENABLE_PROFILE,
        JEMALLOC_DISABLE_PROFILE,
        JEMALLOC_FLUSH_PROFILE,
        SYNC_REPLICA,
        SYNC_DATABASE_REPLICA,
        SYNC_TRANSACTION_LOG,
        SYNC_FILE_CACHE,
        REPLICA_READY,
        REPLICA_UNREADY,
        RELOAD_DICTIONARY,
        RELOAD_DICTIONARIES,
        UNLOAD_DICTIONARY,
        UNLOAD_DICTIONARIES,
        RELOAD_FUNCTION,
        RELOAD_FUNCTIONS,
        RELOAD_EMBEDDED_DICTIONARIES,
        RELOAD_CONFIG,
        RELOAD_USERS,
        RELOAD_ASYNCHRONOUS_METRICS,
        RELOAD_DELTA_KERNEL_TRACING,
        RESTART_DISK,
        STOP_MERGES,
        START_MERGES,
        STOP_TTL_MERGES,
        START_TTL_MERGES,
        STOP_FETCHES,
        START_FETCHES,
        STOP_MOVES,
        START_MOVES,
        STOP_REPLICATED_SENDS,
        START_REPLICATED_SENDS,
        STOP_REPLICATION_QUEUES,
        START_REPLICATION_QUEUES,
        STOP_REPLICATED_DDL_QUERIES,
        START_REPLICATED_DDL_QUERIES,
        FLUSH_LOGS,
        FLUSH_DISTRIBUTED,
        FLUSH_ASYNC_INSERT_QUEUE,
        FLUSH_OBJECT_STORAGE_QUEUE,
        STOP_DISTRIBUTED_SENDS,
        START_DISTRIBUTED_SENDS,
        START_THREAD_FUZZER,
        STOP_THREAD_FUZZER,
        UNFREEZE,
        ENABLE_FAILPOINT,
        DISABLE_FAILPOINT,
        DISABLE_ALL_FAILPOINTS,
        ALLOCATE_MEMORY,
        FREE_MEMORY,
        WAIT_FAILPOINT,
        NOTIFY_FAILPOINT,
        SYNC_FILESYSTEM_CACHE,
        STOP_PULLING_REPLICATION_LOG,
        START_PULLING_REPLICATION_LOG,
        STOP_CLEANUP,
        START_CLEANUP,
        SCHEDULE_MERGE,
        SYNC_MERGES,
        RESET_COVERAGE,
        SET_COVERAGE_TEST,
        REFRESH_VIEW,
        WAIT_VIEW,
        START_VIEW,
        START_VIEWS,
        START_REPLICATED_VIEW,
        STOP_VIEW,
        STOP_VIEWS,
        STOP_REPLICATED_VIEW,
        PAUSE_VIEW,
        PAUSE_VIEWS,
        CANCEL_VIEW,
        TEST_VIEW,
        LOAD_PRIMARY_KEY,
        UNLOAD_PRIMARY_KEY,
        STOP_VIRTUAL_PARTS_UPDATE,
        START_VIRTUAL_PARTS_UPDATE,
        STOP_REDUCE_BLOCKING_PARTS,
        START_REDUCE_BLOCKING_PARTS,
        UNLOCK_SNAPSHOT,
        RECONNECT_ZOOKEEPER,
        WAIT_BLOBS_CLEANUP,
        INSTRUMENT_ADD,
        INSTRUMENT_REMOVE,
        RESET_DDL_WORKER,
        RESET_FILELOG,
        STOP_ALL_BACKGROUND,
        START_ALL_BACKGROUND,
        PAUSE_ALL_BACKGROUND,
        CANCEL_ALL_BACKGROUND,
        REFRESH_ALL_BACKGROUND,
        STOP,
        START,
        PAUSE,
        CANCEL,
        REFRESH,
        END
    };

    static const char * typeToString(Type type);

    Type type = Type::UNKNOWN;

    ASTPtr database;
    ASTPtr table;
    ASTPtr index;
    ASTPtr query_settings;

    String getDatabase() const;
    String getTable() const;
    String getIndex() const;

    void setDatabase(const String & name);
    void setTable(const String & name);

    String target_function;
    String replica;
    String shard;
    String zk_name;
    String full_replica_zk_path;
    String replica_zk_path;
    bool is_drop_whole_replica{};
    bool if_exists = false;
    bool distributed_cache_drop_connections = false;
    bool with_tables{false};

    /// SYSTEM RESET FILELOG ... FILE 'name' [OFFSET n | TO END]
    bool filelog_to_end = false;
    std::optional<String> filelog_file;
    std::optional<UInt64> filelog_offset;

    String storage_policy;
    String volume;
    String disk;
    UInt64 seconds{};
    UInt64 untracked_memory_size{};
    struct AmberParams
    {
        String node_name;
        UInt64 cluster_id{};
        UInt64 volume_id{};
        UInt64 shard_count{};
        UInt64 segment_count{};
    };
    std::shared_ptr<const AmberParams> amber_params;

    std::optional<String> query_result_cache_tag;

    String filesystem_cache_name;
    String distributed_cache_server_id;

    std::string key_to_drop;
    std::optional<size_t> offset_to_drop;

    String backup_name;
    ASTPtr backup_source; /// SYSTEM UNFREEZE SNAPSHOT `backup_name` FROM `backup_source`

    String schema_cache_storage;

    String schema_cache_format;

    String queue_path;

    String fail_point_name;

    enum class FailPointAction
    {
        UNSPECIFIED,
        PAUSE,
        RESUME
    };
    FailPointAction fail_point_action = FailPointAction::UNSPECIFIED;
    SyncReplicaMode sync_replica_mode = SyncReplicaMode::DEFAULT;

    String delta_kernel_tracing_level;

    String coverage_test_name;

    Strings src_replicas;

    VectorWithMemoryTracking<std::pair<String, String>> tables;

    ServerType server_type;

#if USE_XRAY
    /// For SYSTEM INSTRUMENT ADD/REMOVE
    using InstrumentArgument = std::variant<String, Int64, Float64>;
    String instrumentation_function_name;
    String instrumentation_handler_name;
    Instrumentation::EntryType instrumentation_entry_type{};
    std::optional<std::variant<UInt64, Instrumentation::All, String>> instrumentation_point;
    VectorWithMemoryTracking<InstrumentArgument> instrumentation_arguments;
    String instrumentation_subquery;
#endif

    /// For SYSTEM TEST VIEW <name> (SET FAKE TIME <time> | UNSET FAKE TIME).
    /// Unix time.
    /// The literal text of `SET FAKE TIME '...'`. Converting it to a timestamp needs a timezone,
    /// which is a property of the running server, not of the query text, so the interpreter does it.
    std::optional<String> fake_time_for_view;

    ASTPtr scheduled_merge_parts;

    String getID(char) const override { return "SYSTEM query"; }
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    ASTPtr clone() const override
    {
        auto res = make_intrusive<ASTSystemQuery>(*this);
        res->children.clear();

        if (database) { res->database = database->clone(); res->children.push_back(res->database); }
        if (table) { res->table = table->clone(); res->children.push_back(res->table); }
        if (index) { res->index = index->clone(); res->children.push_back(res->index); }
        if (query_settings) { res->query_settings = query_settings->clone(); res->children.push_back(res->query_settings); }
        if (backup_source) { res->backup_source = backup_source->clone(); res->children.push_back(res->backup_source); }
        if (scheduled_merge_parts) { res->scheduled_merge_parts = scheduled_merge_parts->clone(); res->children.push_back(res->scheduled_merge_parts); }

        return res;
    }

    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams & params) const override;

    QueryKind getQueryKind() const override { return QueryKind::System; }

    /// `getID` is the constant `"SYSTEM query"` for every `SYSTEM` statement, and almost all of the
    /// fields that distinguish one statement from another (`type`, the target names, cache keys,
    /// replica/disk selectors, the `ON CLUSTER` name, ...) are plain members kept outside `children`.
    /// Without folding them into the tree hash, no-child statements such as `SYSTEM FLUSH LOGS` and
    /// `SYSTEM SHUTDOWN` — or `SYSTEM DROP REPLICA 'a'` and `SYSTEM DROP REPLICA 'b'` — would share
    /// one tree hash. The rewrite-rule matcher treats an equal tree hash as semantic equality, so a
    /// rule template for one `SYSTEM` statement would over-match an unrelated one.
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
};


}

/// ASTSystemQuery::Type has more than 128 values, which is outside the default magic_enum range
/// [-128, 127]. ParserSystemQuery matches SYSTEM keywords via magic_enum::enum_values, so any
/// out-of-range value silently drops from the keyword list and stops parsing.
template <> struct magic_enum::customize::enum_range<DB::ASTSystemQuery::Type>
{
    static constexpr int min = 0;
    static constexpr int max = 512;
};

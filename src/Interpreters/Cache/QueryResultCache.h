#pragma once

#include <Common/CacheBase.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Core/ResultColumnOrigin.h>
#include <Interpreters/Cache/QueryResultCacheUsage.h>
#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IASTHash.h>
#include <Processors/Chunk.h>
#include <Processors/Sources/SourceFromChunks.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/StreamLocalLimits.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Parsers/StorageID.h>
#include <Core/Types.h>
#include <base/UUID.h>

#include <functional>
#include <optional>

namespace DB
{

struct Settings;
class IStorage;
struct StorageInMemoryMetadata;

class QueryResultCacheWriter;
class QueryResultCacheReader;

class QueryResultCacheOnDisk;
using QueryResultCacheOnDiskPtr = std::shared_ptr<const QueryResultCacheOnDisk>;

/// Is the in-memory query result cache enabled for writes by the settings and able to store entries under the server configuration?
bool canWriteToQueryResultCacheInMemory(ContextPtr context);

/// Is the on-disk query result cache `on_disk_cache` (nullptr if there is none) enabled for writes by the settings and able to store
/// entries under the server configuration (the maximum entry size of the query result cache applies to both backends)?
bool canWriteToQueryResultCacheOnDisk(ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache);

/// Can any backend of the query result cache store the result of the query? A configured but unavailable on-disk backend does not count,
/// and neither does an in-memory cache with zero limits.
bool hasQueryResultCacheWriteBackend(ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache);

/// Checks that query cache can be used for query.
/// Only use the query cache if the query does not contain non-deterministic functions or system tables (which are typically non-deterministic)
/// Throws if ast contains non-deterministic functions or system tables and appropriate handling setting is set to throw.
/// `on_disk_cache` is the on-disk query result cache backend resolved for the query (nullptr if there is none): the checks must apply
/// only if some backend actually accepts writes (see `hasQueryResultCacheWriteBackend`).
/// When skip_context_check is true, the context's canUseQueryResultCache flag is not checked.
/// This is used for explicit per-subquery opt-in where the subquery has SETTINGS use_query_cache = true
/// but the outer query context may not have the flag set.
bool checkCanWriteQueryResultCache(ASTPtr ast, ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache, bool skip_context_check = false);

/// Computes a single value that combines the modification hashes of all tables referenced by the query.
/// It is folded into the query cache key when `query_cache_use_only_when_data_was_not_changed` is enabled,
/// so that a cached result is only reused while the data behind the query is unchanged.
/// Returns nullopt if consistency cannot be guaranteed (the query uses a table function, references a table
/// that cannot be resolved, or a referenced table cannot report whether its data changed).
/// `extra_matchable_names` are added to the names an `additional_table_filters` key of `context` can match
/// (see `collectNamesMatchableByAdditionalTableFilters`), e.g. the names of the view whose stored query `ast` is.
std::optional<UInt128> computeQueryReferencedTablesModificationHash(ASTPtr ast, ContextPtr context, const NameSet * extra_matchable_names = nullptr);

/// Collects every name an `additional_table_filters` key can match while `ast` runs under `context`: the
/// name and the qualified name of each table it reads, directly, through views and materialized views,
/// or in the subqueries of the filters themselves, and the aliases of the table expressions. An entry
/// whose key is not in the set cannot apply to the query. Returns nullopt if the set cannot be
/// enumerated (a table function, a table that cannot be resolved, a storage such as `Merge` or
/// `Distributed` that reads tables not named in the query), in which case every entry may apply.
/// `seed_names` are matchable from the start, so the filters keyed by them and the tables those filters
/// read are part of the closure, e.g. the names of the view whose stored query `ast` is. `ast` can be null
/// when only the closure of `seed_names` is needed. `additional_result_filter` of `context` is walked
/// only with `include_additional_result_filter`: it is applied by a planner of the read, not by a storage
/// that pushes its read into another one.
std::optional<NameSet> collectNamesMatchableByAdditionalTableFilters(
    ASTPtr ast, ContextPtr context, const NameSet * seed_names = nullptr, bool include_additional_result_filter = true);

/// Returns the names an `additional_table_filters` key can match for the table `storage_id` read under
/// `context`: the qualified name, and the bare table name only when the table is in the current database
/// (the same rule as the planner and the interpreter).
NameSet getNamesMatchableByAdditionalTableFilters(const StorageID & storage_id, const ContextPtr & context);

/// Hashes the dependencies of the `additional_table_filters` entries of `context` that apply when a storage
/// is read under one of `seed_names` (and of the entries reachable through their subqueries), and stores the closure of matchable names in `matchable_names`. Used by
/// a storage that reads no query of its own, e.g. a materialized view, whose read is pushed into its
/// target. Such a read is not planned, so `additional_result_filter` of `context` never applies to it. Returns nullopt when the dependencies cannot be enumerated or hashed.
std::optional<UInt128> computeAdditionalFiltersModificationHash(ContextPtr context, const NameSet & seed_names, NameSet & matchable_names);

/// Computes the modification hash of a single table, folded together with the table identity (database,
/// name and UUID) and gated by the current user's `SELECT` access on it. This is the per-table building
/// block of `computeQueryReferencedTablesModificationHash`; view-like storages use it to hash the table
/// they actually read. Returns nullopt if the table cannot be resolved, the user may not read it, or it
/// cannot report whether it changed.
std::optional<UInt128> computeTableModificationHashForConsistency(const StorageID & table_id, ContextPtr context);

/// Whether a read of `storage` can evaluate a column expression of `metadata` - an `ALIAS`, or the
/// `DEFAULT` / `MATERIALIZED` expression of a column that some data does not store - whose result can
/// change while the table stays the same: a non-deterministic function, a dictionary, or another table.
/// The modification hash of such a table cannot vouch for the rows read from it.
bool columnExpressionsMayChangeWithoutTable(const StoragePtr & storage, const StorageInMemoryMetadata & metadata, const ContextPtr & context);

class QueryResultCacheWriter;
class QueryResultCacheReader;

/// Maps queries to query results. Useful to avoid repeated query calculation.
///
/// The cache does not aim to be transactionally consistent (which is difficult to get right). For example, the cache is not invalidated
/// when data is inserted/deleted into/from tables referenced by queries in the cache. In such situations, incorrect results may be
/// returned. In order to still obtain sufficiently up-to-date query results, a expiry time (TTL) must be specified for each cache entry
/// after which it becomes stale and is ignored. Stale entries are removed opportunistically from the cache, they are only evicted when a
/// new entry is inserted and the cache has insufficient capacity. If the capacity is still insufficient after that, the least recently
/// used non-stale entries are evicted (see `TTLCachePolicy`).
class QueryResultCache
{
public:
    /// Key + Entry represents a query result in the cache.
    struct Key
    {
        /// ----------------------------------------------------
        /// The actual key (data which gets hashed):

        /// The hash of the query AST, database, settings and inherited storage limits.
        /// Unlike the query string, the AST is agnostic to lower/upper case (SELECT vs. select).
        IASTHash ast_hash;

        /// ----------------------------------------------------
        /// Additional stuff data stored in the key, not hashed:

        /// Result metadata for constructing the pipe.
        SharedHeader header;

        /// The table columns the result columns come from, see `QueryResultDetails::result_column_origins`. Stored so that a cache hit
        /// can report them without analyzing the query again, which would evaluate scalar subqueries against the current data.
        ResultColumnOrigins result_column_origins = {};

        /// The id and current roles of the user who executed the query.
        /// These members are necessary to ensure that a (non-shared, see below) entry can only be written and read by the same user with
        /// the same roles. Example attack scenarios:
        /// - after DROP USER, it must not be possible to create a new user with with the dropped user name and access the dropped user's
        ///   query result cache entries
        /// - different roles of the same user may be tied to different row-level policies. It must not be possible to switch role and
        ///   access another role's cache entries
        std::optional<UUID> user_id;
        std::vector<UUID> current_user_roles;

        /// If the associated entry can be read by other users. In general, sharing is a bad idea: First, it is unlikely that different
        /// users pose the same queries. Second, sharing potentially breaches security. E.g. User A should not be able to bypass row
        /// policies on some table by running the same queries as user B for whom no row policies exist.
        const bool is_shared;

        /// When was the entry created?
        const std::chrono::time_point<std::chrono::system_clock> created_at;

        /// When does the entry expire?
        const std::chrono::time_point<std::chrono::system_clock> expires_at;

        /// Are the chunks in the entry compressed?
        /// (we could theoretically apply compression also to the totals and extremes but it's an obscure use case)
        const bool is_compressed;

        /// The SELECT query as plain string, displayed in SYSTEM.QUERY_CACHE. Stored explicitly, i.e. not constructed from the AST, for the
        /// sole reason that QueryResultCache-related SETTINGS are pruned from the AST (see removeQueryResultCacheSettings()) which would otherwise look
        /// ugly in SYSTEM.QUERY_CACHE.
        String query_string;

        /// ID of the query.
        const String query_id;

        /// A tag (namespace) for distinguish multiple entries of the same query.
        /// This member has currently no use besides that SYSTEM.QUERY_CACHE can populate the 'tag' column conveniently without having to
        /// compute the tag from the query AST.
        const String tag;

        /// Is it subquery entry? Displayed in SYSTEM.QUERY_CACHE.
        const bool is_subquery;

        /// Was the query that wrote the entry exempt from quotas (see `IInterpreter::ignoreQuota`)? A hit does not create an
        /// interpreter, so it takes the decision from here and keeps the exemption of a query served from the cache.
        bool ignore_quota = false;

        /// For both constructors, pass the enclosing queries' storage limits for a subquery (even if
        /// the list is empty). A top-level query has no enclosing query and passes `nullptr`.
        /// This overload constructs a key for writing.
        /// `referenced_tables_modification_hash` is folded into the key when the query cache is restricted to
        /// consistent results (setting `query_cache_use_only_when_data_was_not_changed`); see `calculateASTHashAndQueryString`.
        Key(ASTPtr ast_,
            const String & current_database,
            const Settings & settings,
            SharedHeader header_,
            const String & query_id_,
            std::optional<UUID> user_id_, const std::vector<UUID> & current_user_roles_,
            bool is_shared_,
            std::chrono::time_point<std::chrono::system_clock> created_at_,
            std::chrono::time_point<std::chrono::system_clock> expires_at_,
            bool is_compressed,
            const StorageLimitsList * subquery_limits = nullptr,
            std::optional<UInt128> referenced_tables_modification_hash_ = {});

        /// Construct a key for a lookup without result metadata.
        Key(ASTPtr ast_,
            const String & current_database,
            const Settings & settings,
            const String & query_id_,
            std::optional<UUID> user_id_, const std::vector<UUID> & current_user_roles_,
            const StorageLimitsList * subquery_limits = nullptr,
            std::optional<UInt128> referenced_tables_modification_hash_ = {});

        bool operator==(const Key & other) const;
    };

    struct Entry
    {
        Chunks chunks;
        std::optional<Chunk> totals = std::nullopt;
        std::optional<Chunk> extremes = std::nullopt;
    };

private:
    struct KeyHasher
    {
        size_t operator()(const Key & key) const;
    };

    struct EntryWeight
    {
        size_t operator()(const Entry & entry) const;
    };

    struct IsStale
    {
        bool operator()(const Key & key) const;
    };

    /// May the user who looks up `key` read the entry which was written with `entry_key`? The keys are equal (same query), but
    /// an entry which is not shared belongs to the user and the roles it was written with.
    struct IsAccessible
    {
        bool operator()(const Key & key, const Key & entry_key) const;
    };

public:
    /// query --> query result
    using Cache = CacheBase<Key, Entry, KeyHasher, EntryWeight>;

    QueryResultCache(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_);

    void updateConfiguration(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_);

    QueryResultCacheReader createReader(const Key & key);
    QueryResultCacheWriter createWriter(
        const Key & key,
        std::chrono::milliseconds min_query_runtime,
        bool squash_partial_results,
        size_t max_block_size,
        size_t max_query_result_cache_size_in_bytes_quota,
        size_t max_query_result_cache_entries_quota,
        bool write_to_memory_cache = true,
        QueryResultCacheOnDiskPtr on_disk_cache = nullptr);

    void clear(const std::optional<String> & tag);

    /// Can the in-memory cache store an entry at all under the current server configuration? It can not if one of its limits is 0,
    /// e.g. in `clickhouse-local` or with `query_cache.max_size_in_bytes = 0`.
    bool canStoreEntries() const;

    /// Do the maximum entry sizes allow any entry? A limit of 0 means that nothing may be cached, in both backends.
    bool entrySizeLimitsAllowEntries() const;

    size_t maxSizeInBytes() const;
    size_t maxCount() const;
    size_t maxEntrySizeInBytes() const;
    size_t sizeInBytes() const;
    size_t count() const;

    /// The executor owns this token until pipeline completion. Waiters only hold its completion state.
    class InsertToken
    {
    public:
        InsertToken() = default;
        InsertToken(const InsertToken &) = delete;
        InsertToken & operator=(const InsertToken &) = delete;
        ~InsertToken()
        {
            finish(false);
        }

        void finish(bool success) noexcept;

    private:
        friend class QueryResultCache;
        struct State;
        std::shared_ptr<QueryResultCache> cache;
        UInt128 id{};
        std::shared_ptr<State> state;
    };

    /// Return true to repeat the cache lookup after a concurrent insert or after acquiring ownership.
    /// On a second miss only the owner holds a token. Other callers execute independently.
    bool waitForInsert(
        const Key & key, const ASTPtr & ast, const ContextPtr & context, const QueryResultCacheOnDiskPtr & on_disk_cache,
        std::shared_ptr<InsertToken> & owner);

    /// Record new execution of query represented by key. Returns number of executions so far.
    size_t recordQueryRun(const Key & key);

    /// For debugging and system tables
    std::vector<QueryResultCache::Cache::KeyMapped> dump() const;

private:
    Cache cache; /// has its own locking --> not protected by mutex

    mutable std::mutex mutex;

    /// query --> query execution count
    using TimesExecuted = std::unordered_map<Key, size_t, KeyHasher>;
    TimesExecuted times_executed TSA_GUARDED_BY(mutex);

    UnorderedMapWithMemoryTracking<UInt128, std::shared_ptr<InsertToken::State>> pending_inserts TSA_GUARDED_BY(mutex);

    /// A query can populate several entries, but must never wait while it owns a subquery insert.
    UnorderedMapWithMemoryTracking<String, size_t> subquery_inserts_by_query TSA_GUARDED_BY(mutex);

    /// Cache configuration
    size_t max_entry_size_in_bytes TSA_GUARDED_BY(mutex) = 0;
    size_t max_entry_size_in_rows TSA_GUARDED_BY(mutex) = 0;

    friend class StorageSystemQueryResultCache;
    friend class QueryResultCacheWriter;
    friend class QueryResultCacheReader;
};

/// Buffers multiple partial query result chunks (buffer()) and eventually stores them as cache entry (finalizeWrite()).
///
/// Implementation note: Queries may throw exceptions during runtime, e.g. out-of-memory errors. In this case, no query result must be
/// written into the query result cache. Unfortunately, neither the Writer nor the special transform added on top of the query pipeline
/// which holds the Writer know whether they are destroyed because the query ended successfully or because of an exception (otherwise, we
/// could simply implement a check in their destructors). To handle exceptions correctly nevertheless, we do the actual insert in
/// finalizeWrite() as opposed to the Writer destructor. This function is then called only for successful queries in finish_callback() which
/// runs before the transform and the Writer are destroyed, whereas for unsuccessful queries we do nothing (the Writer is destroyed w/o
/// inserting anything).
/// Queries may also be cancelled by the user, in which case IProcessor's cancel bit is set. FinalizeWrite() is only called if the
/// cancel bit is not set.
class QueryResultCacheWriter
{
public:
    QueryResultCacheWriter(const QueryResultCacheWriter & other);

    enum class ChunkType : uint8_t
    {
        Result,
        Totals,
        Extremes
    };
    void buffer(Chunk && chunk, ChunkType chunk_type);

    /// Optional check evaluated at finalizeWrite() time (after the query pipeline has finished reading the
    /// source tables). If it returns false, the entry is not stored. Used by
    /// `query_cache_use_only_when_data_was_not_changed` to drop the entry if a referenced table changed
    /// during execution, so the cached result always matches the data state encoded in its key.
    void setConsistencyValidator(std::function<bool()> validator) { consistency_validator = std::move(validator); }

    /// Called when a consumer stopped reading the query result before the end, so only a prefix of it was buffered.
    /// finalizeWrite() then does not insert anything.
    void markResultIncomplete();

    void setInsertToken(std::shared_ptr<QueryResultCache::InsertToken> token)
    {
        insert_token = std::move(token);
    }

    void finalizeWrite();
private:
    void finalizeWriteImpl();
    using Cache = QueryResultCache::Cache;

    std::mutex mutex;
    Cache & cache;
    const QueryResultCache::Key key;
    const size_t max_entry_size_in_bytes;
    const size_t max_entry_size_in_rows;
    const std::chrono::time_point<std::chrono::system_clock> query_start_time = std::chrono::system_clock::now(); /// Writer construction and finalizeWrite() coincide with query start/end
    const std::chrono::milliseconds min_query_runtime;
    const bool squash_partial_results;
    const size_t max_block_size;
    const bool write_to_memory_cache; /// if false, the result is written only to the on-disk cache
    const QueryResultCacheOnDiskPtr on_disk_cache; /// nullptr if the result is not written to the on-disk cache
    Cache::MappedPtr query_result TSA_GUARDED_BY(mutex) = std::make_shared<QueryResultCache::Entry>();
    bool skip_memory_insert = false; /// (set in the ctor, then accessed only in finalizeWrite)
    bool skip_disk_insert = false; /// (set in the ctor, then accessed only in finalizeWrite)
    std::atomic<bool> skip_insert = false; /// both of the above: don't even buffer the result
    std::atomic<bool> result_is_incomplete = false; /// a consumer stopped reading before the end, see markResultIncomplete()
    /// Cloned plans have separate buffers. Whichever writer finalizes first wakes the waiters.
    std::shared_ptr<QueryResultCache::InsertToken> insert_token;
    std::atomic<bool> was_finalized = false;
    std::function<bool()> consistency_validator;
    LoggerPtr logger = getLogger("QueryResultCache");

    QueryResultCacheWriter(
        Cache & cache_,
        const Cache::Key & key_,
        size_t max_entry_size_in_bytes_,
        size_t max_entry_size_in_rows_,
        std::chrono::milliseconds min_query_runtime_,
        bool squash_partial_results_,
        size_t max_block_size_,
        bool write_to_memory_cache_,
        QueryResultCacheOnDiskPtr on_disk_cache_);

    friend class QueryResultCache; /// for createWriter()
};

/// Reader's constructor looks up a query result for a key in the cache. If found, it constructs source processors (that generate the
/// cached result) for use in a pipe or query pipeline.
class QueryResultCacheReader
{
public:
    using Cache = QueryResultCache::Cache;

    /// Where the reader looked the query result up. Only determines which profile events are incremented.
    enum class Source
    {
        Memory,
        OnDisk
    };

    [[nodiscard]] bool hasCacheEntryForKey(bool update_profile_events = true) const;

    /// Records the overall outcome of the query result cache lookup in `QueryCacheHits` / `QueryCacheMisses`. Must be called
    /// exactly once per query that probes the cache, after every enabled backend has been probed, so that these events keep
    /// describing the query result cache as a whole (see `QueryCacheOnDiskHits` / `QueryCacheOnDiskMisses` for the on-disk
    /// backend alone).
    static void recordProbeResult(bool has_entry);

    /// Records a miss of the query result cache whose probes ran with `hasCacheEntryForKey(false)`: the per-backend
    /// `QueryCacheOnDiskMisses` if the on-disk backend was probed, and `QueryCacheMisses` (via `recordProbeResult`). Lets the
    /// caller record the probe only after it has decided that the query is allowed to run.
    static void recordMiss(bool probed_on_disk);

    /// Must only be called if hasCacheEntryForKey is true
    std::chrono::time_point<std::chrono::system_clock> entryCreatedAt();
    std::chrono::time_point<std::chrono::system_clock> entryExpiresAt();
    [[nodiscard]] bool entryIgnoresQuota() const;
    [[nodiscard]] const ResultColumnOrigins & entryResultColumnOrigins() const;

    /// getSource*() moves source processors out of the Reader. Call each of these method just once.
    std::unique_ptr<SourceFromChunks> getSource();
    std::unique_ptr<SourceFromChunks> getSourceExtremes();
    std::unique_ptr<SourceFromChunks> getSourceTotals();

private:
    QueryResultCacheReader(Cache & cache_, const Cache::Key & key, const std::lock_guard<std::mutex> &);

    /// Ctor for a cache miss from the given source.
    explicit QueryResultCacheReader(Source source_);

    /// Ctor for a cache hit served by the on-disk query result cache.
    QueryResultCacheReader(
        Source source_,
        SharedHeader header,
        QueryResultCache::Entry && entry,
        ResultColumnOrigins && result_column_origins_,
        std::chrono::time_point<std::chrono::system_clock> created_at_,
        std::chrono::time_point<std::chrono::system_clock> expires_at_,
        bool ignore_quota_,
        size_t on_disk_read_bytes_);

    void buildSourceFromChunks(SharedHeader header, Chunks && chunks, const std::optional<Chunk> & totals, const std::optional<Chunk> & extremes);

    Source source = Source::Memory;

    std::unique_ptr<SourceFromChunks> source_from_chunks;
    std::unique_ptr<SourceFromChunks> source_from_chunks_totals;
    std::unique_ptr<SourceFromChunks> source_from_chunks_extremes;

    std::chrono::time_point<std::chrono::system_clock> created_at;
    std::chrono::time_point<std::chrono::system_clock> expires_at;
    bool ignore_quota = false;
    ResultColumnOrigins result_column_origins;

    /// What reading the entry amounts to, recorded in `QueryCacheReadRows` / `QueryCacheReadBytes` / `QueryCacheOnDiskReadBytes`
    /// by `hasCacheEntryForKey`.
    size_t read_rows = 0;
    size_t read_bytes = 0;
    size_t on_disk_read_bytes = 0;

    LoggerPtr logger = getLogger("QueryResultCache");

    friend class QueryResultCache; /// for createReader()
    friend class QueryResultCacheOnDisk; /// for the on-disk ctors
};


using QueryResultCachePtr = std::shared_ptr<QueryResultCache>;

}

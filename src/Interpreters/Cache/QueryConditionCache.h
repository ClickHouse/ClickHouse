#pragma once

#include <Common/CacheBase.h>
#include <Common/HashTable/Hash.h>
#include <Common/Logger.h>
#include <Core/Field.h>
#include <Interpreters/Cache/IQueryConditionCacheSink.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Common/SharedMutex.h>

#include <list>
#include <mutex>
#include <unordered_map>

namespace DB
{

struct Settings;
class ColumnsDescription;
class ColumnMapper;
struct FormatSettings;

/// Settings that change how a function inside a condition evaluates without leaving any trace in the
/// condition's `ActionsDAG` (the `formatDateTime`/`parseDateTime` family, `locate`, `least`/`greatest` and a few more
/// read them while they run; the registration rule is in the definition).
/// Two queries whose conditions differ only in those settings must not share a cache entry: a mark verdict
/// computed under one value is wrong under the other. Fold the returned salt into the condition hash.
UInt64 queryConditionCacheSettingsSalt(const Settings & settings);

/// Combines the hash of a condition's `ActionsDAG` with that salt. Every producer of a query condition
/// cache key has to use it, or a verdict written by one query is never found by the next one.
UInt64 queryConditionCacheHash(UInt64 condition_dag_hash, UInt64 settings_salt);


/// An implementation of predicate caching a la https://doi.org/10.1145/3626246.3653395
///
/// Given the table, part name and a hash of a predicate as key, caches which marks definitely don't match the predicate and which marks may
/// match the predicate. This allows to skip the scan if the same predicate is evaluated on the same data again. Note that this doesn't work
/// the other way round: we can't tell if _all_ rows in the mark match the predicate.
///
/// Note: The cache may store more than the minimal number of matching marks. For example, assume a very selective predicate that matches
/// just a single row in a single mark. One would expect that the cache records just a single mark as potentially matching:
///     000000010000000000000000000
/// But it is equally correct for the cache to store this.
///     000001111111110000000000000
/// It is just less efficient for pruning (false positives).
class QueryConditionCache : public IQueryConditionCacheSink
{
public:
    /// False means none of the rows in the mark match the predicate. We can skip such marks.
    /// True means at least one row in the mark matches the predicate. We need to read such marks.
    using MatchingMarks = std::vector<bool>;

private:
    /// A hash of the table id, part name and condition id.
    /// CityHash128 is enough to use for practical applications as the probability of collisions is very low.
    /// https://github.com/ClickHouse/ClickHouse/issues/9506
    using Key = UInt128;

    struct Entry
    {
#if defined(DEBUG_OR_SANITIZER_BUILD)
        /// Store extended information only in Debug builds.
        /// Having them in release builds is too costly.
        const UUID table_id;
        const String part_name;
        const UInt64 condition_hash = 42;
        const String condition;
#endif

        MatchingMarks matching_marks;
        SharedMutex mutex; /// (*)

        explicit Entry(size_t mark_count); /// (**)

#if defined(DEBUG_OR_SANITIZER_BUILD)
        Entry(size_t mark_count_, const UUID & table_id_, const String & part_name_, UInt64 condition_hash_, const String & condition_);
#endif

        /// (*) You might wonder why Entry has its own mutex considering that CacheBase locks internally already. The reason is that
        ///     ClickHouse scans ranges within the same part in parallel. The first scan creates and inserts a new Key + Entry into the cache,
        ///     the 2nd ... Nth scans find the existing Key and update its Entry for the new ranges. This can only be done safely in a
        ///     synchronized fashion.

        /// (**) About error handling: There could be an exception after the i-th scan and cache entries could (theoretically) be left in a
        ///     corrupt state. If we are not careful, future scans queries could then skip too many ranges. To prevent this, it is important to
        ///     initialize all marks of each entry as non-matching. In case of an exception, future scans will then not skip them.
    };

    struct EntryWeight
    {
        size_t operator()(const Entry & entry) const;
    };


public:
    using Cache = CacheBase<Key, Entry, UInt128TrivialHash, EntryWeight>;

    /// Compute cache key from table UUID, part name and condition hash
    static Key makeKey(const UUID & table_id, const String & part_name, UInt64 condition_hash);

    /// Compose the `part_name` component of a cache key for a file-backed table (e.g. `File`, `S3`,
    /// object storage). Uses the full path (not just the base name) so files that share a name in
    /// different directories do not collide, and folds in a content-version token so an in-place
    /// rewrite of the file yields a different key rather than a stale hit. The token is the ETag for
    /// remote objects, or a local identity (modification time + inode + size) for local files. For
    /// immutable files (e.g. data-lake data files) the path alone is a stable identity and the token
    /// may be left empty. The path and the token are separated by a NUL byte, which cannot occur in
    /// either, so the mapping is unambiguous.
    static String makeFilePartName(const String & path, std::string_view version_token);

    /// The `table_id` for the entries of a file-backed table. A `part_name` from `makeFilePartName` that
    /// identifies the data by itself - an absolute local path with its version token, or the full
    /// location of a remote object, including the storage it is in, with its ETag (or of an immutable
    /// data lake file) - needs no table to be unambiguous. So a table without a UUID (the one behind a
    /// table function like `file` or `s3`, or a table in a database without UUIDs) keeps such entries
    /// without a table, while a `Nil` `table_id` disables the cache (see `write` and `read`).
    /// The `part_name` identifies only the bytes of the file, not how they are read: the same file can be
    /// read through another format, compression or structure (e.g. a column missing in the file with
    /// another default), and a verdict of one such reader is wrong for another. A table fixes all of them,
    /// so a table without a UUID gets an id derived from them instead. A data lake also maps its columns to
    /// the fields of a file by field ids (`column_mapper`, may be null), and the same file and columns can
    /// map to different fields (e.g. a column dropped and added again under the same name, read at two
    /// snapshots), so the mapping is part of the id too. A table can also fix the format settings of its
    /// reader at `CREATE` (`format_settings`, null when the reader takes them from the query context, which
    /// the condition hash covers already), and those that change the verdict are part of the id as well.
    static UUID getTableIdForFileEntries(
        const UUID & table_uuid,
        std::string_view format,
        std::string_view compression_method,
        const ColumnsDescription & columns,
        const ColumnMapper * column_mapper,
        const FormatSettings * format_settings);

    QueryConditionCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio);

    /// Add an entry to the cache. The passed marks represent ranges of the column with matches of the predicate.
    void write(
        const UUID & table_id, const String & part_name, UInt64 condition_hash, const String & condition,
        const MarkRanges & mark_ranges, size_t marks_count, bool has_final_mark) override;

    /// Check the cache if it contains an entry for the given table + part id and predicate hash.
    /// A single logical consultation may probe more than one key (e.g. the bare condition hash and
    /// a skip-index-profiled hash); pass increment_profile_events = false on the extra probes so the
    /// QueryConditionCacheHits/Misses events count consultations, not internal key lookups.
    std::optional<MatchingMarks> read(const UUID & table_id, const String & part_name, UInt64 condition_hash, bool increment_profile_events = true);

    /// A variant of a condition with bounds whose entries are stored under `condition_hash`, see
    /// `ConditionBounds`. The entries written for one variant can be used by a query with another
    /// variant of the same condition (the same `structure_hash`), but it has to know the keys of the
    /// earlier variants. These are remembered here, the most recent first.
    struct BoundsVariant
    {
        UInt64 condition_hash = 0;
        std::vector<Field> values;
    };

    void addBoundsVariant(const UUID & table_id, UInt64 structure_hash, BoundsVariant variant);
    std::vector<BoundsVariant> getBoundsVariants(const UUID & table_id, UInt64 structure_hash) const;

    /// For debugging and system tables
    std::vector<QueryConditionCache::Cache::KeyMapped> dump() const;

    void clear();

    void setMaxSizeInBytes(size_t max_size_in_bytes);
    size_t maxSizeInBytes() const;

private:
    Cache cache;
    LoggerPtr logger = getLogger("QueryConditionCache");

    /// The number of remembered variants of a condition. A query uses the first of them with an entry for a part.
    static constexpr size_t max_bounds_variants = 4;
    /// The number of conditions with remembered variants, the least recently used are forgotten.
    static constexpr size_t max_bounds_conditions = 10000;
    /// The remembered variants take at most this part of the memory of the cache. They are useless
    /// without entries in the cache, so nothing is remembered when the cache is disabled.
    static constexpr size_t bounds_variants_size_ratio = 16;

    using BoundsVariants = std::pair<Key, std::vector<BoundsVariant>>;
    static size_t boundsVariantsWeight(const BoundsVariants & variants);
    void evictBoundsVariants() TSA_REQUIRES(bounds_mutex);

    mutable std::mutex bounds_mutex;
    size_t bounds_variants_bytes TSA_GUARDED_BY(bounds_mutex) = 0;
    size_t max_bounds_variants_bytes TSA_GUARDED_BY(bounds_mutex) = 0;
    std::list<BoundsVariants> bounds_variants TSA_GUARDED_BY(bounds_mutex);
    std::unordered_map<Key, std::list<BoundsVariants>::iterator, UInt128TrivialHash> bounds_variants_index TSA_GUARDED_BY(bounds_mutex);

    friend class StorageSystemQueryConditionCache;
};

using QueryConditionCachePtr = std::shared_ptr<QueryConditionCache>;

}

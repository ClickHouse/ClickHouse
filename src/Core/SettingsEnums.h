#pragma once

#include <Access/Common/SQLSecurityDefs.h>
#include <Common/AsynchronousMetricsKeyValuesMode.h>
#include <Common/FilesystemIsolation.h>
#include <Common/SeccompFilter.h>
#include <Core/FileCachePolicy.h>
#include <Core/Joins.h>
#include <Core/LoadBalancing.h>
#include <Core/LogsLevel.h>
#include <Core/MergeSelectorAlgorithm.h>
#include <Core/MergeTreeSerializationEnums.h>
#include <Core/ParallelReplicasMode.h>
#include <Core/QueryLogElementType.h>
#include <Core/SchemaInferenceMode.h>
#include <Core/SettingsFields.h>
#include <Core/ShortCircuitFunctionEvaluation.h>
#include <Core/StreamingHandleErrorMode.h>
#include <Core/Defines.h>
#include <Core/Names.h>
#include <base/unit.h>
#include <Formats/FormatSettingsEnums.h>
#include <IO/DistributedCacheLogMode.h>
#include <IO/DistributedCachePoolBehaviourOnLimit.h>
#include <IO/ReadMethod.h>
#include <IO/SnappyMode.h>
#include <Parsers/IdentifierQuotingStyle.h>
#include <QueryPipeline/SizeLimits.h>
#include <Common/ShellCommandSettings.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

template <typename Type>
constexpr auto getEnumValues();

/// The names of the values of an enum setting, for `IMPLEMENT_SETTING_ENUM`. The values are kept as `UInt64`, so that
/// the settings of all enum types share one implementation.
class SettingFieldEnumNames
{
public:
    SettingFieldEnumNames(
        const char * setting_name_, int error_code_, const VectorWithMemoryTracking<std::pair<std::string_view, UInt64>> & names_and_values);

    /// The name of `value`, null if it has none.
    [[nodiscard]] const String * findName(UInt64 value) const;
    /// The value named `name`; throws if there is none.
    [[nodiscard]] UInt64 getValue(std::string_view name) const;

private:
    const char * setting_name;
    int error_code;
    UnorderedMapWithMemoryTracking<UInt64, String> names;
    UnorderedMapWithMemoryTracking<std::string_view, UInt64> values;
};

/// NOLINTNEXTLINE
#define DECLARE_SETTING_ENUM(ENUM_TYPE) \
    DECLARE_SETTING_ENUM_WITH_RENAME(ENUM_TYPE, ENUM_TYPE)

/// NOLINTNEXTLINE
#define DECLARE_SETTING_ENUM_WITH_RENAME(NEW_NAME, ENUM_TYPE) \
    struct SettingField##NEW_NAME##Traits \
    { \
        using EnumType = ENUM_TYPE; \
        using EnumValuePairs = std::pair<const char *, EnumType>[]; \
        static const SettingFieldEnumNames & names(); \
        static const String & toString(EnumType value); \
        static EnumType fromString(std::string_view str); \
    }; \
    \
    using SettingField##NEW_NAME = SettingFieldEnum<ENUM_TYPE, SettingField##NEW_NAME##Traits>;

/// NOLINTNEXTLINE
#define IMPLEMENT_SETTING_ENUM(NEW_NAME, ERROR_CODE_FOR_UNEXPECTED_NAME, ...) \
    IMPLEMENT_SETTING_ENUM_IMPL(NEW_NAME, ERROR_CODE_FOR_UNEXPECTED_NAME, EnumValuePairs, __VA_ARGS__)

/// NOLINTNEXTLINE
#define IMPLEMENT_SETTING_AUTO_ENUM(NEW_NAME, ERROR_CODE_FOR_UNEXPECTED_NAME) \
    IMPLEMENT_SETTING_ENUM_IMPL(NEW_NAME, ERROR_CODE_FOR_UNEXPECTED_NAME, , getEnumValues<EnumType>())

/// NOLINTNEXTLINE
#define IMPLEMENT_SETTING_ENUM_IMPL(NEW_NAME, ERROR_CODE_FOR_UNEXPECTED_NAME, PAIRS_TYPE, ...) \
    const SettingFieldEnumNames & SettingField##NEW_NAME##Traits::names() \
    { \
        static const SettingFieldEnumNames enum_names = [] \
        { \
            VectorWithMemoryTracking<std::pair<std::string_view, UInt64>> res; \
            for (const auto & [name, val] : PAIRS_TYPE __VA_ARGS__) \
                res.emplace_back(name, static_cast<UInt64>(val)); \
            return SettingFieldEnumNames(#NEW_NAME, ERROR_CODE_FOR_UNEXPECTED_NAME, res); \
        }(); \
        return enum_names; \
    } \
    \
    const String & SettingField##NEW_NAME##Traits::toString(typename SettingField##NEW_NAME::EnumType value) \
    { \
        if (const auto * name = names().findName(static_cast<UInt64>(value))) \
            return *name; \
        throw Exception(ERROR_CODE_FOR_UNEXPECTED_NAME, \
            "Unexpected value of " #NEW_NAME ":{}", std::to_string(std::underlying_type_t<EnumType>(value))); \
    } \
    \
    typename SettingField##NEW_NAME::EnumType SettingField##NEW_NAME##Traits::fromString(std::string_view str) \
    { \
        return static_cast<EnumType>(names().getValue(str)); \
    }

/// NOLINTNEXTLINE
#define DECLARE_SETTING_MULTI_ENUM(ENUM_TYPE) \
    DECLARE_SETTING_MULTI_ENUM_WITH_RENAME(ENUM_TYPE, ENUM_TYPE)

/// NOLINTNEXTLINE
#define DECLARE_SETTING_MULTI_ENUM_WITH_RENAME(ENUM_TYPE, NEW_NAME) \
    struct SettingField##NEW_NAME##Traits \
    { \
        using EnumType = ENUM_TYPE; \
        using EnumValuePairs = std::pair<const char *, EnumType>[]; \
        static const SettingFieldEnumNames & names(); \
        static size_t getEnumSize(); \
        static const String & toString(EnumType value); \
        static EnumType fromString(std::string_view str); \
    }; \
    \
    using SettingField##NEW_NAME = SettingFieldMultiEnum<ENUM_TYPE, SettingField##NEW_NAME##Traits>; \
    using NEW_NAME##List = typename SettingField##NEW_NAME::ValueType;

/// NOLINTNEXTLINE
#define IMPLEMENT_SETTING_MULTI_ENUM(ENUM_TYPE, ERROR_CODE_FOR_UNEXPECTED_NAME, ...) \
    IMPLEMENT_SETTING_MULTI_ENUM_WITH_RENAME(ENUM_TYPE, ERROR_CODE_FOR_UNEXPECTED_NAME, __VA_ARGS__)

/// NOLINTNEXTLINE
#define IMPLEMENT_SETTING_MULTI_ENUM_WITH_RENAME(NEW_NAME, ERROR_CODE_FOR_UNEXPECTED_NAME, ...) \
    IMPLEMENT_SETTING_ENUM(NEW_NAME, ERROR_CODE_FOR_UNEXPECTED_NAME, __VA_ARGS__)\
    size_t SettingField##NEW_NAME##Traits::getEnumSize() {\
        return std::initializer_list<std::pair<const char*, EnumType>> __VA_ARGS__ .size();\
    }

/// NOLINTNEXTLINE
#define IMPLEMENT_SETTING_MULTI_AUTO_ENUM(NEW_NAME, ERROR_CODE_FOR_UNEXPECTED_NAME) \
    IMPLEMENT_SETTING_AUTO_ENUM(NEW_NAME, ERROR_CODE_FOR_UNEXPECTED_NAME)\
    size_t SettingField##NEW_NAME##Traits::getEnumSize() {\
        return getEnumValues<EnumType>().size();\
    }

DECLARE_SETTING_ENUM(LoadBalancing)

DECLARE_SETTING_ENUM(JoinStrictness)
DECLARE_SETTING_MULTI_ENUM(JoinAlgorithm)
/// The same `JoinAlgorithm` list, spelled for the query plan serialized for another server: `INEQUALITY`
/// is written as `ie_join`, the name every server with the inequality join accepts, including those
/// released before it was renamed to `inequality`.
DECLARE_SETTING_MULTI_ENUM_WITH_RENAME(JoinAlgorithm, QueryPlanJoinAlgorithm)
DECLARE_SETTING_MULTI_ENUM(JoinOrderAlgorithm)
DECLARE_SETTING_ENUM(JoinOrderConflictDetector)
DECLARE_SETTING_ENUM(HashJoinLayout)
DECLARE_SETTING_ENUM(JoinRuntimeBloomFilterBuiltByJoin)
DECLARE_SETTING_ENUM(HashJoinAmacMode)

/// Which rows should be included in TOTALS.
enum class TotalsMode : uint8_t
{
    BEFORE_HAVING            = 0, /// Count HAVING for all read rows;
                                  ///  including those not in max_rows_to_group_by
                                  ///  and have not passed HAVING after grouping.
    AFTER_HAVING_INCLUSIVE    = 1, /// Count on all rows except those that have not passed HAVING;
                                   ///  that is, to include in TOTALS all the rows that did not pass max_rows_to_group_by.
    AFTER_HAVING_EXCLUSIVE    = 2, /// Include only the rows that passed and max_rows_to_group_by, and HAVING.
    AFTER_HAVING_AUTO         = 3, /// Automatically select between INCLUSIVE and EXCLUSIVE,
};

DECLARE_SETTING_ENUM(TotalsMode)


/// The settings keeps OverflowMode which cannot be OverflowMode::ANY.
DECLARE_SETTING_ENUM(OverflowMode)

/// The settings keeps OverflowMode which can be OverflowMode::ANY.
DECLARE_SETTING_ENUM_WITH_RENAME(OverflowModeGroupBy, OverflowMode)


/// The setting for executing distributed subqueries inside IN or JOIN sections.
enum class DistributedProductMode : uint8_t
{
    DENY = 0,    /// Disable
    LOCAL,       /// Convert to local query
    GLOBAL,      /// Convert to global query
    ALLOW        /// Enable
};

DECLARE_SETTING_ENUM(DistributedProductMode)

/// How the query result cache handles queries with non-deterministic functions, e.g. now()
enum class QueryResultCacheNondeterministicFunctionHandling : uint8_t
{
    Throw,
    Save,
    Ignore
};

DECLARE_SETTING_ENUM(QueryResultCacheNondeterministicFunctionHandling)

/// How the query result cache handles queries against system tables, tables in databases 'system.*' and 'information_schema.*'
enum class QueryResultCacheSystemTableHandling : uint8_t
{
    Throw,
    Save,
    Ignore
};

DECLARE_SETTING_ENUM(QueryResultCacheSystemTableHandling)

DECLARE_SETTING_ENUM_WITH_RENAME(DateTimeInputFormat, FormatSettingsEnums::DateTimeInputFormat)

DECLARE_SETTING_ENUM_WITH_RENAME(DateTimeOutputFormat, FormatSettingsEnums::DateTimeOutputFormat)

DECLARE_SETTING_ENUM_WITH_RENAME(IntervalOutputFormat, FormatSettingsEnums::IntervalOutputFormat)

DECLARE_SETTING_ENUM_WITH_RENAME(AggregateFunctionInputFormat, FormatSettingsEnums::AggregateFunctionInputFormat)

DECLARE_SETTING_ENUM_WITH_RENAME(ParquetVersion, FormatSettingsEnums::ParquetVersion)

DECLARE_SETTING_ENUM(LogsLevel)

DECLARE_SETTING_ENUM_WITH_RENAME(LogQueriesType, QueryLogElementType)


enum class DefaultDatabaseEngine : uint8_t
{
    Ordinary,
    Atomic,
};

DECLARE_SETTING_ENUM(DefaultDatabaseEngine)

enum class DefaultTableEngine : uint8_t
{
    None = 0, /// Disable. Need to use ENGINE =
    Log,
    StripeLog,
    MergeTree,
    ReplacingMergeTree,
    ReplicatedMergeTree,
    ReplicatedReplacingMergeTree,
    SharedMergeTree,
    SharedReplacingMergeTree,
    Memory,
};

DECLARE_SETTING_ENUM(DefaultTableEngine)

enum class TextIndexPostingListApplyMode : uint8_t
{
    Materialize,
    Lazy,
};

DECLARE_SETTING_ENUM(TextIndexPostingListApplyMode)

enum class TextIndexPostingsIntersectionAlgorithm : uint8_t
{
    BruteForce,
    Leapfrog,
    Auto,
};

DECLARE_SETTING_ENUM(TextIndexPostingsIntersectionAlgorithm)

DECLARE_SETTING_ENUM(DistributedCacheLogMode)

DECLARE_SETTING_ENUM(DistributedCachePoolBehaviourOnLimit)

enum class CleanDeletedRows : uint8_t
{
    Never = 0, /// Disable.
    Always,
};

DECLARE_SETTING_ENUM(CleanDeletedRows)

enum class UniqueKeyProbeImplementation : uint8_t
{
    Auto = 0, /// Pick the default; currently the simple baseline.
    Simple,   /// Single-threaded baseline probe.
};

DECLARE_SETTING_ENUM(UniqueKeyProbeImplementation)

enum class UniqueKeyConflictAction : uint8_t
{
    Overwrite = 0, /// Incoming row supersedes the existing live row (UPSERT).
    Ignore,        /// Existing row wins; the conflicting incoming row is dropped.
    Abort,         /// INSERT fails on the first live duplicate; nothing is published.
};

DECLARE_SETTING_ENUM(UniqueKeyConflictAction)

enum class MySQLDataTypesSupport : uint8_t
{
    DECIMAL, // convert MySQL's decimal and number to ClickHouse Decimal when applicable
    DATETIME64, // convert MySQL's DATETIME and TIMESTAMP and ClickHouse DateTime64 if precision is > 0 or range is greater that for DateTime.
    DATE2DATE32, // convert MySQL's date type to ClickHouse Date32
    DATE2STRING, // convert MySQL's date type to ClickHouse String(This is usually used when your mysql date is less than 1925)
    GEOMETRY // convert MySQL's spatial types to the corresponding ClickHouse geometric types (LineString, Polygon, MultiLineString, MultiPolygon); the generic GEOMETRY type maps to the umbrella Geometry type
};

DECLARE_SETTING_MULTI_ENUM(MySQLDataTypesSupport)

enum class SetOperationMode : uint8_t
{
    Unspecified = 0, // Query UNION / EXCEPT / INTERSECT without SetOperationMode will throw exception
    ALL, // Query UNION / EXCEPT / INTERSECT without SetOperationMode -> SELECT ... UNION / EXCEPT / INTERSECT ALL SELECT ...
    DISTINCT // Query UNION / EXCEPT / INTERSECT without SetOperationMode -> SELECT ... UNION / EXCEPT / INTERSECT DISTINCT SELECT ...
};

DECLARE_SETTING_ENUM(SetOperationMode)

enum class DistributedDDLOutputMode : uint8_t
{
    NONE,
    THROW,
    NULL_STATUS_ON_TIMEOUT,
    NEVER_THROW,
    THROW_ONLY_ACTIVE,
    NULL_STATUS_ON_TIMEOUT_ONLY_ACTIVE,
    NONE_ONLY_ACTIVE,
};

DECLARE_SETTING_ENUM(DistributedDDLOutputMode)

DECLARE_SETTING_ENUM(StreamingHandleErrorMode)

DECLARE_SETTING_ENUM(ShortCircuitFunctionEvaluation)

DECLARE_SETTING_ENUM(SnappyMode)

enum class TransactionsWaitCSNMode : uint8_t
{
    WAIT_COMMIT,
    WAIT_UNKNOWN,
    WAIT_VISIBLE,
};

DECLARE_SETTING_ENUM(TransactionsWaitCSNMode)

DECLARE_SETTING_ENUM_WITH_RENAME(CapnProtoEnumComparingMode, FormatSettingsEnums::CapnProtoEnumComparingMode)

DECLARE_SETTING_ENUM_WITH_RENAME(EscapingRule, FormatSettingsEnums::EscapingRule)

DECLARE_SETTING_ENUM_WITH_RENAME(MsgPackUUIDRepresentation, FormatSettingsEnums::MsgPackUUIDRepresentation)

DECLARE_SETTING_ENUM_WITH_RENAME(GeoJSONUnsupportedGeometryHandling, FormatSettingsEnums::UnsupportedGeometryHandling)

DECLARE_SETTING_ENUM_WITH_RENAME(ParquetCompression, FormatSettingsEnums::ParquetCompression)

DECLARE_SETTING_ENUM_WITH_RENAME(ArrowCompression, FormatSettingsEnums::ArrowCompression)

DECLARE_SETTING_ENUM_WITH_RENAME(ArrowUnsupportedTypes, FormatSettingsEnums::ArrowUnsupportedTypes)

DECLARE_SETTING_ENUM_WITH_RENAME(ChartType, FormatSettingsEnums::ChartType)

DECLARE_SETTING_ENUM_WITH_RENAME(ChartOutput, FormatSettingsEnums::ChartOutput)

DECLARE_SETTING_ENUM_WITH_RENAME(ORCCompression, FormatSettingsEnums::ORCCompression)

DECLARE_SETTING_ENUM_WITH_RENAME(VortexCompression, FormatSettingsEnums::VortexCompression)

enum class Dialect : uint8_t
{
    clickhouse,
    kusto,
    prql, /// Removed. The value is kept so that settings profiles which contain it still load.
    promql,
    polyglot,
    clickhouse_json,
    logsql,
    trino,
};

DECLARE_SETTING_ENUM(Dialect)

DECLARE_SETTING_ENUM(ParallelReplicasCustomKeyFilterType)

enum class AlterUpdateMode : uint8_t
{
    HEAVY,
    LIGHTWEIGHT,
    LIGHTWEIGHT_FORCE,
};

DECLARE_SETTING_ENUM(AlterUpdateMode)

enum class UpdateParallelMode : uint8_t
{
    SYNC,
    ASYNC,
    AUTO,
};

DECLARE_SETTING_ENUM(UpdateParallelMode)

enum class LightweightDeleteMode : uint8_t
{
    ALTER_UPDATE,
    LIGHTWEIGHT_UPDATE,
    LIGHTWEIGHT_UPDATE_FORCE,
};

DECLARE_SETTING_ENUM(LightweightDeleteMode)

enum class LightweightMutationProjectionMode : uint8_t
{
    THROW,
    DROP,
    REBUILD,
};

DECLARE_SETTING_ENUM(LightweightMutationProjectionMode)

enum class DeduplicateMergeProjectionMode : uint8_t
{
    IGNORE,
    THROW,
    DROP,
    REBUILD,
};

DECLARE_SETTING_ENUM(DeduplicateMergeProjectionMode)

enum class AlterColumnSecondaryIndexMode : uint8_t
{
    THROW,
    DROP,
    REBUILD,
    COMPATIBILITY,
};

DECLARE_SETTING_ENUM(AlterColumnSecondaryIndexMode)

DECLARE_SETTING_ENUM(ParallelReplicasMode)

DECLARE_SETTING_ENUM(LocalFSReadMethod)

enum class ObjectStorageQueueMode : uint8_t
{
    ORDERED,
    UNORDERED,
    EXCLUSIVE,
};

DECLARE_SETTING_ENUM(ObjectStorageQueueMode)

enum class ObjectStorageQueueAction : uint8_t
{
    KEEP,
    DELETE,
    MOVE,
    TAG,
};

DECLARE_SETTING_ENUM(ObjectStorageQueueAction)

enum class ObjectStorageQueuePartitioningMode : uint8_t
{
    NONE,   /// No per-partition tracking (default)
    HIVE,   /// Extract partition from path structure (key=value pairs)
    REGEX,  /// Extract partition from filename using regex
};

DECLARE_SETTING_ENUM(ObjectStorageQueuePartitioningMode)

enum class ObjectStorageQueueBucketingMode : uint8_t
{
    PATH,       /// Hash full file path for bucketing (default, existing behavior)
    PARTITION,  /// Hash partition key for bucketing (requires partitioning_mode != NONE)
};

DECLARE_SETTING_ENUM(ObjectStorageQueueBucketingMode)

enum class QueryRunnerMode : uint8_t
{
    SYNCHRONOUS,
    ASYNCHRONOUS,
};

DECLARE_SETTING_ENUM(QueryRunnerMode)

DECLARE_SETTING_ENUM(ExternalCommandStderrReaction)

DECLARE_SETTING_ENUM(SchemaInferenceMode)

DECLARE_SETTING_ENUM_WITH_RENAME(DateTimeOverflowBehavior, FormatSettingsEnums::DateTimeOverflowBehavior)
DECLARE_SETTING_ENUM_WITH_RENAME(InputFormatColumnMatchingCaseSensitivity, FormatSettingsEnums::InputFormatColumnMatchingCaseSensitivity)

DECLARE_SETTING_ENUM(SQLSecurityType)

DECLARE_SETTING_ENUM(SQLSecurityViewIsolation)

DECLARE_SETTING_ENUM(IdentifierQuotingRule)
DECLARE_SETTING_ENUM(IdentifierQuotingStyle)

enum class GroupArrayActionWhenLimitReached : uint8_t
{
    THROW,
    DISCARD
};
DECLARE_SETTING_ENUM(GroupArrayActionWhenLimitReached)

DECLARE_SETTING_ENUM(AsynchronousMetricsKeyValuesMode)

DECLARE_SETTING_ENUM(SeccompMode)

DECLARE_SETTING_ENUM(FilesystemIsolationMode)

DECLARE_SETTING_ENUM(MergeSelectorAlgorithm)

enum class DatabaseDataLakeCatalogType : uint8_t
{
    NONE,
    ICEBERG_REST,
    UNITY,
    GLUE,
    ICEBERG_HIVE,
    ICEBERG_ONELAKE,
    ICEBERG_BIGLAKE,
    PAIMON_REST,
    S3_TABLES,
    ICEBERG_DELTA_SHARING,
    ICEBERG_HORIZON,
    ICEBERG_CLICKHOUSE,
};

DECLARE_SETTING_ENUM(DatabaseDataLakeCatalogType)

enum class DatabaseDataLakeSnapshotLoadingMode : uint8_t
{
    AUTO,
    ALL,
    REFS,
};

DECLARE_SETTING_ENUM(DatabaseDataLakeSnapshotLoadingMode)

DECLARE_SETTING_ENUM(FileCachePolicy)

enum class VectorSearchFilterStrategy : uint8_t
{
    AUTO,
    PREFILTER,
    POSTFILTER,
};

DECLARE_SETTING_ENUM(VectorSearchFilterStrategy)

enum class GeoToH3ArgumentOrder : uint8_t
{
    LAT_LON,
    LON_LAT,
};

DECLARE_SETTING_ENUM(GeoToH3ArgumentOrder)

/// Controls which exceptions from a remote shard are silently ignored when `skip_unavailable_shards` is enabled.
enum class SkipUnavailableShardsMode : uint8_t
{
    /// Ignore only connection-related errors.
    UNAVAILABLE = 0,
    /// Additionally ignore errors caused by a missing table or database on the shard
    /// (the historical behavior of `skip_unavailable_shards`, and the default).
    UNAVAILABLE_OR_TABLE_MISSING,
    /// Additionally ignore any exception received from the shard before it returned any data block to the initiator.
    /// Note: a shard performing a blocking computation (aggregation, sort, ...) may process rows and fail before
    /// emitting a block, so its partial work can still be silently discarded. This is the most permissive mode.
    UNAVAILABLE_OR_EXCEPTION_BEFORE_PROCESSING,
};

DECLARE_SETTING_ENUM(SkipUnavailableShardsMode)

DECLARE_SETTING_ENUM(MergeTreeSerializationInfoVersion)
DECLARE_SETTING_ENUM(MergeTreeStringSerializationVersion)
DECLARE_SETTING_ENUM(MergeTreeNullableSerializationVersion)
DECLARE_SETTING_ENUM(MergeTreeObjectSerializationVersion)
DECLARE_SETTING_ENUM(MergeTreeObjectSharedDataSerializationVersion)
DECLARE_SETTING_ENUM(MergeTreeDynamicSerializationVersion)
DECLARE_SETTING_ENUM(MergeTreeObjectTypedSharedDataSerializationVersion)
DECLARE_SETTING_ENUM(MergeTreeSerializationSpillErrorMode)
DECLARE_SETTING_ENUM(MergeTreePatchPartsVersion)
DECLARE_SETTING_ENUM(MergeTreeMapSerializationVersion)
DECLARE_SETTING_ENUM(MergeTreeMapBucketsStrategy)


enum class SearchOrphanedPartsDisks : uint8_t
{
    NONE,
    LOCAL,
    ANY
};

DECLARE_SETTING_ENUM(SearchOrphanedPartsDisks)

enum class TextIndexPostingListCodec : uint8_t
{
    None,
    Bitpacking,
    PFor
};

DECLARE_SETTING_ENUM(TextIndexPostingListCodec)

/// On-disk serialization format version of text indexes.
/// These are the on-disk version numbers and must remain stable.
enum class MergeTreeTextIndexSerializationVersion : uint8_t
{
    V0_Initial = 0,
    V1_WithCodec = 1,
    V2_WithPositions = 2,
    V3_WithScoring = 3,
};

DECLARE_SETTING_ENUM(MergeTreeTextIndexSerializationVersion)

/// Version of the statistics files of data parts, see `StatisticsFileVersion`. The values are the on-disk version numbers.
enum class MergeTreeStatisticsSerializationVersion : uint8_t
{
    V4 = 4,
    V5 = 5,
    V6 = 6,
};

DECLARE_SETTING_ENUM(MergeTreeStatisticsSerializationVersion)

/// NOTE: Part level min-max index depends on strict columns order.
///       That means if you want to add new columns segment to index - it will not be materialized until
///       previous segment will be materialized in all data parts via mutation or merge.
///       This is an upgrade semantics of this index.
enum class MergeTreePartMinMaxIndexColumns : uint64_t
{
    PARTITION_KEY_ONLY = 0,
    WITH_BLOCK_NUMBER_OFFSET = 1,
};

DECLARE_SETTING_ENUM(MergeTreePartMinMaxIndexColumns)

enum class MergeCoordinatorDistributionAlgorithm : uint64_t
{
    WATER_FILLING = 0,
    SAINTE_LAGUE = 1,
};

DECLARE_SETTING_ENUM(MergeCoordinatorDistributionAlgorithm)

enum class DecorrelationJoinKind : uint8_t
{
    LEFT = 0,
    RIGHT,
};

DECLARE_SETTING_ENUM(DecorrelationJoinKind)

enum class IcebergMetadataLogLevel : uint8_t
{
    None = 0,
    Metadata = 1,
    ManifestListMetadata = 2,
    ManifestListEntry = 3,
    ManifestFileMetadata = 4,
    ManifestFileEntry = 5,
};
DECLARE_SETTING_ENUM(IcebergMetadataLogLevel)

enum class ObjectStorageGranularityLevel : uint8_t
{
    FILE = 0,
    BUCKET = 1,
};

DECLARE_SETTING_ENUM(ObjectStorageGranularityLevel)
enum class ArrowFlightDescriptorType : uint8_t
{
    Path = 0,
    Command
};

DECLARE_SETTING_ENUM(ArrowFlightDescriptorType)

enum class DeduplicateInsertSelectMode : uint8_t
{
    DISABLE = 0,
    FORCE_ENABLE,
    ENABLE_WHEN_POSSIBLE,
    ENABLE_EVEN_FOR_BAD_QUERIES
};

DECLARE_SETTING_ENUM(DeduplicateInsertSelectMode)

enum class DeduplicateInsertMode : uint8_t
{
    BACKWARD_COMPATIBLE_CHOICE = 0,
    ENABLE,
    DISABLE
};

DECLARE_SETTING_ENUM(DeduplicateInsertMode)

enum class JemallocProfileFormat : uint8_t
{
    Raw = 0,
    Symbolized,
    Collapsed
};

DECLARE_SETTING_ENUM(JemallocProfileFormat)

enum class S3UriStyle : uint8_t
{
    AUTO,
    PATH,
    VIRTUAL_HOSTED,
};

DECLARE_SETTING_ENUM(S3UriStyle)

enum class S3RequestPayer : uint8_t
{
    NONE,
    REQUESTER,
};

DECLARE_SETTING_ENUM(S3RequestPayer)

enum class ExplainQueryPlanDefault : uint8_t
{
    LEGACY,
    PRETTY,
};
DECLARE_SETTING_ENUM(ExplainQueryPlanDefault)

enum class FileLikeEngineDefaultPartitionStrategy : uint8_t
{
    WILDCARD,
    HIVE,
};
DECLARE_SETTING_ENUM(FileLikeEngineDefaultPartitionStrategy)

enum class FramingOutputFormat : uint8_t
{
    None,
    EventStream,
    JSONEachPacketBase64,
    JSONEachPacketString,
};
DECLARE_SETTING_ENUM(FramingOutputFormat)

}

#include <Access/Common/SQLSecurityDefs.h>
#include <Core/SettingsEnums.h>
#include <base/EnumReflection.h>
#include <Common/Exception.h>
#include <Formats/FormatSettings.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_LOAD_BALANCING;
    extern const int UNKNOWN_OVERFLOW_MODE;
    extern const int UNKNOWN_TOTALS_MODE;
    extern const int UNKNOWN_DISTRIBUTED_PRODUCT_MODE;
    extern const int UNKNOWN_JOIN;
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_MYSQL_DATATYPES_SUPPORT_LEVEL;
    extern const int UNKNOWN_UNION;
    extern const int UNKNOWN_FORMAT;
}

template <typename Type>
constexpr auto getEnumValues()
{
    std::array<std::pair<std::string_view, Type>, magic_enum::enum_count<Type>()> enum_values{};
    size_t index = 0;
    for (auto value : magic_enum::enum_values<Type>())
    {
        enum_values[index] = std::pair{magic_enum::enum_name(value), value};
        ++index;
    }
    return enum_values;
}

SettingFieldEnumNames::SettingFieldEnumNames(
    const char * setting_name_, int error_code_, const VectorWithMemoryTracking<std::pair<std::string_view, UInt64>> & names_and_values)
    : setting_name(setting_name_)
    , error_code(error_code_)
{
    for (const auto & [name, value] : names_and_values)
    {
        names.emplace(value, name);
        values.emplace(name, value);
    }
}

const String * SettingFieldEnumNames::findName(UInt64 value) const
{
    auto it = names.find(value);
    if (it == names.end())
        return nullptr;
    return &it->second;
}

UInt64 SettingFieldEnumNames::getValue(std::string_view name) const
{
    auto it = values.find(name);
    if (it != values.end())
        return it->second;

    String msg;
    bool need_comma = false;
    for (const auto & [known_name, value] : values)
    {
        if (std::exchange(need_comma, true))
            msg += ", ";
        msg += "'" + String{known_name} + "'";
    }
    throw Exception(error_code, "Unexpected value of {}: '{}'. Must be one of [{}]", setting_name, String{name}, msg);
}

IMPLEMENT_SETTING_ENUM(LoadBalancing, ErrorCodes::UNKNOWN_LOAD_BALANCING,
    {{"random",           LoadBalancing::RANDOM},
     {"nearest_hostname", LoadBalancing::NEAREST_HOSTNAME},
     {"hostname_levenshtein_distance", LoadBalancing::HOSTNAME_LEVENSHTEIN_DISTANCE},
     {"hostname_longest_common_prefix", LoadBalancing::HOSTNAME_LONGEST_COMMON_PREFIX},
     {"hostname_longest_common_suffix", LoadBalancing::HOSTNAME_LONGEST_COMMON_SUFFIX},
     {"in_order",         LoadBalancing::IN_ORDER},
     {"first_or_random",  LoadBalancing::FIRST_OR_RANDOM},
     {"round_robin",      LoadBalancing::ROUND_ROBIN}})


IMPLEMENT_SETTING_ENUM(JoinStrictness, ErrorCodes::UNKNOWN_JOIN,
    {{"",    JoinStrictness::Unspecified},
     {"ALL", JoinStrictness::All},
     {"ANY", JoinStrictness::Any}})


IMPLEMENT_SETTING_MULTI_ENUM(JoinAlgorithm, ErrorCodes::UNKNOWN_JOIN,
    {{"default",              JoinAlgorithm::DEFAULT},
     {"auto",                 JoinAlgorithm::AUTO},
     {"hash",                 JoinAlgorithm::HASH},
     {"partial_merge",        JoinAlgorithm::PARTIAL_MERGE},
     {"prefer_partial_merge", JoinAlgorithm::PREFER_PARTIAL_MERGE},
     {"parallel_hash",        JoinAlgorithm::HASH},
     {"direct",               JoinAlgorithm::DIRECT},
     {"full_sorting_merge",   JoinAlgorithm::FULL_SORTING_MERGE},
     {"parallel_full_sorting_merge", JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE},
     {"grace_hash",           JoinAlgorithm::GRACE_HASH},
     {"inequality",           JoinAlgorithm::INEQUALITY},
     /// The former name of `inequality`, kept for compatibility. Listed after it, so `inequality` is the name it is shown with.
     {"ie_join",              JoinAlgorithm::INEQUALITY}})

/// Keep the names here in sync with `JoinAlgorithm` above. The difference is that `ie_join` goes before
/// `inequality`, so it is the name written into a serialized query plan: a server released before the
/// rename rejects `inequality`. Both names are read.
IMPLEMENT_SETTING_MULTI_ENUM_WITH_RENAME(QueryPlanJoinAlgorithm, ErrorCodes::UNKNOWN_JOIN,
    {{"default",              JoinAlgorithm::DEFAULT},
     {"auto",                 JoinAlgorithm::AUTO},
     {"hash",                 JoinAlgorithm::HASH},
     {"partial_merge",        JoinAlgorithm::PARTIAL_MERGE},
     {"prefer_partial_merge", JoinAlgorithm::PREFER_PARTIAL_MERGE},
     {"parallel_hash",        JoinAlgorithm::HASH},
     {"direct",               JoinAlgorithm::DIRECT},
     {"full_sorting_merge",   JoinAlgorithm::FULL_SORTING_MERGE},
     {"parallel_full_sorting_merge", JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE},
     {"grace_hash",           JoinAlgorithm::GRACE_HASH},
     {"ie_join",              JoinAlgorithm::INEQUALITY},
     {"inequality",           JoinAlgorithm::INEQUALITY}})


IMPLEMENT_SETTING_MULTI_ENUM(JoinOrderAlgorithm, ErrorCodes::BAD_ARGUMENTS,
    {{"greedy",             JoinOrderAlgorithm::GREEDY},
     {"dpsize",             JoinOrderAlgorithm::DPSIZE},
     {"dpsub",              JoinOrderAlgorithm::DPSUB},
     {"dphyp",              JoinOrderAlgorithm::DPHYP}})


IMPLEMENT_SETTING_ENUM(JoinOrderConflictDetector, ErrorCodes::BAD_ARGUMENTS,
    {{"",  JoinOrderConflictDetector::NONE},
     {"a", JoinOrderConflictDetector::CD_A},
     {"c", JoinOrderConflictDetector::CD_C}})


IMPLEMENT_SETTING_ENUM(HashJoinLayout, ErrorCodes::BAD_ARGUMENTS,
    {{"auto",     HashJoinLayout::AUTO},
     {"serial",   HashJoinLayout::SERIAL},
     {"parallel", HashJoinLayout::PARALLEL}})

IMPLEMENT_SETTING_ENUM(JoinRuntimeBloomFilterBuiltByJoin, ErrorCodes::BAD_ARGUMENTS,
    {{"auto",   JoinRuntimeBloomFilterBuiltByJoin::AUTO},
     {"forced", JoinRuntimeBloomFilterBuiltByJoin::FORCED},
     {"off",    JoinRuntimeBloomFilterBuiltByJoin::OFF}})


IMPLEMENT_SETTING_ENUM(HashJoinAmacMode, ErrorCodes::BAD_ARGUMENTS,
    {{"auto", HashJoinAmacMode::AUTO},
     {"on",   HashJoinAmacMode::ON},
     {"off",  HashJoinAmacMode::OFF}})


IMPLEMENT_SETTING_ENUM(TotalsMode, ErrorCodes::UNKNOWN_TOTALS_MODE,
    {{"before_having",          TotalsMode::BEFORE_HAVING},
     {"after_having_exclusive", TotalsMode::AFTER_HAVING_EXCLUSIVE},
     {"after_having_inclusive", TotalsMode::AFTER_HAVING_INCLUSIVE},
     {"after_having_auto",      TotalsMode::AFTER_HAVING_AUTO}})


IMPLEMENT_SETTING_ENUM(OverflowMode, ErrorCodes::UNKNOWN_OVERFLOW_MODE,
    {{"throw", OverflowMode::THROW},
     {"break", OverflowMode::BREAK}})

IMPLEMENT_SETTING_ENUM(DistributedCacheLogMode, ErrorCodes::BAD_ARGUMENTS,
    {{"nothing", DistributedCacheLogMode::LOG_NOTHING},
     {"on_error", DistributedCacheLogMode::LOG_ON_ERROR},
     {"all", DistributedCacheLogMode::LOG_ALL}})

IMPLEMENT_SETTING_ENUM(DistributedCachePoolBehaviourOnLimit, ErrorCodes::BAD_ARGUMENTS,
    {{"wait", DistributedCachePoolBehaviourOnLimit::WAIT},
     {"allocate_bypassing_pool", DistributedCachePoolBehaviourOnLimit::ALLOCATE_NEW_BYPASSING_POOL}});

IMPLEMENT_SETTING_ENUM(OverflowModeGroupBy, ErrorCodes::UNKNOWN_OVERFLOW_MODE,
    {{"throw", OverflowMode::THROW},
     {"break", OverflowMode::BREAK},
     {"any", OverflowMode::ANY}})


IMPLEMENT_SETTING_ENUM(DistributedProductMode, ErrorCodes::UNKNOWN_DISTRIBUTED_PRODUCT_MODE,
    {{"deny",   DistributedProductMode::DENY},
     {"local",  DistributedProductMode::LOCAL},
     {"global", DistributedProductMode::GLOBAL},
     {"allow",  DistributedProductMode::ALLOW}})


IMPLEMENT_SETTING_ENUM(QueryResultCacheNondeterministicFunctionHandling, ErrorCodes::BAD_ARGUMENTS,
    {{"throw",  QueryResultCacheNondeterministicFunctionHandling::Throw},
     {"save",   QueryResultCacheNondeterministicFunctionHandling::Save},
     {"ignore", QueryResultCacheNondeterministicFunctionHandling::Ignore}})

IMPLEMENT_SETTING_ENUM(QueryResultCacheSystemTableHandling, ErrorCodes::BAD_ARGUMENTS,
    {{"throw",  QueryResultCacheSystemTableHandling::Throw},
     {"save",   QueryResultCacheSystemTableHandling::Save},
     {"ignore", QueryResultCacheSystemTableHandling::Ignore}})

IMPLEMENT_SETTING_ENUM(DateTimeInputFormat, ErrorCodes::BAD_ARGUMENTS,
    {{"basic",       FormatSettings::DateTimeInputFormat::Basic},
     {"best_effort", FormatSettings::DateTimeInputFormat::BestEffort},
     {"best_effort_us", FormatSettings::DateTimeInputFormat::BestEffortUS}})


IMPLEMENT_SETTING_ENUM(DateTimeOutputFormat, ErrorCodes::BAD_ARGUMENTS,
    {{"simple",         FormatSettings::DateTimeOutputFormat::Simple},
     {"iso",            FormatSettings::DateTimeOutputFormat::ISO},
     {"unix_timestamp", FormatSettings::DateTimeOutputFormat::UnixTimestamp}})

IMPLEMENT_SETTING_ENUM(IntervalOutputFormat, ErrorCodes::BAD_ARGUMENTS,
    {{"kusto",   FormatSettings::IntervalOutputFormat::Kusto},
     {"numeric", FormatSettings::IntervalOutputFormat::Numeric}})

IMPLEMENT_SETTING_ENUM(AggregateFunctionInputFormat, ErrorCodes::BAD_ARGUMENTS,
    {{"state", FormatSettings::AggregateFunctionInputFormat::State},
    {"value", FormatSettings::AggregateFunctionInputFormat::Value},
    {"array", FormatSettings::AggregateFunctionInputFormat::Array}})

IMPLEMENT_SETTING_ENUM(GeoJSONUnsupportedGeometryHandling, ErrorCodes::BAD_ARGUMENTS,
    {{"throw", FormatSettings::UnsupportedGeometryHandling::Throw},
     {"null",  FormatSettings::UnsupportedGeometryHandling::Null}})

IMPLEMENT_SETTING_AUTO_ENUM(LogsLevel, ErrorCodes::BAD_ARGUMENTS)

IMPLEMENT_SETTING_AUTO_ENUM(LogQueriesType, ErrorCodes::BAD_ARGUMENTS)

IMPLEMENT_SETTING_AUTO_ENUM(DefaultDatabaseEngine, ErrorCodes::BAD_ARGUMENTS)

IMPLEMENT_SETTING_AUTO_ENUM(DefaultTableEngine, ErrorCodes::BAD_ARGUMENTS)

IMPLEMENT_SETTING_ENUM(TextIndexPostingListApplyMode, ErrorCodes::BAD_ARGUMENTS,
    {{"materialize", TextIndexPostingListApplyMode::Materialize},
     {"lazy", TextIndexPostingListApplyMode::Lazy}})

IMPLEMENT_SETTING_ENUM(TextIndexPostingsIntersectionAlgorithm, ErrorCodes::BAD_ARGUMENTS,
    {{"bruteforce", TextIndexPostingsIntersectionAlgorithm::BruteForce},
     {"leapfrog", TextIndexPostingsIntersectionAlgorithm::Leapfrog},
     {"auto", TextIndexPostingsIntersectionAlgorithm::Auto}})

IMPLEMENT_SETTING_AUTO_ENUM(CleanDeletedRows, ErrorCodes::BAD_ARGUMENTS)

IMPLEMENT_SETTING_MULTI_ENUM(MySQLDataTypesSupport, ErrorCodes::UNKNOWN_MYSQL_DATATYPES_SUPPORT_LEVEL,
    {{"decimal",    MySQLDataTypesSupport::DECIMAL},
     {"datetime64", MySQLDataTypesSupport::DATETIME64},
     {"date2Date32", MySQLDataTypesSupport::DATE2DATE32},
     {"date2String", MySQLDataTypesSupport::DATE2STRING},
     {"geometry",    MySQLDataTypesSupport::GEOMETRY}})

IMPLEMENT_SETTING_ENUM(SetOperationMode, ErrorCodes::UNKNOWN_UNION,
    {{"",         SetOperationMode::Unspecified},
     {"ALL",      SetOperationMode::ALL},
     {"DISTINCT", SetOperationMode::DISTINCT}})

IMPLEMENT_SETTING_ENUM(DistributedDDLOutputMode, ErrorCodes::BAD_ARGUMENTS,
    {{"none",         DistributedDDLOutputMode::NONE},
     {"throw",    DistributedDDLOutputMode::THROW},
     {"null_status_on_timeout", DistributedDDLOutputMode::NULL_STATUS_ON_TIMEOUT},
     {"throw_only_active", DistributedDDLOutputMode::THROW_ONLY_ACTIVE},
     {"null_status_on_timeout_only_active", DistributedDDLOutputMode::NULL_STATUS_ON_TIMEOUT_ONLY_ACTIVE},
     {"none_only_active", DistributedDDLOutputMode::NONE_ONLY_ACTIVE},
     {"never_throw", DistributedDDLOutputMode::NEVER_THROW}})

IMPLEMENT_SETTING_ENUM(StreamingHandleErrorMode, ErrorCodes::BAD_ARGUMENTS,
    {{"default",      StreamingHandleErrorMode::DEFAULT},
     {"stream",       StreamingHandleErrorMode::STREAM},
     {"dead_letter_queue", StreamingHandleErrorMode::DEAD_LETTER_QUEUE}})

IMPLEMENT_SETTING_ENUM(ShortCircuitFunctionEvaluation, ErrorCodes::BAD_ARGUMENTS,
    {{"enable",          ShortCircuitFunctionEvaluation::ENABLE},
     {"force_enable",    ShortCircuitFunctionEvaluation::FORCE_ENABLE},
     {"disable",         ShortCircuitFunctionEvaluation::DISABLE}})

IMPLEMENT_SETTING_ENUM(SnappyMode, ErrorCodes::BAD_ARGUMENTS,
    {{"basic",  SnappyMode::Basic},
     {"framed", SnappyMode::Framed}})

IMPLEMENT_SETTING_ENUM(TransactionsWaitCSNMode, ErrorCodes::BAD_ARGUMENTS,
    {{"wait_commit",    TransactionsWaitCSNMode::WAIT_COMMIT},
     {"wait_unknown",   TransactionsWaitCSNMode::WAIT_UNKNOWN},
     {"wait_visible",   TransactionsWaitCSNMode::WAIT_VISIBLE}})

IMPLEMENT_SETTING_ENUM(CapnProtoEnumComparingMode, ErrorCodes::BAD_ARGUMENTS,
    {{"by_names",   FormatSettings::CapnProtoEnumComparingMode::BY_NAMES},
     {"by_values",  FormatSettings::CapnProtoEnumComparingMode::BY_VALUES},
     {"by_names_case_insensitive", FormatSettings::CapnProtoEnumComparingMode::BY_NAMES_CASE_INSENSITIVE}})

IMPLEMENT_SETTING_AUTO_ENUM(EscapingRule, ErrorCodes::BAD_ARGUMENTS)

IMPLEMENT_SETTING_ENUM(MsgPackUUIDRepresentation, ErrorCodes::BAD_ARGUMENTS,
                       {{"bin", FormatSettings::MsgPackUUIDRepresentation::BIN},
                        {"str", FormatSettings::MsgPackUUIDRepresentation::STR},
                        {"ext", FormatSettings::MsgPackUUIDRepresentation::EXT}})

IMPLEMENT_SETTING_ENUM(Dialect, ErrorCodes::BAD_ARGUMENTS,
    {{"clickhouse", Dialect::clickhouse},
     {"kusto", Dialect::kusto},
     {"prql", Dialect::prql},
     {"promql", Dialect::promql},
     {"polyglot", Dialect::polyglot},
     {"clickhouse_json", Dialect::clickhouse_json},
     {"logsql", Dialect::logsql},
     {"trino", Dialect::trino}})

IMPLEMENT_SETTING_ENUM(ParallelReplicasCustomKeyFilterType, ErrorCodes::BAD_ARGUMENTS,
    {{"default", ParallelReplicasCustomKeyFilterType::DEFAULT},
     {"range", ParallelReplicasCustomKeyFilterType::RANGE}})

IMPLEMENT_SETTING_ENUM(AlterUpdateMode, ErrorCodes::BAD_ARGUMENTS,
    {{"heavy", AlterUpdateMode::HEAVY},
     {"lightweight", AlterUpdateMode::LIGHTWEIGHT},
     {"lightweight_force", AlterUpdateMode::LIGHTWEIGHT_FORCE}})

IMPLEMENT_SETTING_ENUM(UpdateParallelMode, ErrorCodes::BAD_ARGUMENTS,
    {{"sync", UpdateParallelMode::SYNC},
     {"async", UpdateParallelMode::ASYNC},
     {"auto", UpdateParallelMode::AUTO}})

IMPLEMENT_SETTING_ENUM(LightweightDeleteMode, ErrorCodes::BAD_ARGUMENTS,
    {{"alter_update", LightweightDeleteMode::ALTER_UPDATE},
     {"lightweight_update", LightweightDeleteMode::LIGHTWEIGHT_UPDATE},
     {"lightweight_update_force", LightweightDeleteMode::LIGHTWEIGHT_UPDATE_FORCE}})

IMPLEMENT_SETTING_ENUM(LightweightMutationProjectionMode, ErrorCodes::BAD_ARGUMENTS,
    {{"throw", LightweightMutationProjectionMode::THROW},
     {"drop", LightweightMutationProjectionMode::DROP},
     {"rebuild", LightweightMutationProjectionMode::REBUILD}})

IMPLEMENT_SETTING_ENUM(DeduplicateMergeProjectionMode, ErrorCodes::BAD_ARGUMENTS,
    {{"ignore", DeduplicateMergeProjectionMode::IGNORE},
     {"throw", DeduplicateMergeProjectionMode::THROW},
     {"drop", DeduplicateMergeProjectionMode::DROP},
     {"rebuild", DeduplicateMergeProjectionMode::REBUILD}})

IMPLEMENT_SETTING_ENUM(UniqueKeyProbeImplementation, ErrorCodes::BAD_ARGUMENTS,
    {{"auto", UniqueKeyProbeImplementation::Auto},
     {"simple", UniqueKeyProbeImplementation::Simple}})

IMPLEMENT_SETTING_ENUM(UniqueKeyConflictAction, ErrorCodes::BAD_ARGUMENTS,
    {{"overwrite", UniqueKeyConflictAction::Overwrite},
     {"ignore", UniqueKeyConflictAction::Ignore},
     {"abort", UniqueKeyConflictAction::Abort}})

IMPLEMENT_SETTING_ENUM(AlterColumnSecondaryIndexMode, ErrorCodes::BAD_ARGUMENTS,
    {{"throw", AlterColumnSecondaryIndexMode::THROW},
     {"drop", AlterColumnSecondaryIndexMode::DROP},
     {"rebuild", AlterColumnSecondaryIndexMode::REBUILD},
     {"compatibility", AlterColumnSecondaryIndexMode::COMPATIBILITY}})

IMPLEMENT_SETTING_ENUM(ParallelReplicasMode, ErrorCodes::BAD_ARGUMENTS,
    {{"auto", ParallelReplicasMode::AUTO},
     {"read_tasks", ParallelReplicasMode::READ_TASKS},
     {"custom_key_sampling", ParallelReplicasMode::CUSTOM_KEY_SAMPLING},
     {"custom_key_range", ParallelReplicasMode::CUSTOM_KEY_RANGE},
     {"sampling_key", ParallelReplicasMode::SAMPLING_KEY}})

IMPLEMENT_SETTING_AUTO_ENUM(LocalFSReadMethod, ErrorCodes::BAD_ARGUMENTS)

IMPLEMENT_SETTING_ENUM(ParquetVersion, ErrorCodes::BAD_ARGUMENTS,
    {{"1.0",       FormatSettings::ParquetVersion::V1_0},
     {"2.4", FormatSettings::ParquetVersion::V2_4},
     {"2.6", FormatSettings::ParquetVersion::V2_6},
     {"2.latest", FormatSettings::ParquetVersion::V2_LATEST}})

IMPLEMENT_SETTING_ENUM(ParquetCompression, ErrorCodes::BAD_ARGUMENTS,
    {{"none", FormatSettings::ParquetCompression::NONE},
     {"snappy", FormatSettings::ParquetCompression::SNAPPY},
     {"zstd", FormatSettings::ParquetCompression::ZSTD},
     {"gzip", FormatSettings::ParquetCompression::GZIP},
     {"lz4", FormatSettings::ParquetCompression::LZ4},
     {"brotli", FormatSettings::ParquetCompression::BROTLI}})

IMPLEMENT_SETTING_ENUM(ArrowCompression, ErrorCodes::BAD_ARGUMENTS,
    {{"none", FormatSettings::ArrowCompression::NONE},
     {"lz4_frame", FormatSettings::ArrowCompression::LZ4_FRAME},
     {"zstd", FormatSettings::ArrowCompression::ZSTD}})

IMPLEMENT_SETTING_ENUM(ArrowUnsupportedTypes, ErrorCodes::BAD_ARGUMENTS,
    {{"throw", FormatSettings::ArrowUnsupportedTypes::THROW},
     {"text", FormatSettings::ArrowUnsupportedTypes::TEXT},
     {"binary", FormatSettings::ArrowUnsupportedTypes::BINARY}})

IMPLEMENT_SETTING_ENUM(ChartType, ErrorCodes::BAD_ARGUMENTS,
    {{"auto", FormatSettings::ChartType::Auto},
     {"line", FormatSettings::ChartType::Line},
     {"bar", FormatSettings::ChartType::Bar},
     {"scatter", FormatSettings::ChartType::Scatter},
     {"heatmap", FormatSettings::ChartType::Heatmap},
     {"sparkline", FormatSettings::ChartType::Sparkline},
     {"horizon", FormatSettings::ChartType::Horizon}})

IMPLEMENT_SETTING_ENUM(ChartOutput, ErrorCodes::BAD_ARGUMENTS,
    {{"auto", FormatSettings::ChartOutput::Auto},
     {"unicode", FormatSettings::ChartOutput::Unicode},
     {"svg", FormatSettings::ChartOutput::SVG}})

IMPLEMENT_SETTING_ENUM(ORCCompression, ErrorCodes::BAD_ARGUMENTS,
    {{"none", FormatSettings::ORCCompression::NONE},
     {"snappy", FormatSettings::ORCCompression::SNAPPY},
     {"zstd", FormatSettings::ORCCompression::ZSTD},
     {"zlib", FormatSettings::ORCCompression::ZLIB},
     {"lz4", FormatSettings::ORCCompression::LZ4}})

IMPLEMENT_SETTING_ENUM(VortexCompression, ErrorCodes::BAD_ARGUMENTS,
    {{"default", FormatSettings::VortexCompression::DEFAULT},
     {"compact", FormatSettings::VortexCompression::COMPACT}})

IMPLEMENT_SETTING_ENUM(ObjectStorageQueueMode, ErrorCodes::BAD_ARGUMENTS,
                       {{"ordered", ObjectStorageQueueMode::ORDERED},
                        {"unordered", ObjectStorageQueueMode::UNORDERED},
                        {"exclusive", ObjectStorageQueueMode::EXCLUSIVE}})

IMPLEMENT_SETTING_ENUM(ObjectStorageQueueAction, ErrorCodes::BAD_ARGUMENTS,
                       {{"keep", ObjectStorageQueueAction::KEEP},
                        {"delete", ObjectStorageQueueAction::DELETE},
                        {"move", ObjectStorageQueueAction::MOVE},
                        {"tag", ObjectStorageQueueAction::TAG}})

IMPLEMENT_SETTING_ENUM(ObjectStorageQueuePartitioningMode, ErrorCodes::BAD_ARGUMENTS,
    {{"none", ObjectStorageQueuePartitioningMode::NONE},
     {"NONE", ObjectStorageQueuePartitioningMode::NONE},
     {"hive", ObjectStorageQueuePartitioningMode::HIVE},
     {"HIVE", ObjectStorageQueuePartitioningMode::HIVE},
     {"regex", ObjectStorageQueuePartitioningMode::REGEX},
     {"REGEX", ObjectStorageQueuePartitioningMode::REGEX}})

IMPLEMENT_SETTING_ENUM(ObjectStorageQueueBucketingMode, ErrorCodes::BAD_ARGUMENTS,
    {{"path", ObjectStorageQueueBucketingMode::PATH},
     {"PATH", ObjectStorageQueueBucketingMode::PATH},
     {"partition", ObjectStorageQueueBucketingMode::PARTITION},
     {"PARTITION", ObjectStorageQueueBucketingMode::PARTITION}})

IMPLEMENT_SETTING_ENUM(QueryRunnerMode, ErrorCodes::BAD_ARGUMENTS,
    {{"synchronous", QueryRunnerMode::SYNCHRONOUS},
     {"asynchronous", QueryRunnerMode::ASYNCHRONOUS}})

IMPLEMENT_SETTING_ENUM(ExternalCommandStderrReaction, ErrorCodes::BAD_ARGUMENTS,
    {{"none", ExternalCommandStderrReaction::NONE},
     {"log", ExternalCommandStderrReaction::LOG},
     {"log_first", ExternalCommandStderrReaction::LOG_FIRST},
     {"log_last", ExternalCommandStderrReaction::LOG_LAST},
     {"throw", ExternalCommandStderrReaction::THROW}})

IMPLEMENT_SETTING_ENUM(SchemaInferenceMode, ErrorCodes::BAD_ARGUMENTS,
    {{"default", SchemaInferenceMode::DEFAULT},
     {"union", SchemaInferenceMode::UNION}})

IMPLEMENT_SETTING_ENUM(DateTimeOverflowBehavior, ErrorCodes::BAD_ARGUMENTS,
    {{"throw", FormatSettings::DateTimeOverflowBehavior::Throw},
     {"ignore", FormatSettings::DateTimeOverflowBehavior::Ignore},
     {"saturate", FormatSettings::DateTimeOverflowBehavior::Saturate}})

IMPLEMENT_SETTING_ENUM(InputFormatColumnMatchingCaseSensitivity, ErrorCodes::BAD_ARGUMENTS,
    {{"auto", FormatSettings::InputFormatColumnMatchingCaseSensitivity::AUTO},
     {"ignore_case", FormatSettings::InputFormatColumnMatchingCaseSensitivity::IGNORE_CASE},
     {"match_case", FormatSettings::InputFormatColumnMatchingCaseSensitivity::MATCH_CASE}})

IMPLEMENT_SETTING_ENUM(SQLSecurityType, ErrorCodes::BAD_ARGUMENTS,
    {{"DEFINER", SQLSecurityType::DEFINER},
     {"INVOKER", SQLSecurityType::INVOKER},
     {"NONE", SQLSecurityType::NONE}})

IMPLEMENT_SETTING_ENUM(SQLSecurityViewIsolation, ErrorCodes::BAD_ARGUMENTS,
    {{"opaque", SQLSecurityViewIsolation::OPAQUE},
     {"key_lookup", SQLSecurityViewIsolation::KEY_LOOKUP},
     {"transparent", SQLSecurityViewIsolation::UNSEALED}})

IMPLEMENT_SETTING_ENUM(
    GroupArrayActionWhenLimitReached,
    ErrorCodes::BAD_ARGUMENTS,
    {{"throw", GroupArrayActionWhenLimitReached::THROW}, {"discard", GroupArrayActionWhenLimitReached::DISCARD}})

IMPLEMENT_SETTING_ENUM(
    AsynchronousMetricsKeyValuesMode,
    ErrorCodes::BAD_ARGUMENTS,
    {{"key_values", AsynchronousMetricsKeyValuesMode::KeyValues},
     {"legacy_names", AsynchronousMetricsKeyValuesMode::LegacyNames},
     {"both", AsynchronousMetricsKeyValuesMode::Both}})

IMPLEMENT_SETTING_ENUM(
    SeccompMode,
    ErrorCodes::BAD_ARGUMENTS,
    {{"disabled", SeccompMode::Disabled},
     {"log", SeccompMode::Log},
     {"errno", SeccompMode::Errno},
     {"trap", SeccompMode::Trap},
     {"kill", SeccompMode::Kill}})

IMPLEMENT_SETTING_ENUM(
    FilesystemIsolationMode,
    ErrorCodes::BAD_ARGUMENTS,
    {{"disabled", FilesystemIsolationMode::Disabled},
     {"best_effort", FilesystemIsolationMode::BestEffort},
     {"enforce", FilesystemIsolationMode::Enforce}})

IMPLEMENT_SETTING_ENUM(
    IdentifierQuotingStyle,
    ErrorCodes::BAD_ARGUMENTS,
    {{"Backticks", IdentifierQuotingStyle::Backticks},
     {"DoubleQuotes", IdentifierQuotingStyle::DoubleQuotes},
     {"BackticksMySQL", IdentifierQuotingStyle::BackticksMySQL}})

IMPLEMENT_SETTING_ENUM(
    IdentifierQuotingRule,
    ErrorCodes::BAD_ARGUMENTS,
    {{"user_display", IdentifierQuotingRule::UserDisplay},
     {"when_necessary", IdentifierQuotingRule::WhenNecessary},
     {"always", IdentifierQuotingRule::Always}})

IMPLEMENT_SETTING_ENUM(
    MergeSelectorAlgorithm,
    ErrorCodes::BAD_ARGUMENTS,
    {{"Simple", MergeSelectorAlgorithm::SIMPLE},
     {"StochasticSimple", MergeSelectorAlgorithm::STOCHASTIC_SIMPLE},
     {"Trivial", MergeSelectorAlgorithm::TRIVIAL},
     {"Manual", MergeSelectorAlgorithm::MANUAL}})

IMPLEMENT_SETTING_ENUM(
    DatabaseDataLakeCatalogType,
    ErrorCodes::BAD_ARGUMENTS,
    /// `none` is the default of `catalog_type` / `storage_catalog_type`. It needs a name of its own:
    /// without one, rendering a setting that still holds the default throws
    /// `Unexpected value of DatabaseDataLakeCatalogType:0`. `system.engine_settings` renders every setting
    /// of the data lake engines, even the deprecated `storage_catalog_type` that it then leaves out.
    {{"none", DatabaseDataLakeCatalogType::NONE},
     {"rest", DatabaseDataLakeCatalogType::ICEBERG_REST},
     {"unity", DatabaseDataLakeCatalogType::UNITY},
     {"glue", DatabaseDataLakeCatalogType::GLUE},
     {"hive", DatabaseDataLakeCatalogType::ICEBERG_HIVE},
     {"onelake", DatabaseDataLakeCatalogType::ICEBERG_ONELAKE},
     {"biglake", DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE},
     {"paimon_rest", DatabaseDataLakeCatalogType::PAIMON_REST},
     {"horizon", DatabaseDataLakeCatalogType::ICEBERG_HORIZON},
     {"s3tables", DatabaseDataLakeCatalogType::S3_TABLES},
     {"delta_sharing", DatabaseDataLakeCatalogType::ICEBERG_DELTA_SHARING},
     {"clickhouse", DatabaseDataLakeCatalogType::ICEBERG_CLICKHOUSE}})

IMPLEMENT_SETTING_ENUM(
    DatabaseDataLakeSnapshotLoadingMode,
    ErrorCodes::BAD_ARGUMENTS,
    {{"auto", DatabaseDataLakeSnapshotLoadingMode::AUTO},
     {"all", DatabaseDataLakeSnapshotLoadingMode::ALL},
     {"refs", DatabaseDataLakeSnapshotLoadingMode::REFS}})

IMPLEMENT_SETTING_ENUM(
    FileCachePolicy,
    ErrorCodes::BAD_ARGUMENTS,
    {{"lru", FileCachePolicy::LRU},
     {"LRU", FileCachePolicy::LRU},
     {"slru", FileCachePolicy::SLRU},
     {"SLRU", FileCachePolicy::SLRU},
     {"lru_overcommit", FileCachePolicy::LRU_OVERCOMMIT},
     {"LRU_OVERCOMMIT", FileCachePolicy::LRU_OVERCOMMIT},
     {"slru_overcommit", FileCachePolicy::SLRU_OVERCOMMIT},
     {"SLRU_OVERCOMMIT", FileCachePolicy::SLRU_OVERCOMMIT}})

IMPLEMENT_SETTING_ENUM(
    VectorSearchFilterStrategy,
    ErrorCodes::BAD_ARGUMENTS,
    {{"auto", VectorSearchFilterStrategy::AUTO},
     {"prefilter", VectorSearchFilterStrategy::PREFILTER},
     {"postfilter", VectorSearchFilterStrategy::POSTFILTER}})

IMPLEMENT_SETTING_ENUM(
    GeoToH3ArgumentOrder,
    ErrorCodes::BAD_ARGUMENTS,
    {{"lat_lon", GeoToH3ArgumentOrder::LAT_LON},
     {"lon_lat", GeoToH3ArgumentOrder::LON_LAT}})

IMPLEMENT_SETTING_ENUM(
    SkipUnavailableShardsMode,
    ErrorCodes::BAD_ARGUMENTS,
    {{"unavailable", SkipUnavailableShardsMode::UNAVAILABLE},
     {"unavailable_or_table_missing", SkipUnavailableShardsMode::UNAVAILABLE_OR_TABLE_MISSING},
     {"unavailable_or_exception_before_processing", SkipUnavailableShardsMode::UNAVAILABLE_OR_EXCEPTION_BEFORE_PROCESSING}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeSerializationInfoVersion,
    ErrorCodes::BAD_ARGUMENTS,
    {{"basic", MergeTreeSerializationInfoVersion::BASIC},
     {"with_types", MergeTreeSerializationInfoVersion::WITH_TYPES},
     {"with_missing_columns", MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeStringSerializationVersion,
    ErrorCodes::BAD_ARGUMENTS,
    {{"single_stream", MergeTreeStringSerializationVersion::SINGLE_STREAM},
     {"with_size_stream", MergeTreeStringSerializationVersion::WITH_SIZE_STREAM}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeNullableSerializationVersion,
    ErrorCodes::BAD_ARGUMENTS,
    {{"basic", MergeTreeNullableSerializationVersion::BASIC},
     {"allow_sparse", MergeTreeNullableSerializationVersion::ALLOW_SPARSE},
     {"compact_null_map", MergeTreeNullableSerializationVersion::COMPACT_NULL_MAP}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeObjectSerializationVersion,
    ErrorCodes::BAD_ARGUMENTS,
    {{"v1", MergeTreeObjectSerializationVersion::V1},
     {"v2", MergeTreeObjectSerializationVersion::V2},
     {"v3", MergeTreeObjectSerializationVersion::V3}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeMapSerializationVersion,
    ErrorCodes::BAD_ARGUMENTS,
    {{"basic", MergeTreeMapSerializationVersion::BASIC},
     {"with_buckets", MergeTreeMapSerializationVersion::WITH_BUCKETS}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeMapBucketsStrategy,
    ErrorCodes::BAD_ARGUMENTS,
    {{"constant", MergeTreeMapBucketsStrategy::CONSTANT},
     {"sqrt", MergeTreeMapBucketsStrategy::SQRT},
     {"linear", MergeTreeMapBucketsStrategy::LINEAR}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeObjectSharedDataSerializationVersion,
    ErrorCodes::BAD_ARGUMENTS,
    {{"map", MergeTreeObjectSharedDataSerializationVersion::MAP},
     {"map_with_buckets", MergeTreeObjectSharedDataSerializationVersion::MAP_WITH_BUCKETS},
     {"advanced", MergeTreeObjectSharedDataSerializationVersion::ADVANCED},
     {"advanced_chunked", MergeTreeObjectSharedDataSerializationVersion::ADVANCED_CHUNKED}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeDynamicSerializationVersion,
    ErrorCodes::BAD_ARGUMENTS,
    {{"v1", MergeTreeDynamicSerializationVersion::V1},
     {"v2", MergeTreeDynamicSerializationVersion::V2},
     {"v3", MergeTreeDynamicSerializationVersion::V3}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeObjectTypedSharedDataSerializationVersion,
    ErrorCodes::BAD_ARGUMENTS,
    {{"v1", MergeTreeObjectTypedSharedDataSerializationVersion::V1},
     {"v2", MergeTreeObjectTypedSharedDataSerializationVersion::V2}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeSerializationSpillErrorMode,
    ErrorCodes::BAD_ARGUMENTS,
    {{"throw", MergeTreeSerializationSpillErrorMode::THROW},
     {"skip", MergeTreeSerializationSpillErrorMode::SKIP}})

IMPLEMENT_SETTING_ENUM(
    MergeTreePatchPartsVersion,
    ErrorCodes::BAD_ARGUMENTS,
    {{"v1", MergeTreePatchPartsVersion::V1},
     {"v2", MergeTreePatchPartsVersion::V2}})

IMPLEMENT_SETTING_ENUM(
    SearchOrphanedPartsDisks,
    ErrorCodes::BAD_ARGUMENTS,
    {{"any", SearchOrphanedPartsDisks::ANY},
     {"local", SearchOrphanedPartsDisks::LOCAL},
     {"none", SearchOrphanedPartsDisks::NONE}})

IMPLEMENT_SETTING_ENUM(
    TextIndexPostingListCodec,
    ErrorCodes::BAD_ARGUMENTS,
    {{"none", TextIndexPostingListCodec::None},
     {"bitpacking", TextIndexPostingListCodec::Bitpacking},
     {"pfor", TextIndexPostingListCodec::PFor}})

IMPLEMENT_SETTING_ENUM(
    MergeTreeTextIndexSerializationVersion,
    ErrorCodes::BAD_ARGUMENTS,
    {{"v0_initial", MergeTreeTextIndexSerializationVersion::V0_Initial},
     {"v1_with_codec", MergeTreeTextIndexSerializationVersion::V1_WithCodec},
     {"v2_with_positions", MergeTreeTextIndexSerializationVersion::V2_WithPositions},
     {"v3_with_scoring", MergeTreeTextIndexSerializationVersion::V3_WithScoring}})

IMPLEMENT_SETTING_ENUM(
    MergeTreePartMinMaxIndexColumns,
    ErrorCodes::BAD_ARGUMENTS,
    {{"partition_key_only", MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY},
     {"with_block_number_offset", MergeTreePartMinMaxIndexColumns::WITH_BLOCK_NUMBER_OFFSET}})

IMPLEMENT_SETTING_ENUM(
    MergeCoordinatorDistributionAlgorithm,
    ErrorCodes::BAD_ARGUMENTS,
    {{"water_filling", MergeCoordinatorDistributionAlgorithm::WATER_FILLING},
     {"sainte_lague", MergeCoordinatorDistributionAlgorithm::SAINTE_LAGUE}})

IMPLEMENT_SETTING_ENUM(
    DecorrelationJoinKind,
    ErrorCodes::BAD_ARGUMENTS,
    {{"left", DecorrelationJoinKind::LEFT},
     {"right", DecorrelationJoinKind::RIGHT}})

IMPLEMENT_SETTING_ENUM(
    IcebergMetadataLogLevel,
    ErrorCodes::BAD_ARGUMENTS,
    {{"none", IcebergMetadataLogLevel::None},
     {"metadata", IcebergMetadataLogLevel::Metadata},
     {"manifest_list_metadata", IcebergMetadataLogLevel::ManifestListMetadata},
     {"manifest_list_entry", IcebergMetadataLogLevel::ManifestListEntry},
     {"manifest_file_metadata", IcebergMetadataLogLevel::ManifestFileMetadata},
     {"manifest_file_entry", IcebergMetadataLogLevel::ManifestFileEntry}})

IMPLEMENT_SETTING_ENUM(
    ObjectStorageGranularityLevel,
    ErrorCodes::BAD_ARGUMENTS,
    {{"file", ObjectStorageGranularityLevel::FILE},
    {"bucket", ObjectStorageGranularityLevel::BUCKET}})

IMPLEMENT_SETTING_ENUM(ArrowFlightDescriptorType, ErrorCodes::BAD_ARGUMENTS,
    {{"path", ArrowFlightDescriptorType::Path},
     {"command", ArrowFlightDescriptorType::Command}})

IMPLEMENT_SETTING_ENUM(DeduplicateInsertSelectMode, ErrorCodes::BAD_ARGUMENTS,
    {{"enable_when_possible", DeduplicateInsertSelectMode::ENABLE_WHEN_POSSIBLE},
     {"force_enable", DeduplicateInsertSelectMode::FORCE_ENABLE},
     {"disable", DeduplicateInsertSelectMode::DISABLE},
     {"enable_even_for_bad_queries", DeduplicateInsertSelectMode::ENABLE_EVEN_FOR_BAD_QUERIES}})

IMPLEMENT_SETTING_ENUM(DeduplicateInsertMode, ErrorCodes::BAD_ARGUMENTS,
    {{"backward_compatible_choice", DeduplicateInsertMode::BACKWARD_COMPATIBLE_CHOICE},
     {"enable", DeduplicateInsertMode::ENABLE},
     {"disable", DeduplicateInsertMode::DISABLE}})

IMPLEMENT_SETTING_ENUM(JemallocProfileFormat, ErrorCodes::BAD_ARGUMENTS,
    {{"raw", JemallocProfileFormat::Raw},
     {"symbolized", JemallocProfileFormat::Symbolized},
     {"collapsed", JemallocProfileFormat::Collapsed}})

IMPLEMENT_SETTING_ENUM(S3UriStyle, ErrorCodes::BAD_ARGUMENTS,
    {{"auto", S3UriStyle::AUTO},
     {"path", S3UriStyle::PATH},
     {"virtual_hosted", S3UriStyle::VIRTUAL_HOSTED}})

IMPLEMENT_SETTING_ENUM(S3RequestPayer, ErrorCodes::BAD_ARGUMENTS,
    {{"none", S3RequestPayer::NONE},
     {"requester", S3RequestPayer::REQUESTER}})

IMPLEMENT_SETTING_ENUM(ExplainQueryPlanDefault, ErrorCodes::BAD_ARGUMENTS,
    {{"legacy", ExplainQueryPlanDefault::LEGACY},
     {"pretty", ExplainQueryPlanDefault::PRETTY}})

IMPLEMENT_SETTING_ENUM(
    FileLikeEngineDefaultPartitionStrategy,
    ErrorCodes::BAD_ARGUMENTS,
    {{"wildcard", FileLikeEngineDefaultPartitionStrategy::WILDCARD},
     {"hive", FileLikeEngineDefaultPartitionStrategy::HIVE}})

IMPLEMENT_SETTING_AUTO_ENUM(FramingOutputFormat, ErrorCodes::UNKNOWN_FORMAT)
}

#include <Common/QueryFuzzer.h>

#include "config.h"

#include <Core/UUID.h>
#include <Common/DateLUT.h>

#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/CurrentMetrics.h>
#include <Common/likePatternToRegexp.h>
#include <Common/re2.h>

#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromOStream.h>
#include <IO/WriteHelpers.h>

#include <Access/Common/SQLSecurityDefs.h>
#include <Parsers/ASTAlterNamedCollectionQuery.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTCheckDatabaseQuery.h>
#include <Parsers/ASTCheckQuery.h>
#include <Parsers/ASTCodecDeclaration.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTCopyQuery.h>
#include <Parsers/ASTCreateFunctionWithDriverQuery.h>
#include <Parsers/ASTCreateHandlerQuery.h>
#include <Parsers/ASTCreateIndexQuery.h>
#include <Parsers/ASTCreateNamedCollectionQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCreateResourceQuery.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/ASTCreateWorkloadQuery.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTDeleteQuery.h>
#include <Parsers/ASTDictionary.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTDropFunctionQuery.h>
#include <Parsers/ASTDropIndexQuery.h>
#include <Parsers/ASTDropNamedCollectionQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTDropResourceQuery.h>
#include <Parsers/ASTDropWorkloadQuery.h>
#include <Parsers/ASTEnumDataType.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/WhatIf/ASTHypotheticalObjectQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTInterpolateElement.h>
#include <Parsers/ASTKillQueryQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTNameTypePair.h>
#include <Parsers/ASTOptimizeQuery.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTPartition.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTProjectionSelectQuery.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTQueryWithTableAndOutput.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTSampleRatio.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTShowColumnsQuery.h>
#include <Parsers/ASTShowFunctionsQuery.h>
#include <Parsers/ASTShowIndexesQuery.h>
#include <Parsers/ASTShowTablesQuery.h>
#include <Parsers/ASTSnapshotQuery.h>
#include <Parsers/ASTStatisticsDeclaration.h>
#include <Parsers/ASTStreamSettings.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTSystemQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTTimeInterval.h>
#include <Parsers/ASTTransactionControl.h>
#include <Parsers/ASTTupleDataType.h>
#include <Parsers/ASTUndropQuery.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Parsers/ASTUseQuery.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/Access/ASTCreateMaskingPolicyQuery.h>
#include <Parsers/Access/ASTCreateQuotaQuery.h>
#include <Parsers/Access/ASTCreateRoleQuery.h>
#include <Parsers/Access/ASTCreateRowPolicyQuery.h>
#include <Parsers/Access/ASTCreateSettingsProfileQuery.h>
#include <Parsers/Access/ASTCreateUserQuery.h>
#include <Parsers/Access/ASTDropAccessEntityQuery.h>
#include <Parsers/Access/ASTExecuteAsQuery.h>
#include <Parsers/Access/ASTGrantQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/Access/ASTSetRoleQuery.h>
#include <Parsers/Access/ASTSettingsProfileElement.h>
#include <Parsers/ParserAlterQuery.h>
#include <Parsers/ParserCheckQuery.h>
#include <Parsers/ParserCreateIndexQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserDataType.h>
#include <Parsers/ParserDeleteQuery.h>
#include <Parsers/ParserDropIndexQuery.h>
#include <Parsers/ParserOptimizeQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/ParserSystemQuery.h>
#include <Parsers/ParserUpdateQuery.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/SyncReplicaMode.h>
#include <Parsers/TablePropertiesQueriesASTs.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <pcg_random.hpp>
#include <Poco/String.h>
#include <Common/SettingsChanges.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Common/DateLUTImpl.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>

#if USE_BUZZHOUSE
#include <Client/BuzzHouse/Generator/RandomGenerator.h>
namespace BuzzHouse
{
extern std::unordered_map<String, CHSetting> performanceSettings;
}
#endif

namespace CurrentMetrics
{
extern const Metric ASTFuzzerAccumulatedFragments;
}

namespace DB
{

namespace ErrorCodes
{
extern const int TOO_DEEP_RECURSION;
}

const Strings & aggregateCombinatorSuffixes()
{
    static const Strings suffixes = {
        "If", "Array", "Map", "ForEach", "Distinct", "OrDefault", "OrFill",
        "OrNull", "Resample", "ArgMin", "ArgMax", "MergeState", "State", "Merge",
        "SimpleState", "Tuple", "RespectNulls", "IgnoreNulls", "Null",
    };
    return suffixes;
}

namespace
{

/// How many entries each of the fuzzer's collected-parts maps may hold before a random one is evicted.
constexpr size_t AST_FUZZER_PART_TYPE_CAP = 1000;

/// The fuzzer rewrites in place a tree that it owns as a whole: `fuzzMain` gets a clone of a query, or a query that
/// was just parsed. The nodes of this tree are modified without copy-on-write (see `IAST::assumeMutableRef`):
/// the fuzzer remembers every visited node by its address and holds a reference to it (`debug_visited_nodes`),
/// so a copy-on-write would take every such node for a shared one and replace it by a copy.
/// This gives a node of the tree being fuzzed for modification, or nullptr. It is not for the fragments kept in
/// the pools (`column_like`, `table_like`), which are shared between the queries.
template <typename T>
T * mutableNode(const T * node)
{
    return node ? static_cast<T *>(&node->assumeMutableRef()) : nullptr;
}

template <typename T>
T * mutableNode(const boost::intrusive_ptr<const T> & node)
{
    return mutableNode(node.get());
}

/// Named clusters defined in the standard stateless-test server config. Used to fuzz the
/// connection argument of cluster()/clusterAllReplicas(), the Distributed engine, and
/// self-referential remote/cluster wrapping. Includes multi-shard, replica and deliberately
/// unavailable/misconfigured topologies to exercise failover and skip-unavailable-shard paths.
const std::unordered_set<String> & distributedClusterNames()
{
    static const std::unordered_set<String> distributed_cluster_names = {
        "test_shard_localhost",
        "test_cluster_two_shards",
        "test_cluster_two_shards_localhost",
        "test_cluster_two_shards_internal_replication",
        "test_cluster_one_shard_two_replicas",
        "test_cluster_one_shard_three_replicas_localhost",
        "test_cluster_two_shard_three_replicas_localhost",
        "test_cluster_five_shards_localhost",
        "parallel_replicas",
        "test_unavailable_shard",
        "test_cluster_1_shard_3_replicas_1_unavailable",
        "test_cluster_multiple_nodes_all_unavailable",
        "test_cluster_with_incorrect_pw",
        "default",
    };
    return distributed_cluster_names;
}

/// Non-cryptographic hash functions (→ integer), shared with the swapFuncs group below. Used to fuzz
/// Distributed sharding-key expressions. All accept an integer argument except the CRC* family, which
/// take a String.
const std::unordered_set<String> & noncryptoHashFunctions()
{
    static const std::unordered_set<String> noncrypto_hash_functions = {
        "cityHash64", "CRC32",       "CRC32IEEE",      "CRC64ECMA",      "farmHash64",     "halfMD5",           "intHash32",
        "intHash64",  "metroHash64", "murmurHash2_32", "murmurHash2_64", "murmurHash3_32", "murmurHash3_64",    "sipHash64",
        "wyHash64",   "xxHash32",    "xxHash64",       "xxHash64Spark",  "xxh3",           "farmFingerprint64", "gccMurmurHash",
    };
    return noncrypto_hash_functions;
}

/// Column-name-like globs, shared with the `LIKE` clause of SHOW/TRUNCATE. The escaped and
/// re2-metacharacter entries reach the quoting and escape branches of `likePatternToRegexp`; a
/// trailing backslash is absent because it throws there instead of reaching the server.
const Strings & likePatterns()
{
    static const Strings like_patterns
        = {"%", "c%", "%a%", "_", "col%", "%1", "a_c", "%_%", "ID%", "a.c%", "%(c)%", "%[c]%",
           "%c+%", "^c$", "{c}%", "\\%c", "c\\_", "%\\\\%", "\\d%"};
    return like_patterns;
}

/// Configures a regexp column matcher with a random column-name-like glob pattern, storing the
/// regexp the parser would produce (ILIKE/case-insensitive prepends `(?i)`). With `as_like` it
/// renders as `* LIKE/ILIKE '<glob>'`; otherwise as the plain `COLUMNS('<regexp>')` form. Shared
/// by matcher generation and the fuzz() mutation path. Exercises the syntax added in
/// https://github.com/ClickHouse/ClickHouse/pull/104569.
template <typename Matcher, typename Rng>
void setAsteriskLikeMatcher(Matcher & matcher, Rng & rng, bool as_like = true)
{
    /// `COLUMNS('re')` takes a real regexp, so that form also gets constructs no glob can express.
    /// Nothing turns `format_as_asterisk_like` back on, so the glob can stay empty.
    static const Strings matcher_regexps
        = {"^c", "c$", "c0|c1", "^(c|col)[0-9]*$", "[[:digit:]]", "(?i)^C", "(?s).", "^$", "\\bc"};

    if (!as_like && rng() % 2 == 0)
    {
        matcher.setPattern(matcher_regexps[rng() % matcher_regexps.size()]);
        matcher.format_as_asterisk_like = false;
        matcher.asterisk_like_case_insensitive = false;
        matcher.asterisk_like_pattern.clear();
        return;
    }

    const String & pattern = likePatterns()[rng() % likePatterns().size()];
    const bool case_insensitive = rng() % 2 == 0;

    matcher.setPattern(case_insensitive ? "(?i)" + likePatternToRegexp(pattern) : likePatternToRegexp(pattern));
    matcher.format_as_asterisk_like = as_like;
    matcher.asterisk_like_case_insensitive = case_insensitive;
    matcher.asterisk_like_pattern = pattern;
}

}

/// The CI Azurite, with its well-known development account
static const String azurite_connection_string = "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
                                               "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
                                               "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;";
static const String azurite_container = "clickhouse-tests";

/// The formats that can be read and written, and need no schema file or template setting. With some aliases, like `JSONL`,
/// for the alias resolution of the format factory
static const Strings & insertFormats()
{
    static const Strings insert_formats = {
        "Arrow",
        "ArrowStream",
        "Avro",
        "AvroConfluent",
        "BSONEachRow",
        "Buffers",
        "CSV",
        "CSVWithNames",
        "CSVWithNamesAndTypes",
        "CustomSeparated",
        "CustomSeparatedWithNames",
        "CustomSeparatedWithNamesAndTypes",
        "GeoJSON",
        "HiveText",
        "JSON",
        "JSONColumns",
        "JSONColumnsWithMetadata",
        "JSONCompact",
        "JSONCompactColumns",
        "JSONCompactEachRow",
        "JSONCompactEachRowWithNames",
        "JSONCompactEachRowWithNamesAndTypes",
        "JSONCompactStringsEachRow",
        "JSONCompactStringsEachRowWithNames",
        "JSONCompactStringsEachRowWithNamesAndTypes",
        "JSONEachRow",
        "JSONL",
        "JSONLines",
        "JSONObjectEachRow",
        "JSONStringsEachRow",
        "LineAsString",
        "MsgPack",
        "Native",
        "NDJSON",
        "Npy",
        "ORC",
        "Parquet",
        "Puffin",
        "Raw",
        "RawBLOB",
        "RawWithNames",
        "RawWithNamesAndTypes",
        "RowBinary",
        "RowBinaryWithNames",
        "RowBinaryWithNamesAndTypes",
        "SQLite",
        "TabSeparated",
        "TabSeparatedRaw",
        "TabSeparatedRawWithNames",
        "TabSeparatedRawWithNamesAndTypes",
        "TabSeparatedWithNames",
        "TabSeparatedWithNamesAndTypes",
        "TSKV",
        "TSV",
        "TSVRaw",
        "TSVRawWithNames",
        "TSVRawWithNamesAndTypes",
        "TSVWithNames",
        "TSVWithNamesAndTypes",
        "Values",
        "Vortex",
        "XLSX",
    };
    return insert_formats;
}

static const Strings & compressionMethods()
{
    static const Strings compression_methods
        = {"auto", "br", "brotli", "bz2", "bzip2", "deflate", "gz", "gzip", "lz4", "lzma", "none", "snappy", "xz", "zst", "zstd"};
    return compression_methods;
}

/// The table functions reading other servers through a host descriptor
static const std::unordered_set<String> & remoteFuncs()
{
    static const std::unordered_set<String> remote_funcs = {"remote", "remoteSecure"};
    return remote_funcs;
}

/// The table functions reading a named cluster
static const std::unordered_set<String> & clusterNameFuncs()
{
    static const std::unordered_set<String> cluster_name_funcs = {"cluster", "clusterAllReplicas"};
    return cluster_name_funcs;
}

/// The database argument of a table function: `currentDatabase()` when the query names none
static ASTPtr makeDatabaseArgument(const String & database)
{
    if (database.empty())
        return makeASTFunction("currentDatabase");
    return make_intrusive<ASTLiteral>(database);
}

/// `expr ASC` or `expr DESC`, with the NULLs placement the parser gives by default
static ASTPtr makeOrderByElement(ASTPtr expr, const int direction = 1)
{
    auto elem = make_intrusive<ASTOrderByElement>();
    elem->children.push_back(std::move(expr));
    elem->direction = direction;
    elem->nulls_direction = direction;
    return elem;
}

/// Append `expr` to the `ORDER BY` of `select`, adding the clause when there is none
static void addOrderBy(ASTSelectQuery & select, ASTPtr expr, const int direction)
{
    auto elem = makeOrderByElement(std::move(expr), direction);
    if (ASTPtr order_by = select.orderBy())
    {
        order_by->assumeMutableRef().children.push_back(std::move(elem));
    }
    else
    {
        auto list = make_intrusive<ASTExpressionList>();
        list->children.push_back(std::move(elem));
        select.setExpression(ASTSelectQuery::Expression::ORDER_BY, std::move(list));
    }
}

/// The output formats: the ones above and the output-only ones
static const Strings & dataFormats()
{
    static const Strings data_formats = {
        "Arrow",
        "ArrowStream",
        "Avro",
        "AvroConfluent",
        "BSONEachRow",
        "Buffers",
        "CSV",
        "CSVWithNames",
        "CSVWithNamesAndTypes",
        "CustomSeparated",
        "CustomSeparatedWithNames",
        "CustomSeparatedWithNamesAndTypes",
        "GeoJSON",
        "Hash",
        "HiveText",
        "JSON",
        "JSONColumns",
        "JSONColumnsWithMetadata",
        "JSONCompact",
        "JSONCompactColumns",
        "JSONCompactEachRow",
        "JSONCompactEachRowWithNames",
        "JSONCompactEachRowWithNamesAndTypes",
        "JSONCompactEachRowWithProgress",
        "JSONCompactStrings",
        "JSONCompactStringsEachRow",
        "JSONCompactStringsEachRowWithNames",
        "JSONCompactStringsEachRowWithNamesAndTypes",
        "JSONCompactStringsEachRowWithProgress",
        "JSONEachRow",
        "JSONEachRowWithProgress",
        "JSONL",
        "JSONLines",
        "JSONObjectEachRow",
        "JSONStrings",
        "JSONStringsEachRow",
        "JSONStringsEachRowWithProgress",
        "LineAsString",
        "LineAsStringWithNames",
        "LineAsStringWithNamesAndTypes",
        "LaTeX",
        "Markdown",
        "MD",
        "MsgPack",
        "MySQLWire",
        "Native",
        "NDJSON",
        "Npy",
        "Null",
        "ODBCDriver2",
        "ORC",
        "Parquet",
        "PNG",
        "PostgreSQLWire",
        "Pretty",
        "PrettyCompact",
        "PrettyCompactMonoBlock",
        "PrettyCompactNoEscapes",
        "PrettyCompactNoEscapesMonoBlock",
        "PrettyJSONEachRow",
        "PrettyJSONLines",
        "PrettyMonoBlock",
        "PrettyNDJSON",
        "PrettyNoEscapes",
        "PrettyNoEscapesMonoBlock",
        "PrettySpace",
        "PrettySpaceMonoBlock",
        "PrettySpaceNoEscapes",
        "PrettySpaceNoEscapesMonoBlock",
        "Prometheus",
        "Puffin",
        "Raw",
        "RawBLOB",
        "RawWithNames",
        "RawWithNamesAndTypes",
        "RowBinary",
        "RowBinaryWithNames",
        "RowBinaryWithNamesAndTypes",
        "SQLInsert",
        "SQLite",
        "TabSeparated",
        "TabSeparatedRaw",
        "TabSeparatedRawWithNames",
        "TabSeparatedRawWithNamesAndTypes",
        "TabSeparatedWithNames",
        "TabSeparatedWithNamesAndTypes",
        "TSKV",
        "TSV",
        "TSVRaw",
        "TSVRawWithNames",
        "TSVRawWithNamesAndTypes",
        "TSVWithNames",
        "TSVWithNamesAndTypes",
        "Values",
        "Vertical",
        "Vortex",
        "XLSX",
        "XML",
    };
    return data_formats;
}

/// The input-only formats, for the format arguments of a read
static const Strings & inputOnlyFormats()
{
    static const Strings input_only_formats = {
        "CustomSeparatedIgnoreSpaces",
        "CustomSeparatedIgnoreSpacesWithNames",
        "CustomSeparatedIgnoreSpacesWithNamesAndTypes",
        "DWARF",
        "Form",
        "Freeform",
        "JSONAsObject",
        "JSONAsString",
        "MCAPMetadata",
        "MySQLDump",
        "One",
        "ParquetMetadata",
        "PuffinMetadata",
        "Regexp",
        "RowBinaryWithDefaults",
        "RowBinaryWithNamesAndTypesAndDefaults",
    };
    return input_only_formats;
}

template <typename T>
static String decimalFieldToString(const Field & f)
{
    const auto & d = f.safeGet<DecimalField<T>>();
    WriteBufferFromOwnString wb;
    writeText(d.getValue(), d.getScale(), wb);
    return wb.str();
}

static String fieldToNumericString(const Field & f)
{
    switch (f.getType())
    {
        case Field::Types::Int64: return std::to_string(f.safeGet<Int64>());
        case Field::Types::UInt64: return std::to_string(f.safeGet<UInt64>());
        case Field::Types::Float64: {
            const double v = f.safeGet<Float64>();
            if (std::isnan(v))
                return "nan";
            if (std::isinf(v))
                return v > 0 ? "inf" : "-inf";
            return std::to_string(v);
        }
        case Field::Types::Int128: return toString(f.safeGet<Int128>());
        case Field::Types::UInt128: return toString(f.safeGet<UInt128>());
        case Field::Types::Int256: return toString(f.safeGet<Int256>());
        case Field::Types::UInt256: return toString(f.safeGet<UInt256>());
        case Field::Types::Int512: return toString(f.safeGet<Int512>());
        case Field::Types::UInt512: return toString(f.safeGet<UInt512>());
        case Field::Types::Decimal32: return decimalFieldToString<Decimal32>(f);
        case Field::Types::Decimal64: return decimalFieldToString<Decimal64>(f);
        case Field::Types::Decimal128: return decimalFieldToString<Decimal128>(f);
        case Field::Types::Decimal256: return decimalFieldToString<Decimal256>(f);
        case Field::Types::Decimal512: return decimalFieldToString<Decimal512>(f);
        case Field::Types::String: return f.safeGet<String>();
        default: return "0";
    }
}

void QueryFuzzer::getRandomSettings(SettingsChanges & settings_changes)
{
#if USE_BUZZHOUSE
    if (!BuzzHouse::performanceSettings.empty() && fuzz_rand() % 5 == 0)
    {
        const uint32_t nsettings
            = (fuzz_rand() % std::min(static_cast<uint32_t>(BuzzHouse::performanceSettings.size()), UINT32_C(20))) + UINT32_C(1);

        for (uint32_t i = 0; i < nsettings; i++)
        {
            const String & setting = pickRandomly(fuzz_rand, BuzzHouse::performanceSettings);
            String value = pickRandomly(fuzz_rand, BuzzHouse::performanceSettings.at(setting).oracle_values);

            value.erase(std::remove(value.begin(), value.end(), '\''), value.end());
            settings_changes.setSetting(setting, value);
        }
    }
#else
    UNUSED(settings_changes);
#endif
}

Field QueryFuzzer::getRandomMapEntry()
{
    Tuple entry;
    entry.push_back(getRandomField(fuzz_rand() % 11));
    entry.push_back(getRandomField(fuzz_rand() % 11));
    return entry;
}

Field QueryFuzzer::getRandomField(int type)
{
    static constexpr Int64 bad_int64_values[]
        = {-2,
           -1,
           0,
           1,
           2,
           3,
           7,
           10,
           100,
           255,
           256,
           257,
           /// Int8 and Int16 boundaries
           -129,
           -128,
           127,
           128,
           -32769,
           -32768,
           32767,
           32768,
           1023,
           1024,
           1025,
           65535,
           65536,
           65537,
           1024 * 1024 - 1,
           1024 * 1024,
           1024 * 1024 + 1,
           INT_MIN - 1ll,
           INT_MIN,
           INT_MIN + 1,
           INT_MAX - 1,
           INT_MAX,
           INT_MAX + 1ll,
           1ll << 30,
           (1ll << 30) + 1,
           UINT32_MAX - 1ll,
           UINT32_MAX,
           UINT32_MAX + 1ll,
           UINT32_MAX + 2ll,
           1ll << 40,
           1ll << 53,
           INT64_MIN,
           INT64_MIN + 1,
           INT64_MAX - 1,
           INT64_MAX};
    switch (type)
    {
        case 0: {
            return bad_int64_values[fuzz_rand() % std::size(bad_int64_values)];
        }
        case 1: {
            static constexpr double values[]
                = {std::numeric_limits<double>::quiet_NaN(),
                   std::numeric_limits<double>::infinity(),
                   -std::numeric_limits<double>::infinity(),
                   std::numeric_limits<double>::max(),
                   -std::numeric_limits<double>::max(),
                   std::numeric_limits<double>::denorm_min(),
                   0.,
                   -0.,
                   0.0001,
                   0.5,
                   0.9999,
                   -1.,
                   1.,
                   1.0001,
                   2.,
                   10.0001,
                   100.0001,
                   1000.0001,
                   1e10,
                   1e20,
                   /// Around 2^53: the last consecutive integer representable in Float64
                   9007199254740991.,
                   9007199254740992.,
                   9007199254740994.,
                   static_cast<double>(FLT_MIN),
                   static_cast<double>(FLT_MIN) + static_cast<double>(FLT_EPSILON),
                   static_cast<double>(FLT_MAX),
                   static_cast<double>(FLT_MAX) + static_cast<double>(FLT_EPSILON),
                   std::numeric_limits<double>::min(),
                   static_cast<double>(std::numeric_limits<float>::denorm_min()),
                   /// 2^63, 2^64, -2^63 and the double below it: float to Int64/UInt64 conversions out of range are UB
                   9223372036854775808.,
                   18446744073709551616.,
                   -9223372036854775808.,
                   -9223372036854777856.};
            return values[fuzz_rand() % std::size(values)];
        }
        case 2: {
            const Int64 mantissa = bad_int64_values[fuzz_rand() % std::size(bad_int64_values)];
            /// Sometimes ±(10^P - 1) or ±10^P, the boundary the precision overflow checks compare with
            const bool at_precision = fuzz_rand() % 4 == 0;
            const bool past_precision = fuzz_rand() % 2 == 0;
            const bool negative = fuzz_rand() % 2 == 0;
            auto precision_boundary = [&](auto one, UInt32 precision)
            {
                decltype(one) res = one;
                for (UInt32 i = 0; i < precision; ++i)
                    res *= 10;
                if (!past_precision)
                    res -= one;
                return negative ? -res : res;
            };
            switch (fuzz_rand() % 5)
            {
                case 0: {
                    static constexpr UInt32 scales[] = {0, 1, 9};
                    return DecimalField<Decimal32>(
                        at_precision ? precision_boundary(Int32(1), 9) : static_cast<Int32>(mantissa),
                        scales[fuzz_rand() % std::size(scales)]);
                }
                case 1: {
                    static constexpr UInt32 scales[] = {0, 1, 2, 10, 18};
                    return DecimalField<Decimal64>(
                        at_precision ? precision_boundary(Int64(1), 18) : mantissa, scales[fuzz_rand() % std::size(scales)]);
                }
                case 2: {
                    static constexpr UInt32 scales[] = {0, 2, 19, 38};
                    /// Optionally push the mantissa beyond the Int64 range
                    const Int128 wide_mantissa = at_precision ? precision_boundary(Int128(1), 38)
                        : fuzz_rand() % 2 == 0                ? Int128(mantissa)
                                                              : Int128(mantissa) * 1000000000000000000LL;
                    return DecimalField<Decimal128>(wide_mantissa, scales[fuzz_rand() % std::size(scales)]);
                }
                case 3: {
                    static constexpr UInt32 scales[] = {0, 2, 39, 76};
                    const Int256 wide_mantissa = at_precision ? precision_boundary(Int256(1), 76)
                        : fuzz_rand() % 2 == 0                ? Int256(mantissa)
                                                              : Int256(mantissa) * Int256(1000000000000000000LL) * Int256(1000000000000000000LL);
                    return DecimalField<Decimal256>(wide_mantissa, scales[fuzz_rand() % std::size(scales)]);
                }
                default: {
                    static constexpr UInt32 scales[] = {0, 2, 77, 153};
                    Int512 wide_mantissa = at_precision ? precision_boundary(Int512(1), 153) : Int512(mantissa);
                    /// Optionally push the mantissa beyond the Int256 range
                    if (!at_precision && fuzz_rand() % 2 == 0)
                        for (size_t i = 0; i < 6; ++i)
                            wide_mantissa *= Int512(1000000000000000000LL);
                    return DecimalField<Decimal512>(wide_mantissa, scales[fuzz_rand() % std::size(scales)]);
                }
            }
        }
        case 3: {
            /// Date/Date32 boundary values as strings — stress date parsing and arithmetic.
            /// Date range is [1970-01-01, 2149-06-06], Date32 range is [1900-01-01, 2299-12-31].
            static constexpr const char * date_values[]
                = {"0000-01-01",
                   "1899-12-31",
                   "1900-01-01",
                   "1969-12-31",
                   "1970-01-01",
                   "2000-01-01",
                   "2020-02-29",
                   "2100-01-01",
                   "2149-06-06",
                   "2149-06-07",
                   "2100-02-29",
                   "2299-12-31",
                   "2300-01-01",
                   "9999-12-31",
                   "10000-01-01"};
            return String(date_values[fuzz_rand() % std::size(date_values)]);
        }
        case 4: {
            /// Time/Time64 boundary values — stress time parsing, midnight wrap-around, sub-second precision and overflow.
            /// The Time/Time64 range is [-999:59:59, 999:59:59]; values beyond it saturate in text round-trips.
            static constexpr const char * time_values[]
                = {"00:00:00",
                   "00:00:00.000000000",
                   "23:59:59",
                   "23:59:59.999999999",
                   "-999:59:59",
                   "-999:59:59.999999999",
                   "999:59:59",
                   "999:59:59.999999999",
                   "-1000:00:00",
                   "1000:00:00"};
            return String(time_values[fuzz_rand() % std::size(time_values)]);
        }
        case 5: {
            /// DateTime/DateTime64 boundary values as strings — stress timestamp parsing, overflow and sub-second precision.
            /// DateTime range is [1970-01-01 00:00:00, 2106-02-07 06:28:15]. DateTime64 spans up to
            /// [0001-01-01 00:00:00, 9999-12-31 23:59:59] at low scales, narrowing at higher scales
            /// (scale 9 tops out near 2262-04-11); the out-of-range values below intentionally stress overflow.
            /// The `0000` year is not redundant next to `0001`: every DateTime string parser reads
            /// it as the current year, so its value changes from one year to the next.
            static constexpr const char * datetime_values[]
                = {"0000-01-01 00:00:00",
                   "0001-01-01 00:00:00",
                   "0001-01-01 00:00:00.000000000",
                   "1677-09-21 00:00:00.000000000",
                   "1899-12-31 23:59:59",
                   "1900-01-01 00:00:00",
                   "1900-01-01 00:00:00.000000000",
                   "1970-01-01 00:00:00",
                   "1970-01-01 00:00:00.000000000",
                   "2000-01-01 00:00:00",
                   "2020-02-29 23:59:59",
                   "2020-02-29 23:59:59.999999999",
                   "2038-01-19 03:14:07",
                   "2038-01-19 03:14:08",
                   "2106-02-07 06:28:15",
                   "2106-02-07 06:28:16",
                   /// The DateTime64(9) range, and a leap second
                   "1677-09-21 00:12:43.145224192",
                   "2262-04-11 23:47:16.854775807",
                   "2262-04-11 23:47:16.854775808",
                   "2016-12-31 23:59:60",
                   "2299-12-31 23:59:59",
                   "2299-12-31 23:59:59.999999999",
                   "9999-12-31 23:59:59",
                   "9999-12-31 23:59:59.999999999"};
            return String(datetime_values[fuzz_rand() % std::size(datetime_values)]);
        }
        case 6: {
            /// UUID boundary values — stress UUID parsing and comparison
            static constexpr const char * uuid_values[]
                = {"00000000-0000-0000-0000-000000000000",
                   "ffffffff-ffff-ffff-ffff-ffffffffffff",
                   "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                   "6ba7b811-9dad-11d1-80b4-00c04fd430c8"};
            return String(uuid_values[fuzz_rand() % std::size(uuid_values)]);
        }
        case 7: {
            /// IPv4 boundary values — stress network address parsing and arithmetic
            static constexpr const char * ipv4_values[] = {"0.0.0.0", "127.0.0.1", "192.168.0.1", "255.255.255.255", "10.0.0.1", "256.0.0.0", "1.2.3"};
            return String(ipv4_values[fuzz_rand() % std::size(ipv4_values)]);
        }
        case 8: {
            /// IPv6 boundary values — stress network address parsing and comparison
            static constexpr const char * ipv6_values[]
                = {"::", "::1", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "2001:db8::1", "::ffff:192.168.0.1", "fe80::1"};
            return String(ipv6_values[fuzz_rand() % std::size(ipv6_values)]);
        }
        case 9: {
            /// JSON string literals — stress JSONExtract*, JSON_VALUE, simpleJSON* and the JSON column type
            static constexpr const char * json_values[]
                = {"{}",
                   "[]",
                   "null",
                   R"({"a":1})",
                   R"({"a":null,"b":true,"c":false})",
                   R"({"a":{"b":{"c":42}}})",
                   R"({"a":[1,2,3],"b":"str"})",
                   R"([1,"two",null,true,{}])"};
            return String(json_values[fuzz_rand() % std::size(json_values)]);
        }
        case 10: {
            /// Boundary values at the top of the UInt64 range and wide integer ones beyond the Int64/UInt64 range
            switch (fuzz_rand() % 14)
            {
                case 0: return Int128(std::numeric_limits<Int64>::min()) - 1;
                case 1: return UInt128(std::numeric_limits<UInt64>::max()) + 1;
                case 2: return std::numeric_limits<Int128>::min();
                case 3: return std::numeric_limits<Int128>::max();
                case 4: return std::numeric_limits<UInt128>::max();
                case 5: return std::numeric_limits<Int256>::min();
                case 6: return std::numeric_limits<Int256>::max();
                case 7: return std::numeric_limits<UInt256>::max();
                case 8: return std::numeric_limits<Int512>::min();
                case 9: return std::numeric_limits<Int512>::max();
                case 10: return std::numeric_limits<UInt512>::max();
                case 11: return UInt64(1) << 63;
                case 12: return std::numeric_limits<UInt64>::max() - 1;
                default: return std::numeric_limits<UInt64>::max();
            }
        }
        case 11: {
            /// Genuine Bool field (Field(bool) sets which = Types::Bool), not folded into an integer.
            return Field(fuzz_rand() % 2 == 0);
        }
        case 12: {
            /// Array of random scalars (elements kept scalar to bound nesting depth).
            Array arr;
            const size_t n = fuzz_rand() % 4;
            for (size_t i = 0; i < n; ++i)
                arr.push_back(getRandomField(fuzz_rand() % 11));
            return arr;
        }
        case 13: {
            /// Tuple of random scalars.
            Tuple tup;
            const size_t n = fuzz_rand() % 4 + 1;
            for (size_t i = 0; i < n; ++i)
                tup.push_back(getRandomField(fuzz_rand() % 11));
            return tup;
        }
        case 14: {
            /// Map as `(key, value)` tuples, like `ParserSetQuery` builds it. In an expression it formats as
            /// `[(k, v), ...]`, an `Array(Tuple(K, V))`: `ASTLiteral` has no map syntax.
            Map map;
            const size_t n = fuzz_rand() % 3;
            for (size_t i = 0; i < n; ++i)
                map.push_back(getRandomMapEntry());
            return map;
        }
        default: chassert(false); return Null{};
    }
}

Field QueryFuzzer::fuzzField(Field field)
{
    checkIterationLimit();

    const auto type = field.getType();

    int type_index = -1;

    if (type == Field::Types::Int64 || type == Field::Types::UInt64)
    {
        type_index = 0;
    }
    else if (type == Field::Types::Bool)
    {
        /// Keep Bool as Bool (getRandomField case 11) instead of folding it into an integer.
        type_index = 11;
    }
    else if (
        type == Field::Types::Int128 || type == Field::Types::UInt128 || type == Field::Types::Int256 || type == Field::Types::UInt256
        || type == Field::Types::Int512 || type == Field::Types::UInt512)
    {
        type_index = 10;
    }
    else if (type == Field::Types::Float64)
    {
        type_index = 1;
    }
    else if (
        type == Field::Types::Decimal32 || type == Field::Types::Decimal64 || type == Field::Types::Decimal128
        || type == Field::Types::Decimal256 || type == Field::Types::Decimal512)
    {
        type_index = 2;
    }
    else if (type == Field::Types::UUID)
    {
        type_index = 6;
    }
    else if (type == Field::Types::IPv4)
    {
        type_index = 7;
    }
    else if (type == Field::Types::IPv6)
    {
        type_index = 8;
    }

    if (fuzz_rand() % 20 == 0)
    {
        return Null{};
    }

    if (type_index >= 0)
    {
        if (fuzz_rand() % 20 == 0)
        {
            // Change type sometimes, but not often, because it mostly leads to
            // boring errors. The range spans 0..14, so a scalar can also be
            // promoted to Bool (11) or a container (Array 12 / Tuple 13 / Map 14).
            type_index = fuzz_rand() % 15;
        }
        return getRandomField(type_index);
    }

    if (type == Field::Types::String)
    {
        auto & str = field.safeGet<std::string>();
        const UInt64 action = fuzz_rand() % 17;
        switch (action)
        {
            case 0: str = ""; break;
            case 1: str = str + str; break;
            case 2: str = str + str + str + str; break;
            case 3: {
                /// Boundary typed strings (date, time, UUID, IP, JSON) — stress parsing paths
                const Field f = getRandomField(3 + fuzz_rand() % 7);
                if (f.getType() == Field::Types::String)
                    str = f.safeGet<String>();
            }
            break;
            case 4:
                if (!str.empty())
                {
                    str[fuzz_rand() % str.size()] = '\0';
                }
                break;
            case 5:
                /// Not UTF-8
                str = "\xF0\x28\x8C\xBC";
                break;
            case 6:
            case 7:
                /// For LIKE strings: flip the wildcards, and sometimes escape one or leave a
                /// trailing backslash, the one escape sequence a LIKE pattern rejects.
                if (str.size() < 128)
                {
                    String res;
                    for (char c : str)
                    {
                        if ((c == '_' || c == '%') && ((fuzz_rand() % 2) == 0))
                        {
                            c = (c == '_') ? '%' : '_';
                        }
                        if ((c == '_' || c == '%') && fuzz_rand() % 4 == 0)
                        {
                            res += '\\';
                        }
                        res += c;
                    }
                    if (fuzz_rand() % 8 == 0)
                    {
                        res += '\\';
                    }
                    str = std::move(res);
                }
                break;
            case 8:
                /// Null byte as full string — stresses functions that use strlen internally
                str = std::string("\0", 1);
                break;
            case 9: {
                /// SQL/regex metacharacters — stresses match(), extract(), LIKE, escaping
                static const Strings vals
                    = {"'", "\\'", "\\", "\"", ";--", "%", "_", "/**/", ".*", "[a-z]", "^$", "(?i)",
                       /// `SIMILAR TO` patterns
                       "(a|b)*", "%[^0-9]+_", "_{2,3}", "[[:alpha:]]%", "%(|x)?", "a{,", "[]%"};
                str = vals[fuzz_rand() % vals.size()];
                break;
            }
            case 10:
                /// Numeric strings — stresses implicit cast / toInt / toFloat paths
                str = fieldToNumericString(getRandomField(fuzz_rand() % 3));
                break;
            case 11: {
                /// Unicode edge cases — BOM, zero-width space, overlong encoding, surrogate half
                static const Strings vals = {
                    "\xEF\xBB\xBF", /// UTF-8 BOM
                    "\xE2\x80\x8B", /// zero-width space
                    "\xC0\xAF", /// overlong encoding of '/'
                    "\xED\xA0\x80", /// surrogate half (invalid UTF-8)
                };
                str = vals[fuzz_rand() % vals.size()];
                break;
            }
            case 12:
                /// Shuffle the bytes — mangles UTF-8 / keyword / date / JSON shape while keeping the byte histogram
                if (!str.empty())
                {
                    std::shuffle(str.begin(), str.end(), fuzz_rand);
                }
                break;
            default:
                /// Do nothing
                break;
        }
    }
    else if (type == Field::Types::Array)
    {
        auto & arr = field.safeGet<Array>();

        if (fuzz_rand() % 5 == 0 && !arr.empty())
        {
            const size_t pos = fuzz_rand() % arr.size();
            arr.erase(arr.begin() + pos);
            if (debug_stream)
                *debug_stream << "erased\n";
        }

        if (fuzz_rand() % 5 == 0)
        {
            if (!arr.empty())
            {
                const size_t pos = fuzz_rand() % arr.size();
                arr.insert(arr.begin() + pos, fuzzField(arr[pos]));
                if (debug_stream)
                    *debug_stream << fmt::format("inserted (pos {})\n", pos);
            }
            else
            {
                arr.insert(arr.begin(), fuzzField(getRandomField(fuzz_rand() % 11)));
                if (debug_stream)
                    *debug_stream << "inserted (0)\n";
            }
        }

        if (fuzz_rand() % 5 == 0 && arr.size() >= 2)
        {
            std::shuffle(arr.begin(), arr.end(), fuzz_rand);
            if (debug_stream)
                *debug_stream << "shuffled\n";
        }

        for (auto & element : arr)
        {
            element = fuzzField(element);
        }
    }
    else if (type == Field::Types::Tuple)
    {
        auto & arr = field.safeGet<Tuple>();

        if (fuzz_rand() % 5 == 0 && !arr.empty())
        {
            const size_t pos = fuzz_rand() % arr.size();
            arr.erase(arr.begin() + pos);

            if (debug_stream)
                *debug_stream << "erased\n";
        }

        if (fuzz_rand() % 5 == 0)
        {
            if (!arr.empty())
            {
                const size_t pos = fuzz_rand() % arr.size();
                arr.insert(arr.begin() + pos, fuzzField(arr[pos]));

                if (debug_stream)
                    *debug_stream << fmt::format("inserted (pos {})\n", pos);
            }
            else
            {
                arr.insert(arr.begin(), fuzzField(getRandomField(fuzz_rand() % 11)));

                if (debug_stream)
                    *debug_stream << "inserted (0)\n";
            }
        }

        if (fuzz_rand() % 5 == 0 && arr.size() >= 2)
        {
            std::shuffle(arr.begin(), arr.end(), fuzz_rand);
            if (debug_stream)
                *debug_stream << "shuffled\n";
        }

        for (auto & element : arr)
        {
            element = fuzzField(element);
        }
    }
    else if (type == Field::Types::Map)
    {
        /// Each element is a `(key, value)` tuple; the `Tuple` branch could resize it, so fuzz the key and value in place.
        auto & map = field.safeGet<Map>();

        if (fuzz_rand() % 5 == 0 && !map.empty())
        {
            map.erase(map.begin() + fuzz_rand() % map.size());
            if (debug_stream)
                *debug_stream << "map: erased entry\n";
        }

        if (fuzz_rand() % 5 == 0)
        {
            map.insert(map.begin() + fuzz_rand() % (map.size() + 1), getRandomMapEntry());
            if (debug_stream)
                *debug_stream << "map: inserted entry\n";
        }

        /// Shuffle whole key-value pairs: each element is one `(key, value)` tuple
        if (fuzz_rand() % 5 == 0 && map.size() >= 2)
        {
            std::shuffle(map.begin(), map.end(), fuzz_rand);
            if (debug_stream)
                *debug_stream << "map: shuffled entries\n";
        }

        for (auto & entry : map)
        {
            if (entry.getType() == Field::Types::Tuple)
            {
                for (auto & key_or_value : entry.safeGet<Tuple>())
                    key_or_value = fuzzField(key_or_value);
            }
            else
            {
                entry = fuzzField(entry);
            }
        }
    }

    return field;
}

MutableASTPtr QueryFuzzer::getRandomColumnLike()
{
    if (column_like.empty())
    {
        return nullptr;
    }

    auto new_ast = column_like[fuzz_rand() % column_like.size()].second->clone();
    new_ast = setIdentifierAliasOrNot(new_ast);

    /// Sometimes reach the column through a `{fuzz_param_N:Identifier}` placeholder instead. The
    /// exact cast leaves ASTQueryParameter entries of the pool, already placeholders, alone.
    if (fuzz_rand() % 100 == 0)
    {
        if (const auto * ident = typeid_cast<const ASTIdentifier *>(new_ast.get()))
        {
            if (auto param_ident = makeParameterizedIdentifier(*ident))
                return param_ident;
        }
    }
    /// Or through a scalar subquery, correlated when the column comes from the outer query
    if (fuzz_rand() % 100 == 0 && current_ast_depth < 80)
        return makeScalarSubquery(new_ast);
    return new_ast;
}

/// A column of the pool when it is a plain identifier, otherwise nullptr
const ASTIdentifier * QueryFuzzer::getRandomColumnIdentifier()
{
    return column_like.empty() ? nullptr : typeid_cast<const ASTIdentifier *>(column_like[fuzz_rand() % column_like.size()].second.get());
}

/// The name of a column of the pool, or `c0` .. `c3` when the pool is empty
String QueryFuzzer::getRandomColumnName()
{
    if (!column_like.empty())
        return column_like[fuzz_rand() % column_like.size()].first;
    return "c" + std::to_string(fuzz_rand() % 4);
}

ASTPtr QueryFuzzer::makeFuzzedColumnTransformers()
{
    /// Build `APPLY` / `EXCEPT` / `REPLACE` transformers to attach to an asterisk or matcher,
    /// exercising forms like `* EXCEPT (...) REPLACE (...)` and `* LIKE 'pat' ...`
    /// The fuzz() cases for these transformer nodes mutate them further (toggle strictness, recurse
    /// into the inner expressions).
    auto list = make_intrusive<ASTColumnsTransformerList>();

    /// APPLY <func>  or  APPLY (x -> <func>(x))
    {
        static const Strings apply_funcs = {"toString", "toTypeName", "isNull"};
        const String & func = apply_funcs[fuzz_rand() % apply_funcs.size()];
        auto apply = make_intrusive<ASTColumnsApplyTransformer>();
        if (fuzz_rand() % 2 == 0)
        {
            /// Lambda form: `x -> func(x)` — an ASTFunction "lambda" of [tuple(x), func(x)].
            auto lambda = makeASTFunction(
                "lambda",
                makeASTFunction("tuple", make_intrusive<ASTIdentifier>("x")),
                makeASTFunction(func, make_intrusive<ASTIdentifier>("x")));
            lambda->setIsLambdaFunction(true);
            apply->set(apply->lambda, lambda);
        }
        else
        {
            apply->func_name = func;
        }
        list->children.push_back(apply);
    }
    /// EXCEPT <col>  |  EXCEPT (c1, c2, ...)  |  EXCEPT '<regexp>'
    {
        auto except = make_intrusive<ASTColumnsExceptTransformer>();
        switch (fuzz_rand() % 3)
        {
            case 0: {
                /// Applied unanchored with `PartialMatch`: `''` erases every column, `^$` none. All
                /// compile - one that does not throws at analysis, losing the `APPLY` and `REPLACE`
                /// attached beside it as well.
                static const Strings except_regexps
                    = {"c.*", ".*", "^c", "[0-9]", "col.*", "", "^$", "1$", "^_",
                       "(?i)C.*", "\\d+", "[[:alpha:]]", "a'b", "\\\\"};
                /// Half the time anchor on a column that is really there, so the transformer removes
                /// something. The name is escaped because the pool holds formatted expressions too.
                const auto * ident = getRandomColumnIdentifier();
                if (ident && fuzz_rand() % 2 == 0)
                    except->setPattern("^" + re2::RE2::QuoteMeta(ident->shortName()) + "$");
                else
                    except->setPattern(except_regexps[fuzz_rand() % except_regexps.size()]);
                break;
            }
            case 1: except->children.push_back(make_intrusive<ASTIdentifier>(getRandomColumnName())); break;
            default:
                /// Multiple columns -> rendered as `EXCEPT (c1, c2[, c3])`.
                for (size_t i = 0, n = 2 + fuzz_rand() % 2; i < n; ++i)
                    except->children.push_back(make_intrusive<ASTIdentifier>(getRandomColumnName()));
                break;
        }
        list->children.push_back(except);
    }
    /// REPLACE (<expr> AS <col>)
    {
        auto replacement = make_intrusive<ASTColumnsReplaceTransformer::Replacement>();
        replacement->name = getRandomColumnName();
        replacement->children.push_back(make_intrusive<ASTLiteral>(fuzz_rand() % 100));
        auto replace = make_intrusive<ASTColumnsReplaceTransformer>();
        replace->children.push_back(replacement);
        list->children.push_back(replace);
    }

    return list;
}

ASTPtr QueryFuzzer::makeFuzzedAsteriskLikeMatcher()
{
    /// Sometimes attach column transformers to the generated asterisk/matcher.
    ASTPtr transformers;
    if (fuzz_rand() % 2 == 0)
        transformers = makeFuzzedColumnTransformers();

    auto attach = [&](IAST & node, ASTPtr & transformers_field)
    {
        if (transformers)
        {
            transformers_field = transformers;
            node.children.push_back(transformers);
        }
    };

    /// Most of the time a plain `*`; otherwise a regexp matcher (`* LIKE/ILIKE 'pattern'` or
    /// `COLUMNS('regexp')`) or a list matcher (`COLUMNS(c1, c2, ...)`).
    if (fuzz_rand() % 4 != 0)
    {
        auto matcher = make_intrusive<ASTAsterisk>();
        attach(*matcher, matcher->transformers);
        return matcher;
    }

    /// Either a regexp matcher (`* LIKE 'pat'` / `COLUMNS('regexp')`) or a list matcher
    /// (`COLUMNS(c1, c2, ...)`, an explicit list of column-name identifiers).
    const bool use_list = fuzz_rand() % 2 == 0;
    const bool as_like = fuzz_rand() % 2 == 0;

    auto make_column_list = [&]() -> ASTPtr
    {
        auto col_list = make_intrusive<ASTExpressionList>();
        for (size_t i = 0, n = 1 + fuzz_rand() % 3; i < n; ++i)
            col_list->children.push_back(make_intrusive<ASTIdentifier>(getRandomColumnName()));
        return col_list;
    };

    /// Occasionally emit the qualified `<table>.* LIKE ...` / `<table>.COLUMNS(...)` form when a
    /// table name is known.
    if (fuzz_rand() % 4 == 0 && !table_like.empty())
    {
        auto qualifier = make_intrusive<ASTIdentifier>(table_like[fuzz_rand() % table_like.size()].first);
        if (fuzz_rand() % 3 == 0)
        {
            /// Bare qualified asterisk `t.*`.
            auto matcher = make_intrusive<ASTQualifiedAsterisk>();
            matcher->qualifier = qualifier;
            matcher->children.push_back(matcher->qualifier);
            attach(*matcher, matcher->transformers);
            return matcher;
        }
        if (use_list)
        {
            auto matcher = make_intrusive<ASTQualifiedColumnsListMatcher>();
            matcher->qualifier = qualifier;
            matcher->column_list = make_column_list();
            matcher->children.push_back(matcher->qualifier);
            matcher->children.push_back(matcher->column_list);
            attach(*matcher, matcher->transformers);
            return matcher;
        }
        auto matcher = make_intrusive<ASTQualifiedColumnsRegexpMatcher>();
        setAsteriskLikeMatcher(*matcher, fuzz_rand, as_like);
        matcher->qualifier = qualifier;
        matcher->children.push_back(matcher->qualifier);
        attach(*matcher, matcher->transformers);
        return matcher;
    }

    if (use_list)
    {
        auto matcher = make_intrusive<ASTColumnsListMatcher>();
        matcher->column_list = make_column_list();
        matcher->children.push_back(matcher->column_list);
        attach(*matcher, matcher->transformers);
        return matcher;
    }

    auto matcher = make_intrusive<ASTColumnsRegexpMatcher>();
    setAsteriskLikeMatcher(*matcher, fuzz_rand, as_like);
    attach(*matcher, matcher->transformers);
    return matcher;
}

/// Virtual columns of every engine family: MergeTree, object storage, data lakes, `File` / `URL`,
/// `Distributed`, queue engines and MaterializedPostgreSQL. They take read paths regular columns
/// don't, and a name the queried storage doesn't expose only costs an UNKNOWN_IDENTIFIER.
static const Strings & virtualColumns()
{
    static const Strings virtual_columns
        = {"_block_number",
           "_block_offset",
           "_change_type",
           "_commit_timestamp",
           "_commit_version",
           "_data_lake_snapshot_version",
           "_database",
           "_disk_name",
           "_error",
           "_etag",
           "_file",
           "_iceberg_metadata_file_path",
           "_key",
           "_last_updated_sequence_number",
           "_offset",
           "_part",
           "_part_data_version",
           "_part_granule_offset",
           "_part_index",
           "_part_offset",
           "_part_starting_offset",
           "_part_uuid",
           "_partition",
           "_partition_id",
           "_partition_value",
           "_path",
           "_raw_message",
           "_row_exists",
           "_row_id",
           "_row_number",
           "_sample_factor",
           "_shard_num",
           "_sign",
           "_size",
           "_table",
           "_time",
           "_timestamp",
           "_timestamp_ms",
           "_topic",
           "_version"};
    return virtual_columns;
}

/// Part names as `MergeTreePartInfo::fromPartName` expects them, plus one that fails to parse.
/// `getPartNameFromAST` reads them off a string literal, so every consumer takes the same shape.
static const Strings & partNames()
{
    static const Strings part_names = {"all_1_1_0", "all_0_0_0", "20000101_1_1_0", "invalid_part"};
    return part_names;
}

ASTPtr QueryFuzzer::makeFuzzedPartName()
{
    return make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, partNames()));
}

ASTPtr QueryFuzzer::makeFuzzedVirtualColumn()
{
    const String & name = pickRandomly(fuzz_rand, virtualColumns());

    /// Occasionally qualify it (`t._part`), which resolves through a different code path.
    if (fuzz_rand() % 8 == 0 && !table_like.empty())
        return make_intrusive<ASTIdentifier>(std::vector<String>{table_like[fuzz_rand() % table_like.size()].first, name});
    return make_intrusive<ASTIdentifier>(name);
}

ASTPtr QueryFuzzer::getRandomExpressionList(const size_t nproj)
{
    if (column_like.empty())
    {
        return nullptr;
    }

    auto new_ast = make_intrusive<ASTExpressionList>();
    const size_t nelems = fuzz_rand() % 5 + 1;
    for (size_t i = 0; i < nelems; ++i)
    {
        /// Use Group by number in the projection, starting from position 1
        new_ast->children.emplace_back(
            nproj && (fuzz_rand() % 4 == 0) ? make_intrusive<ASTLiteral>((fuzz_rand() % nproj) + 1) : getRandomColumnLike());
    }
    return new_ast;
}

void QueryFuzzer::fuzzOrderByElement(ASTOrderByElement * elem)
{
    switch (fuzz_rand() % 12)
    {
        case 0: elem->direction = -1; break;
        case 1: elem->direction = 1; break;
        case 2:
            elem->nulls_direction = -1;
            elem->nulls_direction_was_explicitly_specified = true;
            break;
        case 3:
            elem->nulls_direction = 1;
            elem->nulls_direction_was_explicitly_specified = true;
            break;
        case 4:
            elem->nulls_direction = elem->direction;
            elem->nulls_direction_was_explicitly_specified = false;
            break;
        case 5:
            if (fuzz_rand() % 5 == 0)
                elem->with_fill = !elem->with_fill;
            break;
        case 6:
            /// Populate WITH FILL bounds; FillingTransform validates FROM/TO/STEP, and
            /// zero, negative or reversed values exercise its rejection paths.
            if (fuzz_rand() % 5 == 0)
            {
                elem->with_fill = true;
                if (fuzz_rand() % 2 == 0)
                    elem->setFillFrom(make_intrusive<ASTLiteral>(Int64(fuzz_rand() % 100) - 50));
                if (fuzz_rand() % 2 == 0)
                    elem->setFillTo(make_intrusive<ASTLiteral>(Int64(fuzz_rand() % 100) - 50));
                if (fuzz_rand() % 2 == 0)
                    elem->setFillStep(make_intrusive<ASTLiteral>(Int64(fuzz_rand() % 5) - 2));
                /// STALENESS must be positive; zero, negative and reversed values exercise
                /// FillingTransform's validation of the WITH FILL ... STALENESS bound.
                if (fuzz_rand() % 2 == 0)
                    elem->setFillStaleness(make_intrusive<ASTLiteral>(Int64(fuzz_rand() % 10) - 2));
            }
            break;
        case 7:
            /// COLLATE routes comparison through ICU; it is only valid for String-family
            /// sort keys, so non-string keys exercise the validation error path.
            if (elem->getCollation() && fuzz_rand() % 3 == 0)
            {
                elem->setCollation(nullptr);
            }
            else if (fuzz_rand() % 5 == 0)
            {
                static const Strings collation_locales = {"en", "tr", "cs", "de", "ru", "ja", "zh"};
                elem->setCollation(make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, collation_locales)));
            }
            break;
        default:
            // do nothing
            break;
    }
}

void QueryFuzzer::fuzzOrderByList(IAST * ast, const size_t nproj)
{
    if (!ast)
    {
        return;
    }

    checkIterationLimit();

    auto * list = assert_cast<ASTExpressionList *>(ast);

    /// Permute list
    if (!list->children.empty() && fuzz_rand() % 20 == 0)
    {
        std::shuffle(list->children.begin(), list->children.end(), fuzz_rand);
    }

    // Remove element
    if (fuzz_rand() % 50 == 0 && list->children.size() > 1)
    {
        // Don't remove last element -- this leads to questionable
        // constructs such as empty select.
        list->children.erase(list->children.begin() + fuzz_rand() % list->children.size());
    }

    // Add element
    if (fuzz_rand() % 50 == 0)
    {
        /// Order by one of the projections, starting from position 1
        auto pos = list->children.empty() ? list->children.begin() : list->children.begin() + fuzz_rand() % list->children.size();
        const auto col = nproj && (fuzz_rand() % 4 == 0) ? make_intrusive<ASTLiteral>((fuzz_rand() % nproj) + 1) : getRandomColumnLike();
        if (col)
        {
            list->children.insert(pos, makeOrderByElement(col));
        }
        else
        {
            if (debug_stream)
                *debug_stream << "No random column.\n";
        }
    }

    // We don't have to recurse here to fuzz the children, this is handled by
    // the generic recursion into IAST.children.
}

void QueryFuzzer::fuzzColumnLikeExpressionList(IAST * ast)
{
    if (!ast)
    {
        return;
    }

    checkIterationLimit();

    auto * impl = assert_cast<ASTExpressionList *>(ast);

    /// Permute list
    if (!impl->children.empty() && fuzz_rand() % 20 == 0)
    {
        std::shuffle(impl->children.begin(), impl->children.end(), fuzz_rand);
    }

    // Remove element
    if (fuzz_rand() % 50 == 0 && impl->children.size() > 1)
    {
        // Don't remove last element -- this leads to questionable
        // constructs such as empty select.
        impl->children.erase(impl->children.begin() + fuzz_rand() % impl->children.size());
    }

    // Add element
    if (fuzz_rand() % 50 == 0)
    {
        auto pos = impl->children.empty() ? impl->children.begin() : impl->children.begin() + fuzz_rand() % impl->children.size();
        auto col = getRandomColumnLike();
        if (col)
            impl->children.insert(pos, col);
        else if (debug_stream)
            *debug_stream << "No random column.\n";
    }

    // We don't have to recurse here to fuzz the children, this is handled by
    // the generic recursion into IAST.children.
}

NullsAction QueryFuzzer::fuzzNullsAction(NullsAction action)
{
    /// If it's not using actions, then it's a high change it doesn't support it to begin with
    if ((action == NullsAction::EMPTY) && (fuzz_rand() % 100 == 0))
    {
        if (fuzz_rand() % 2 == 0)
            return NullsAction::RESPECT_NULLS;
        else
            return NullsAction::IGNORE_NULLS;
    }
    else if (fuzz_rand() % 20 == 0)
    {
        switch (fuzz_rand() % 3)
        {
            case 0: return NullsAction::EMPTY;
            case 1: return NullsAction::RESPECT_NULLS;
            default: return NullsAction::IGNORE_NULLS;
        }
    }
    return action;
}

void QueryFuzzer::fuzzWindowDefinition(ASTWindowDefinition & def)
{
    if (def.partition_by)
    {
        if (fuzz_rand() % 50 == 0)
            def.reset(def.partition_by);
        else
            fuzzColumnLikeExpressionList(mutableNode(def.partition_by));
    }
    if (def.order_by)
    {
        if (fuzz_rand() % 50 == 0)
            def.reset(def.order_by);
        else
            fuzzOrderByList(mutableNode(def.order_by), 0);
    }
    fuzzWindowFrame(def);
}

void QueryFuzzer::fuzzWindowFrame(ASTWindowDefinition & def)
{
    checkIterationLimit();

    switch (fuzz_rand() % 20)
    {
        case 0: {
            const auto r = fuzz_rand() % 3;
            def.frame_type = r == 0 ? WindowFrameType::ROWS
                : r == 1            ? WindowFrameType::RANGE
                                    : WindowFrameType::GROUPS;
            break;
        }
        case 1: {
            const auto r = fuzz_rand() % 3;
            def.frame_begin_type = r == 0 ? WindowFrameBoundaryType::Unbounded
                : r == 1                  ? WindowFrameBoundaryType::Current
                                          : WindowFrameBoundaryType::Offset;

            if (def.frame_begin_type == WindowFrameBoundaryType::Offset)
            {
                // The offsets are fuzzed normally through 'children'.
                def.setOrReplace(def.frame_begin_offset, make_intrusive<ASTLiteral>(getRandomField(0)));
            }
            else
            {
                def.reset(def.frame_begin_offset);
            }
            break;
        }
        case 2: {
            const auto r = fuzz_rand() % 3;
            def.frame_end_type = r == 0 ? WindowFrameBoundaryType::Unbounded
                : r == 1                ? WindowFrameBoundaryType::Current
                                        : WindowFrameBoundaryType::Offset;

            if (def.frame_end_type == WindowFrameBoundaryType::Offset)
            {
                def.setOrReplace(def.frame_end_offset, make_intrusive<ASTLiteral>(getRandomField(0)));
            }
            else
            {
                def.reset(def.frame_end_offset);
            }
            break;
        }
        case 3: {
            def.frame_begin_preceding = fuzz_rand() % 2;
            break;
        }
        case 4: {
            def.frame_end_preceding = fuzz_rand() % 2;
            break;
        }
        default: break;
    }

    if (def.frame_type == WindowFrameType::RANGE && def.frame_begin_type == WindowFrameBoundaryType::Unbounded
        && def.frame_begin_preceding && def.frame_end_type == WindowFrameBoundaryType::Current)
    {
        def.frame_is_default = true; /* NOLINT clang-tidy could you just shut up please */
    }
    else
    {
        def.frame_is_default = false;
    }
}

bool QueryFuzzer::isSuitableForFuzzing(const ASTCreateQuery & create)
{
    return create.columns_list && create.columns_list->columns;
}

static String getOriginalTableName(const String & full_name)
{
    return full_name.substr(0, full_name.find("__fuzz_"));
}

static String getFuzzedTableName(const String & original_name, size_t index)
{
    return original_name + "__fuzz_" + toString(index);
}

/// Allocate the next `__fuzz_N` name for a table. The counter is what
/// `getDropQueriesForFuzzedTables` later walks to clean the run up, so every name a rewritten
/// definition is given has to come from here, never from `getFuzzedTableName` directly.
String QueryFuzzer::nextFuzzedTableName(const String & full_name)
{
    const auto original_name = getOriginalTableName(full_name);
    size_t & next_index = index_of_fuzzed_table[original_name];
    const size_t index = next_index;
    ++next_index;
    return getFuzzedTableName(original_name, index);
}

/// The `Shared` database and `Shared*MergeTree` engines exist only in the private build.
static constexpr bool has_shared_engines = CLICKHOUSE_CLOUD;

/// Fuzz a table storage definition (ENGINE and SETTINGS clauses).
/// Used both for the storage of a plain CREATE TABLE and for the
/// inner table storage of a materialized view. `columns_list` may be null.
void QueryFuzzer::fuzzTableStorage(ASTStorage & storage, ASTColumns * columns_list)
{
    if (!storage.engine)
        return;

    auto & engine_name = mutableNode(storage.engine)->name;

    /// Replace ReplicatedMergeTree to ordinary MergeTree to avoid inconsistency of metadata in zookeeper.
    /// A `Shared` engine stays shared, on the default path: the original's would make the copy one of its replicas
    const bool is_replicated = startsWith(engine_name, "Replicated");
    if (is_replicated || (startsWith(engine_name, "Shared") && endsWith(engine_name, "MergeTree")))
    {
        if (is_replicated)
            engine_name = engine_name.substr(strlen("Replicated"));
        /// Drop the Keeper path and replica name only when given: without them (default path), the arguments
        /// are the engine's own (version, sign, columns to sum), which the plain engine needs too
        auto * engine = mutableNode(storage.engine);
        if (engine->arguments && engine->arguments->children.size() >= 2 && engine->arguments->children[0]->as<ASTLiteral>()
            && engine->arguments->children[1]->as<ASTLiteral>())
        {
            auto & children = engine->arguments->assumeMutableRef().children;
            children.erase(children.begin(), children.begin() + 2);
            if (children.empty())
                engine->reset(engine->arguments);
        }
    }

    /// A Keeper path from the statement makes the copy share the original's state; a suffix puts it beside the original, not under it
    if (storage.settings)
    {
        const bool is_kafka = engine_name == "Kafka";
        const bool is_queue = engine_name == "S3Queue" || engine_name == "AzureQueue";
        const bool is_paimon = startsWith(engine_name, "Paimon");
        for (auto & change : mutableNode(storage.settings)->changes)
        {
            const bool is_keeper_path = (is_kafka && change.name == "kafka_keeper_path")
                || (is_queue && (change.name == "keeper_path" || change.name == "s3queue_keeper_path"))
                || (is_paimon && change.name == "paimon_keeper_path");
            if (!is_keeper_path || change.value.getType() != Field::Types::String)
                continue;
            String path = change.value.safeGet<String>();
            while (path.ends_with('/'))
                path.pop_back();
            if (path.empty())
                continue;
            /// A copy of a copy gets a new suffix, not a second one
            const size_t pos = path.rfind("_fuzz_");
            if (pos != String::npos && pos + strlen("_fuzz_") < path.size()
                && path.find_first_not_of("0123456789", pos + strlen("_fuzz_")) == String::npos)
                path.resize(pos);
            change.value = path + "_fuzz_" + std::to_string(fuzz_rand());
        }
    }

    /// Swap the format, compression, partition strategy and structure of `File`, `URL`, `S3`, `Kafka` ..., and redraw
    /// the parameters of the engines the test created, before any engine swap below
    fuzzStorageArguments(*mutableNode(storage.engine), mutableNode(storage.settings));
    fuzzExistingEngineParameters(storage);

    /// A small pool of root paths, so tables sometimes share one
    auto random_keeper_map_root = [this] { return "/fuzz_keeper_map_" + std::to_string(fuzz_rand() % 1000); };

    /// A `KeeperMap` root holds the rows, so a copy needs its own
    if (engine_name == "KeeperMap" && storage.engine->arguments && !storage.engine->arguments->children.empty())
        mutableNode(storage.engine->arguments)->children.front() = make_intrusive<ASTLiteral>(random_keeper_map_root());

    /// A named collection can give a `Kafka` copy the original's Keeper path and replica. An empty path
    /// makes the engine refuse a Keeper-backed copy and leaves a copy without Keeper offsets as it is
    if (engine_name == "Kafka" && storage.engine->arguments && !storage.engine->arguments->children.empty()
        && storage.engine->arguments->children.front()->as<ASTIdentifier>()
        && !(storage.settings && storage.settings->changes.tryGet("kafka_keeper_path")))
    {
        if (!storage.settings)
        {
            auto new_settings = make_intrusive<ASTSetQuery>();
            new_settings->is_standalone = false;
            storage.set(storage.settings, new_settings);
        }
        mutableNode(storage.settings)->changes.setSetting("kafka_keeper_path", String());
    }

    /// At most one engine swap per call, so the swaps below don't overwrite each other
    bool engine_swapped = false;

    /// Swap data lake engines of the same storage, like the table function groups: the arguments stay, and the
    /// settings of the old format are dropped, since another format rejects them
    static const std::vector<std::unordered_set<String>> lake_engines = {
        {"Iceberg", "IcebergS3", "DeltaLake", "DeltaLakeS3", "Hudi", "Paimon", "PaimonS3"},
        {"IcebergAzure", "DeltaLakeAzure", "PaimonAzure"},
        {"IcebergHDFS", "PaimonHDFS"},
        {"IcebergLocal", "DeltaLakeLocal", "PaimonLocal"},
    };
    for (const auto & group : lake_engines)
    {
        if (!group.contains(engine_name) || fuzz_rand() % 20 != 0)
            continue;
        engine_swapped = true;
        engine_name = pickRandomly(fuzz_rand, group);
        if (storage.settings)
        {
            std::erase_if(
                mutableNode(storage.settings)->changes,
                [&](const SettingChange & change)
                {
                    return (change.name.starts_with("iceberg_") && !engine_name.starts_with("Iceberg"))
                        || (change.name.starts_with("paimon_") && !engine_name.starts_with("Paimon"));
                });
        }
        break;
    }

    /// Swap between MergeTree variants that need no mandatory extra columns. The Collapsing ones do,
    /// so they are handled below; GraphiteMergeTree additionally wants a server-config
    /// rollup section and four specifically named columns, which a corpus table essentially never has.
    if (endsWith(engine_name, "MergeTree") && fuzz_rand() % 20 == 0)
    {
        engine_swapped = true;
        static const Strings safe_mergetree_engines = {
            "MergeTree",
            "AggregatingMergeTree",
            "CoalescingMergeTree",
            "SummingMergeTree",
            "ReplacingMergeTree",
        };
        /// A `Shared` engine stays shared
        engine_name = (startsWith(engine_name, "Shared") ? "Shared" : "") + pickRandomly(fuzz_rand, safe_mergetree_engines);
        /// Clear engine arguments to avoid arity mismatches with the new engine
        if (const auto & arguments = storage.engine->arguments)
            arguments->assumeMutableRef().children.clear();
    }

    /// Swap a MergeTree-family engine for `CollapsingMergeTree(sign)` or
    /// `VersionedCollapsingMergeTree(sign, version)`.
    if (!engine_swapped && columns_list && columns_list->columns && endsWith(engine_name, "MergeTree")
        && fuzz_rand() % 30 == 0)
    {
        Strings sign_candidates;
        Strings version_candidates;
        for (const auto & column_ast : columns_list->columns->children)
        {
            const auto * column = column_ast->as<ASTColumnDeclaration>();
            if (!column)
                continue;
            const auto column_type = column->getType();
            if (!column_type)
                continue;
            /// tryGet, not get: by now the column types have been through `fuzzColumnDeclarationList`.
            const auto type = DataTypeFactory::instance().tryGet(column_type);
            if (!type)
                continue;
            /// `MergeTreeData` requires the sign to be plain `Int8` - `Nullable(Int8)` and `UInt8` are both
            /// rejected - so match the type exactly the way it does.
            if (typeid_cast<const DataTypeInt8 *>(type.get()))
                sign_candidates.push_back(column->name);
            if (type->canBeUsedAsVersion())
                version_candidates.push_back(column->name);
        }

        if (!sign_candidates.empty())
        {
            engine_swapped = true;
            const String sign_column = pickRandomly(fuzz_rand, sign_candidates);
            /// `Int8` can serve as a version too, so the chosen sign column is usually a version candidate
            /// as well - but naming it twice is rejected outright ("The version and sign column cannot be
            /// the same"), which would turn every such CREATE into a guaranteed no-op.
            std::erase(version_candidates, sign_column);

            auto arguments = make_intrusive<ASTExpressionList>();
            arguments->children.push_back(make_intrusive<ASTIdentifier>(sign_column));
            if (!version_candidates.empty() && fuzz_rand() % 2 == 0)
            {
                engine_name = "VersionedCollapsingMergeTree";
                arguments->children.push_back(make_intrusive<ASTIdentifier>(pickRandomly(fuzz_rand, version_candidates)));
            }
            else
            {
                engine_name = "CollapsingMergeTree";
            }

            auto * engine = mutableNode(storage.engine);
            if (engine->arguments)
                engine->replace(engine->arguments, std::move(arguments));
            else
                engine->set(engine->arguments, std::move(arguments));
        }
    }

    /// Swap a MergeTree-family engine for its `Replicated` or `Shared` variant, keeping the engine's own arguments.
    /// The Keeper path gets a random suffix, so unlike the corpus paths stripped above, fuzzed copies of
    /// a table do not collide. The default path is no option: its `{uuid}` is rejected outside ON CLUSTER.
    if (!engine_swapped && endsWith(engine_name, "MergeTree") && !startsWith(engine_name, "Shared")
        && !startsWith(engine_name, "Replicated") && fuzz_rand() % 30 == 0)
    {
        engine_swapped = true;
        engine_name = String(has_shared_engines && fuzz_rand() % 2 == 0 ? "Shared" : "Replicated") + engine_name;
        auto * engine = mutableNode(storage.engine);
        if (!engine->arguments)
            engine->set(engine->arguments, make_intrusive<ASTExpressionList>());
        auto & args = engine->arguments->assumeMutableRef().children;
        args.insert(
            args.begin(),
            {make_intrusive<ASTLiteral>("/clickhouse/tables/fuzz_" + std::to_string(fuzz_rand()) + "/{shard}"),
             make_intrusive<ASTLiteral>(String("{replica}"))});
    }

    /// Swap the engine for a simple special-purpose one: `Memory`, `Log` family, `Null`, `Set`, `File`,
    /// `S3`, `AzureBlobStorage`, `Join`, `KeeperMap` or `EmbeddedRocksDB`. These take no MergeTree
    /// clauses, so drop them all.
    if (!engine_swapped && fuzz_rand() % 30 == 0)
    {
        /// Key candidates for `Join` / `KeeperMap` / `EmbeddedRocksDB`. Column TTL and `AUTO_INCREMENT`
        /// are MergeTree-only, so a table with either is left alone.
        bool swappable = true;
        Strings key_candidates;
        if (columns_list && columns_list->columns)
        {
            for (const auto & column_ast : columns_list->columns->children)
            {
                const auto * column = column_ast->as<ASTColumnDeclaration>();
                if (!column)
                    continue;
                if (column->getTTL() || column->default_specifier == ColumnDefaultSpecifier::AutoIncrement)
                {
                    swappable = false;
                    break;
                }
                if (column->getType() && column->default_specifier != ColumnDefaultSpecifier::Alias
                    && column->default_specifier != ColumnDefaultSpecifier::Ephemeral)
                    key_candidates.push_back(column->name);
            }
        }

        if (swappable)
        {
            static const Strings keyless_engines
                = {"Memory", "Log", "TinyLog", "StripeLog", "Null", "Set", "File", "S3", "AzureBlobStorage", "S3Queue", "AzureQueue"};
            static const Strings keyed_engines = {"Join", "KeeperMap", "EmbeddedRocksDB"};
            const String new_engine = !key_candidates.empty() && fuzz_rand() % 2 == 0 ? pickRandomly(fuzz_rand, keyed_engines)
                                                                                      : pickRandomly(fuzz_rand, keyless_engines);

            storage.reset(storage.partition_by);
            storage.reset(storage.primary_key);
            storage.reset(storage.order_by);
            storage.reset(storage.sample_by);
            storage.reset(storage.ttl_table);
            storage.reset(storage.unique_key);
            storage.reset(storage.settings);
            if (columns_list)
            {
                columns_list->reset(columns_list->indices);
                columns_list->reset(columns_list->projections);
            }

            auto arguments = make_intrusive<ASTExpressionList>();
            ASTPtr primary_key;
            SettingsChanges changes;
            const String format = insertFormats()[fuzz_rand() % insertFormats().size()];
            /// A pool of object names shared between tables, so tables sometimes read each other's data
            auto object_name = [&](const String & prefix)
            { return prefix + std::to_string(fuzz_rand() % 1000) + "." + Poco::toLower(format); };

            if (new_engine == "File")
            {
                /// File(format) keeps the file in the table directory; File(format, path[, compression])
                /// puts it under `user_files`
                arguments->children.push_back(make_intrusive<ASTLiteral>(format));
                if (fuzz_rand() % 3 == 0)
                {
                    arguments->children.push_back(make_intrusive<ASTLiteral>(object_name("fuzz_file_engine_")));
                    if (fuzz_rand() % 2 == 0)
                        arguments->children.push_back(make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, compressionMethods())));
                }
            }
            else if (new_engine == "S3")
            {
                /// The CI MinIO through the `s3_conn` named collection
                arguments->children.push_back(make_intrusive<ASTIdentifier>("s3_conn"));
                arguments->children.push_back(makeASTFunction(
                    "equals", make_intrusive<ASTIdentifier>("filename"), make_intrusive<ASTLiteral>(object_name("fuzz_s3_engine_"))));
                arguments->children.push_back(
                    makeASTFunction("equals", make_intrusive<ASTIdentifier>("format"), make_intrusive<ASTLiteral>(format)));
                if (fuzz_rand() % 2 == 0)
                    arguments->children.push_back(makeASTFunction(
                        "equals",
                        make_intrusive<ASTIdentifier>("compression_method"),
                        make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, compressionMethods()))));
            }
            else if (new_engine == "AzureBlobStorage")
            {
                arguments->children.push_back(make_intrusive<ASTLiteral>(azurite_connection_string));
                arguments->children.push_back(make_intrusive<ASTLiteral>(azurite_container));
                arguments->children.push_back(make_intrusive<ASTLiteral>(object_name("fuzz_azure_engine_")));
                arguments->children.push_back(make_intrusive<ASTLiteral>(format));
                if (fuzz_rand() % 2 == 0)
                    arguments->children.push_back(make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, compressionMethods())));
            }
            else if (new_engine == "S3Queue" || new_engine == "AzureQueue")
            {
                /// Read the objects that the `S3` and `AzureBlobStorage` tables of the fuzzer write
                const bool on_s3 = new_engine == "S3Queue";
                const String objects = (on_s3 ? "fuzz_s3_engine_*." : "fuzz_azure_engine_*.") + Poco::toLower(format);
                if (on_s3)
                {
                    arguments->children.push_back(make_intrusive<ASTIdentifier>("s3_conn"));
                    arguments->children.push_back(
                        makeASTFunction("equals", make_intrusive<ASTIdentifier>("filename"), make_intrusive<ASTLiteral>(objects)));
                    arguments->children.push_back(
                        makeASTFunction("equals", make_intrusive<ASTIdentifier>("format"), make_intrusive<ASTLiteral>(format)));
                }
                else
                {
                    arguments->children.push_back(make_intrusive<ASTLiteral>(azurite_connection_string));
                    arguments->children.push_back(make_intrusive<ASTLiteral>(azurite_container));
                    arguments->children.push_back(make_intrusive<ASTLiteral>(objects));
                    arguments->children.push_back(make_intrusive<ASTLiteral>(format));
                }
                addQueueSettings(changes, on_s3);
            }
            else if (new_engine == "Join")
            {
                /// Only the strictness/kind pairs `StorageJoin` accepts
                static const std::vector<std::pair<String, String>> join_types
                    = {{"ANY", "LEFT"},
                       {"ANY", "INNER"},
                       {"ANY", "RIGHT"},
                       {"ALL", "LEFT"},
                       {"ALL", "INNER"},
                       {"ALL", "RIGHT"},
                       {"ALL", "FULL"},
                       {"SEMI", "LEFT"},
                       {"SEMI", "RIGHT"},
                       {"ANTI", "LEFT"},
                       {"ANTI", "RIGHT"}};
                /// Not `pickRandomly`, which returns only `first` of a pair element
                const auto & [strictness, kind] = join_types[fuzz_rand() % join_types.size()];
                arguments->children.push_back(make_intrusive<ASTIdentifier>(strictness));
                arguments->children.push_back(make_intrusive<ASTIdentifier>(kind));
                std::shuffle(key_candidates.begin(), key_candidates.end(), fuzz_rand);
                const size_t nkeys = std::min<size_t>(key_candidates.size(), (fuzz_rand() % 2) + 1);
                for (size_t i = 0; i < nkeys; i++)
                    arguments->children.push_back(make_intrusive<ASTIdentifier>(key_candidates[i]));
                if (fuzz_rand() % 3 == 0)
                    changes.emplace_back("join_use_nulls", UInt64(fuzz_rand() % 2));
                if (fuzz_rand() % 3 == 0)
                    changes.emplace_back("join_any_take_last_row", UInt64(fuzz_rand() % 2));
                if (fuzz_rand() % 3 == 0)
                    changes.emplace_back("persistent", UInt64(fuzz_rand() % 2));
                /// Tiny limits, so inserts hit the overflow mode
                if (fuzz_rand() % 4 == 0)
                {
                    changes.emplace_back(fuzz_rand() % 2 == 0 ? "max_rows_in_join" : "max_bytes_in_join", UInt64(fuzz_rand() % 1000));
                    changes.emplace_back("join_overflow_mode", fuzz_rand() % 2 == 0 ? "throw" : "break");
                }
            }
            else if (new_engine == "KeeperMap")
            {
                arguments->children.push_back(make_intrusive<ASTLiteral>(random_keeper_map_root()));
                if (fuzz_rand() % 3 == 0)
                    arguments->children.push_back(make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 100)));
                primary_key = make_intrusive<ASTIdentifier>(pickRandomly(fuzz_rand, key_candidates));
            }
            else if (new_engine == "EmbeddedRocksDB")
            {
                if (fuzz_rand() % 3 == 0)
                    arguments->children.push_back(make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 2 == 0 ? 0 : fuzz_rand() % 3600)));
                if (key_candidates.size() > 1 && fuzz_rand() % 4 == 0)
                {
                    std::shuffle(key_candidates.begin(), key_candidates.end(), fuzz_rand);
                    primary_key = makeASTFunction(
                        "tuple", make_intrusive<ASTIdentifier>(key_candidates[0]), make_intrusive<ASTIdentifier>(key_candidates[1]));
                }
                else
                {
                    primary_key = make_intrusive<ASTIdentifier>(pickRandomly(fuzz_rand, key_candidates));
                }
                if (fuzz_rand() % 3 == 0)
                    changes.emplace_back("optimize_for_bulk_insert", UInt64(fuzz_rand() % 2));
            }
            else if (new_engine == "Set" && fuzz_rand() % 3 == 0)
            {
                changes.emplace_back("persistent", UInt64(fuzz_rand() % 2));
            }
            else if (new_engine == "Memory")
            {
                addMemorySettings(changes);
            }

            auto * engine = mutableNode(storage.engine);
            engine_name = new_engine;
            if (engine->arguments)
                engine->replace(engine->arguments, std::move(arguments));
            else
                engine->set(engine->arguments, std::move(arguments));
            if (primary_key)
                storage.set(storage.primary_key, primary_key);
            if (!changes.empty())
            {
                auto settings = make_intrusive<ASTSetQuery>();
                settings->is_standalone = false;
                settings->changes = std::move(changes);
                storage.set(storage.settings, settings);
            }
            storage.normalizeChildrenOrder();
        }
    }

    /// Fuzz the Distributed / Remote / RemoteSecure engines, which share the shape
    /// Distributed(cluster, db, table[, sharding_key[, policy_name]]) and
    /// Remote(addresses, db, table[, sharding_key]) (optionally with a positional user/password).
    const bool is_distributed = engine_name == "Distributed";
    const bool is_remote = engine_name == "Remote" || engine_name == "RemoteSecure";
    if ((is_distributed || is_remote) && storage.engine->arguments)
    {
        auto & args = storage.engine->arguments->assumeMutableRef().children;

        /// Swap the named cluster (first argument) — only Distributed's first argument is a
        /// cluster name; Remote's is an addresses expression, so leave it untouched.
        if (is_distributed && !args.empty() && fuzz_rand() % 5 == 0)
            args[0] = make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, distributedClusterNames())));

        /// Add / replace / drop the optional sharding key (fourth argument). A positional
        /// user/password (Remote(addresses, db, table, 'user'[, 'password'[, sharding_key]])) is a
        /// string literal / identifier at slot 3, which must not be overwritten or dropped; only a
        /// non-string fourth argument is an actual sharding-key expression.
        auto is_credential_arg = [](const ASTPtr & a)
        {
            if (a->as<ASTIdentifier>())
                return true;
            const auto * lit = a->as<ASTLiteral>();
            return lit && lit->value.getType() == Field::Types::String;
        };
        const bool slot3_is_sharding_key = args.size() >= 4 && !is_credential_arg(args[3]);
        if (fuzz_rand() % 5 == 0)
        {
            if (slot3_is_sharding_key && fuzz_rand() % 3 == 0)
            {
                args.resize(3); /// drop the sharding key (and any trailing policy_name)
            }
            else if (args.size() == 3 || slot3_is_sharding_key)
            {
                ASTPtr sharding_key = makeShardingKey();
                if (slot3_is_sharding_key)
                    args[3] = sharding_key; /// replace the existing sharding key, keep any policy_name
                else
                    args.emplace_back(std::move(sharding_key)); /// 3-arg form: append (credential-free)
            }
            /// else: the fourth argument is a positional credential — leave it untouched
        }
        return;
    }

    auto fuzz_setting = [&](const String & name, Field value)
    {
        if (!storage.settings)
        {
            auto new_settings = make_intrusive<ASTSetQuery>();
            new_settings->is_standalone = false;
            storage.set(storage.settings, new_settings);
        }
        mutableNode(storage.settings)->changes.emplace_back(name, std::move(value));
    };

    /// `TimeSeries` keeps its own settings, so it never reaches the MergeTree block below.
    if (engine_name == "TimeSeries")
    {
        /// Only `use_all_tags_column_to_generate_id` defaults to false, so draw both ways.
        static const Strings timeseries_bool_settings
            = {"aggregate_min_time_and_max_time",
               "filter_by_min_time_and_max_time",
               "store_min_time_and_max_time",
               "use_all_tags_column_to_generate_id"};

        for (const auto & name : timeseries_bool_settings)
            if (fuzz_rand() % 20 == 0)
                fuzz_setting(name, UInt64(fuzz_rand() % 2));

        if (fuzz_rand() % 20 == 0)
            fuzz_setting("samples_index_granularity", UInt64(1) << (fuzz_rand() % 16));
        if (fuzz_rand() % 20 == 0)
            fuzz_setting("tags_index_granularity", UInt64(1) << (fuzz_rand() % 16));

        /// Writing `recent_samples_index_granularity` at all is rejected once the recent-samples
        /// table is off, so only offer it while the TTL stays non-zero.
        bool recent_samples_disabled = false;
        if (fuzz_rand() % 20 == 0)
        {
            recent_samples_disabled = fuzz_rand() % 4 == 0;
            fuzz_setting("recent_samples_ttl_seconds", UInt64(recent_samples_disabled ? 0 : fuzz_rand() % 345600 + 1));
        }
        if (!recent_samples_disabled && fuzz_rand() % 20 == 0)
            fuzz_setting("recent_samples_index_granularity", UInt64(1) << (fuzz_rand() % 16));

        return;
    }

    /// For MergeTree family engines, inject hot table settings with low probability.
    if (!endsWith(engine_name, "MergeTree"))
        return;

    static const Strings hot_bool_settings
        = {"add_minmax_index_for_block_number_column",
           "add_minmax_index_for_block_offset_column",
           "add_minmax_index_for_numeric_columns",
           "add_minmax_index_for_string_columns",
           "add_minmax_index_for_temporal_columns",
           "always_use_copy_instead_of_hardlinks",
           "assign_part_uuids",
           "compatibility_allow_sampling_expression_not_in_primary_key",
           "detach_not_byte_identical_parts",
           "enable_block_number_column",
           "enable_block_offset_column",
           "enforce_index_structure_match_on_partition_manipulation",
           "exclude_deleted_rows_for_part_size_in_merge",
           "load_existing_rows_count_for_old_parts",
           "materialize_projections_on_merge",
           "materialize_ttl_recalculate_only",
           "merge_use_batch_sorting_queue",
           "optimize_row_order",
           "prewarm_mark_cache",
           "prewarm_primary_key_cache",
           "ttl_only_drop_parts",
           "use_const_adaptive_granularity",
           "use_primary_key_cache"};

    for (const auto & name : hot_bool_settings)
        if (fuzz_rand() % 20 == 0)
            fuzz_setting(name, UInt64(1));

    if (fuzz_rand() % 20 == 0)
        fuzz_setting("deduplicate_merge_projection_mode", String(pickRandomly(fuzz_rand, Strings{"ignore", "throw", "drop", "rebuild"})));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("dynamic_serialization_version", String(pickRandomly(fuzz_rand, Strings{"v1", "v2", "v3"})));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("inactive_parts_to_delay_insert", UInt64(fuzz_rand() % 50 + 1));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("index_granularity", UInt64(1) << (fuzz_rand() % 14));
    if (fuzz_rand() % 20 == 0)
        /// 0 disables adaptive granularity; other values must be >= `min_index_granularity_bytes` (1024 by default)
        fuzz_setting("index_granularity_bytes", fuzz_rand() % 4 == 0 ? UInt64(0) : UInt64(1) << (fuzz_rand() % 14 + 10));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("lightweight_mutation_projection_mode", String(pickRandomly(fuzz_rand, Strings{"throw", "drop", "rebuild"})));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("map_serialization_version", String(fuzz_rand() % 2 == 0 ? "basic" : "with_buckets"));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("max_avg_part_size_for_too_many_parts", UInt64(fuzz_rand() % (1 << 24)));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("merge_max_block_size", UInt64(1) << (fuzz_rand() % 14));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("merge_max_block_size_bytes", UInt64(1) << (fuzz_rand() % 14));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("merge_with_ttl_timeout", Int64(fuzz_rand() % 7200));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("min_bytes_for_full_part_storage", UInt64(1) << (fuzz_rand() % 14));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("min_bytes_for_wide_part", UInt64(fuzz_rand() % 2));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("min_rows_for_wide_part", UInt64(fuzz_rand() % 2));
    if (fuzz_rand() % 20 == 0)
    {
        static constexpr const char * nullable_serialization_versions[] = {"basic", "allow_sparse", "compact_null_map"};
        fuzz_setting("nullable_serialization_version", String(nullable_serialization_versions[fuzz_rand() % 3]));
    }
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("number_of_partitions_to_consider_for_merge", UInt64(fuzz_rand() % 50 + 1));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("object_serialization_version", String(pickRandomly(fuzz_rand, Strings{"v1", "v2", "v3"})));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting(
            "object_shared_data_serialization_version", String(pickRandomly(fuzz_rand, Strings{"map", "map_with_buckets", "advanced"})));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("parts_to_delay_insert", UInt64(fuzz_rand() % 50 + 1));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("ratio_of_defaults_for_sparse_serialization", Float64(fuzz_rand() % 101) / 100.0);
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("remove_empty_parts", UInt64(0));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("serialization_info_version", String(fuzz_rand() % 2 == 0 ? "basic" : "with_types"));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("string_serialization_version", String(fuzz_rand() % 2 == 0 ? "single_stream" : "with_size_stream"));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("vertical_merge_algorithm_min_bytes_to_activate", UInt64(1) << (fuzz_rand() % 14));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("allow_tuple_element_aggregation", UInt64(fuzz_rand() % 2));
    if (fuzz_rand() % 20 == 0)
        fuzz_setting("materialize_projections_on_insert", UInt64(fuzz_rand() % 2));
}

void QueryFuzzer::fuzzSQLSecurity(ASTSQLSecurity & sql_security)
{
    static constexpr SQLSecurityType security_types[] = {SQLSecurityType::INVOKER, SQLSecurityType::DEFINER, SQLSecurityType::NONE};

    sql_security.type = security_types[fuzz_rand() % std::size(security_types)];
    /// The parser sets the current user for a `DEFINER` without a user
    if (!sql_security.definer)
        sql_security.is_definer_current_user = sql_security.type == SQLSecurityType::DEFINER || fuzz_rand() % 3 == 0;
}

void QueryFuzzer::fuzzRefreshStrategy(ASTRefreshStrategy & strategy, bool allow_incremental)
{
    /// Fuzz the refresh period; occasionally switch it to a calendar (months) interval.
    /// EVERY forbids mixing calendar and clock units, so set exactly one of the two.
    if (strategy.period && fuzz_rand() % 5 == 0)
    {
        if (fuzz_rand() % 20 == 0)
        {
            mutableNode(strategy.period)->interval.seconds = 0;
            mutableNode(strategy.period)->interval.months = static_cast<UInt64>(fuzz_rand() % 12) + 1;
        }
        else
        {
            mutableNode(strategy.period)->interval.months = 0;
            mutableNode(strategy.period)->interval.seconds = static_cast<UInt64>(fuzz_rand() % 3600) + 1;
        }
    }

    /// Fuzz spread (RANDOMIZE FOR jitter); occasionally add one where absent
    if (strategy.spread && fuzz_rand() % 5 == 0)
        mutableNode(strategy.spread)->interval.seconds = static_cast<UInt64>(fuzz_rand() % 300);
    else if (!strategy.spread && fuzz_rand() % 20 == 0)
    {
        auto spread = make_intrusive<ASTTimeInterval>();
        spread->interval.seconds = static_cast<UInt64>(fuzz_rand() % 300) + 1;
        strategy.set(strategy.spread, std::move(spread));
    }

    /// Fuzz the refresh mode. `AppendIncremental` is the last of the three, so dropping it leaves
    /// `Replace` and `AppendFull`. Where the caller cannot introduce it, one that is already there is
    /// kept rather than rewritten: only transitions into it are suppressed.
    if (fuzz_rand() % 10 == 0 && (allow_incremental || strategy.mode != RefreshMode::AppendIncremental))
        strategy.mode = static_cast<RefreshMode>(fuzz_rand() % (allow_incremental ? 3 : 2));

    /// Toggle schedule kind between EVERY and AFTER
    if (strategy.schedule_kind != RefreshScheduleKind::UNKNOWN && fuzz_rand() % 10 == 0)
        strategy.schedule_kind
            = (strategy.schedule_kind == RefreshScheduleKind::EVERY) ? RefreshScheduleKind::AFTER : RefreshScheduleKind::EVERY;

    /// Fuzz offset (EVERY ... OFFSET ...)
    if (strategy.offset && fuzz_rand() % 5 == 0)
        mutableNode(strategy.offset)->interval.seconds = static_cast<UInt64>(fuzz_rand() % 3600);

    /// The parser rejects OFFSET >= period on reparse, so repair the invariant after fuzzing both
    if (strategy.offset && strategy.period && strategy.offset->interval.maxSeconds() >= strategy.period->interval.minSeconds())
        mutableNode(strategy.offset)->interval = CalendarTimeInterval{};

    if (strategy.dependencies && fuzz_rand() % 20 == 0)
    {
        /// Drop the DEPENDS ON list — exercises the dependency-free scheduling path
        auto & ch = strategy.children;
        ch.erase(std::remove_if(ch.begin(), ch.end(), [&](const ASTPtr & c) { return c.get() == strategy.dependencies; }), ch.end());
        strategy.dependencies = nullptr;
    }
    else if (!original_table_name_to_fuzzed.empty() && fuzz_rand() % 20 == 0)
    {
        /// Add a DEPENDS ON entry pointing at a known table — exercises the dependency scheduler,
        /// including cycles when the picked table is itself a refreshable view. Use a live fuzzed
        /// name: DEPENDS ON identifiers are never rewritten by fuzzTableName, so the original
        /// corpus name would not resolve once creates are renamed.
        const auto & fuzzed = std::next(original_table_name_to_fuzzed.begin(), fuzz_rand() % original_table_name_to_fuzzed.size())->second;
        if (!fuzzed.empty())
        {
            auto dep = make_intrusive<ASTIdentifier>(*std::next(fuzzed.begin(), fuzz_rand() % fuzzed.size()));
            if (strategy.dependencies)
                mutableNode(strategy.dependencies)->children.emplace_back(std::move(dep));
            else
            {
                auto list = make_intrusive<ASTExpressionList>();
                list->children.emplace_back(std::move(dep));
                strategy.set(strategy.dependencies, std::move(list));
            }
        }
    }
}

void QueryFuzzer::fuzzCreateQuery(ASTCreateQuery & create)
{
    if (create.columns_list && create.columns_list->columns)
        fuzzColumnDeclarationList(*mutableNode(create.columns_list->columns));

    if (create.columns_list)
        fuzzCodecDeclarations(*mutableNode(create.columns_list));

    if (create.columns_list && create.columns_list->indices)
        fuzzIndexDeclarationList(*mutableNode(create.columns_list->indices));

    if (create.storage && create.storage->engine && create.database && !create.table)
    {
        /// Swap among the parameter-free engines, or to a proxy (`Cluster`, `Remote`, `Overlay`) or a
        /// file-backed (`Filesystem`, `S3`, `URL`) engine, or to `Replicated` (Keeper is in the fuzzer job).
        /// MySQL/PostgreSQL need external servers, so they are left out.
        static const std::unordered_set<String> safe_database_engines = {
            "Atomic",
            "Memory",
            "Dictionary",
#if CLICKHOUSE_CLOUD
            "Shared",
#endif
        };
        static const std::unordered_set<String> proxy_database_engines = {"Cluster", "Remote", "RemoteSecure", "Overlay"};
        static const std::unordered_set<String> storage_database_engines = {"Filesystem", "S3", "URL"};
        auto & engine_name = mutableNode(create.storage->engine)->name;
        if (safe_database_engines.contains(engine_name) && fuzz_rand() % 10 == 0)
        {
            engine_name = pickRandomly(fuzz_rand, safe_database_engines);
            if (const auto & arguments = create.storage->engine->arguments)
                arguments->assumeMutableRef().children.clear();
        }
        else if (fuzz_rand() % (proxy_database_engines.contains(engine_name) ? 5 : 30) == 0)
        {
            fuzzProxyDatabaseEngine(*mutableNode(create.storage));
        }
        else if (fuzz_rand() % (storage_database_engines.contains(engine_name) ? 5 : 30) == 0)
        {
            fuzzStorageDatabaseEngine(*mutableNode(create.storage));
        }
        else if (fuzz_rand() % (engine_name == "Replicated" ? 5 : 30) == 0)
        {
            /// `Replicated(zookeeper_path[, shard_name[, replica_name]])`, missing arguments take the server
            /// defaults. The path is a placeholder, every `Replicated` database gets a unique one when renamed below.
            auto arguments = make_intrusive<ASTExpressionList>();
            const size_t nargs = (fuzz_rand() % 3) + 1;
            arguments->children.push_back(make_intrusive<ASTLiteral>(String()));
            if (nargs > 1)
                arguments->children.push_back(make_intrusive<ASTLiteral>(String(fuzz_rand() % 2 == 0 ? "{shard}" : "s1")));
            if (nargs > 2)
                arguments->children.push_back(
                    make_intrusive<ASTLiteral>(fuzz_rand() % 2 == 0 ? String("{replica}") : "r" + std::to_string(fuzz_rand() % 3)));

            auto * engine = mutableNode(create.storage->engine);
            engine_name = "Replicated";
            if (engine->arguments)
                engine->replace(engine->arguments, std::move(arguments));
            else
                engine->set(engine->arguments, std::move(arguments));
            /// Settings of the previous engine do not apply to `Replicated`
            auto & storage = *mutableNode(create.storage);
            storage.reset(storage.settings);
        }
    }
    else if (create.storage)
    {
        fuzzTableStorage(*mutableNode(create.storage), mutableNode(create.columns_list));
    }

    /// Fuzz the view targets: MV `TO`, window-view `INNER`, and TimeSeries `SAMPLES`/`TAGS`/`METRICS`.
    if (create.targets)
    {
        /// The clauses are formatted in vector order, so shuffling them writes `TAGS`/`METRICS`/
        /// `SAMPLES` (or `TO`/`INNER`) out in an order the parser is unlikely to see otherwise.
        auto & view_targets = mutableNode(create.targets)->targets;
        if (view_targets.size() > 1 && fuzz_rand() % 5 == 0)
            std::shuffle(view_targets.begin(), view_targets.end(), fuzz_rand);

        /// Drop one of several targets, never the only one: a TimeSeries table missing `TAGS` has to
        /// be rejected rather than half-created.
        if (view_targets.size() > 1 && fuzz_rand() % 10 == 0)
        {
            const auto kind = view_targets[fuzz_rand() % view_targets.size()].kind;
            mutableNode(create.targets)->removeTarget(kind);
        }

        /// Iterate kinds rather than `getInnerEngines`, which yields no kind: the engine swaps need
        /// each inner engine paired with that target's own column list.
        for (auto kind : create.targets->getKinds())
            if (auto * inner_storage = mutableNode(create.targets->getInnerEngine(kind)))
                fuzzTableStorage(*inner_storage, mutableNode(create.targets->getInnerColumns(kind)));

        for (auto kind : create.targets->getKinds())
            if (auto * inner_cols = mutableNode(create.targets->getInnerColumns(kind)))
            {
                if (inner_cols->columns)
                    fuzzColumnDeclarationList(*mutableNode(inner_cols->columns));
                fuzzCodecDeclarations(*inner_cols);
                if (inner_cols->indices)
                    fuzzIndexDeclarationList(*mutableNode(inner_cols->indices));
                if (inner_cols->projections)
                    fuzzProjectionDeclarationList(*mutableNode(inner_cols->projections));
            }

        /// Swap an external target (MV/window-view `TO`, TimeSeries Samples/Tags/Metrics) for a fuzzed
        /// clone of the same table, so the push lands in another engine. Inner targets have no
        /// `table_id` and are skipped.
        for (auto kind : create.targets->getKinds())
        {
            const auto table_id = create.targets->getTableID(kind);
            if (table_id.empty() || fuzz_rand() % 5 != 0)
                continue;

            const auto new_table_name = pickFuzzedTableName(table_id.getTableName());
            if (!new_table_name.empty())
                mutableNode(create.targets)->setTableID(kind, StorageID(table_id.database_name, new_table_name));
        }
    }

    /// Fuzz CREATE MATERIALIZED VIEW: toggle POPULATE and refresh strategy parameters
    if (create.is_materialized_view)
    {
        if (fuzz_rand() % 20 == 0)
            create.is_populate = !create.is_populate;

        /// An incremental view starts from a fresh cursor, so a replacement would replay the source
        /// into the target it shares with the view it replaces, and is refused outright.
        if (create.refresh_strategy)
            fuzzRefreshStrategy(*mutableNode(create.refresh_strategy), !create.create_or_replace && !create.replace_view);
    }

    /// Only some objects accept the clause, the others give an ordinary exception. `clone` doesn't copy it for a database
    if (create.sql_security && fuzz_rand() % 20 == 0)
        create.reset(create.sql_security);
    else if (create.sql_security && fuzz_rand() % 10 == 0)
        fuzzSQLSecurity(create.sql_security->assumeMutableRef().as<ASTSQLSecurity &>());
    else if (create.table && !create.sql_security && fuzz_rand() % 50 == 0)
    {
        auto sql_security = make_intrusive<ASTSQLSecurity>();
        fuzzSQLSecurity(*sql_security);
        create.set(create.sql_security, sql_security);
    }

    /// Fuzz the SELECT body of a view definition or CREATE TABLE ... AS SELECT.
    if (create.select)
    {
        for (auto & child : create.children)
        {
            if (child.get() == create.select)
            {
                fuzz(child);
                break;
            }
        }
    }

    /// Fuzz CREATE DICTIONARY: swap layout type and fuzz lifetime
    if (create.is_dictionary && create.dictionary)
    {
        auto & dictionary = *mutableNode(create.dictionary);

        /// Swap layout among parameter-free layout types, to a `range_hashed` one with a `RANGE` clause, or among the
        /// polygon ones. `direct` is the odd one out: it rejects a `LIFETIME` clause as redundant, while every other
        /// layout requires one, so the clause has to move with the layout or the swap is rejected whichever way it goes.
        if (create.dictionary->layout && fuzz_rand() % 5 == 0)
        {
            static const Strings simple_layouts = {"flat", "hashed", "sparse_hashed", "hashed_array", "cache", "direct"};
            static const Strings polygon_layouts = {"polygon", "polygon_index_cell", "polygon_index_each", "polygon_simple"};
            auto & layout = *mutableNode(create.dictionary->layout);
            auto & layout_type = layout.layout_type;
            /// Space-separated like the parser's list: `LAYOUT(X(a 1 b 2))`, a comma is a syntax error
            auto params = make_intrusive<ASTExpressionList>('\0');
            const auto add_param = [&](const String & name, const Field & value)
            {
                auto pair = make_intrusive<ASTPair>();
                pair->first = name;
                pair->set(pair->second, make_intrusive<ASTLiteral>(value));
                params->children.push_back(pair);
            };

            /// The `RANGE(MIN a MAX b)` candidates: non-key attributes of a type a range accepts, or any one 1/10 of the time,
            /// with the type without `Nullable`, since both bounds must have the same one
            std::vector<std::pair<String, String>> range_attributes;
            if (create.dictionary_attributes_list && fuzz_rand() % 4 == 0)
            {
                std::unordered_set<String> key_names;
                if (create.dictionary->primary_key)
                    for (const auto & key : create.dictionary->primary_key->children)
                        if (const auto * ident = key->as<ASTIdentifier>())
                            key_names.insert(ident->name());

                const bool any_type = fuzz_rand() % 10 == 0;
                for (const auto & child : create.dictionary_attributes_list->children)
                {
                    const auto * attr = child->as<ASTDictionaryAttributeDeclaration>();
                    if (!attr || key_names.contains(attr->name))
                        continue;
                    const auto * type = attr->type ? attr->type->as<ASTDataType>() : nullptr;
                    if (type && type->name == "Nullable" && type->getArguments() && !type->getArguments()->children.empty())
                        type = type->getArguments()->children[0]->as<ASTDataType>();
                    if (any_type
                        || (type && !startsWith(type->name, "Interval")
                            && (startsWith(type->name, "Int") || startsWith(type->name, "UInt") || startsWith(type->name, "Float")
                                || startsWith(type->name, "Decimal") || startsWith(type->name, "Date") || startsWith(type->name, "Enum"))))
                        range_attributes.emplace_back(attr->name, type ? type->formatWithSecretsOneLine() : "");
                }
            }

            if (startsWith(Poco::toLower(layout_type), "polygon") && fuzz_rand() % 4 != 0)
            {
                /// Polygon layouts need a single polygon-typed key, so only swap among them
                layout_type = pickRandomly(fuzz_rand, polygon_layouts);
                if (fuzz_rand() % 2 == 0)
                    add_param("store_polygon_key_column", UInt64(fuzz_rand() % 2));
                if (layout_type != "polygon_simple")
                {
                    /// Each level splits a cell into 16: depth 10 with `min_intersections 0` takes over 25 GB for 200 polygons
                    if (fuzz_rand() % 2 == 0)
                        add_param("max_depth", UInt64(fuzz_rand() % 7));
                    if (fuzz_rand() % 2 == 0)
                        add_param("min_intersections", UInt64(std::array{0, 1, 2, 5, 10}[fuzz_rand() % 5]));
                }
                dictionary.reset(dictionary.range);
            }
            else if (!range_attributes.empty())
            {
                /// A composite key needs the complex-key variant
                const bool composite_key = create.dictionary->primary_key && create.dictionary->primary_key->children.size() > 1;
                layout_type = composite_key ? "complex_key_range_hashed" : "range_hashed";
                if (fuzz_rand() % 2 == 0)
                    add_param("range_lookup_strategy", String(fuzz_rand() % 2 == 0 ? "min" : "max"));
                if (fuzz_rand() % 2 == 0)
                    add_param("convert_null_range_bound_to_open", UInt64(fuzz_rand() % 2));

                /// The upper bound has the type of the lower one when possible. Otherwise it is another type, or the same
                /// attribute (`MIN a MAX a`), and both are rejected
                std::shuffle(range_attributes.begin(), range_attributes.end(), fuzz_rand);
                const String & min_type = range_attributes[0].second;
                const auto same_type = std::find_if(
                    range_attributes.begin() + 1, range_attributes.end(), [&](const auto & attr) { return attr.second == min_type; });
                auto range = make_intrusive<ASTDictionaryRange>();
                range->min_attr_name = range_attributes[0].first;
                range->max_attr_name = same_type != range_attributes.end() ? same_type->first : range_attributes.back().first;
                dictionary.setOrReplace(dictionary.range, range);
            }
            else
            {
                layout_type = simple_layouts[fuzz_rand() % simple_layouts.size()];
                /// `cache` requires `SIZE_IN_CELLS`
                if (layout_type == "cache")
                    add_param("size_in_cells", static_cast<UInt64>(fuzz_rand() % 100000));
                /// Only the `range_hashed` layouts accept a `RANGE` clause
                dictionary.reset(dictionary.range);
            }
            if (!params->children.empty())
            {
                layout.setOrReplace(layout.parameters, params);
                layout.has_brackets = true;
            }
            else if (layout.parameters && (startsWith(layout_type, "polygon") || endsWith(layout_type, "range_hashed")))
            {
                /// A polygon or range layout rejects the parameters of another layout, like `SIZE_IN_CELLS`
                layout.reset(layout.parameters);
            }
            if (layout_type == "direct")
            {
                dictionary.reset(dictionary.lifetime);
            }
            else if (!create.dictionary->lifetime)
            {
                auto lifetime = make_intrusive<ASTDictionaryLifetime>();
                lifetime->max_sec = static_cast<UInt64>(fuzz_rand() % 3600) + 1;
                lifetime->min_sec = fuzz_rand() % (lifetime->max_sec + 1);
                dictionary.set(dictionary.lifetime, lifetime);
            }
        }

        /// Shuffle composite PRIMARY KEY column order
        if (create.dictionary->primary_key && create.dictionary->primary_key->children.size() > 1 && fuzz_rand() % 10 == 0)
        {
            auto & key_columns = mutableNode(create.dictionary->primary_key)->children;
            std::shuffle(key_columns.begin(), key_columns.end(), fuzz_rand);
        }

        /// Fuzz lifetime bounds
        if (create.dictionary->lifetime && fuzz_rand() % 5 == 0)
        {
            const UInt64 new_max = static_cast<UInt64>(fuzz_rand() % 3600) + 1;
            const UInt64 new_min = fuzz_rand() % (new_max + 1);
            mutableNode(create.dictionary->lifetime)->min_sec = new_min;
            mutableNode(create.dictionary->lifetime)->max_sec = new_max;
        }

        /// Fuzz RANGE bounds for range_hashed dictionaries: swap min/max attribute names
        if (create.dictionary->range && fuzz_rand() % 10 == 0)
        {
            auto & range = *mutableNode(create.dictionary->range);
            std::swap(range.min_attr_name, range.max_attr_name);
        }

        if (create.dictionary->layout && create.dictionary->layout->parameters && fuzz_rand() % 5 == 0)
            fuzzDictionaryLayout(*mutableNode(create.dictionary->layout));

        if (create.dictionary->source && fuzz_rand() % 5 == 0)
            fuzzDictionarySource(*mutableNode(create.dictionary->source));

    }

    /// Fuzz dictionary attribute flags, default values, and expressions
    if (create.is_dictionary && create.dictionary_attributes_list)
    {
        /// Attribute order defines the dictionary structure and how it lines up with the source
        auto & attributes = mutableNode(create.dictionary_attributes_list)->children;
        if (attributes.size() > 1 && fuzz_rand() % 10 == 0)
            std::shuffle(attributes.begin(), attributes.end(), fuzz_rand);

        for (const auto & child : create.dictionary_attributes_list->children)
        {
            auto * attr = child->assumeMutableRef().as<ASTDictionaryAttributeDeclaration>();
            if (!attr)
                continue;

            /// Toggle injective: affects GROUP BY optimization
            if (fuzz_rand() % 10 == 0)
                attr->injective = !attr->injective;

            /// Toggle hierarchical: enables dictGetHierarchy / dictIsIn
            if (fuzz_rand() % 20 == 0)
                attr->hierarchical = !attr->hierarchical;

            /// Toggle bidirectional (only meaningful with hierarchical)
            if (attr->hierarchical && fuzz_rand() % 10 == 0)
                attr->bidirectional = !attr->bidirectional;

            /// Toggle is_object_id (MongoDB ObjectID attribute)
            if (fuzz_rand() % 50 == 0)
                attr->is_object_id = !attr->is_object_id;

            /// Fuzz default value literal
            if (attr->default_value && fuzz_rand() % 5 == 0)
            {
                if (auto * lit = attr->default_value->assumeMutableRef().as<ASTLiteral>())
                    lit->value = fuzzField(lit->value);
            }

            /// Fuzz EXPRESSION — computed attribute expression, previously unvisited
            if (attr->expression)
                fuzz(attr->expression);
        }
    }

    /// Cycle the replace form (CREATE / REPLACE / CREATE OR REPLACE); enabling any clears
    /// IF NOT EXISTS.
    if (!create.attach && !create.isTemporary() && fuzz_rand() % 30 == 0)
    {
        if (create.is_ordinary_view || create.is_materialized_view)
        {
            create.replace_view = !create.replace_view;
            if (create.replace_view)
                create.if_not_exists = false;
        }
        else
        {
            const int form = create.is_dictionary ? 2 * (fuzz_rand() % 2) : fuzz_rand() % 3;
            create.replace_table = form > 0;
            create.create_or_replace = form == 2;
            if (form > 0)
                create.if_not_exists = false;
        }
    }

    /// Toggle IF NOT EXISTS (does not parse together with the replace forms)
    if (!create.replace_table && !create.create_or_replace && !create.replace_view && fuzz_rand() % 30 == 0)
        create.if_not_exists = !create.if_not_exists;

    const auto random_uuid = [&]
    {
        UUID new_uuid;
        UUIDHelpers::getHighBytes(new_uuid) = fuzz_rand();
        UUIDHelpers::getLowBytes(new_uuid) = fuzz_rand();
        return new_uuid;
    };
    /// Toggle the explicit UUID clause (add a random UUID or drop it); not valid for TEMPORARY.
    if (!create.isTemporary() && fuzz_rand() % 30 == 0)
    {
        if (create.uuid != UUIDHelpers::Nil)
        {
            create.uuid = UUIDHelpers::Nil;
            create.has_uuid = false;
            create.has_uuid_clause = false;
        }
        else
        {
            create.uuid = random_uuid();
            create.has_uuid = true;
            create.has_uuid_clause = true;
        }
    }
    /// Otherwise redraw it: the query is renamed below, and a copy keeping the original's UUID is rejected (`Code: 57`)
    else if (create.uuid != UUIDHelpers::Nil)
    {
        create.uuid = random_uuid();
    }
    /// The inner target tables of a CREATE too. An ATTACH names inner tables that exist, so it keeps them
    if (create.targets && !create.attach)
        for (const auto kind : create.targets->getKinds())
            if (create.targets->hasInnerUUID(kind))
                mutableNode(create.targets)->setInnerUUID(kind, random_uuid());

    /// ATTACH ... AS [NOT] REPLICATED: plain-table ATTACH only, mutually exclusive with FROM 'path';
    /// cleared on CREATE so a toggled-out query does not emit a stray AS REPLICATED.
    if (create.attach && create.table && !create.isView() && !create.is_dictionary)
    {
        if (fuzz_rand() % 20 == 0)
        {
            if (create.attach_as_replicated.has_value() && fuzz_rand() % 3 == 0)
                create.attach_as_replicated.reset();
            else
            {
                create.attach_as_replicated = (fuzz_rand() % 2 == 0);
                create.has_attach_from_path = false;
                create.attach_from_path.clear();
            }
        }
    }
    else if (create.attach_as_replicated.has_value())
        create.attach_as_replicated.reset();

    /// Toggle EMPTY (skips the initial insert), mutually exclusive with CLONE. Only regular
    /// tables, inner-engine MVs and refreshable TO-target MVs accept it;
    /// ordinary views and plain TO-target MVs reject it, so restrict the toggle to the rest.
    const bool empty_form_ok = create.select
        && (create.is_materialized_view_with_inner_table()
            || (create.is_materialized_view_with_external_target() && create.refresh_strategy)
            || (!create.isView() && !create.is_dictionary));
    if (empty_form_ok && fuzz_rand() % 20 == 0)
    {
        create.is_create_empty = !create.is_create_empty;
        if (create.is_create_empty)
            create.is_clone_as = false;
    }

    /// Toggle AS <table> ↔ CLONE AS <table> (CLONE requires a source table of the same engine family)
    if (!create.as_table.empty() && fuzz_rand() % 20 == 0)
    {
        create.is_clone_as = !create.is_clone_as;
        if (create.is_clone_as)
            create.is_create_empty = false;
    }

    /// Swap the CLONE/AS source table with a random known fuzzed table name.
    if (!create.as_table.empty() && !original_table_name_to_fuzzed.empty() && fuzz_rand() % 20 == 0)
    {
        const auto & fuzzed = std::next(original_table_name_to_fuzzed.begin(), fuzz_rand() % original_table_name_to_fuzzed.size())->second;
        if (!fuzzed.empty())
        {
            create.as_table = *std::next(fuzzed.begin(), fuzz_rand() % fuzzed.size());
            create.as_database.clear();
        }
    }

    /// VIEW -> MATERIALIZED VIEW, one way only: the reverse would render stale MV clauses, and
    /// TEMPORARY MATERIALIZED VIEW does not parse. Without ENGINE / TO the flip exercises the
    /// inner-target validation.
    if (create.is_ordinary_view && !create.storage && !create.isTemporary() && fuzz_rand() % 50 == 0)
    {
        create.is_ordinary_view = false;
        create.is_materialized_view = true;
    }

    /// CREATE VIEW v (a, b) AS ...: drop or shuffle the column aliases
    if (create.aliases_list)
    {
        auto & als = mutableNode(create.aliases_list)->children;
        if (als.size() > 1 && fuzz_rand() % 50 == 0)
            als.erase(als.begin() + fuzz_rand() % als.size());
        if (als.size() > 1 && fuzz_rand() % 50 == 0)
            std::shuffle(als.begin(), als.end(), fuzz_rand);
    }

    /// Fuzz an existing COMMENT literal or add one — exercises metadata escaping and persistence
    if (create.comment)
    {
        auto * lit = create.comment->assumeMutableRef().as<ASTLiteral>();
        if (lit && fuzz_rand() % 5 == 0)
            lit->value = fuzzField(lit->value);
    }
    else if (fuzz_rand() % 30 == 0)
        create.set(create.comment, make_intrusive<ASTLiteral>(fuzzField(String("fuzzed comment"))));


    /// Drop storage clauses: each is optional and null-checked by formatImpl
    if (create.storage)
    {
        auto & storage = *mutableNode(create.storage);

        /// Helper: remove a raw-pointer child from storage->children and null it.
        /// Generic over the pointee type: `engine` is `const ASTFunction *`, the rest are `const IAST *`.
        auto drop_storage_clause = [&](auto *& ptr)
        {
            if (!ptr)
                return;
            auto & ch = storage.children;
            ch.erase(std::remove_if(ch.begin(), ch.end(), [&](const ASTPtr & c) { return c.get() == ptr; }), ch.end());
            ptr = nullptr;
        };

        if (fuzz_rand() % 50 == 0)
            drop_storage_clause(storage.sample_by);
        if (fuzz_rand() % 50 == 0)
            drop_storage_clause(storage.primary_key);
        if (fuzz_rand() % 50 == 0)
            drop_storage_clause(storage.ttl_table);
        if (fuzz_rand() % 50 == 0)
            drop_storage_clause(storage.unique_key);
        /// PARTITION BY removal is rarer — changes table sharding fundamentally
        if (fuzz_rand() % 100 == 0)
            drop_storage_clause(storage.partition_by);
        /// With PRIMARY KEY still present the sorting key defaults to it (valid DDL);
        /// without either, this hits the "ORDER BY or PRIMARY KEY required" rejection
        if (fuzz_rand() % 100 == 0)
            drop_storage_clause(storage.order_by);
        /// No ENGINE clause falls back to the `default_table_engine` setting. A copy `AS <table>` would get the source's
        /// engine with its arguments and settings instead, its Keeper path included
        if (fuzz_rand() % 100 == 0 && create.as_table.empty())
            drop_storage_clause(storage.engine);

        /// TTL rules are applied in the order they are declared, so permuting them changes
        /// which rule wins for a row that several of them match
        if (create.storage->ttl_table && create.storage->ttl_table->children.size() > 1 && fuzz_rand() % 50 == 0)
        {
            auto & ttl_rules = mutableNode(create.storage->ttl_table)->children;
            std::shuffle(ttl_rules.begin(), ttl_rules.end(), fuzz_rand);
        }

        /// Add missing key clauses (the drops above only remove them); the fuzzer could otherwise
        /// never introduce them. Skipped for CREATE DATABASE, whose parser accepts no key clauses.
        if (create.table)
        {
            /// Prefer the table's own columns so many added keys are valid
            auto random_key_expr = [&]() -> ASTPtr
            {
                Strings names;
                if (create.columns_list && create.columns_list->columns)
                    for (const auto & col_ast : create.columns_list->columns->children)
                        if (const auto * col = col_ast->as<ASTColumnDeclaration>())
                            names.push_back(col->name);
                if (!names.empty() && fuzz_rand() % 4 != 0)
                    return make_intrusive<ASTIdentifier>(pickRandomly(fuzz_rand, names));
                return getRandomColumnLike();
            };

            /// getRandomColumnLike may return nullptr when the pool is empty
            auto add_storage_clause = [&](const IAST *& ptr, const ASTPtr & expr)
            {
                if (expr)
                    storage.set(ptr, expr);
            };

            /// ASC/DESC wrappers only parse inside ORDER BY, so they can't be cloned into PRIMARY KEY
            auto order_by_has_direction = [&]
            {
                const auto * order_by = create.storage->order_by;
                if (order_by->as<ASTStorageOrderByElement>())
                    return true;
                if (const auto * fn = order_by->as<ASTFunction>(); fn && fn->name == "tuple" && fn->arguments)
                    for (const auto & child : fn->arguments->children)
                        if (child->as<ASTStorageOrderByElement>())
                            return true;
                return false;
            };

            if (!create.storage->partition_by && fuzz_rand() % 50 == 0)
                add_storage_clause(storage.partition_by, random_key_expr());
            if (!create.storage->order_by && fuzz_rand() % 50 == 0)
                add_storage_clause(storage.order_by, fuzz_rand() % 3 == 0 ? makeASTFunction("tuple") : random_key_expr());
            /// PRIMARY KEY cloned from ORDER BY is a valid prefix; a lone PRIMARY KEY is valid too
            if (!create.storage->primary_key && fuzz_rand() % 50 == 0)
            {
                ASTPtr pk;
                if (create.storage->order_by && !order_by_has_direction() && fuzz_rand() % 2 == 0)
                    pk = create.storage->order_by->clone();
                else
                    pk = random_key_expr();
                add_storage_clause(storage.primary_key, pk);
            }
            if (!create.storage->unique_key && fuzz_rand() % 100 == 0)
                add_storage_clause(storage.unique_key, random_key_expr());

            /// set() appends to children; restore the canonical order expected by clone/format/hash
            storage.normalizeChildrenOrder();
        }

        /// Introduce DESC on individual MergeTree ORDER BY key columns.
        /// The parser strips ASTStorageOrderByElement wrappers when all directions are ASC
        /// (all-or-nothing rule: KeyDescription expects either all wrapped or none).
        /// So for the common all-ASC case there are no ASTStorageOrderByElement nodes and the
        /// arm in fuzz() that toggles direction never fires.  Wrap the key elements here to
        /// let the fuzzer produce mixed-direction keys from scratch.
        if (create.storage->order_by && fuzz_rand() % 5 == 0)
        {
            const auto * tuple_fn = create.storage->order_by->as<ASTFunction>();
            if (tuple_fn && tuple_fn->name == "tuple" && tuple_fn->arguments)
            {
                bool any_wrapped = false;
                for (const auto & child : tuple_fn->arguments->children)
                    if (child->as<ASTStorageOrderByElement>())
                    {
                        any_wrapped = true;
                        break;
                    }

                if (!any_wrapped)
                {
                    for (auto & child : tuple_fn->arguments->assumeMutableRef().children)
                    {
                        auto elem = make_intrusive<ASTStorageOrderByElement>();
                        elem->direction = (fuzz_rand() % 2 == 0) ? 1 : -1;
                        elem->children.push_back(child);
                        child = elem;
                    }
                }
            }
            /// A single key is no tuple: `ORDER BY c0` parses to the bare expression and only
            /// `ORDER BY c0 DESC` keeps a wrapper.  DESC is the only direction worth introducing,
            /// because formatImpl prints nothing for ASC, so such a wrapper is not even visible.
            else if (!create.storage->order_by->as<ASTStorageOrderByElement>())
            {
                auto elem = make_intrusive<ASTStorageOrderByElement>();
                elem->direction = -1;
                elem->children.push_back(create.storage->order_by->ptr());
                storage.replace(storage.order_by, elem);
            }
        }

        /// Fuzz the expressions inside ORDER BY, PARTITION BY, PRIMARY KEY, SAMPLE BY and TTL
        for (auto & child : storage.children)
        {
            if (child.get() == create.storage->engine)
                continue;
            /// fuzz() may replace the node, so keep the raw pointers (order_by, partition_by...) valid
            const IAST * old_ptr = child.get();
            fuzz(child);
            if (child.get() != old_ptr)
                storage.updatePointerToChild(old_ptr, child);
        }
    }
    /// Fuzz the AS table_function(...) argument list for CREATE TABLE ... AS <function>.
    if (create.as_table_function)
    {
        for (auto & child : create.children)
        {
            if (child.get() == create.as_table_function)
            {
                /// fuzz() may replace the node (e.g. the -State wrappers), keep as_table_function on it
                const IAST * old_ptr = child.get();
                fuzzTableFunctionName(child);
                fuzz(child);
                if (child.get() != old_ptr)
                    create.updatePointerToChild(old_ptr, child);
                break;
            }
        }
    }

    if (create.columns_list && create.columns_list->projections)
        fuzzProjectionDeclarationList(*mutableNode(create.columns_list->projections));

    /// Fuzz constraints: toggle CHECK ↔ ASSUME and fuzz the predicate expression
    if (create.columns_list && create.columns_list->constraints)
    {
        for (const auto & con_ast : create.columns_list->constraints->children)
        {
            auto * constraint = con_ast->assumeMutableRef().as<ASTConstraintDeclaration>();
            if (!constraint)
                continue;

            /// ASSUME constraints feed the `optimize_using_constraints` optimizer machinery
            if (fuzz_rand() % 10 == 0)
                constraint->type = constraint->type == ASTConstraintDeclaration::Type::CHECK ? ASTConstraintDeclaration::Type::ASSUME
                                                                                             : ASTConstraintDeclaration::Type::CHECK;

            for (auto & child : constraint->children)
            {
                if (child.get() == constraint->expr)
                {
                    fuzz(child);
                    /// fuzz() may replace the node, so re-point the raw child pointer
                    constraint->expr = child.get();
                    break;
                }
            }
        }
    }

    /// Drop a random constraint (exercises constraint removal path)
    if (create.columns_list && create.columns_list->constraints && !create.columns_list->constraints->children.empty()
        && fuzz_rand() % 50 == 0)
    {
        auto & cons = mutableNode(create.columns_list->constraints)->children;
        cons.erase(cons.begin() + fuzz_rand() % cons.size());
    }

    /// A `CREATE DATABASE` gets a fuzzed database name: the seed has just created the original one.
    const bool is_database = create.database && !create.table;
    auto original_name = getOriginalTableName(is_database ? create.getDatabase() : create.getTable());
    auto new_name = nextFuzzedTableName(original_name);

    /// Occasionally wrap a live fuzzed clone of this table in a Distributed/Remote/RemoteSecure/Buffer/
    /// Alias/Merge engine, dropping the (now inferred) column list and the key clauses these engines reject.
    /// Target a previously created __fuzz_ name: creates are renamed, so the corpus name rarely exists.
    const auto wrap_targets = original_table_name_to_fuzzed.find(original_name);
    if (create.storage && create.storage->engine && create.columns_list && create.table && !create.select && !create.isView()
        && !create.is_dictionary && wrap_targets != original_table_name_to_fuzzed.end() && !wrap_targets->second.empty()
        && fuzz_rand() % 50 == 0)
    {
        const auto & targets = wrap_targets->second;
        const String & target_name = *std::next(targets.begin(), fuzz_rand() % targets.size());
        ASTPtr db_arg = makeDatabaseArgument(create.getDatabase());
        ASTPtr table_arg = make_intrusive<ASTLiteral>(target_name);
        ASTPtr new_engine;
        switch (fuzz_rand() % 6)
        {
            case 0:
                /// Remote(addresses, db, table)
                new_engine = makeASTFunction("Remote", make_intrusive<ASTLiteral>(String("127.0.0.1")), db_arg, table_arg);
                break;
            case 1:
                /// RemoteSecure(addresses, db, table)
                new_engine = makeASTFunction("RemoteSecure", make_intrusive<ASTLiteral>(String("127.0.0.1:9440")), db_arg, table_arg);
                break;
            case 2:
                /// Buffer(db, table, num_buckets, min_time, max_time, min_rows, max_rows, min_bytes, max_bytes)
                new_engine = makeASTFunction(
                    "Buffer",
                    db_arg,
                    table_arg,
                    make_intrusive<ASTLiteral>(UInt64(1)),
                    make_intrusive<ASTLiteral>(UInt64(1)),
                    make_intrusive<ASTLiteral>(UInt64(10)),
                    make_intrusive<ASTLiteral>(UInt64(10000)),
                    make_intrusive<ASTLiteral>(UInt64(1000000)),
                    make_intrusive<ASTLiteral>(UInt64(10000000)),
                    make_intrusive<ASTLiteral>(UInt64(100000000)));
                break;
            case 3:
                /// Alias(table): resolves the target in this table's own database.
                new_engine = makeASTFunction("Alias", table_arg);
                break;
            case 4:
                /// Merge(db, tables_regexp): anchored to match only the target table.
                new_engine = makeASTFunction("Merge", db_arg, make_intrusive<ASTLiteral>("^" + target_name + "$"));
                break;
            default:
                /// Distributed(cluster, db, table) reads from a configured cluster.
                new_engine = makeASTFunction(
                    "Distributed",
                    make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, distributedClusterNames()))),
                    db_arg,
                    table_arg);
                break;
        }

        /// Reset every storage clause (these engines take no key clauses or MergeTree settings),
        /// then reattach only the new engine.
        auto & storage = *mutableNode(create.storage);
        storage.engine = nullptr;
        storage.partition_by = nullptr;
        storage.primary_key = nullptr;
        storage.order_by = nullptr;
        storage.sample_by = nullptr;
        storage.ttl_table = nullptr;
        storage.unique_key = nullptr;
        storage.settings = nullptr;
        storage.children.clear();
        storage.set(storage.engine, new_engine);

        /// Drop the explicit column list; the structure is inferred from the destination table.
        auto & ch = create.children;
        ch.erase(std::remove_if(ch.begin(), ch.end(), [&](const ASTPtr & c) { return c.get() == create.columns_list; }), ch.end());
        create.columns_list = nullptr;
    }

    if (is_database)
    {
        /// A unique Keeper path, as for tables: a copy keeping the original's collides with its replica (`REPLICA_ALREADY_EXISTS`,
        /// which the BuzzHouse health check reports). Without arguments, the default path's `{uuid}` is rejected
        if (auto * engine = create.storage ? mutableNode(create.storage->engine) : nullptr; engine && engine->name == "Replicated")
        {
            ASTPtr path = make_intrusive<ASTLiteral>("/clickhouse/databases/fuzz_" + std::to_string(fuzz_rand()));
            if (!engine->arguments)
                engine->set(engine->arguments, make_intrusive<ASTExpressionList>());
            if (engine->arguments->children.empty())
                engine->arguments->assumeMutableRef().children.push_back(std::move(path));
            else
                engine->arguments->assumeMutableRef().children.front() = std::move(path);
        }
        create.setDatabase(new_name);
        return;
    }
    create.setTable(new_name);
    if (!register_fuzzed_tables)
        return;

    SipHash sip_hash;
    sip_hash.update(original_name);
    if (create.columns_list)
        create.columns_list->updateTreeHash(sip_hash, /*ignore_aliases=*/true);
    if (create.storage)
        create.storage->updateTreeHash(sip_hash, /*ignore_aliases=*/true);

    const auto hash = getSipHash128AsPair(sip_hash);

    /// Save only tables with unique definition.
    if (created_tables_hashes.insert(hash).second)
        original_table_name_to_fuzzed[original_name].insert(new_name);
}

static const Strings & statTypes()
{
    static const Strings stat_types = {"tdigest", "countmin", "basic", "uniq", "uniq_v2", "nullcount"};
    return stat_types;
}

void QueryFuzzer::fuzzCodecFunction(ASTFunction & codec_fn, bool always)
{
    if (codec_fn.name != "CODEC" || !codec_fn.arguments || (!always && fuzz_rand() % 5 != 0))
        return;

    codec_fn.arguments->assumeMutableRef().children.clear();

    static const Strings pool
        = {"NONE",
           "LZ4",
           "LZ4HC",
           "ZSTD",
           "ZXC",
           "GDeflate",
           "MinLZ",
           "MISA77",
           "AES_128_GCM_SIV",
           "AES_256_GCM_SIV",
           "Delta",
           "DoubleDelta",
           "T64",
           "GCD",
           "Gorilla",
           "FPC",
           "ALP",
           "PCO",
           "SZ3",
           "Wallaby",
           "Quantized"};

    /// `Quantized` is declarative: it changes the serialization, so `FirstApplicable` rejects it.
    static const Strings pool_without_declarative = [&]
    {
        Strings res = pool;
        std::erase(res, "Quantized");
        return res;
    }();

    auto make_codec = [&](bool allow_declarative) -> ASTPtr
    {
        const String chosen = pickRandomly(fuzz_rand, allow_declarative ? pool : pool_without_declarative);
        if (fuzz_rand() % 10 == 0)
        {
            /// Out-of-range integer arguments, e.g. `Delta(0)`, `DoubleDelta(255)`, `GCD(1)` or `ZSTD(1, UINT64_MAX)`
            auto codec = makeASTFunction(chosen, make_intrusive<ASTLiteral>(getRandomField(0)));
            if (fuzz_rand() % 3 == 0)
                codec->mutableChild(codec->arguments).children.push_back(make_intrusive<ASTLiteral>(getRandomField(0)));
            return codec;
        }
        if (chosen == "ZSTD" && fuzz_rand() % 2 == 0)
        {
            auto level = make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 22 + 1));
            if (fuzz_rand() % 2 == 0)
            {
                /// Optional second argument: zstd window log; 0 means the library default.
                /// Interacts with the `zstd_window_log_max` setting on the read side.
                const UInt64 window_log = (fuzz_rand() % 2 == 0) ? 0 : (fuzz_rand() % 22 + 10);
                return makeASTFunction("ZSTD", level, make_intrusive<ASTLiteral>(window_log));
            }
            else
                return makeASTFunction("ZSTD", level);
        }
        else if (chosen == "LZ4HC" && fuzz_rand() % 2 == 0)
            return makeASTFunction("LZ4HC", make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 12 + 1)));
        else if (chosen == "ZXC" && fuzz_rand() % 2 == 0)
            /// Optional compression level, 1 (fastest) to 7 (max density); default is 3.
            return makeASTFunction("ZXC", make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 7 + 1)));
        else if (chosen == "PCO" && fuzz_rand() % 2 == 0)
            /// Optional compression level, 0 to 12; default is 8.
            return makeASTFunction("PCO", make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 13)));
        else if (chosen == "GDeflate" && fuzz_rand() % 2 == 0)
            /// Optional compression level, 1 (fastest) to 12 (densest); default is 6.
            return makeASTFunction("GDeflate", make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 12 + 1)));
        else if (chosen == "MinLZ" && fuzz_rand() % 2 == 0)
        {
            /// Optional compression level: -1, 1 or 2 for classic blocks, 4 to 7 add entropy coding; default is 1.
            static const Int64 minlz_levels[] = {-1, 1, 2, 4, 5, 6, 7};
            return makeASTFunction("MinLZ", make_intrusive<ASTLiteral>(minlz_levels[fuzz_rand() % std::size(minlz_levels)]));
        }
        else if (chosen == "MISA77" && fuzz_rand() % 2 == 0)
        {
            /// Optional compression level: 1 to 6 (pure LZ) or 11 to 13 (with entropy coding); default is 3.
            const UInt64 level = fuzz_rand() % 9;
            return makeASTFunction("MISA77", make_intrusive<ASTLiteral>(level < 6 ? level + 1 : level + 5));
        }
        else if ((chosen == "Delta" || chosen == "DoubleDelta" || chosen == "Gorilla") && fuzz_rand() % 2 == 0)
        {
            /// Optional data byte-size argument, shared by the three delta-style codecs.
            static const UInt64 delta_sizes[] = {1, 2, 4, 8};
            return makeASTFunction(chosen, make_intrusive<ASTLiteral>(delta_sizes[fuzz_rand() % 4]));
        }
        else if (chosen == "FPC" && fuzz_rand() % 2 == 0)
            return makeASTFunction(
                "FPC",
                make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 28 + 1)),
                make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 2 == 0 ? 4 : 8)));
        else if (chosen == "T64" && fuzz_rand() % 2 == 0)
        {
            /// Transposition variant; the `_mask` ones keep only the bits that differ in a block
            static const char * t64_variants[] = {"bit", "byte", "bit_mask", "byte_mask"};
            return makeASTFunction("T64", make_intrusive<ASTLiteral>(String(t64_variants[fuzz_rand() % std::size(t64_variants)])));
        }
        else if (chosen == "ALP" && fuzz_rand() % 2 == 0)
        {
            /// Optional encoding variant; must be a bare identifier, not a literal.
            static const char * alp_variants[] = {"AUTO", "STD", "RD"};
            return makeASTFunction("ALP", make_intrusive<ASTIdentifier>(String(alp_variants[fuzz_rand() % std::size(alp_variants)])));
        }
        else if (chosen == "SZ3" && fuzz_rand() % 2 == 0)
        {
            /// Lossy float-only codec: SZ3('<algorithm>', '<error_bound_mode>', <error_value>).
            /// All three arguments are required together; the value must be finite and positive.
            static const char * sz3_algorithms[] = {"ALGO_LORENZO_REG", "ALGO_INTERP_LORENZO", "ALGO_INTERP"};
            static const char * sz3_error_modes[] = {"ABS", "REL", "PSNR", "ABS_AND_REL"};
            static const Float64 sz3_error_values[] = {0.0001, 0.001, 0.01, 0.1, 1.0};
            return makeASTFunction(
                "SZ3",
                make_intrusive<ASTLiteral>(String(sz3_algorithms[fuzz_rand() % std::size(sz3_algorithms)])),
                make_intrusive<ASTLiteral>(String(sz3_error_modes[fuzz_rand() % std::size(sz3_error_modes)])),
                make_intrusive<ASTLiteral>(sz3_error_values[fuzz_rand() % std::size(sz3_error_values)]));
        }
        else if (chosen == "Quantized")
        {
            /// Vector-quantization codec for Array(Float32/Float64/BFloat16) columns; arguments are mandatory.
            /// Quantized(method, dimensions[, ...]); use a multiple of 8 for dimensions so every method accepts it.
            static const char * quant_methods[] = {"turboquant", "rabitq", "int8", "prefix", "product"};
            const String method = quant_methods[fuzz_rand() % std::size(quant_methods)];
            const UInt64 dimensions = (fuzz_rand() % 64 + 1) * 8;
            if (method == "prefix")
                /// Quantized('prefix', dimensions, leading_dimensions in [1, dimensions], 'int8'|'bf16').
                return makeASTFunction(
                    "Quantized",
                    make_intrusive<ASTLiteral>(String("prefix")),
                    make_intrusive<ASTLiteral>(dimensions),
                    make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % dimensions + 1)),
                    make_intrusive<ASTLiteral>(String(fuzz_rand() % 2 == 0 ? "int8" : "bf16")));
            else if (method == "product")
            {
                /// Quantized('product', dimensions, nbits in [1, 16], m > 0 dividing dimensions).
                /// Keep nbits <= 8 so the codebook stays within MAX_FIXEDSTRING_SIZE.
                static const UInt64 subspaces[] = {1, 2, 4, 8};
                return makeASTFunction(
                    "Quantized",
                    make_intrusive<ASTLiteral>(String("product")),
                    make_intrusive<ASTLiteral>(dimensions),
                    make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 8 + 1)),
                    make_intrusive<ASTLiteral>(subspaces[fuzz_rand() % std::size(subspaces)]));
            }
            else
                return makeASTFunction("Quantized", make_intrusive<ASTLiteral>(method), make_intrusive<ASTLiteral>(dimensions));
        }
        else
            return makeASTFunction(chosen);
    };

    if (fuzz_rand() % 4 != 0)
    {
        codec_fn.arguments->assumeMutableRef().children.push_back(make_codec(true));
        return;
    }

    /// `FirstApplicable` uses the first alternative that applies to the column type, and an alternative can be
    /// a `Multiple` chain. Without a general codec at the end, no alternative may apply, which is an error.
    auto first_applicable = makeASTFunction("FirstApplicable");
    auto & first_applicable_args = first_applicable->mutableChild(first_applicable->arguments).children;
    const size_t alternatives = fuzz_rand() % 3 + 1;
    for (size_t i = 0; i < alternatives; ++i)
    {
        if (fuzz_rand() % 4 == 0)
            first_applicable_args.push_back(makeASTFunction("Multiple", make_codec(false), make_codec(false)));
        else
            first_applicable_args.push_back(make_codec(false));
    }
    if (fuzz_rand() % 5 != 0)
        first_applicable_args.push_back(makeASTFunction(fuzz_rand() % 2 == 0 ? "ZSTD" : "LZ4"));
    codec_fn.arguments->assumeMutableRef().children.push_back(first_applicable);
}

void QueryFuzzer::fuzzColumnDeclaration(ASTColumnDeclaration & column)
{
    const auto parse_clause = [](IParser & parser, const String & text)
    {
        return parseQuery(parser, text, DBMS_DEFAULT_MAX_QUERY_SIZE, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    };

    /// A column that takes its type from the default expression gets an explicit one, which may not match it
    if (!column.getType() && fuzz_rand() % 30 == 0)
    {
        ParserDataType parser;
        column.setType(parse_clause(parser, getRandomType()->getName()));
    }

    if (auto type = column.getType())
    {
        auto data_type = fuzzDataType(DataTypeFactory::instance().get(type));

        ParserDataType parser;
        column.setType(parseQuery(
            parser, data_type->getName(), DBMS_DEFAULT_MAX_QUERY_SIZE, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS));
    }

    if (auto stats = column.getStatisticsDesc())
    {
        const auto * stats_decl = stats->as<ASTStatisticsDeclaration>();
        if (stats_decl && stats_decl->types)
        {
            for (const auto & type_ast : stats_decl->types->children)
            {
                if (auto * fn = type_ast->assumeMutableRef().as<ASTFunction>(); fn && fuzz_rand() % 5 == 0)
                    fn->name = pickRandomly(fuzz_rand, statTypes());
            }
        }
    }

    if (auto codec = column.getCodec())
        if (auto * codec_fn = codec->assumeMutableRef().as<ASTFunction>())
            fuzzCodecFunction(*codec_fn);

    /// Give a column one of the clauses it does not have, so a table or a table function structure without them gets them too
    if (column.getType() && fuzz_rand() % 30 == 0)
    {
        switch (fuzz_rand() % 5)
        {
            case 0:
                if (!column.getComment())
                    column.setComment(make_intrusive<ASTLiteral>(getRandomField(2)));
                break;
            case 1:
                if (!column.getCodec())
                {
                    /// An empty declaration from the parser, filled with a random codec
                    ParserCodec parser;
                    auto codec = parse_clause(parser, "(NONE)");
                    fuzzCodecFunction(codec->as<ASTFunction &>(), /*always=*/ true);
                    column.setCodec(std::move(codec));
                }
                break;
            case 2:
                if (!column.getStatisticsDesc())
                {
                    ParserStatisticsType parser;
                    column.setStatisticsDesc(parse_clause(parser, "(" + pickRandomly(fuzz_rand, statTypes()) + ")"));
                }
                break;
            case 3:
                if (!column.getTTL())
                    column.setTTL(makeASTFunction("plus", makeASTFunction("now"), make_intrusive<ASTLiteral>(getRandomField(0))));
                break;
            default:
                if (!column.getSettings())
                {
                    static const Strings settings = {"max_compress_block_size = 1000", "min_compress_block_size = 1"};
                    ParserSetQuery parser(/* parse_only_internals_ = */ true, /* shorthand_syntax_ = */ false);
                    column.setSettings(parse_clause(parser, pickRandomly(fuzz_rand, settings)));
                }
                break;
        }
    }

    /// Drop the default of a column. It has a type, so the declaration stays valid
    if (column.getType() && column.getDefaultExpression() && column.default_specifier != ColumnDefaultSpecifier::AutoIncrement
        && fuzz_rand() % 30 == 0)
    {
        column.resetDefaultExpression();
        column.default_specifier = ColumnDefaultSpecifier::Empty;
        column.ephemeral_default = false;
    }
    /// Give a column without a default one, so a table or a table function structure that has none gets them too
    else if (column.default_specifier == ColumnDefaultSpecifier::Empty && column.getType() && !column.getDefaultExpression()
        && fuzz_rand() % 30 == 0)
    {
        column.default_specifier = ColumnDefaultSpecifier::Default;
        column.setDefaultExpression(make_intrusive<ASTLiteral>(getRandomField(fuzz_rand() % 11)));
    }

    if (column.default_specifier != ColumnDefaultSpecifier::Empty && column.default_specifier != ColumnDefaultSpecifier::AutoIncrement
        && column.getDefaultExpression() && fuzz_rand() % 5 == 0)
    {
        switch (fuzz_rand() % 4)
        {
            case 0: column.default_specifier = ColumnDefaultSpecifier::Default; break;
            case 1: column.default_specifier = ColumnDefaultSpecifier::Materialized; break;
            case 2: column.default_specifier = ColumnDefaultSpecifier::Alias; break;
            case 3: column.default_specifier = ColumnDefaultSpecifier::Ephemeral; break;
            default:
                /// Do nothing
                break;
        }
    }

    /// Toggle NULL / NOT NULL modifier. It is written after the type, so a column without one keeps it as it is
    if (column.getType() && fuzz_rand() % 20 == 0)
    {
        if (!column.null_modifier.has_value())
            column.null_modifier = (fuzz_rand() % 2 == 0);
        else if (fuzz_rand() % 3 == 0)
            column.null_modifier.reset();
        else
            column.null_modifier = !*column.null_modifier;
    }

    /// The type is optional with a default expression: drop it, so it is taken from the expression.
    /// Not with the clauses that are written right after the type
    if (column.getType() && column.getDefaultExpression() && !column.null_modifier.has_value() && !column.getCollation()
        && (column.default_specifier == ColumnDefaultSpecifier::Default || column.default_specifier == ColumnDefaultSpecifier::Materialized
            || column.default_specifier == ColumnDefaultSpecifier::Alias)
        && fuzz_rand() % 30 == 0)
        column.resetType();

    /// Toggle inline PRIMARY KEY specifier (column-level PRIMARY KEY declaration)
    if (fuzz_rand() % 50 == 0)
        column.primary_key_specifier = !column.primary_key_specifier;

    if (column.default_specifier != ColumnDefaultSpecifier::Ephemeral)
    {
        /// ephemeral_default only makes sense for EPHEMERAL. Clear it once the specifier flips away
        /// (above), else formatImpl keeps hiding the expression and emits a bare, unparseable clause.
        column.ephemeral_default = false;
    }
    else if (column.default_specifier == ColumnDefaultSpecifier::Ephemeral && column.getDefaultExpression() && fuzz_rand() % 20 == 0)
    {
        /// Toggle EPHEMERAL value suppression (`col T EPHEMERAL <expr>` <-> `col T EPHEMERAL`);
        /// hiding it needs an explicit type, else the column has neither type nor default.
        if (column.ephemeral_default)
            column.ephemeral_default = false;
        else if (column.getType())
            column.ephemeral_default = true;
    }
}

/// Reordering leaves the list no longer lined up positionally with whatever writes into it, and a
/// dropped column leaves any key, index or constraint clause naming it dangling, so - unlike
/// index/projection lists - this stays element-wise: no shuffle, no drop.
void QueryFuzzer::fuzzColumnDeclarationList(ASTExpressionList & columns)
{
    for (auto & column_ast : columns.children)
        if (auto * column = column_ast->assumeMutableRef().as<ASTColumnDeclaration>())
        {
            fuzzColumnDeclaration(*column);
            fuzz(column_ast);
        }
}

/// String case, validity and normalization functions (string → string or UInt8).
/// Used both as a swap group and to wrap text index pre/postprocessor expressions.
static const std::unordered_set<String> & stringCaseFunctions()
{
    static const std::unordered_set<String> string_case_functions
        = {"upper",
           "lower",
           "lowerUTF8",
           "upperUTF8",
           "initcap",
           "initcapUTF8",
           "reverse",
           "reverseUTF8",
           "isValidASCII",
           "isValidUTF8",
           "toValidUTF8",
           "normalizeUTF8NFC",
           "normalizeUTF8NFD",
           "normalizeUTF8NFKC",
           "normalizeUTF8NFKD",
           "normalizeUTF8NFKCCasefold",
           "caseFoldUTF8",
           "removeDiacriticsUTF8",
           "soundex"};
    return string_case_functions;
}

/// Every name `TokenizerFactory` registers, aliases included; `SELECT name FROM system.tokenizers`
/// lists them. `chinese`, `icu` and `japanese` are conditionally compiled, so a build without one
/// answers `Unknown tokenizer` (Code 36) - a plain rejection, like any other expected error here.
static const Strings & textIndexTokenizers()
{
    static const Strings text_index_tokenizers
        = {"array",
           "asciiCJK",
           "chinese",
           "icu",
           "japanese",
           "keyValuePairs",
           "keyword",
           "ngrambf_v1",
           "ngrams",
           "sparseGrams",
           "sparse_grams",
           "splitByNonAlpha",
           "splitByRegexp",
           "splitByString",
           "tokenbf_v1",
           "unicodeWord",
           "unicode_word"};
    return text_index_tokenizers;
}
/// Non-empty separators for the splitByString tokenizer (empty ones are rejected).
static const Strings & tokenizerSeparators()
{
    static const Strings tokenizer_separators = {" ", ",", ";", ".", "\t", "\n", "ab", "叫", "😉"};
    return tokenizer_separators;
}
/// Separator patterns for splitByRegexp, whose regexp is mandatory and must be non-empty. `|` and
/// `a*` can match the empty string, which `nextRegexpMatch` reports as "no separator" instead of
/// looping, and `(` does not compile - both are rejections worth reaching.
static const Strings & tokenizerRegexps()
{
    static const Strings tokenizer_regexps = {"\\s+", "[,;]", "[^a-zA-Z0-9]+", "-+", "\\d", "|", "a*", "("};
    return tokenizer_regexps;
}
/// `icu` is the one tokenizer with a mandatory argument. ICU accepts any well-formed tag,
/// including one naming no real locale, so `xx_YY` is a valid value rather than a bad one.
static const Strings & tokenizerIcuLocales()
{
    static const Strings tokenizer_icu_locales = {"en", "de", "zh", "ja", "ru", "en_US", "ja_JP", "xx_YY"};
    return tokenizer_icu_locales;
}
static const Strings & tokenizerChineseGranularities()
{
    static const Strings tokenizer_chinese_granularities = {"coarse_grained", "fine_grained"};
    return tokenizer_chinese_granularities;
}

/// Build a value for the `tokenizer` parameter of a text index. The argument shapes are keyed by
/// name, so a tokenizer added to the list above without one is simply emitted bare - which every
/// tokenizer except `icu` accepts, since the parameter count is only an upper bound.
ASTPtr QueryFuzzer::makeTextIndexTokenizer()
{
    const String name = pickRandomly(fuzz_rand, textIndexTokenizers());

    auto args = make_intrusive<ASTExpressionList>();
    if (name == "ngrams" || name == "ngrambf_v1")
    {
        /// ngram_size >= 1
        args->children.push_back(make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 8 + 1)));
    }
    else if (name == "sparseGrams" || name == "sparse_grams")
    {
        /// min_length in [3, 100], max_length in [min_length, 100],
        /// min_cutoff_length in [min_length, max_length].
        const auto min_len = UInt64(fuzz_rand() % 8 + 3);
        const auto max_len = std::min(min_len + UInt64(fuzz_rand() % 20 + 1), UInt64(100));
        const auto cutoff = min_len + UInt64(fuzz_rand() % (max_len - min_len + 1));
        args->children.push_back(make_intrusive<ASTLiteral>(min_len));
        args->children.push_back(make_intrusive<ASTLiteral>(max_len));
        args->children.push_back(make_intrusive<ASTLiteral>(cutoff));
    }
    else if (name == "splitByString")
    {
        Array separators;
        const size_t num_separators = fuzz_rand() % 3 + 1;
        for (size_t i = 0; i < num_separators; ++i)
            separators.push_back(pickRandomly(fuzz_rand, tokenizerSeparators()));
        args->children.push_back(make_intrusive<ASTLiteral>(std::move(separators)));
    }
    else if (name == "splitByRegexp")
    {
        args->children.push_back(make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, tokenizerRegexps())));
    }
    else if (name == "icu")
    {
        args->children.push_back(make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, tokenizerIcuLocales())));
    }
    else if (name == "chinese")
    {
        args->children.push_back(make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, tokenizerChineseGranularities())));
    }

    /// Prefer the bare string form half the time, and always for the tokenizers taking no
    /// arguments. `icu` and `splitByRegexp` are the exceptions: both throw unless given theirs.
    if (args->children.empty() || (name != "icu" && name != "splitByRegexp" && fuzz_rand() % 2 == 0))
        return make_intrusive<ASTLiteral>(name);

    auto tokenizer_fn = make_intrusive<ASTFunction>();
    tokenizer_fn->name = name;
    tokenizer_fn->arguments = args;
    tokenizer_fn->children.push_back(args);
    return tokenizer_fn;
}

/// The same specs, rendered into the single string argument the query-side functions take:
/// `hasAnyTokens(s, ['a'], 'ngrams(3)')`, `tokens(s, 'icu(''ja'')')`. Every one of them accepts
/// this nested form, so the flat `tokens(s, 'icu', 'ja')` spelling is not needed here.
String QueryFuzzer::makeTextTokenizerArgument()
{
    ASTPtr tokenizer = makeTextIndexTokenizer();
    if (const auto * literal = tokenizer->as<ASTLiteral>())
        return literal->value.safeGet<String>();
    return tokenizer->formatWithSecretsOneLine();
}

void QueryFuzzer::fuzzIndexDeclaration(ASTIndexDeclaration & index)
{
    auto * index_type = mutableNode(index.getType());
    if (!index_type)
        return;

    /// No-arg index types: safe to swap to and clear any existing arguments.
    static const Strings simple_index_types = {"minmax", "set", "bloom_filter"};
    /// BF index types: require positional arguments — swap name only, keep args.
    static const std::unordered_set<String> bf_index_types = {"ngrambf_v1", "tokenbf_v1", "sparse_grams"};
    static const Strings posting_list_codecs = {"none", "bitpacking", "pfor"};
    static const Strings scoring_kinds = {"none", "bm25"};
    /// vector_similarity index parameters (positional):
    ///   ('hnsw', distance, M, quantization, hnsw_max_connections_per_layer, hnsw_candidate_list_size_for_construction)
    static const Strings vector_similarity_distances = {"L2Distance", "cosineDistance"};
    static const Strings vector_similarity_quantizations = {"i8", "b1", "bf16", "f16", "f32", "f64"};

    /// Fuzz named parameters of text index independently of type swap.
    if (index_type->name == "text" && index_type->arguments)
    {
        std::unordered_set<String> seen_params;
        ASTPtr * codec_value = nullptr;
        for (const auto & arg_ast : index_type->arguments->children)
        {
            const auto * equals_fn = arg_ast->as<ASTFunction>();
            if (!equals_fn || equals_fn->name != "equals" || !equals_fn->arguments || equals_fn->arguments->children.size() != 2)
                continue;

            const auto * param_id = equals_fn->arguments->children[0]->as<ASTIdentifier>();
            if (!param_id)
                continue;

            seen_params.insert(param_id->name());
            auto & value_ast = equals_fn->arguments->assumeMutableRef().children[1];

            if (param_id->name() == "tokenizer")
            {
                if (value_ast->as<ASTLiteral>() && fuzz_rand() % 5 == 0)
                {
                    /// Swap in another tokenizer, in its bare or parametrized form.
                    value_ast = makeTextIndexTokenizer();
                }
                else if (const auto * tok_fn = value_ast->as<ASTFunction>())
                {
                    if (tok_fn->name == "ngrams" && tok_fn->arguments && !tok_fn->arguments->children.empty() && fuzz_rand() % 5 == 0)
                    {
                        /// ngram_size >= 1
                        tok_fn->arguments->assumeMutableRef().children[0] = make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 8 + 1));
                    }
                    else if (
                        tok_fn->name == "sparseGrams" && tok_fn->arguments && tok_fn->arguments->children.size() == 3
                        && fuzz_rand() % 5 == 0)
                    {
                        /// min_length in [3, 100], max_length in [min_length, 100],
                        /// min_cutoff_length in [min_length, max_length].
                        auto min_len = UInt64(fuzz_rand() % 8 + 3);
                        auto max_len = std::min(min_len + UInt64(fuzz_rand() % 20 + 1), UInt64(100));
                        auto cutoff = min_len + UInt64(fuzz_rand() % (max_len - min_len + 1));
                        tok_fn->arguments->assumeMutableRef().children[0] = make_intrusive<ASTLiteral>(min_len);
                        tok_fn->arguments->assumeMutableRef().children[1] = make_intrusive<ASTLiteral>(max_len);
                        tok_fn->arguments->assumeMutableRef().children[2] = make_intrusive<ASTLiteral>(cutoff);
                    }
                    else if (
                        tok_fn->name == "splitByString" && tok_fn->arguments && !tok_fn->arguments->children.empty()
                        && fuzz_rand() % 5 == 0)
                    {
                        /// Re-roll the separators array
                        Array separators;
                        const size_t num_separators = fuzz_rand() % 3 + 1;
                        for (size_t i = 0; i < num_separators; ++i)
                            separators.push_back(pickRandomly(fuzz_rand, tokenizerSeparators()));
                        tok_fn->arguments->assumeMutableRef().children[0] = make_intrusive<ASTLiteral>(std::move(separators));
                    }
                    else if (
                        tok_fn->name == "splitByRegexp" && tok_fn->arguments && !tok_fn->arguments->children.empty()
                        && fuzz_rand() % 5 == 0)
                    {
                        /// Re-roll the separator pattern
                        tok_fn->arguments->assumeMutableRef().children[0]
                            = make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, tokenizerRegexps()));
                    }
                }
            }
            else if (param_id->name() == "posting_list_codec")
            {
                codec_value = &value_ast;
                if (fuzz_rand() % 5 == 0)
                    value_ast = make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, posting_list_codecs));
            }
            else if (param_id->name() == "scoring")
            {
                if (fuzz_rand() % 5 == 0)
                    value_ast = make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, scoring_kinds));
            }
            else if (param_id->name() == "dictionary_block_frontcoding_compression")
            {
                if (fuzz_rand() % 5 == 0)
                    value_ast = make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 2));
            }
            else if (param_id->name() == "dictionary_block_size" || param_id->name() == "posting_list_block_size")
            {
                if (fuzz_rand() % 5 == 0)
                    value_ast = make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 2048 + 1));
            }
            else if (param_id->name() == "support_phrase_search")
            {
                if (fuzz_rand() % 5 == 0)
                    value_ast = make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 2));
            }
            else if (param_id->name() == "preprocessor" || param_id->name() == "postprocessor")
            {
                /// Both take a String -> String expression over the indexed column
                /// (the preprocessor transforms the column before tokenization, the
                /// postprocessor transforms each token). Wrap the existing expression
                /// in another string transform; the UInt8-returning validity predicates
                /// in the group exercise the String -> String type validation.
                if (fuzz_rand() % 5 == 0)
                {
                    auto wrapped = makeASTFunction(pickRandomly(fuzz_rand, stringCaseFunctions()), value_ast);
                    value_ast = wrapped;
                }
            }
        }
        /// Append named arguments the original query did not have; otherwise the loop above never touches them.
        auto add_missing_param = [&](const String & name, Field value)
        {
            if (!seen_params.contains(name) && fuzz_rand() % 10 == 0)
                index_type->arguments->assumeMutableRef().children.push_back(
                    makeASTFunction("equals", make_intrusive<ASTIdentifier>(name), make_intrusive<ASTLiteral>(std::move(value))));
        };
        add_missing_param("dictionary_block_size", UInt64(fuzz_rand() % 2048 + 1));
        add_missing_param("dictionary_block_frontcoding_compression", UInt64(fuzz_rand() % 2));
        add_missing_param("posting_list_block_size", UInt64(fuzz_rand() % 2048 + 1));

        /// `scoring = 'bm25'` is rejected unless the definition also names a codec other than `none`.
        if (!seen_params.contains("scoring") && fuzz_rand() % 10 == 0)
        {
            const String & codec = posting_list_codecs[fuzz_rand() % 2 + 1];
            auto add_param = [&](const String & name, const String & value)
            {
                index_type->arguments->assumeMutableRef().children.push_back(
                    makeASTFunction("equals", make_intrusive<ASTIdentifier>(name), make_intrusive<ASTLiteral>(value)));
            };

            add_param("scoring", "bm25");
            if (codec_value)
                *codec_value = make_intrusive<ASTLiteral>(codec);
            else
                add_param("posting_list_codec", codec);
            seen_params.insert("posting_list_codec");
        }
        add_missing_param("posting_list_codec", String(pickRandomly(fuzz_rand, posting_list_codecs)));
        /// `support_phrase_search = 1` requires the `enable_text_index_phrase_search` MergeTree setting.
        add_missing_param("support_phrase_search", UInt64(fuzz_rand() % 2));

        /// `preprocessor` transforms the column before tokenization, `postprocessor` each token.
        /// Both take a String -> String expression naming the indexed column, so they cannot go
        /// through `add_missing_param` (literals only) and are built over the index expression.
        auto add_missing_processor = [&](const String & name)
        {
            if (seen_params.contains(name) || fuzz_rand() % 10 != 0)
                return;
            if (auto expression = index.getExpression())
                index_type->arguments->assumeMutableRef().children.push_back(makeASTFunction(
                    "equals",
                    make_intrusive<ASTIdentifier>(name),
                    makeASTFunction(pickRandomly(fuzz_rand, stringCaseFunctions()), expression->clone())));
        };
        add_missing_processor("preprocessor");
        add_missing_processor("postprocessor");
    }

    /// Fuzz vector_similarity index positional arguments independently of type swap.
    /// Signature: vector_similarity('hnsw', distance, M, quantization,
    ///                              hnsw_max_connections_per_layer,
    ///                              hnsw_candidate_list_size_for_construction)
    if (index_type->name == "vector_similarity" && index_type->arguments)
    {
        auto & args = index_type->arguments->assumeMutableRef().children;
        /// distance (arg 1): string literal
        if (args.size() > 1 && args[1]->as<ASTLiteral>() && fuzz_rand() % 5 == 0)
            args[1] = make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, vector_similarity_distances));
        /// M (arg 2): power-of-two integer, 1..128
        if (args.size() > 2 && args[2]->as<ASTLiteral>() && fuzz_rand() % 5 == 0)
            args[2] = make_intrusive<ASTLiteral>(UInt64(1) << (fuzz_rand() % 8));
        /// quantization (arg 3): string literal
        if (args.size() > 3 && args[3]->as<ASTLiteral>() && fuzz_rand() % 5 == 0)
            args[3] = make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, vector_similarity_quantizations));
        /// hnsw_max_connections_per_layer (arg 4): integer up to 2^22
        if (args.size() > 4 && args[4]->as<ASTLiteral>() && fuzz_rand() % 5 == 0)
            args[4] = make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 4194304 + 1));
        /// hnsw_candidate_list_size_for_construction (arg 5): integer up to 2^22
        if (args.size() > 5 && args[5]->as<ASTLiteral>() && fuzz_rand() % 5 == 0)
            args[5] = make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 4194304 + 1));
    }

    /// Fuzz index granularity (1/10 probability).
    if (fuzz_rand() % 10 == 0)
        index.granularity = UInt64(1) << (fuzz_rand() % 14); /// 1 to 8192

    /// Randomly swap the index type (1/10 probability).
    if (fuzz_rand() % 10 == 0)
    {
        if (bf_index_types.contains(index_type->name))
        {
            /// Swap among the BF index types, regenerating the positional arguments
            /// to match the target signature:
            ///   ngrambf_v1(ngram_size, bf_bytes, hashes, seed)
            ///   tokenbf_v1(bf_bytes, hashes, seed)
            ///   sparse_grams(min_ngram_length, max_ngram_length[, min_cutoff_length], bf_bytes, hashes, seed)
            static const Strings bf_swap_targets = {"ngrambf_v1", "tokenbf_v1", "sparse_grams"};
            index_type->name = pickRandomly(fuzz_rand, bf_swap_targets);
            if (index_type->arguments)
            {
                auto & args = index_type->arguments->assumeMutableRef().children;
                args.clear();
                if (index_type->name == "ngrambf_v1")
                {
                    args.push_back(make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 8 + 1)));
                }
                else if (index_type->name == "sparse_grams")
                {
                    const auto min_len = UInt64(fuzz_rand() % 8 + 3);
                    const auto max_len = min_len + fuzz_rand() % 9;
                    args.push_back(make_intrusive<ASTLiteral>(min_len));
                    args.push_back(make_intrusive<ASTLiteral>(max_len));
                    /// Optional min_cutoff_length in [min_len, max_len]
                    if (fuzz_rand() % 2 == 0)
                        args.push_back(make_intrusive<ASTLiteral>(min_len + fuzz_rand() % (max_len - min_len + 1)));
                }
                /// Common bloom filter tail: size_in_bytes, num_hash_functions, seed
                args.push_back(make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 1000 + 1)));
                args.push_back(make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 5 + 1)));
                args.push_back(make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 1000 + 1)));
            }
        }
        else
        {
            /// For text and other simple types, swap to a no-arg type and clear arguments.
            index_type->name = pickRandomly(fuzz_rand, simple_index_types);
            if (index_type->arguments)
                index_type->arguments->assumeMutableRef().children.clear();
        }
    }
}

void QueryFuzzer::fuzzCodecTarget(String & name)
{
    static const Strings subcolumns = {"null", "size", "size0", "size1", "keys", "values", "1", "2"};

    if (const size_t dot = name.rfind('.'); dot != String::npos && fuzz_rand() % 2 == 0)
        name.resize(dot);
    else
        name += "." + pickRandomly(fuzz_rand, subcolumns);
}

void QueryFuzzer::fuzzCodecDeclarations(ASTColumns & columns_list)
{
    Strings column_names;

    if (columns_list.columns)
        for (const auto & column_ast : columns_list.columns->children)
            if (const auto * column = column_ast->as<ASTColumnDeclaration>())
                column_names.push_back(column->name);

    /// A new declaration for a column, or one of its subcolumns, so queries without any get them too
    if (!column_names.empty() && fuzz_rand() % 20 == 0)
    {
        String name = pickRandomly(fuzz_rand, column_names);
        if (fuzz_rand() % 2 == 0)
            fuzzCodecTarget(name);
        auto codec = makeASTFunction("CODEC", makeASTFunction("LZ4"));
        fuzzCodecFunction(*codec);
        if (!columns_list.codec_declarations)
            columns_list.set(columns_list.codec_declarations, make_intrusive<ASTExpressionList>());
        mutableNode(columns_list.codec_declarations)->children.push_back(make_intrusive<ASTCodecDeclaration>(name, std::move(codec)));
    }
    if (!columns_list.codec_declarations)
        return;

    auto & declarations = mutableNode(columns_list.codec_declarations)->children;
    if (declarations.size() > 1 && fuzz_rand() % 5 == 0)
        std::shuffle(declarations.begin(), declarations.end(), fuzz_rand);
    if (declarations.size() > 1 && fuzz_rand() % 10 == 0)
        declarations.erase(declarations.begin() + fuzz_rand() % declarations.size());
    /// The same target declared twice
    if (!declarations.empty() && fuzz_rand() % 20 == 0)
        declarations.push_back(declarations[fuzz_rand() % declarations.size()]->clone());

    for (auto & declaration_ast : declarations)
    {
        auto * declaration = declaration_ast->assumeMutableRef().as<ASTCodecDeclaration>();
        if (!declaration)
            continue;
        /// Retarget to another column, a subcolumn inside the target, or the parent of the target
        if (fuzz_rand() % 10 == 0)
        {
            if (!column_names.empty() && fuzz_rand() % 3 == 0)
                declaration->name = pickRandomly(fuzz_rand, column_names);
            else
                fuzzCodecTarget(declaration->name);
        }
        if (auto * codec_fn = declaration->getCodec()->assumeMutableRef().as<ASTFunction>())
            fuzzCodecFunction(*codec_fn);
    }
}

/// Skip indexes are applied, and printed by EXPLAIN, in declaration order, so reordering them matters.
void QueryFuzzer::fuzzIndexDeclarationList(ASTExpressionList & indices)
{
    fuzzDeclarationList<ASTIndexDeclaration>(
        indices.children, [&](ASTIndexDeclaration & index, ASTPtr &) { fuzzIndexDeclaration(index); });
}

void QueryFuzzer::fuzzProjectionWithSettings(ASTProjectionDeclaration & projection)
{
    static const UInt64 granularity_values[] = {1, 64, 128, 256, 512, 1024, 4096, 8192, 65536};
    static const UInt64 granularity_bytes_values[] = {1024, 4096, 8192, 65536, 1048576, 10485760};

    if (!projection.with_settings)
    {
        /// Occasionally add a WITH SETTINGS clause from scratch.
        if (fuzz_rand() % 20 != 0)
            return;

        auto new_settings = make_intrusive<ASTSetQuery>();
        new_settings->is_standalone = false;
        /// Seed one setting immediately so the empty-changes guard below does not
        /// discard the node we just created.
        if (fuzz_rand() % 2 == 0)
            new_settings->changes.emplace_back("index_granularity", granularity_values[fuzz_rand() % std::size(granularity_values)]);
        else
            new_settings->changes.emplace_back(
                "index_granularity_bytes", granularity_bytes_values[fuzz_rand() % std::size(granularity_bytes_values)]);
        projection.set(projection.with_settings, new_settings);
    }

    auto & changes = mutableNode(projection.with_settings)->changes;

    /// Drop the entire WITH SETTINGS clause occasionally.
    if (changes.empty() || fuzz_rand() % 50 == 0)
    {
        auto it = std::find_if(
            projection.children.begin(),
            projection.children.end(),
            [&](const ASTPtr & ch) { return ch.get() == projection.with_settings; });
        if (it != projection.children.end())
            projection.children.erase(it);
        projection.with_settings = nullptr;
        return;
    }

    /// Mutate existing setting values.
    for (auto & change : changes)
    {
        if (fuzz_rand() % 5 != 0)
            continue;
        if (change.name == "index_granularity")
            change.value = granularity_values[fuzz_rand() % std::size(granularity_values)];
        else if (change.name == "index_granularity_bytes")
            change.value = granularity_bytes_values[fuzz_rand() % std::size(granularity_bytes_values)];
    }

    /// Occasionally add a missing setting.
    auto hasSetting = [&](std::string_view name)
    { return std::any_of(changes.begin(), changes.end(), [&](const auto & c) { return c.name == name; }); };
    if (!hasSetting("index_granularity") && fuzz_rand() % 5 == 0)
        changes.emplace_back("index_granularity", granularity_values[fuzz_rand() % std::size(granularity_values)]);
    if (!hasSetting("index_granularity_bytes") && fuzz_rand() % 5 == 0)
        changes.emplace_back("index_granularity_bytes", granularity_bytes_values[fuzz_rand() % std::size(granularity_bytes_values)]);

    /// Occasionally remove one setting to exercise single-setting and no-setting paths.
    if (changes.size() > 1 && fuzz_rand() % 10 == 0)
        changes.erase(changes.begin() + fuzz_rand() % changes.size());
}

void QueryFuzzer::fuzzProjectionDeclaration(ASTProjectionDeclaration & projection)
{
    static const Strings projection_index_types = {"basic", "commit_order"};
    /// Occasionally swap between the two projection forms:
    ///   query-based:  PROJECTION p (SELECT ...)
    ///   index-based:  PROJECTION p INDEX expr TYPE type
    if (fuzz_rand() % 30 == 0)
    {
        /// Capture the original form before clearing so the branch below can act on it.
        const bool was_query = (projection.query != nullptr);

        /// Clear children first to avoid orphaned nodes being visited during recursion.
        projection.children.clear();
        projection.query = nullptr;
        projection.index = nullptr;
        projection.type = nullptr;
        projection.with_settings = nullptr;

        if (was_query)
        {
            /// Query → Index: build a minimal INDEX * TYPE basic|commit_order form.
            auto index_list = make_intrusive<ASTExpressionList>();
            index_list->children.emplace_back(make_intrusive<ASTAsterisk>());
            projection.set(projection.index, index_list);

            auto type_func = make_intrusive<ASTFunction>();
            type_func->name = pickRandomly(fuzz_rand, projection_index_types);
            projection.set(projection.type, type_func);
        }
        else
        {
            /// Index → Query: build a minimal SELECT * projection.
            auto select_query = make_intrusive<ASTProjectionSelectQuery>();
            auto select_list = make_intrusive<ASTExpressionList>();
            select_list->children.emplace_back(make_intrusive<ASTAsterisk>());
            select_query->setExpression(ASTProjectionSelectQuery::Expression::SELECT, std::move(select_list));
            projection.set(projection.query, select_query);
        }
    }
    else if (projection.query)
    {
        auto * select = typeid_cast<ASTProjectionSelectQuery *>(mutableNode(projection.query));
        if (!select || !select->select())
            return;

        /// Occasionally add _part_offset to SELECT before fuzzing,
        /// so the fuzz passes can move/replace it along with other expressions.
        /// _part_offset is valid in projection SELECT and GROUP BY, but NOT in ORDER BY.
        if (fuzz_rand() % 20 == 0)
        {
            select->select()->assumeMutableRef().children.emplace_back(make_intrusive<ASTIdentifier>("_part_offset"));
        }
        fuzzColumnLikeExpressionList(mutableNode(select->select()));
        /// WHERE — filters which rows are materialized into the projection.
        if (select->where().get())
        {
            if (fuzz_rand() % 50 == 0)
            {
                select->setExpression(ASTProjectionSelectQuery::Expression::WHERE, {});
            }
        }
        else if (fuzz_rand() % 20 == 0)
        {
            /// Add a WHERE when the projection has none.
            if (auto predicate = generatePredicate())
                select->setExpression(ASTProjectionSelectQuery::Expression::WHERE, std::move(predicate));
        }
        /// GROUP BY — ASTProjectionSelectQuery has no ROLLUP/CUBE/GROUPING SETS/TOTALS/HAVING
        if (select->groupBy().get())
        {
            if (fuzz_rand() % 50 == 0)
            {
                select->groupBy()->assumeMutableRef().children.clear();
                select->setExpression(ASTProjectionSelectQuery::Expression::GROUP_BY, {});
            }
            else
            {
                if (fuzz_rand() % 20 == 0)
                {
                    /// Occasionally add _part_offset to GROUP BY,
                    select->groupBy()->assumeMutableRef().children.emplace_back(make_intrusive<ASTIdentifier>("_part_offset"));
                }
                fuzzColumnLikeExpressionList(mutableNode(select->groupBy()));
            }
        }
        else if (fuzz_rand() % 50 == 0)
        {
            /// Add a GROUP BY when the projection has none.
            select->setExpression(
                ASTProjectionSelectQuery::Expression::GROUP_BY, getRandomExpressionList(select->select()->children.size()));
        }
        if (select->orderBy().get())
        {
            if (fuzz_rand() % 50 == 0)
            {
                select->orderBy()->assumeMutableRef().children.clear();
                select->setExpression(ASTProjectionSelectQuery::Expression::ORDER_BY, {});
            }
            else
            {
                /// ASTProjectionSelectQuery stores ORDER BY as either a bare ASTOrderByElement
                /// (single key) or an ASTFunction("tuple", arguments=ASTExpressionList)
                /// (multiple keys) — never as a bare ASTExpressionList like ASTSelectQuery.
                const auto * as_func = select->orderBy()->as<ASTFunction>();
                if (as_func && as_func->name == "tuple" && as_func->arguments)
                {
                    fuzzOrderByList(mutableNode(as_func->arguments), 0);
                }
            }
        }
        else if (fuzz_rand() % 50 == 0)
        {
            /// Add an ORDER BY when the projection has none.
            const auto col = getRandomColumnLike();
            if (col)
            {
                select->setExpression(ASTProjectionSelectQuery::Expression::ORDER_BY, makeOrderByElement(col));
            }
        }
    }
    else
    {
        /// Index-based projection: PROJECTION name INDEX expr_list TYPE type [WITH SETTINGS (...)]
        /// projection.query is null for this form; projection.index and projection.type are set.
        if (projection.index && fuzz_rand() % 5 == 0)
            fuzzColumnLikeExpressionList(mutableNode(projection.index));

        if (projection.type && fuzz_rand() % 10 == 0)
        {
            /// Swap between the two valid projection index types.
            mutableNode(projection.type)->name = pickRandomly(fuzz_rand, projection_index_types);
            if (projection.type->arguments)
                projection.type->arguments->assumeMutableRef().children.clear();
        }
    }

    /// Fuzz WITH SETTINGS (index_granularity = N, index_granularity_bytes = N).
    /// These are the only two settings accepted by ProjectionDescription::loadSettings.
    /// Valid ranges: index_granularity >= 1; index_granularity_bytes >= 1024.
    fuzzProjectionWithSettings(projection);
}

/// A tie between two equally good matching projections is broken by declaration order.
void QueryFuzzer::fuzzProjectionDeclarationList(ASTExpressionList & projections)
{
    fuzzDeclarationList<ASTProjectionDeclaration>(
        projections.children,
        [&](ASTProjectionDeclaration & projection, ASTPtr &) { fuzzProjectionDeclaration(projection); });
}

/// With some aliases, like `max_by` and `array_agg`, for the alias resolution of the factory under combinators
const std::map<size_t, Strings> & QueryFuzzer::swapAggregateNames()
{
    static const std::map<size_t, Strings> swapAggrs
        = {{1,
            {"any",
             "any_value",
             "anyHeavy",
             "anyLast",
             "anyLastRespectNulls",
             "anyRespectNulls",
             "approx_top_k",
             "arbitrary",
             "array_agg",
             "avg",
             "bitwise_xor_agg",
             "bool_and",
             "bool_or",
             "count",
             "deltaSum",
             "distinctDynamicTypes",
             "distinctJSONPaths",
             "distinctJSONPathsAndTypes",
             "entropy",
             "estimateCompressionRatio",
             "first_value",
             "flameGraph",
             "gini",
             "group_concat",
             "groupArray",
             "groupArrayIntersect",
             "groupArrayMovingAvg",
             "groupArrayMovingSum",
             "groupBitAnd",
             "groupBitmap",
             "groupBitmapAnd",
             "groupBitmapOr",
             "groupBitmapXor",
             "groupBitOr",
             "groupBitXor",
             "groupConcat",
             "groupConvexHull",
             "groupPolygonIntersection",
             "groupPolygonUnion",
             "groupUniqArray",
             "kurtPop",
             "kurtSamp",
             "last_value",
             "max",
             "median",
             "medianExact",
             "medianTDigest",
             "min",
             "quantile",
             "quantileBFloat16",
             "quantileExact",
             "quantileExactExclusive",
             "quantileExactHigh",
             "quantileExactInclusive",
             "quantileExactLow",
             "quantileTDigest",
             "quantileTiming",
             "retention",
             "singleValueOrNull",
             "skewPop",
             "skewSamp",
             "ST_ConvexHull",
             "ST_Intersection",
             "ST_Union",
             "STDDEV_POP",
             "stddevPop",
             "stddevPopStable",
             "stddevSamp",
             "stddevSampStable",
             "sum",
             "sumCount",
             "sumKahan",
             "sumWithOverflow",
             "topK",
             "uniq",
             "uniqCombined",
             "uniqCombined64",
             "uniqExact",
             "uniqHLL12",
             "uniqTheta",
             "uniqUpTo",
             "VAR_SAMP",
             "varPop",
             "varPopStable",
             "varSamp",
             "varSampStable"}},
           {2,
            {"analysisOfVariance",
             "anova",
             "approx_top_sum",
             "argAndMax",
             "argAndMin",
             "argMax",
             "argMin",
             "avgWeighted",
             "boundingRatio",
             "categoricalInformationValue",
             "contingency",
             "corr",
             "corrMatrix",
             "corrStable",
             "COVAR_SAMP",
             "covarPop",
             "covarPopMatrix",
             "covarPopStable",
             "covarSamp",
             "covarSampMatrix",
             "covarSampStable",
             "cramersV",
             "cramersVBiasCorrected",
             "deltaSumTimestamp",
             "groupArrayInsertAt",
             "intervalLengthSum",
             "kolmogorovSmirnovTest",
             "mannWhitneyUTest",
             "max_by",
             "maxIntersections",
             "maxIntersectionsPosition",
             "maxMappedArrays",
             "medianExactWeighted",
             "mergedJSONPatch",
             "min_by",
             "minMappedArrays",
             "quantileBFloat16Weighted",
             "quantileDeterministic",
             "quantileExactWeighted",
             "quantileExactWeightedInterpolated",
             "quantileInterpolatedWeighted",
             "quantilePrometheusHistogram",
             "quantileTDigestWeighted",
             "quantileTimingWeighted",
             "quantileWeighted",
             "rankCorr",
             "regr_avgx",
             "regr_avgy",
             "regr_count",
             "regr_intercept",
             "regr_r2",
             "regr_slope",
             "regr_sxx",
             "regr_sxy",
             "regr_syy",
             "regrSlope",
             "retention",
             "simpleLinearRegression",
             "stochasticLinearRegression",
             "stochasticLogisticRegression",
             "studentTTest",
             "studentTTestOneSample",
             "sumMappedArrays",
             "sumMapWithOverflow",
             "theilsU",
             "timeSeriesGroupArray",
             "timeSeriesLastTwoSamples",
             "topKWeighted",
             "uniq",
             "welchTTest"}}};
    return swapAggrs;
}

/// Aggregates that require parameters, swapped in only when the call already has some.
/// Kept apart from `swapAggregateNames`, whose type-fuzzer users build parameterless types.
static const std::map<size_t, Strings> & swapParametricAggregateNames()
{
    static const std::map<size_t, Strings> swapAggrs
        = {{1,
            {"groupArrayLast",
             "groupArraySample",
             "groupArraySorted",
             "groupFormat",
             "hierarchicalKMeans",
             "histogram",
             "MVTEncode",
             "quantileDD",
             "quantileGK",
             "quantiles",
             "quantilesBFloat16",
             "quantilesDD",
             "quantilesExact",
             "quantilesExactExclusive",
             "quantilesExactHigh",
             "quantilesExactInclusive",
             "quantilesExactLow",
             "quantilesGK",
             "quantilesTDigest",
             "quantilesTiming"}},
           {2,
            {"exponentialMovingAverage",
             "groupFormat",
             "largestTriangleThreeBuckets",
             "meanZTest",
             "MVTEncode",
             "quantilesBFloat16Weighted",
             "quantilesDeterministic",
             "quantilesExactWeighted",
             "quantilesExactWeightedInterpolated",
             "quantilesInterpolatedWeighted",
             "quantilesPrometheusHistogram",
             "quantilesTDigestWeighted",
             "quantilesTimingWeighted",
             "sequenceCount",
             "sequenceMatch",
             "sequenceMatchEvents",
             "sparkbar",
             "sumMapFiltered",
             "sumMapFilteredWithOverflow",
             "windowFunnel"}}};
    return swapAggrs;
}

/// Pick one of the live `__fuzz_N` clones of a corpus table. Empty when nothing has been created
/// under that name yet, either because no `CREATE` was fuzzed for it or because the clones were
/// already dropped.
String QueryFuzzer::pickFuzzedTableName(const String & full_name)
{
    const auto it = original_table_name_to_fuzzed.find(getOriginalTableName(full_name));
    if (it == original_table_name_to_fuzzed.end() || it->second.empty())
        return {};

    return *std::next(it->second.begin(), fuzz_rand() % it->second.size());
}

/// The identifier is registered as a child, so both slots have to move together.
static void setTableIdentifier(ASTTableExpression & table, ASTPtr new_identifier)
{
    auto & ch = table.children;
    std::replace(ch.begin(), ch.end(), table.database_and_table_name, new_identifier);
    table.database_and_table_name = std::move(new_identifier);
}

void QueryFuzzer::fuzzTableName(ASTTableExpression & table)
{
    if (!table.database_and_table_name)
        return;

    /// A fully parameterized name such as `{p:Identifier}` has only empty name parts, so
    /// `getTableId` throws `UNKNOWN_TABLE` rather than returning an empty `StorageID`.
    const auto * identifier = table.database_and_table_name->as<ASTTableIdentifier>();
    if (!identifier || identifier->isParam())
        return;

    /// Point the read at one of the table's live `__fuzz_N` clones
    if (fuzz_rand() % 3 != 0)
    {
        const auto table_id = identifier->getTableId();
        const auto new_table_name = table_id.empty() ? String{} : pickFuzzedTableName(table_id.getTableName());
        if (!new_table_name.empty())
        {
            setTableIdentifier(table, make_intrusive<ASTTableIdentifier>(StorageID(table_id.database_name, new_table_name)));
            identifier = table.database_and_table_name->as<ASTTableIdentifier>();
        }
    }

    /// Sometimes name the table with `{fuzz_param_N:Identifier}` placeholders instead, so it only
    /// reaches storage resolution after parameter substitution
    if (fuzz_rand() % 200 == 0)
    {
        if (auto param_ident = makeParameterizedIdentifier(*identifier))
            setTableIdentifier(table, std::move(param_ident));
    }
}

void QueryFuzzer::fuzzTableFunctionName(ASTPtr & table_function)
{
    if (!table_function)
        return;

    auto * fn = typeid_cast<ASTFunction *>(&table_function->assumeMutableRef());
    if (!fn)
        return;

    static const std::vector<std::unordered_set<String>> swapTableFuncs = {
        /// Sequence generators (count → rows)
        {"numbers", "numbers_mt", "zeros", "zeros_mt", "generateSeries", "generate_series", "primes"},
        /// File-like sources (path/url, format, structure)
        {"file", "url", "hdfs"},
        /// Cluster variants of file-like sources (cluster, path/url, format, structure)
        {"fileCluster", "urlCluster", "s3Cluster", "hdfsCluster"},
        /// Structure-first sources (structure [, ...])
        {"null", "generateRandom"},
        /// Row lists, `values` and the function the parser makes of `(VALUES ...)`
        {"values", "SQLStandardValues"},
        /// S3-compatible object storage (url, access_key, secret_key, format, structure)
        {"cosn", "gcs", "oss", "s3"},
        /// Data lake table functions
        {"iceberg", "icebergS3", "deltaLake", "deltaLakeS3", "hudi", "paimon", "paimonS3"},
        /// Data lake Azure variants
        {"icebergAzure", "deltaLakeAzure", "paimonAzure"},
        /// Data lake HDFS variants
        {"icebergHDFS", "paimonHDFS"},
        /// Data lake local variants
        {"icebergLocal", "deltaLakeLocal", "paimonLocal"},
        /// Data lake cluster variants
        {"deltaLakeCluster", "deltaLakeS3Cluster", "hudiCluster", "icebergCluster", "icebergS3Cluster", "paimonCluster", "paimonS3Cluster"},
        /// Data lake Azure cluster variants
        {"deltaLakeAzureCluster", "icebergAzureCluster", "paimonAzureCluster"},
        /// Data lake HDFS cluster variants
        {"icebergHDFSCluster", "paimonHDFSCluster"},
        /// MergeTree introspection
        {"mergeTreeAnalyzeIndexes", "mergeTreeIndex", "mergeTreeProjection", "mergeTreeTextIndex", "mergeTreeCodecBlockCounts"},
        /// External relational databases (host, port, db, table, user, password)
        {"mssql", "mysql", "postgresql"},
        /// External document stores (connection-style args)
        {"mongodb", "redis"},
        /// Remote ClickHouse clusters
        remoteFuncs(),
        /// Named cluster table functions
        clusterNameFuncs(),
        /// XDBC connectors
        {"jdbc", "odbc"},
        /// Fuzzer generators
        {"fuzzQuery", "fuzzJSON"},
        /// TimeSeries table functions (db, table → time-series views)
        {"timeSeriesData", "timeSeriesMetricFamilies", "timeSeriesMetrics", "timeSeriesSamples", "timeSeriesTags", "timeSeriesTimeRanges"},
        /// View variants
        {"view", "viewIfPermitted"},
    };

    /// Swap the function name within an interchangeable (same-signature) group.
    if (fuzz_rand() % 20 == 0)
    {
        for (const auto & group : swapTableFuncs)
        {
            if (group.contains(fn->name))
            {
                fn->name = pickRandomly(fuzz_rand, group);
                break;
            }
        }
    }

    /// Fuzz the format, compression, partition strategy and structure arguments of file-like functions.
    fuzzStorageArguments(*fn, nullptr);
    /// Fuzz the connection argument of cluster/remote-family functions.
    fuzzClusterFunctionArguments(*fn);
    /// Fuzz the database/table regexp arguments of the merge() table function.
    fuzzMergeFunctionArguments(*fn);
}

/// Fuzz the arguments of a file-like table function or table engine: the format, the compression, the partition
/// strategy and the column types of the structure. The `key = value` arguments are found by their key, the positional
/// ones (and `File(CSV)`-style identifiers) by their value, so paths and URLs stay intact.
void QueryFuzzer::fuzzStorageArguments(ASTFunction & fn, ASTSetQuery * engine_settings)
{
    if (fuzz_rand() % 10 != 0)
        return;

    static const Strings partition_strategies = {"wildcard", "hive", "none"};
    static const auto to_lower_set = [](const Strings & names)
    {
        std::unordered_set<String> res;
        for (const auto & name : names)
            res.insert(Poco::toLower(name));
        return res;
    };
    static const std::unordered_set<String> lower_formats = []
    {
        auto res = to_lower_set(dataFormats());
        res.merge(to_lower_set(inputOnlyFormats()));
        return res;
    }();
    static const std::unordered_set<String> lower_compressions = to_lower_set(compressionMethods());
    /// Mostly formats that can be read and written; now and then an output-only or an input-only one
    auto random_format = [&]
    {
        switch (fuzz_rand() % 10)
        {
            case 0:
                return pickRandomly(fuzz_rand, dataFormats());
            case 1:
                return pickRandomly(fuzz_rand, inputOnlyFormats());
            default:
                return pickRandomly(fuzz_rand, insertFormats());
        }
    };
    /// A data lake path is the root of a table: a level or a glob below it names a table inside this one
    const String lower_name = Poco::toLower(fn.name);
    const bool is_data_lake = lower_name.starts_with("iceberg") || lower_name.starts_with("deltalake") || lower_name.starts_with("hudi")
        || lower_name.starts_with("paimon");

    if (fn.arguments)
    {
        for (auto & arg : fn.arguments->assumeMutableRef().children)
        {
            ASTPtr * value = &arg;
            String key;

            if (const auto * eq = arg->as<ASTFunction>(); eq && eq->name == "equals" && eq->arguments && eq->arguments->children.size() == 2)
            {
                const auto * key_identifier = eq->arguments->children[0]->as<ASTIdentifier>();
                if (!key_identifier)
                    continue;
                key = Poco::toLower(key_identifier->name());
                value = &eq->arguments->assumeMutableRef().children[1];
            }

            if (key == "partition_columns_in_data_file")
            {
                if (fuzz_rand() % 2 == 0)
                    *value = make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 2));
                continue;
            }

            String current;
            bool is_identifier = false;
            if (const auto * literal = (*value)->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
                current = literal->value.safeGet<String>();
            else if (const auto * identifier = (*value)->as<ASTIdentifier>(); identifier && key.empty())
            {
                current = identifier->name();
                is_identifier = true;
            }
            else
                continue;

            const String lower = Poco::toLower(current);
            const bool is_format = key.empty() ? lower_formats.contains(lower) : key == "format";
            const bool is_compression = !is_identifier
                && (key.empty() ? lower_compressions.contains(lower) : (key == "compression" || key == "compression_method"));
            const bool is_partition_strategy
                = !is_identifier && (key.empty() ? (lower == "wildcard" || lower == "hive") : key == "partition_strategy");
            /// A positional structure has a space between a column name and its type, a path or a URL usually not
            const bool maybe_structure = !is_identifier && (key.empty() ? current.contains(' ') && !current.contains('/') : key == "structure");
            const bool maybe_path = !is_data_lake && !is_identifier && !maybe_structure
                && (key.empty() ? current.contains('/')
                                : (key == "path" || key == "url" || key == "filename" || key == "blob_path" || key == "uri"));

            if (fuzz_rand() % 2 != 0)
                continue;
            /// Always a literal: an identifier such as `Null` would reparse as the NULL literal
            if (is_format)
                *value = make_intrusive<ASTLiteral>(random_format());
            else if (is_compression)
                *value = make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, compressionMethods()));
            else if (is_partition_strategy)
                *value = make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, partition_strategies));
            else if (maybe_structure)
            {
                if (String structure = fuzzStructure(current); !structure.empty())
                    *value = make_intrusive<ASTLiteral>(std::move(structure));
            }
            else if (maybe_path)
                *value = make_intrusive<ASTLiteral>(fuzzHivePath(current));
        }
    }

    /// The format settings of the streaming engines: `kafka_format`, `rabbitmq_format`, `nats_format` ...
    if (engine_settings)
    {
        for (auto & change : engine_settings->changes)
        {
            if (change.value.getType() == Field::Types::String && endsWith(change.name, "format")
                && lower_formats.contains(Poco::toLower(change.value.safeGet<String>())) && fuzz_rand() % 2 == 0)
                change.value = random_format();
        }
    }
}

/// Parse a `SELECT` or an expression kept in a string literal, fuzz it and format it back.
/// Returns an empty string when the text does not parse.
String QueryFuzzer::fuzzQueryText(const String & text, const bool is_expression)
{
    ParserSelectWithUnionQuery select_parser;
    ParserExpression expression_parser;
    IParser & parser = is_expression ? static_cast<IParser &>(expression_parser) : static_cast<IParser &>(select_parser);
    const char * begin = text.data();
    String error;
    ASTPtr ast = tryParseQuery(
        parser,
        begin,
        text.data() + text.size(),
        error,
        false,
        "dictionary source",
        false,
        DBMS_DEFAULT_MAX_QUERY_SIZE,
        DBMS_DEFAULT_MAX_PARSER_DEPTH,
        DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
        true);
    if (!ast)
        return {};
    /// The parser shares nodes, e.g. the `BETWEEN` subject; `clone` makes a tree, as for the main query
    ast = ast->clone();
    fuzz(ast);
    return ast->formatWithSecretsOneLine();
}

/// The `SELECT`s of `selects` joined by `mode`
static ASTPtr makeSelectWithUnion(ASTs selects, SelectUnionMode mode = SelectUnionMode::UNION_ALL)
{
    auto union_query = make_intrusive<ASTSelectWithUnionQuery>();
    union_query->union_mode = mode;
    union_query->list_of_modes.assign(selects.size() - 1, mode);
    auto list_of_selects = make_intrusive<ASTExpressionList>();
    list_of_selects->children = std::move(selects);
    union_query->list_of_selects = list_of_selects;
    union_query->children.push_back(std::move(list_of_selects));
    return union_query;
}

/// The `FROM` clause reading `table_expression`
static ASTPtr makeTablesInSelectQuery(ASTPtr table_expression)
{
    auto element = make_intrusive<ASTTablesInSelectQueryElement>();
    element->set(element->table_expression, std::move(table_expression));
    auto tables = make_intrusive<ASTTablesInSelectQuery>();
    tables->children.push_back(std::move(element));
    return tables;
}

/// `SELECT * FROM (select)`
static ASTPtr wrapSelectInSubquery(ASTPtr select)
{
    auto table_expression = make_intrusive<ASTTableExpression>();
    table_expression->set(table_expression->subquery, make_intrusive<ASTSubquery>(std::move(select)));

    auto select_list = make_intrusive<ASTExpressionList>();
    select_list->children.push_back(make_intrusive<ASTAsterisk>());
    auto outer = make_intrusive<ASTSelectQuery>();
    outer->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_list));
    outer->setExpression(ASTSelectQuery::Expression::TABLES, makeTablesInSelectQuery(std::move(table_expression)));

    return makeSelectWithUnion({std::move(outer)});
}

static const std::unordered_set<String> & comparisonComparators()
{
    static const std::unordered_set<String> comparison_comparators
        = {"equals", "notEquals", "greater", "greaterOrEquals", "less", "lessOrEquals", "isDistinctFrom", "isNotDistinctFrom"};
    return comparison_comparators;
}

/// A scalar subquery returning `expr`: without `FROM`, reading `numbers` or a table of the pool with `LIMIT 1` or an aggregate,
/// filtered by a column of the outer query (correlated), with no row (the default value) or with more than one row (an exception).
/// `DISTINCT`, `WHERE`, `OFFSET` and `UNION` are added by the generic `SELECT` mutations.
MutableASTPtr QueryFuzzer::makeScalarSubquery(ASTPtr expr)
{
    static const Strings aggregates = {"any", "anyLast", "max", "min"};
    auto select_list = make_intrusive<ASTExpressionList>();
    auto select_query = make_intrusive<ASTSelectQuery>();
    const auto read_numbers
        = [&](const UInt64 rows) { select_query->addTableFunction(makeASTFunction("numbers", make_intrusive<ASTLiteral>(rows))); };
    /// Now and then a table, table function or subquery of the pool, as `numbers` only gives a few small integers
    const auto read_rows = [&](const UInt64 rows)
    {
        if (!table_like.empty() && fuzz_rand() % 4 == 0)
        {
            const ASTPtr & table = table_like[fuzz_rand() % table_like.size()].second;
            if (table->as<ASTFunction>())
            {
                select_query->addTableFunction(table);
                return;
            }
            ASTPtr table_expression = table->clone();
            if (table_expression->as<ASTSubquery>())
            {
                auto wrapped = make_intrusive<ASTTableExpression>();
                wrapped->set(wrapped->subquery, std::move(table_expression));
                table_expression = std::move(wrapped);
            }
            if (table_expression->as<ASTTableExpression>())
            {
                select_query->setExpression(ASTSelectQuery::Expression::TABLES, makeTablesInSelectQuery(std::move(table_expression)));
                return;
            }
        }
        read_numbers(rows);
    };
    const auto kind = fuzz_rand() % 5;
    /// Cases 2 and 3 read through an aggregate
    if (kind == 2 || kind == 3)
        expr = makeASTFunction(pickRandomly(fuzz_rand, aggregates), std::move(expr));
    select_list->children.push_back(std::move(expr));
    switch (kind)
    {
        case 0:
            break;
        case 1:
            read_rows(1 + fuzz_rand() % 10);
            select_query->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, make_intrusive<ASTLiteral>(UInt64(1)));
            break;
        case 2:
            read_rows(fuzz_rand() % 10);
            break;
        case 3:
            /// Correlated: the outer column is taken from the pool as is, `getRandomColumnLike` can nest another subquery
            read_numbers(1 + fuzz_rand() % 10);
            if (!column_like.empty())
                select_query->setExpression(
                    ASTSelectQuery::Expression::WHERE,
                    makeASTFunction(
                        "equals", make_intrusive<ASTIdentifier>("number"), column_like[fuzz_rand() % column_like.size()].second->clone()));
            break;
        default:
            read_rows(fuzz_rand() % 3);
            break;
    }
    select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_list));
    return make_intrusive<ASTSubquery>(std::move(select_query));
}

/// Layout parameters such as `SIZE_IN_CELLS`, `SHARDS` or `INITIAL_ARRAY_SIZE`, from degenerate to large.
/// Capped at 1M so a `cache` doesn't allocate too many cells.
void QueryFuzzer::fuzzDictionaryLayout(ASTDictionaryLayout & layout)
{
    static const UInt64 values[] = {0, 1, 2, 3, 16, 128, 1024, 65536, 1000000};

    for (const auto & child : layout.parameters->children)
    {
        const auto * pair = child->as<ASTPair>();
        auto * lit = pair && pair->second ? pair->second->assumeMutableRef().as<ASTLiteral>() : nullptr;

        if (lit && lit->value.getType() == Field::Types::UInt64 && fuzz_rand() % 3 == 0)
            lit->value = values[fuzz_rand() % std::size(values)];
    }
}

/// Swap the source to `NULL()`, drop the `WHERE` of a ClickHouse source, or fuzz its `QUERY`, `WHERE` and `INVALIDATE_QUERY` texts
void QueryFuzzer::fuzzDictionarySource(ASTFunctionWithKeyValueArguments & source)
{
    auto * elements = source.elements ? source.elements->assumeMutableRef().as<ASTExpressionList>() : nullptr;

    if (!elements)
        return;
    if (fuzz_rand() % 20 == 0)
    {
        source.name = "null";
        elements->children.clear();
        return;
    }
    if (Poco::toLower(source.name) != "clickhouse")
        return;
    for (size_t i = 0; i < elements->children.size(); ++i)
    {
        const auto * pair = elements->children[i]->as<ASTPair>();
        auto * lit = pair && pair->second ? pair->second->assumeMutableRef().as<ASTLiteral>() : nullptr;

        if (!lit || lit->value.getType() != Field::Types::String)
            continue;

        const String key = Poco::toLower(pair->first);
        if (key == "where" && fuzz_rand() % 4 == 0)
        {
            /// Without `WHERE` the whole table is loaded
            elements->children.erase(elements->children.begin() + i);
            break;
        }
        if (key == "query" || key == "where" || key == "invalidate_query")
        {
            const String fuzzed = fuzzQueryText(lit->value.safeGet<String>(), key == "where");

            if (!fuzzed.empty())
                lit->value = fuzzed;
        }
    }
}

/// Fuzz the columns of a `structure` argument: their types, defaults and other clauses, so the data is read with a schema it was not written
/// with. Returns an empty string when the argument does not parse as a column list.
String QueryFuzzer::fuzzStructure(const String & structure)
{
    ParserColumnDeclarationList parser;
    const char * begin = structure.data();
    String error;
    MutableASTPtr list = tryParseQuery(
        parser,
        begin,
        structure.data() + structure.size(),
        error,
        false,
        "structure",
        false,
        DBMS_DEFAULT_MAX_QUERY_SIZE,
        DBMS_DEFAULT_MAX_PARSER_DEPTH,
        DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
        true);
    /// The parser shares nodes, e.g. the `BETWEEN` subject in a default expression; `clone` makes a tree
    if (list)
        list = list->clone();
    auto * columns = list ? list->as<ASTExpressionList>() : nullptr;
    if (!columns || columns->children.empty())
        return {};
    for (auto & column_ast : columns->children)
    {
        const auto * column = column_ast->as<ASTColumnDeclaration>();
        /// A column without a type has a default expression, which is fuzzed below
        if (!column || (column->getType() && !DataTypeFactory::instance().tryGet(column->getType())))
            return {};
    }
    /// As for the columns of CREATE TABLE: fuzz every column, with its default expression and other clauses
    fuzzColumnDeclarationList(*columns);
    return columns->formatWithSecretsOneLine();
}

/// Turn a file path or URL into a hive-style one: add a `key=value` level before the file name, change the
/// value of an existing level, or read every file below the directory with a glob. The scheme and
/// authority of a URL are kept.
String QueryFuzzer::fuzzHivePath(String path)
{
    const size_t scheme = path.find("://");
    const size_t first_slash = scheme == String::npos ? 0 : path.find('/', scheme + 3);
    const size_t last_slash = path.rfind('/');
    if (first_slash == String::npos || last_slash == String::npos || last_slash < first_slash)
        return path;

    const String value = fieldToNumericString(getRandomField(fuzz_rand() % 11));
    /// The first level of a URL path is the bucket, shared with the object storage disks: do not glob all of it
    const bool in_bucket_root = scheme != String::npos && path.find('/', first_slash + 1) >= last_slash;
    switch (fuzz_rand() % (in_bucket_root ? 2 : 3))
    {
        case 0:
        {
            /// Change the value of an existing `key=value` level
            const size_t eq = path.find('=', first_slash);
            if (eq != String::npos && eq < last_slash)
            {
                const size_t end = path.find('/', eq);
                path.replace(eq + 1, end - eq - 1, value);
                break;
            }
            [[fallthrough]];
        }
        case 1:
            path.insert(last_slash + 1, "k" + std::to_string(fuzz_rand() % 3) + "=" + value + "/");
            break;
        default:
            path.replace(last_slash + 1, String::npos, fuzz_rand() % 2 == 0 ? "**" : "*");
            break;
    }
    return path;
}

/// The settings of a new `S3Queue` or `AzureQueue` engine, also drawn for an existing one
void QueryFuzzer::addQueueSettings(SettingsChanges & changes, const bool on_s3)
{
    /// `exclusive` tracks the processed files in the memory of the server instead of Keeper
    static const Strings modes = {"unordered", "ordered", "exclusive"};
    changes.emplace_back("mode", pickRandomly(fuzz_rand, modes));
    static const Strings actions = {"keep", "delete", "move", "tag"};
    const String action = pickRandomly(fuzz_rand, actions);
    changes.emplace_back("after_processing", action);
    const String moved = "fuzz_queue_moved" + std::to_string(fuzz_rand() % 4) + "/";
    if (action == "move" && fuzz_rand() % 3 != 0)
    {
        /// Another destination: the same object storage, under another prefix of the bucket or container
        if (on_s3)
        {
            changes.emplace_back("after_processing_move_uri", "http://localhost:11111/test/" + moved);
            changes.emplace_back("after_processing_move_access_key_id", "test");
            changes.emplace_back("after_processing_move_secret_access_key", "testtest");
        }
        else
        {
            changes.emplace_back("after_processing_move_connection_string", azurite_connection_string);
            changes.emplace_back("after_processing_move_container", azurite_container);
        }
    }
    else if (action == "move")
        changes.emplace_back("after_processing_move_prefix", moved);
    else if (action == "tag")
    {
        changes.emplace_back("after_processing_tag_key", "fuzz");
        changes.emplace_back("after_processing_tag_value", std::to_string(fuzz_rand() % 2));
    }
    /// Parallel processing; `buckets` splits the `ordered` mode into independently tracked parts
    if (fuzz_rand() % 3 == 0)
        changes.emplace_back("processing_threads_num", UInt64((fuzz_rand() % 16) + 1));
    if (fuzz_rand() % 3 == 0)
        changes.emplace_back("buckets", UInt64(fuzz_rand() % 9));
}

/// The settings of a new `Memory` engine, also drawn for an existing one
void QueryFuzzer::addMemorySettings(SettingsChanges & changes)
{
    if (fuzz_rand() % 3 == 0)
        changes.emplace_back("compress", UInt64(fuzz_rand() % 2));
    /// FIFO eviction. 0 means unlimited, and `min_*` must not exceed `max_*`
    for (const String unit : {"rows", "bytes"})
    {
        if (fuzz_rand() % 4 != 0)
            continue;
        const UInt64 max_to_keep = (fuzz_rand() % 10000) + 1;
        changes.emplace_back("max_" + unit + "_to_keep", max_to_keep);
        if (fuzz_rand() % 2 == 0)
            changes.emplace_back("min_" + unit + "_to_keep", UInt64(fuzz_rand() % (max_to_keep + 1)));
    }
}

/// Redraw the parameters of an existing `S3Queue`, `AzureQueue`, `Memory` or `Buffer` table, which otherwise keep
/// the ones the test wrote: only an engine the fuzzer creates itself gets random ones.
void QueryFuzzer::fuzzExistingEngineParameters(ASTStorage & storage)
{
    if (!storage.engine || fuzz_rand() % 10 != 0)
        return;

    const String & engine_name = storage.engine->name;
    SettingsChanges changes;
    if (engine_name == "S3Queue" || engine_name == "AzureQueue")
        addQueueSettings(changes, engine_name == "S3Queue");
    else if (engine_name == "Memory")
        addMemorySettings(changes);
    else if (engine_name == "Buffer" && storage.engine->arguments && storage.engine->arguments->children.size() >= 9)
    {
        /// Buffer(database, table, num_layers, min_time, max_time, min_rows, max_rows, min_bytes, max_bytes
        /// [, flush_time [, flush_rows [, flush_bytes]]]): tiny thresholds flush on every insert, huge ones never
        static const std::vector<UInt64> thresholds = {0, 1, 2, 10, 100, 1000, 1000000, 1000000000};
        auto & args = storage.engine->arguments->assumeMutableRef().children;
        for (size_t i = 2; i < args.size(); ++i)
        {
            if (fuzz_rand() % 3 != 0)
                continue;
            /// At least one layer
            args[i] = make_intrusive<ASTLiteral>(i == 2 ? UInt64((fuzz_rand() % 16) + 1) : pickRandomly(fuzz_rand, thresholds));
        }
        return;
    }

    if (changes.empty())
        return;
    if (!storage.settings)
    {
        auto new_settings = make_intrusive<ASTSetQuery>();
        new_settings->is_standalone = false;
        storage.set(storage.settings, new_settings);
    }
    /// Replace a setting the test already set, with or without its engine prefix
    auto & current = mutableNode(storage.settings)->changes;
    for (auto & change : changes)
    {
        std::erase_if(current, [&](const SettingChange & c) { return c.name == change.name || c.name.ends_with("queue_" + change.name); });
        current.push_back(std::move(change));
    }
}

/// Fuzz the connection argument of cluster/remote-family table functions in place:
/// remote()/remoteSecure() take a host descriptor; cluster()/clusterAllReplicas() and urlCluster()
/// take a named cluster as their first argument.
void QueryFuzzer::fuzzClusterFunctionArguments(ASTFunction & fn)
{
    const bool is_remote = remoteFuncs().contains(fn.name);
    /// Every `*Cluster` table function (`s3Cluster`, `icebergCluster` ...) takes the cluster name first too
    const bool is_cluster_name = clusterNameFuncs().contains(fn.name) || fn.name.ends_with("Cluster");
    if ((!is_remote && !is_cluster_name) || !fn.arguments || fn.arguments->children.empty() || fuzz_rand() % 5 != 0)
        return;

    auto & args = fn.arguments->assumeMutableRef().children;
    if (is_remote)
        args.front() = make_intrusive<ASTLiteral>(makeRemoteHostDescriptor(fn.name == "remoteSecure"));
    else
        args.front() = make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, distributedClusterNames())));
}

/// Turn a database into one whose tables are files: `Filesystem([path])` over `user_files`, or
/// `S3(...)` / `URL(...)` over the CI S3 emulator, where the `File` / `S3` table swaps write.
void QueryFuzzer::fuzzStorageDatabaseEngine(ASTStorage & storage)
{
    static const std::vector<String> storage_engines = {"Filesystem", "S3", "URL"};
    static const String bucket_url = "http://localhost:11111/test/";

    const String engine_name = pickRandomly(fuzz_rand, storage_engines);
    auto arguments = make_intrusive<ASTExpressionList>();
    if (engine_name == "Filesystem")
    {
        /// The path must exist inside `user_files`, so only its root
        if (fuzz_rand() % 2 == 0)
            arguments->children.push_back(make_intrusive<ASTLiteral>(String(".")));
    }
    else if (engine_name == "S3")
    {
        switch (fuzz_rand() % 4)
        {
            case 0:
                /// `s3_conn` has a `structure` key, which `S3` databases reject
                arguments->children.push_back(make_intrusive<ASTIdentifier>("s3_conn_db"));
                break;
            case 1:
                arguments->children.push_back(make_intrusive<ASTLiteral>(bucket_url));
                arguments->children.push_back(make_intrusive<ASTLiteral>(String("NOSIGN")));
                break;
            case 2:
                arguments->children.push_back(make_intrusive<ASTLiteral>(bucket_url));
                arguments->children.push_back(make_intrusive<ASTLiteral>(String("test")));
                arguments->children.push_back(make_intrusive<ASTLiteral>(String("testtest")));
                break;
            default:
                arguments->children.push_back(make_intrusive<ASTLiteral>(bucket_url));
                break;
        }
    }
    else if (fuzz_rand() % 3 != 0)
    {
        arguments->children.push_back(make_intrusive<ASTLiteral>(bucket_url));
    }

    auto * engine = mutableNode(storage.engine);
    engine->name = engine_name;
    if (engine->arguments)
        engine->replace(engine->arguments, std::move(arguments));
    else
        engine->set(engine->arguments, std::move(arguments));
    /// The engines take no settings
    storage.reset(storage.settings);
}

/// Turn a database into a proxy of another one, or re-pick the arguments of an existing proxy:
/// `Cluster('cluster_name', 'database')` or `Remote[Secure]('addresses_expr', 'database'[, 'user'[, 'password']])`.
void QueryFuzzer::fuzzProxyDatabaseEngine(ASTStorage & storage)
{
    static const std::vector<String> proxy_engines = {"Cluster", "Remote", "RemoteSecure", "Overlay"};
    static const std::vector<String> proxied_databases = {"default", "system", "information_schema", "nonexistent"};

    const String engine_name = pickRandomly(fuzz_rand, proxy_engines);
    auto arguments = make_intrusive<ASTExpressionList>();
    if (engine_name == "Overlay")
    {
        /// Overlay(db1[, db2, ...]), each source a name, an identifier or `currentDatabase()`. `Overlay()` does not parse
        const size_t nsources = (fuzz_rand() % 3) + 1;
        for (size_t i = 0; i < nsources; i++)
        {
            const size_t nopt = fuzz_rand() % 3;
            if (nopt == 0)
                arguments->children.push_back(makeASTFunction("currentDatabase"));
            else if (nopt == 1)
                arguments->children.push_back(make_intrusive<ASTIdentifier>(pickRandomly(fuzz_rand, proxied_databases)));
            else
                arguments->children.push_back(make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, proxied_databases))));
        }
    }
    else
    {
        if (engine_name == "Cluster")
            arguments->children.push_back(make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, distributedClusterNames()))));
        else
            arguments->children.push_back(make_intrusive<ASTLiteral>(makeRemoteHostDescriptor(engine_name == "RemoteSecure")));
        if (fuzz_rand() % 2 == 0)
            arguments->children.push_back(makeASTFunction("currentDatabase"));
        else
            arguments->children.push_back(make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, proxied_databases))));
        /// Optional user and password, which only Remote/RemoteSecure accept: Cluster's signature is
        /// exactly Cluster(cluster_name, database), so appending them would make the statement invalid.
        if (engine_name != "Cluster")
        {
            const size_t credentials = fuzz_rand() % 3;
            if (credentials > 0)
                arguments->children.push_back(make_intrusive<ASTLiteral>(String("default")));
            if (credentials > 1)
                arguments->children.push_back(make_intrusive<ASTLiteral>(String("")));
        }
    }

    auto * engine = mutableNode(storage.engine);
    engine->name = engine_name;
    if (engine->arguments)
        engine->replace(engine->arguments, std::move(arguments));
    else
        engine->set(engine->arguments, std::move(arguments));
    /// The engines take no settings
    if (storage.settings && fuzz_rand() % 10 != 0)
        storage.reset(storage.settings);
}

/// Interesting regexps for merge() argument fuzzing. merge() matches them with
/// `OptimizedRegularExpression`, so they cover all four of its `match` paths.
static const std::vector<String> & mergeDatabases()
{
    static const std::vector<String> merge_databases = {"default", "system", "information_schema"};
    return merge_databases;
}
static const std::vector<String> & nonemptyRegexps()
{
    static const std::vector<String> nonempty_regexps
        = {".*", ".+", "^", "t.*", ".*[0-9].*", "^system$", "system", "(?i)SYSTEM", "^sys", "em$",
           "^(system|default)$", "(?m)^system$", "sys.*em", "^\\w+$", "("};
    return nonempty_regexps;
}
/// The same list plus the empty pattern, which matches every table; `nonemptyRegexps` omits it
/// because a database `REGEXP('')` is rejected.
static const std::vector<String> & tableRegexps()
{
    static const std::vector<String> table_regexps
        = {".*", ".+", "^", "", "t.*", ".*[0-9].*", "^system$", "system", "(?i)SYSTEM", "^sys", "em$",
           "^(system|default)$", "(?m)^system$", "sys.*em", "^\\w+$", "("};
    return table_regexps;
}

/// Fuzz the merge() table function arguments: merge(['db_name_or_regexp',] 'tables_regexp').
/// Rewrites the table regexp and fuzzes/toggles the optional database (plain name or REGEXP('...')).
void QueryFuzzer::fuzzMergeFunctionArguments(ASTFunction & fn)
{
    if (fn.name != "merge" || !fn.arguments || fn.arguments->children.empty() || fuzz_rand() % 5 != 0)
        return;

    auto & args = fn.arguments->assumeMutableRef().children;

    auto make_database_argument = [&]() -> ASTPtr
    {
        if (fuzz_rand() % 2 == 0)
            return make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, mergeDatabases())));
        /// REGEXP('pattern') is interpreted as a database regexp by merge().
        return makeASTFunction("REGEXP", make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, nonemptyRegexps()))));
    };

    /// The tables_regexp is always the last argument.
    args.back() = make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, tableRegexps())));

    if (args.size() == 1 && fuzz_rand() % 2 == 0)
        /// Promote to the 2-argument form by prepending a database matcher.
        args.insert(args.begin(), make_database_argument());
    else if (args.size() == 2)
    {
        /// Either drop the database (fall back to the current database) or fuzz it.
        if (fuzz_rand() % 3 == 0)
            args.erase(args.begin());
        else
            args.front() = make_database_argument();
    }
}

/// A `LIKE` clause pattern for SHOW/TRUNCATE. These reach the server as query text rather than
/// through `likePatternToRegexp`, so they can also carry the trailing backslash it rejects.
String QueryFuzzer::makeFuzzedLikePattern()
{
    String res = pickRandomly(fuzz_rand, likePatterns());
    if (fuzz_rand() % 8 == 0)
        res += '\\';
    return res;
}

/// A brace expansion of 1..4 items — a {m..n} range or an {a,b,...} enumeration. Shared by the remote
/// host descriptor and the url() path fuzzing.
String QueryFuzzer::makeBraceExpansion()
{
    const UInt64 count = fuzz_rand() % 4 + 1; /// number of items (1..4)
    const UInt64 start = fuzz_rand() % 4 + 1; /// starting value (1..4)

    if (fuzz_rand() % 2 == 0)
        return "{" + std::to_string(start) + ".." + std::to_string(start + count - 1) + "}";

    String braces = "{";
    for (UInt64 i = 0; i < count; ++i)
    {
        if (i)
            braces += ",";
        braces += std::to_string(start + i);
    }
    braces += "}";
    return braces;
}

/// Build a syntactically valid IPv4 or IPv6 host descriptor for remote()/remoteSecure(): the last
/// group is a 1..4-host brace expansion (loopback, so bounded) with a port. The port must match the
/// transport, so remoteSecure() gets the secure TCP port (9440) and remote() the plain one.
String QueryFuzzer::makeRemoteHostDescriptor(bool secure)
{
    const String braces = makeBraceExpansion();
    const String port = secure ? ":9440" : ":9000";
    const bool ipv6 = fuzz_rand() % 2 == 0;
    /// Bracketed IPv6 is only accepted as [addr]:port, so the port is mandatory there; for IPv4
    /// it is optional (the server falls back to the default port).
    if (ipv6)
        return "[::" + braces + "]" + port;
    return "127.0.0." + braces + (fuzz_rand() % 2 == 0 ? port : "");
}

/// Swap a table expression's plain-table or subquery child for the table-function AST `wrapped`,
/// preserving the alias so references like `x.col` keep resolving.
void QueryFuzzer::replaceTableExpressionWithFunction(ASTTableExpression & table, ASTPtr replaced, MutableASTPtr wrapped)
{
    if (const String alias = replaced->tryGetAlias(); !alias.empty())
        wrapped->setAlias(alias);

    auto & ch = table.children;
    ch.erase(std::remove(ch.begin(), ch.end(), replaced), ch.end());
    table.database_and_table_name.reset();
    table.subquery.reset();
    table.table_function = wrapped;
    ch.emplace_back(std::move(wrapped));
}

/// A sharding key for `Distributed` or a `remote` / `cluster` INSERT: `rand`, `rand64`, a constant (one shard),
/// or a non-cryptographic hash over an argument of the type it expects (CRC* take a String, the rest an integer)
ASTPtr QueryFuzzer::makeShardingKey()
{
    switch (fuzz_rand() % 4)
    {
        case 0:
            return makeASTFunction("rand");
        case 1:
            return makeASTFunction("rand64");
        case 2:
            return make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 16));
        default:
        {
            const String & hashfn = pickRandomly(fuzz_rand, noncryptoHashFunctions());
            ASTPtr arg = startsWith(hashfn, "CRC") ? ASTPtr(make_intrusive<ASTLiteral>(String("shard_key")))
                                                   : ASTPtr(make_intrusive<ASTLiteral>(UInt64(fuzz_rand())));
            return makeASTFunction(hashfn, arg);
        }
    }
}

/// `remote`, `remoteSecure`, `cluster` or `clusterAllReplicas` over loopback, on `args`: a database and a table, or a `view`
boost::intrusive_ptr<ASTFunction> QueryFuzzer::makeLoopbackTableFunction(const ASTs & args)
{
    /// Choose the wrapper and its connection argument (all share the "connection, table..." shape).
    String fn_name;
    ASTPtr connection;
    switch (fuzz_rand() % 4)
    {
        case 0:
            fn_name = "remote";
            connection = make_intrusive<ASTLiteral>(String("127.0.0.1"));
            break;
        case 1:
            fn_name = "remoteSecure";
            connection = make_intrusive<ASTLiteral>(String("127.0.0.1:9440"));
            break;
        default:
            /// cluster() and clusterAllReplicas() share the same signature.
            fn_name = pickRandomly(fuzz_rand, clusterNameFuncs());
            connection = make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, distributedClusterNames())));
            break;
    }

    auto function = makeASTFunction(fn_name, std::move(connection));
    auto & arguments = function->mutableChild(function->arguments).children;
    for (const auto & arg : args)
        arguments.push_back(arg);
    return function;
}

/// Rewrite a plain local table reference into a self-referential distributed read over loopback
/// (remote/cluster-family); a subquery is distributed via view(<subquery>). Skips FINAL and table functions.
void QueryFuzzer::wrapTableAsDistributed(ASTTableExpression & table)
{
    /// Wrap only plain tables and derived tables (subqueries).
    /// and a table function is already a table expression.
    if ((!table.database_and_table_name && !table.subquery) || table.table_function || fuzz_rand() % 40 != 0)
        return;

    MutableASTPtr wrapped;
    ASTPtr replaced;
    if (table.database_and_table_name)
    {
        const auto * identifier = table.database_and_table_name->as<ASTTableIdentifier>();
        if (!identifier || identifier->isParam())
            return;
        const auto table_id = identifier->getTableId();
        if (table_id.getTableName().empty())
            return;
        wrapped = makeLoopbackTableFunction(
            {makeDatabaseArgument(table_id.database_name), make_intrusive<ASTLiteral>(table_id.getTableName())});
        replaced = table.database_and_table_name;
    }
    else
    {
        /// Derived table: distribute the subquery via view(<subquery>).
        const auto * subquery = table.subquery->as<ASTSubquery>();
        if (!subquery || subquery->children.empty())
            return;
        wrapped = makeLoopbackTableFunction({makeASTFunction("view", subquery->children[0]->clone())});
        replaced = table.subquery;
    }

    replaceTableExpressionWithFunction(table, std::move(replaced), std::move(wrapped));
}

/// Rewrite a plain local table reference `db.table` into merge(db, '^table$'), exercising StorageMerge
/// against real data. As a parameter fuzz the table matcher is sometimes widened (may match siblings)
/// and the database sometimes emitted as REGEXP('...'). Subqueries and table functions are skipped.
void QueryFuzzer::wrapTableAsMerge(ASTTableExpression & table)
{
    if (!table.database_and_table_name || table.table_function || fuzz_rand() % 40 != 0)
        return;

    const auto * identifier = table.database_and_table_name->as<ASTTableIdentifier>();
    if (!identifier || identifier->isParam())
        return;
    const auto table_id = identifier->getTableId();
    const String table_name = table_id.getTableName();
    if (table_name.empty())
        return;

    /// The table's database (currentDatabase() if unqualified), sometimes an anchored REGEXP('...').
    ASTPtr db_arg;
    if (table_id.database_name.empty())
        db_arg = makeASTFunction("currentDatabase");
    else
    {
        switch (fuzz_rand() % 6)
        {
            case 0: db_arg = makeASTFunction("REGEXP", make_intrusive<ASTLiteral>("^" + table_id.database_name + "$")); break;
            case 1: db_arg = make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, mergeDatabases()))); break;
            case 2:
                db_arg = makeASTFunction("REGEXP", make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, nonemptyRegexps()))));
                break;
            default: db_arg = make_intrusive<ASTLiteral>(table_id.database_name);
        }
    }
    /// Usually an exact anchored match; occasionally widened to also match sibling tables.
    ASTPtr table_arg;
    switch (fuzz_rand() % 8)
    {
        case 0: table_arg = make_intrusive<ASTLiteral>(String(pickRandomly(fuzz_rand, tableRegexps()))); break;
        case 1: table_arg = make_intrusive<ASTLiteral>(table_name); break;
        case 2: table_arg = make_intrusive<ASTLiteral>("^" + table_name); break;
        default: table_arg = make_intrusive<ASTLiteral>("^" + table_name + "$"); break;
    }
    auto wrapped = makeASTFunction("merge", db_arg, table_arg);
    replaceTableExpressionWithFunction(table, table.database_and_table_name, std::move(wrapped));
}

/// Read a plain table through the parameterized-view call syntax `db.view(param = value, ...)`, which
/// parses as a table function named after the table. Only a view whose body carries `{param:Type}`
/// placeholders accepts it, so most of the time the server has to reject the call cleanly instead.
void QueryFuzzer::callTableAsParameterizedView(ASTTableExpression & table)
{
    if (!table.database_and_table_name || table.table_function || fuzz_rand() % 100 != 0)
        return;

    /// Only single-part names: a dotted name would need ASTFunction's is_compound_name to reach
    /// database splitting in Context::executeTableFunction, and that flag does not survive the
    /// formatter (it prints `db.tbl`(...) backquoted), so the compound form is not round-trippable.
    const auto * identifier = table.database_and_table_name->as<ASTTableIdentifier>();
    if (!identifier || identifier->isParam() || identifier->compound())
        return;
    const String table_name = identifier->name();
    if (table_name.empty())
        return;

    /// The member aliases an entry of `children`, and the fuzzing pass that ran before this one can
    /// swap that entry outright. Replacing a node that is no longer a child would leave both of them.
    const auto & children = table.children;
    if (std::find(children.begin(), children.end(), table.database_and_table_name) == children.end())
        return;

    /// The parameter names are guessed, so most calls are rejected before the view body runs.
    /// `fuzz_param_N` are the names the literal-to-parameter rewrites use, so a view this fuzzer
    /// parameterized itself is the case that can still bind.
    static const Strings view_param_names = {"fuzz_param_0", "fuzz_param_1", "p", "param", "id", "n"};
    auto arguments = make_intrusive<ASTExpressionList>();
    const size_t nparams = (fuzz_rand() % 3) + 1;
    for (size_t i = 0; i < nparams; i++)
    {
        arguments->children.emplace_back(makeASTFunction(
            "equals",
            make_intrusive<ASTIdentifier>(pickRandomly(fuzz_rand, view_param_names)),
            make_intrusive<ASTLiteral>(getRandomField(fuzz_rand() % 11))));
    }

    auto wrapped = make_intrusive<ASTFunction>();
    wrapped->name = table_name;
    wrapped->arguments = arguments;
    wrapped->children.emplace_back(std::move(arguments));
    replaceTableExpressionWithFunction(table, table.database_and_table_name, std::move(wrapped));
}

void QueryFuzzer::fuzzExplainQuery(ASTExplainQuery & explain)
{
    explain.setExplainKind(fuzzExplainKind(explain.getKind()));

    bool settings_have_fuzzed = false;
    ASTPtr new_table_function;
    for (auto & child : explain.children)
    {
        if (auto * settings_ast = typeid_cast<ASTSetQuery *>(mutableNode(child)))
        {
            fuzzExplainSettings(*settings_ast, explain.getKind());
            settings_have_fuzzed = true;
        }
        /// Fuzzing other child like Explain Query
        else
        {
            /// The explained query can be replaced (e.g. DELETE by ALTER), keep the `query` member on it
            const bool is_explained_query = child == explain.getExplainedQuery();
            const bool is_table_function = child == explain.getTableFunction();
            fuzz(child);
            if (is_explained_query && child != explain.getExplainedQuery())
                explain.replaceExplainedQuery(child);
            if (is_table_function && child != explain.getTableFunction())
                new_table_function = child;
        }
    }
    /// The table function of EXPLAIN TABLE OVERRIDE can be replaced too, `setTableFunction` adds it back to `children`
    if (new_table_function)
    {
        explain.children.erase(std::ranges::find(explain.children, new_table_function));
        explain.setTableFunction(new_table_function);
    }

    if (!settings_have_fuzzed)
    {
        auto settings_ast = make_intrusive<ASTSetQuery>();
        settings_ast->is_standalone = false;
        fuzzExplainSettings(*settings_ast, explain.getKind());
        explain.setSettings(settings_ast);
    }
}

ASTExplainQuery::ExplainKind QueryFuzzer::fuzzExplainKind(ASTExplainQuery::ExplainKind kind)
{
    if (fuzz_rand() % 20 == 0)
    {
        return kind;
    }
    static const std::vector<ASTExplainQuery::ExplainKind> explain_kinds
        = {ASTExplainQuery::ExplainKind::ParsedAST,
           ASTExplainQuery::ExplainKind::AnalyzedSyntax,
           ASTExplainQuery::ExplainKind::QueryTree,
           ASTExplainQuery::ExplainKind::QueryPlan,
           ASTExplainQuery::ExplainKind::QueryPipeline,
           ASTExplainQuery::ExplainKind::Analyze,
           ASTExplainQuery::ExplainKind::QueryEstimates,
           ASTExplainQuery::ExplainKind::TableOverride,
           ASTExplainQuery::ExplainKind::CurrentTransaction,
           ASTExplainQuery::ExplainKind::WhatIf,
           ASTExplainQuery::ExplainKind::Substrait};
    return explain_kinds[fuzz_rand() % explain_kinds.size()];
}

void QueryFuzzer::fuzzExplainSettings(ASTSetQuery & settings_ast, ASTExplainQuery::ExplainKind kind)
{
    auto & changes = settings_ast.changes;

    static const std::unordered_map<ASTExplainQuery::ExplainKind, DB::Strings> settings_by_kind = {
        {ASTExplainQuery::ExplainKind::ParsedAST, {"graph", "optimize"}},
        {ASTExplainQuery::ExplainKind::AnalyzedSyntax, {"oneline", "run_query_tree_passes", "query_tree_passes", "single_record"}},
        {ASTExplainQuery::QueryTree, {"run_passes", "dump_tree", "dump_passes", "dump_ast", "passes"}},
        {ASTExplainQuery::ExplainKind::QueryPlan,
         {"header",
          "description",
          "actions",
          "indexes",
          "projections",
          "optimize",
          "json",
          "sorting",
          "distributed",
          "keep_logical_steps",
          "input_headers",
          "compact",
          "column_structure",
          "pretty",
          "fragments",
          "estimates"}},
        {ASTExplainQuery::ExplainKind::QueryPipeline, {"header", "graph", "compact", "compact_repeated_processor_chains", "distributed"}},
        {ASTExplainQuery::ExplainKind::Analyze,
         {"header",
          "description",
          "actions",
          "indexes",
          "projections",
          "sorting",
          "input_headers",
          "compact",
          "column_structure",
          "pretty",
          "processors",
          "matches",
          "time"}},
        {ASTExplainQuery::ExplainKind::QueryEstimates,
         {"header",
          "description",
          "actions",
          "indexes",
          "projections",
          "optimize",
          "json",
          "sorting",
          "distributed",
          "keep_logical_steps",
          "input_headers",
          "compact",
          "column_structure",
          "pretty",
          "fragments"}},
        {ASTExplainQuery::ExplainKind::TableOverride, {}},
        {ASTExplainQuery::ExplainKind::CurrentTransaction, {}},
        {ASTExplainQuery::ExplainKind::WhatIf, {"empirical", "projection_scan_budget_rows", "index_scan_budget_rows"}},
        {ASTExplainQuery::ExplainKind::Substrait, {}}};

    const auto & settings = settings_by_kind.at(kind);
    if (fuzz_rand() % 50 == 0 && !changes.empty())
    {
        changes.erase(changes.begin() + fuzz_rand() % changes.size());
    }

    /// `passes` (QUERY TREE), `query_tree_passes` (SYNTAX) and the WHATIF row budgets are the only
    /// integer EXPLAIN settings; the rest are booleans. Exercise the 0 case for booleans and boundary
    /// values for the integers, instead of always forcing 1. Small budgets make WHATIF sample granules.
    static const std::unordered_set<String> integer_settings
        = {"passes", "query_tree_passes", "projection_scan_budget_rows", "index_scan_budget_rows"};
    static const std::array<Int64, 7> integer_values = {-10, -1, 0, 1, 2, 10, 1000000};
    for (const auto & setting : settings)
    {
        if (fuzz_rand() % 5 == 0)
        {
            changes.emplace_back(
                setting,
                integer_settings.contains(setting) ? Field(integer_values[fuzz_rand() % integer_values.size()])
                                                   : Field(static_cast<UInt64>(fuzz_rand() % 2)));
        }
    }
}

ASTs QueryFuzzer::getDropQueriesForFuzzedTables(const ASTDropQuery & drop_query)
{
    if (drop_query.kind == ASTDropQuery::Detach)
        return {};

    /// `DROP DATABASE db` drops the fuzzed `db__fuzz_N` databases too, `TRUNCATE` truncates them.
    const bool is_database = drop_query.database && !drop_query.table;
    auto table_name = is_database ? drop_query.getDatabase() : drop_query.getTable();
    auto it = index_of_fuzzed_table.find(table_name);
    if (it == index_of_fuzzed_table.end())
        return {};

    ASTs queries;
    /// Drop all created tables, not only unique ones.
    for (size_t i = 0; i < it->second; ++i)
    {
        auto fuzzed_name = getFuzzedTableName(table_name, i);
        auto query = drop_query.clone();
        auto & drop = query->as<ASTDropQuery &>();
        if (is_database)
            drop.setDatabase(fuzzed_name);
        else
            drop.setTable(fuzzed_name);
        /// Just in case add IF EXISTS to avoid exceptions.
        drop.if_exists = true;
        queries.emplace_back(std::move(query));
    }

    if (drop_query.kind == ASTDropQuery::Drop)
    {
        index_of_fuzzed_table.erase(it);
        original_table_name_to_fuzzed.erase(table_name);
    }
    return queries;
}

/// A statement kept in sync with the fuzzed copies of its table, and its parser
template <typename ParsedAST, typename Parser>
struct FuzzedTableStatement
{
};

ASTs QueryFuzzer::getQueriesForFuzzedTables(const IAST & ast, std::string_view full_query)
{
    if (const auto * drop = ast.as<ASTDropQuery>())
        return getDropQueriesForFuzzedTables(*drop);

    ASTs queries;
    const auto try_statement = [&]<typename ParsedAST, typename Parser>(FuzzedTableStatement<ParsedAST, Parser>)
    {
        if (ast.as<ParsedAST>())
            queries = getQueriesForFuzzedTables<ParsedAST, Parser>(full_query);
    };
    try_statement(FuzzedTableStatement<ASTAlterQuery, ParserAlterQuery>{});
    try_statement(FuzzedTableStatement<ASTCheckTableQuery, ParserCheckQuery>{});
    try_statement(FuzzedTableStatement<ASTCreateIndexQuery, ParserCreateIndexQuery>{});
    try_statement(FuzzedTableStatement<ASTDeleteQuery, ParserDeleteQuery>{});
    try_statement(FuzzedTableStatement<ASTDropIndexQuery, ParserDropIndexQuery>{});
    try_statement(FuzzedTableStatement<ASTInsertQuery, ParserInsertQuery>{});
    try_statement(FuzzedTableStatement<ASTOptimizeQuery, ParserOptimizeQuery>{});
    try_statement(FuzzedTableStatement<ASTSystemQuery, ParserSystemQuery>{});
    try_statement(FuzzedTableStatement<ASTUpdateQuery, ParserUpdateQuery>{});
    return queries;
}

void QueryFuzzer::notifyQueryFailed(ASTPtr ast)
{
    if (ast == nullptr)
        return;

    auto remove_fuzzed_table = [this](const auto & table_name)
    {
        auto pos = table_name.find("__fuzz_");
        if (pos != std::string::npos)
        {
            auto original_name = table_name.substr(0, pos);
            auto it = original_table_name_to_fuzzed.find(original_name);
            if (it != original_table_name_to_fuzzed.end())
                it->second.erase(table_name);
        }
    };

    if (const auto * create = ast->as<ASTCreateQuery>())
        remove_fuzzed_table(create->getTable());

    if (const auto * insert = ast->as<ASTInsertQuery>())
        remove_fuzzed_table(insert->getTable());
}

/// Introspection wrappers accepting an argument of any type: they force full serialization
/// or type walks of the wrapped expression and never fail on type grounds.
static const Strings & anyTypeWrappers()
{
    static const Strings any_type_wrappers
        = {"byteSize",
           "blockSerializedSize",
           "dumpColumnStructure",
           "toColumnTypeName",
           "toTypeName",
           "getTypeSerializationStreams",
           "defaultValueOfArgumentType",
           "visibleWidth",
           "isConstant",
           "identity",
           "ignore"};
    return any_type_wrappers;
}

ASTPtr QueryFuzzer::fuzzLiteralUnderExpressionList(ASTPtr child)
{
    checkIterationLimit();

    const auto * l = child->as<ASTLiteral>();
    chassert(l);
    const auto type = l->value.getType();
    if (type == Field::Types::Which::String && fuzz_rand() % 7 == 0)
    {
        const String value = l->value.safeGet<String>();
        child = makeASTFunction(
            "toFixedString", make_intrusive<ASTLiteral>(value), make_intrusive<ASTLiteral>(static_cast<UInt64>(value.size())));
    }
    else if (type == Field::Types::Which::UInt64 && fuzz_rand() % 7 == 0)
    {
        const int choice = fuzz_rand() % 3;
        const char * func = (choice == 0) ? "toUInt128" : (choice == 1) ? "toUInt256" : "toUInt512";
        child = makeASTFunction(func, make_intrusive<ASTLiteral>(l->value.safeGet<UInt64>()));
    }
    else if (type == Field::Types::Which::Int64 && fuzz_rand() % 7 == 0)
    {
        const int choice = fuzz_rand() % 3;
        const char * func = (choice == 0) ? "toInt128" : (choice == 1) ? "toInt256" : "toInt512";
        child = makeASTFunction(func, make_intrusive<ASTLiteral>(l->value.safeGet<Int64>()));
    }
    else if (type == Field::Types::Which::Float64 && fuzz_rand() % 7 == 0)
    {
        const int decimal = fuzz_rand() % 5;
        if (decimal == 0)
            child = makeASTFunction(
                "toDecimal32",
                make_intrusive<ASTLiteral>(l->value.safeGet<Float64>()),
                make_intrusive<ASTLiteral>(static_cast<UInt64>(fuzz_rand() % 9)));
        else if (decimal == 1)
            child = makeASTFunction(
                "toDecimal64",
                make_intrusive<ASTLiteral>(l->value.safeGet<Float64>()),
                make_intrusive<ASTLiteral>(static_cast<UInt64>(fuzz_rand() % 18)));
        else if (decimal == 2)
            child = makeASTFunction(
                "toDecimal128",
                make_intrusive<ASTLiteral>(l->value.safeGet<Float64>()),
                make_intrusive<ASTLiteral>(static_cast<UInt64>(fuzz_rand() % 38)));
        else if (decimal == 3)
            child = makeASTFunction(
                "toDecimal256",
                make_intrusive<ASTLiteral>(l->value.safeGet<Float64>()),
                make_intrusive<ASTLiteral>(static_cast<UInt64>(fuzz_rand() % 76)));
        else
            child = makeASTFunction(
                "toDecimal512",
                make_intrusive<ASTLiteral>(l->value.safeGet<Float64>()),
                make_intrusive<ASTLiteral>(static_cast<UInt64>(fuzz_rand() % 154)));
    }

    if (fuzz_rand() % 7 == 0)
        child = makeASTFunction("toNullable", child);

    if (fuzz_rand() % 7 == 0)
    {
        child = makeASTFunction("toLowCardinality", child);
        /// Peek into the dictionary internals of the `LowCardinality` value just built
        if (fuzz_rand() % 20 == 0)
            child = makeASTFunction(fuzz_rand() % 2 == 0 ? "lowCardinalityIndices" : "lowCardinalityKeys", child);
    }

    if (fuzz_rand() % 7 == 0)
        child = makeASTFunction("materialize", child);

    if (type != Field::Types::Which::Null && fuzz_rand() % 50 == 0)
    {
        /// Build an aggregation state directly from the value via `initializeAggregation`
        /// (type-agnostic aggregates only, so any literal type is accepted), sometimes
        /// finalizing it back, exercising `AggregateFunction` states in scalar expressions.
        /// NULL literals are skipped: over `Nullable(Nothing)` the state collapses to a plain value.
        static const Strings state_aggregates
            = {"anyLastState",
               "anyState",
               "countState",
               "groupArrayState",
               "groupUniqArrayState",
               "maxState",
               "minState",
               "uniqExactState",
               "uniqState",
               "uniqThetaState"};
        String agg = pickRandomly(fuzz_rand, state_aggregates);
        /// `groupBitmap` takes only integers
        if ((type == Field::Types::Which::UInt64 || type == Field::Types::Which::Int64) && fuzz_rand() % 4 == 0)
            agg = "groupBitmapState";
        child = makeASTFunction("initializeAggregation", make_intrusive<ASTLiteral>(String(agg)), child);
        /// Combine two theta sketches with a set operation; both sides get the same
        /// argument type, which the theta functions require.
        if (agg == "uniqThetaState" && fuzz_rand() % 2 == 0)
        {
            static const Strings theta_ops = {"uniqThetaUnion", "uniqThetaIntersect", "uniqThetaNot"};
            child = makeASTFunction(pickRandomly(fuzz_rand, theta_ops), child, child->clone());
        }
        /// Intersect two or three states of a function that supports it; all have the same type.
        else if (
            (agg == "uniqState" || agg == "uniqExactState" || agg == "uniqThetaState" || agg == "groupUniqArrayState"
             || agg == "groupBitmapState")
            && fuzz_rand() % 3 == 0)
        {
            auto intersect = makeASTFunction("intersectAggregations", child, child->clone());
            if (fuzz_rand() % 3 == 0)
                intersect->mutableChild(intersect->arguments).children.push_back(child->clone());
            child = intersect;
        }
        if (fuzz_rand() % 3 == 0)
            child = makeASTFunction("finalizeAggregation", child);
    }

    if (fuzz_rand() % 100 == 0)
    {
        String wrapper = pickRandomly(fuzz_rand, anyTypeWrappers());
        /// A constant String argument of `getTypeSerializationStreams` is parsed as a type name
        if (wrapper == "getTypeSerializationStreams" && type == Field::Types::Which::String)
            wrapper = "toTypeName";
        child = makeASTFunction(wrapper, child);
    }

    return child;
}

/// Tries to remove the functions added in fuzzLiteralUnderExpressionList
/// Note that it removes them even if the child is not a literal
ASTPtr QueryFuzzer::reverseLiteralFuzzing(ASTPtr child)
{
    if (const auto * function = child->as<ASTFunction>())
    {
        static const std::unordered_set<String> can_be_reverted{
            "blockSerializedSize",
            "byteSize",
            "defaultValueOfArgumentType",
            "dumpColumnStructure",
            "finalizeAggregation", /// Unwrapping leaves the bare state expression, which is still valid
            "getTypeSerializationStreams",
            "identity",
            "ignore",
            "isConstant",
            "lowCardinalityIndices", /// Unwrapping leaves the toLowCardinality expression, which is still valid
            "lowCardinalityKeys",
            "materialize",
            "toColumnTypeName",
            "toDecimal32", /// Keeping the first parameter only should be ok (valid query most of the time)
            "toDecimal64",
            "toDecimal128",
            "toDecimal256",
            "toDecimal512",
            "toFixedString", /// Same as toDecimal
            "toInt128",
            "toInt256",
            "toInt512",
            "toLowCardinality",
            "toNullable",
            "toTypeName",
            "toUInt128",
            "toUInt256",
            "toUInt512",
            "visibleWidth"};
        if (can_be_reverted.contains(function->name) && function->arguments && function->arguments->children.size() == 1)
        {
            if (fuzz_rand() % 7 == 0)
                return function->arguments->children[0];
        }
        /// initializeAggregation('<agg>State', value): revert to the wrapped value (the second argument)
        if (function->name == "initializeAggregation" && function->arguments && function->arguments->children.size() == 2)
        {
            if (fuzz_rand() % 7 == 0)
                return function->arguments->children[1];
        }
    }

    return nullptr;
}

void QueryFuzzer::fuzzExpressionList(ASTExpressionList & expr_list)
{
    /// Permute list
    if (!expr_list.children.empty() && fuzz_rand() % 20 == 0)
    {
        std::shuffle(expr_list.children.begin(), expr_list.children.end(), fuzz_rand);
    }
    for (auto & child : expr_list.children)
    {
        ASTPtr new_child = nullptr;
        static const constexpr int asterisk_prob = 2000;

        /// Replace only expressions. Lists also hold structural nodes (`ORDER BY`/`TTL`/window/`WITH`/`INTERPOLATE`
        /// elements, assignments, ALTER commands, UNION members, grouping sets): an expression in their place emits
        /// text no parser accepts back, and readers cast every element through a throwing `as<T &>`.
        /// `fuzz(child)` below still mutates them in place.
        if (dynamic_cast<const ASTWithAlias *>(child.get()))
        {
            if (const auto * /*literal*/ _ = typeid_cast<const ASTLiteral *>(child.get()))
            {
                /// Return a fuzzed asterisk/matcher: `*`, `* LIKE/ILIKE 'pattern'`, or `table.*`,
                /// optionally with APPLY/EXCEPT/REPLACE transformers attached.
                if (fuzz_rand() % asterisk_prob == 0)
                    new_child = makeFuzzedAsteriskLikeMatcher();
                else if (fuzz_rand() % 800 == 0)
                {
                    /// Inject a {fuzz_param_N:Type} in place of the literal, exercising
                    /// the query parameter substitution code path end-to-end.
                    const auto * lit = child->as<ASTLiteral>();
                    if (lit->value.getType() != Field::Types::Null)
                    {
                        if (auto param = makeQueryParameter(String(lit->value.getTypeName()), generateParamValue()))
                            new_child = std::move(param);
                    }
                }
                else if (fuzz_rand() % 13 == 0)
                    new_child = fuzzLiteralUnderExpressionList(child);
            }
            else if (fuzz_rand() % asterisk_prob == 0)
            {
                /// Return a fuzzed asterisk/matcher: `*`, `* LIKE/ILIKE 'pattern'`, or `table.*`,
                /// optionally with APPLY/EXCEPT/REPLACE transformers attached.
                new_child = makeFuzzedAsteriskLikeMatcher();
            }
            else if (const auto * pident = typeid_cast<const ASTIdentifier *>(child.get());
                     pident && !pident->isParam() && fuzz_rand() % 800 == 0)
            {
                /// Rewrite a column reference into `{fuzz_param_N:Identifier}`, the only parameter
                /// type substituted as a name rather than as a literal
                if (auto param_ident = makeParameterizedIdentifier(*pident))
                    new_child = std::move(param_ident);
            }
            else if (const auto * ident = typeid_cast<const ASTIdentifier *>(child.get());
                     ident && !ident->isParam() && fuzz_rand() % 250 == 0)
            {
                /// Rewrite a column reference into one of its potential subcolumn accessors
                /// (typeid_cast is exact, so ASTTableIdentifier / ASTQueryParameter are left alone).
                /// Parameterized identifiers (e.g. `{db:Identifier}.t`) carry empty placeholder
                /// name parts, so rebuilding them via the non-param ctor trips chassert(!part.empty()).
                static const Strings subcolumn_names = {"keys", "null", "size0", "values"};
                const String subcolumn = pickRandomly(fuzz_rand, subcolumn_names);
                switch (fuzz_rand() % 5)
                {
                    case 0: {
                        /// Compound identifier form: `c` -> `c.null`, resolved as a subcolumn
                        auto parts = ident->name_parts;
                        parts.push_back(subcolumn);
                        new_child = make_intrusive<ASTIdentifier>(std::move(parts));
                        break;
                    }
                    case 1:
                        /// Tuple element access: `c` -> `c.1` / `c.2` / `c.3`
                        new_child = makeASTFunction(
                            "tupleElement", child->clone(), make_intrusive<ASTLiteral>(static_cast<UInt64>(1 + fuzz_rand() % 3)));
                        break;
                    case 2: {
                        /// Array index / Map key access: `c[N]`, occasionally `c[[N, ...]]`
                        /// with a NULL position mixed in.
                        static const std::vector<Int64> indexes = {0, 1, 2, 10, 100, 1000};
                        const String fn = fuzz_rand() % 5 == 0 ? "arrayElementOrNull" : "arrayElement";
                        auto pick_index = [&]() -> Int64
                        {
                            Int64 value = indexes[fuzz_rand() % indexes.size()];
                            if (fuzz_rand() % 3 == 0)
                                value = -value;
                            return value;
                        };
                        ASTPtr index_node;
                        if (fuzz_rand() % 3 == 0)
                        {
                            Array positions;
                            const size_t n = fuzz_rand() % 4 + 1;
                            for (size_t i = 0; i < n; ++i)
                            {
                                if (fuzz_rand() % 6 == 0)
                                    positions.push_back(Null{});
                                else
                                    positions.push_back(pick_index());
                            }
                            index_node = make_intrusive<ASTLiteral>(std::move(positions));
                        }
                        else
                        {
                            index_node = make_intrusive<ASTLiteral>(pick_index());
                        }
                        new_child = makeASTFunction(fn, child->clone(), index_node);
                        break;
                    }
                    case 3: {
                        /// JSON dynamic-path access: `j.a` / `j.k0.k1`; missing JSON paths read as NULL
                        static const Strings json_paths = {"a", "b", "k0", "k1"};
                        auto parts = ident->name_parts;
                        parts.push_back(pickRandomly(fuzz_rand, json_paths));
                        if (fuzz_rand() % 2 == 0)
                            parts.push_back(pickRandomly(fuzz_rand, json_paths));
                        new_child = make_intrusive<ASTIdentifier>(std::move(parts));
                        break;
                    }
                    default:
                        /// Function form: the simple accessors, plus the JSON sub-object (`^a`) and
                        /// typed-path (`a.:Int64`) forms, which are only special as getSubcolumn strings
                        if (fuzz_rand() % 2 == 0)
                        {
                            static const Strings json_special = {"^a", "^b", "a.:Int64", "a.b.:String"};
                            new_child = makeASTFunction(
                                "getSubcolumn", child->clone(), make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, json_special)));
                        }
                        else
                        {
                            new_child = makeASTFunction("getSubcolumn", child->clone(), make_intrusive<ASTLiteral>(subcolumn));
                        }
                        break;
                }
            }
            else if (fuzz_rand() % 1500 == 0 && current_ast_depth < 80)
            {
                /// Wrap child in a scalar subquery
                new_child = makeScalarSubquery(child->clone());
            }
            else if (fuzz_rand() % 1000 == 0)
            {
                /// Wrap child in arithmetic: child op other (or other op child)
                static const Strings arith_ops = {"plus", "minus", "multiply", "divide", "intDiv", "modulo"};
                auto other = getRandomColumnLike();
                if (other)
                {
                    const String & op = arith_ops[fuzz_rand() % arith_ops.size()];
                    if (fuzz_rand() % 2 == 0)
                        new_child = makeASTFunction(op, child, other);
                    else
                        new_child = makeASTFunction(op, other, child);
                }
            }
            else if (fuzz_rand() % 1000 == 0 && current_ast_depth < 80)
            {
                /// Wrap child in if(cond, child, other) or if(cond, other, child)
                ASTPtr cond = generatePredicate();
                auto other = getRandomColumnLike();
                if (cond && other)
                {
                    if (fuzz_rand() % 2 == 0)
                        new_child = makeASTFunction("if", cond, child, other);
                    else
                        new_child = makeASTFunction("if", cond, other, child);
                }
            }
            else if (fuzz_rand() % 1500 == 0)
            {
                /// Wrap child in an introspection function accepting any argument type,
                /// forcing serialization or type walks of the whole expression.
                new_child = makeASTFunction(pickRandomly(fuzz_rand, anyTypeWrappers()), child);
            }
            else if (fuzz_rand() % 1000 == 0 && current_ast_depth < 80)
            {
                /// Build multiIf(cond1, e1[, cond2, e2], else): a CASE WHEN expression
                auto multiif_func = make_intrusive<ASTFunction>();
                multiif_func->name = "multiIf";
                auto multiif_args = make_intrusive<ASTExpressionList>();
                multiif_func->arguments = multiif_args;
                multiif_func->children.push_back(multiif_args);
                const int nclauses = (fuzz_rand() % 2) + 1;
                bool ok = true;
                for (int ci = 0; ci < nclauses && ok; ci++)
                {
                    ASTPtr cond = generatePredicate();
                    auto val = getRandomColumnLike();
                    if (cond && val)
                    {
                        multiif_args->children.emplace_back(cond);
                        multiif_args->children.emplace_back(val);
                    }
                    else
                        ok = false;
                }
                auto else_val = getRandomColumnLike();
                if (ok && else_val)
                {
                    multiif_args->children.emplace_back(else_val);
                    new_child = multiif_func;
                }
            }
            else if (fuzz_rand() % 1500 == 0)
            {
                /// Reference a virtual column of whatever the query reads from.
                new_child = makeFuzzedVirtualColumn();
            }
            else
            {
                new_child = reverseLiteralFuzzing(child);
            }
        }
        if (new_child)
            child = new_child;
        else
            fuzz(child);
    }
}

void QueryFuzzer::fuzz(ASTs & asts)
{
    for (auto & ast : asts)
    {
        fuzz(ast);
    }
}

/// Fuzz `children` for a node whose `ASTPtr` member aliases an entry of it. `fuzz` can swap an element
/// outright, so the slot is remembered first and the member is pointed back at it afterwards;
/// otherwise the member the formatter reads would keep the stale subtree and the two would diverge.
void QueryFuzzer::fuzzChildrenWithAlias(IAST & parent, ASTPtr & aliased_member)
{
    std::optional<size_t> slot;

    for (size_t i = 0; aliased_member && i < parent.children.size(); i++)
    {
        if (parent.children[i] == aliased_member)
        {
            slot = i;
            break;
        }
    }
    fuzz(parent.children);
    if (slot.has_value() && slot.value() < parent.children.size())
    {
        aliased_member = parent.children[slot.value()];
    }
}

/// Fuzz `children` for a node whose members alias entries of it, the members being those that
/// `IAST::forEachPointerToChild` names. `fuzz` can swap an element outright, so every such member
/// is pointed at the new element afterwards.
void QueryFuzzer::fuzzChildrenAndUpdatePointers(IAST & parent)
{
    for (auto & child : parent.children)
    {
        const IAST * old_ptr = child.get();
        fuzz(child);
        if (child.get() != old_ptr)
            parent.updatePointerToChild(old_ptr, child);
    }
}

struct ScopedIncrement
{
    size_t & counter;

    explicit ScopedIncrement(size_t & counter_)
        : counter(counter_)
    {
        ++counter;
    }
    ~ScopedIncrement() { --counter; }
};

void QueryFuzzer::checkIterationLimit()
{
    ++iteration_count;
    if (iteration_count > iteration_limit)
        throw Exception(ErrorCodes::TOO_DEEP_RECURSION, "AST complexity limit exceeded while fuzzing ({})", iteration_count);
}

ASTPtr QueryFuzzer::fuzzPredicate(const ASTPtr & pred, const int negProb)
{
    ASTPtr res = pred;

    if (fuzz_rand() % negProb == 0)
        res = makeASTFunction("not", res);
    else if (fuzz_rand() % 30 == 0)
        res = makeASTFunction("indexHint", res);
    else if (fuzz_rand() % 30 == 0)
        res = makeASTFunction("throwIf", res);
    return res;
}

MutableASTPtr QueryFuzzer::setIdentifierAliasOrNot(const MutableASTPtr & exp)
{
    if (auto * walias = dynamic_cast<ASTWithAlias *>(exp.get()))
    {
        const auto & alias = walias->tryGetAlias();

        if (alias.empty() && fuzz_rand() % 50 == 0)
        {
            // Add alias to the expression to be used later on
            const uint32_t alias_index = alias_counter;
            ++alias_counter;
            const String next_alias = "alias" + std::to_string(alias_index);

            walias->setAlias(next_alias);
        }
        else if (!alias.empty())
        {
            const ASTIdentifier * id = typeid_cast<const ASTIdentifier *>(exp.get());
            const int next_action = fuzz_rand() % 30;

            if (next_action == 0 && id && !id->name_parts.empty() && !id->isParam())
            {
                /// Move alias to the end of the identifier (most of the time) or somewhere else.
                /// Skip parameterized identifiers: their empty placeholder parts would trip
                /// chassert(!part.empty()) when rebuilt via the non-param ctor below.
                Strings clone_parts = id->name_parts;
                int name_parts_size = static_cast<int>(id->name_parts.size());
                const int index = (fuzz_rand() % 2) == 0 ? (name_parts_size - 1) : (fuzz_rand() % name_parts_size);

                clone_parts[index] = alias;
                return make_intrusive<ASTIdentifier>(std::move(clone_parts));
            }
            else if (next_action == 1)
            {
                /// Replace expression with the alias as an identifier
                return make_intrusive<ASTIdentifier>(Strings{alias});
            }
            else if (fuzz_rand() % 100 != 0)
            {
                /// Mostly drop the alias the node had in its source query: a second expression
                /// with it gives `MULTIPLE_EXPRESSIONS_FOR_ALIAS`
                walias->setAlias("");
            }
        }
    }
    return exp;
}

static const auto identifier_lambda = [](std::pair<std::string, ASTPtr> & p)
{
    /// Select only plain multi-part identifiers (e.g. table.column).
    /// Excludes parameterized identifiers (those whose identifier node has ASTQueryParameter children).
    /// ASTQueryParameter nodes ({name:type}) are not ASTIdentifiers, so they are already excluded
    /// by the typeid_cast and are handled separately via the column_like pool.
    const auto * id = typeid_cast<const ASTIdentifier *>(p.second.get());
    return id && !id->name_parts.empty() && !id->isParam();
};

/// The whole IN family, for nodes built here: `makeASTFunction` leaves `is_operator` unset, so every
/// spelling formats as `f(x, y)` and reparses intact. The null* ones do not skip a NULL left operand,
/// so they return 0/1 where plain IN returns NULL.
static const Strings & inVariants()
{
    static const Strings in_variants = {"in", "notIn", "globalIn", "globalNotIn", "nullIn", "notNullIn", "globalNullIn", "globalNotNullIn"};
    return in_variants;
}

/// Only the spellings that survive renaming a node that came from infix `x IN y`: the null* family
/// formats back as plain IN and reparses as in/notIn, so it would silently lose the mutation.
static const Strings & inInfixVariants()
{
    static const Strings in_infix_variants = {"in", "notIn", "globalIn", "globalNotIn"};
    return in_infix_variants;
}

ASTPtr QueryFuzzer::generatePredicate()
{
    const int prob = fuzz_rand() % 3;

    if (prob == 0)
    {
        /// Add a predicate, most of the times use a column in one of the sides
        colids.clear();
        if (fuzz_rand() % 10 == 0)
        {
            colids = column_like;
        }
        else
        {
            std::copy_if(column_like.begin(), column_like.end(), std::back_inserter(colids), identifier_lambda);
        }
        if (!colids.empty())
        {
            ASTPtr predicate = nullptr;
            const int nconditions = (fuzz_rand() % 10) < 8 ? 1 : ((fuzz_rand() % 5) + 1);

            for (int i = 0; i < nconditions; i++)
            {
                ASTPtr next_condition = nullptr;
                const int nprob = fuzz_rand() % 12;

                /// Pick a random identifier
                auto rand_col1 = colids.begin();
                std::advance(rand_col1, fuzz_rand() % colids.size());
                MutableASTPtr expression_1 = rand_col1->second->clone();

                expression_1 = setIdentifierAliasOrNot(expression_1);
                if (nprob == 0)
                {
                    next_condition = makeASTFunction(fuzz_rand() % 2 == 0 ? "isNull" : "isNotNull", expression_1);
                }
                else if (nprob == 1 && !table_like.empty() && current_ast_depth < 80)
                {
                    /// col IN (subquery) using any IN-family operator, or EXISTS (subquery)
                    static const Strings subquery_variants = []
                    {
                        Strings res = inVariants();
                        res.emplace_back("exists");
                        return res;
                    }();
                    for (size_t att = 0; att < 10; ++att)
                    {
                        const auto & entry = table_like[fuzz_rand() % table_like.size()];
                        if (typeid_cast<const ASTSubquery *>(entry.second.get()))
                        {
                            const String & variant = subquery_variants[fuzz_rand() % subquery_variants.size()];
                            if (variant == "exists")
                                next_condition = makeASTFunction(variant, entry.second->clone());
                            else
                                next_condition = makeASTFunction(variant, expression_1, entry.second->clone());
                            break;
                        }
                        const auto * table_expr = typeid_cast<const ASTTableExpression *>(entry.second.get());
                        if (table_expr && table_expr->database_and_table_name)
                        {
                            next_condition = makeASTFunction(
                                inVariants()[fuzz_rand() % inVariants().size()],
                                expression_1,
                                table_expr->database_and_table_name->clone());
                            break;
                        }
                    }
                }
                else if (nprob == 2)
                {
                    /// col IN (expr1, expr2, ...) or col IN [expr1, expr2, ...] using any IN-family
                    /// operator. Both only bracket as operators, and `tuple` only from two elements
                    /// up, so a zero-item set emits `col IN []` or `col IN tuple()` - no AST formats
                    /// back as `col IN ()`. Either empty form evaluates to 0.
                    const bool use_array = fuzz_rand() % 4 == 0;
                    auto set_func = make_intrusive<ASTFunction>();
                    set_func->name = use_array ? "array" : "tuple";
                    set_func->setIsOperator(true);
                    auto set_args = make_intrusive<ASTExpressionList>();
                    set_func->arguments = set_args;
                    set_func->children.push_back(set_args);
                    const size_t n_items = fuzz_rand() % 20 == 0 ? 0 : (fuzz_rand() % 4) + 1;
                    for (size_t j = 0; j < n_items; j++)
                    {
                        auto rand_col = column_like.begin();
                        std::advance(rand_col, fuzz_rand() % column_like.size());
                        set_args->children.push_back(rand_col->second->clone());
                    }
                    next_condition = makeASTFunction(inVariants()[fuzz_rand() % inVariants().size()], expression_1, set_func);
                }
                else if (nprob == 3 && !column_like.empty())
                {
                    /// col BETWEEN lo AND hi (as greaterOrEquals(col, lo) AND lessOrEquals(col, hi))
                    MutableASTPtr lo = column_like[fuzz_rand() % column_like.size()].second->clone();
                    MutableASTPtr hi = column_like[fuzz_rand() % column_like.size()].second->clone();
                    lo = setIdentifierAliasOrNot(lo);
                    hi = setIdentifierAliasOrNot(hi);
                    next_condition = makeASTFunction(
                        "and",
                        makeASTFunction("greaterOrEquals", expression_1->clone(), lo),
                        makeASTFunction("lessOrEquals", expression_1, hi));
                }
                else if (nprob == 4)
                {
                    switch (fuzz_rand() % 3)
                    {
                        case 0: /// expr IS TRUE → isNotDistinctFrom(expr, true)
                            next_condition = makeASTFunction("isNotDistinctFrom", expression_1, make_intrusive<ASTLiteral>(true));
                            break;
                        case 1: /// expr IS FALSE → isNotDistinctFrom(expr, false)
                            next_condition = makeASTFunction("isNotDistinctFrom", expression_1, make_intrusive<ASTLiteral>(false));
                            break;
                        default: /// expr IS UNKNOWN → isNull(expr)
                            next_condition = makeASTFunction("isNull", expression_1);
                            break;
                    }
                }
                /// Fall back to a column comparison if no subquery was available (case 1) or for nprob >= 5
                if (!next_condition)
                {
                    /// Pick any other column reference
                    auto rand_col2 = column_like.begin();
                    std::advance(rand_col2, fuzz_rand() % column_like.size());
                    MutableASTPtr expression_2 = rand_col2->second->clone();

                    expression_2 = setIdentifierAliasOrNot(expression_2);
                    if (fuzz_rand() % 3 == 0)
                    {
                        /// Swap sides
                        std::swap(expression_1, expression_2);
                    }
                    /// Run mostly equality conditions
                    next_condition = makeASTFunction(
                        ((fuzz_rand() % 10) < 2) ? pickRandomly(fuzz_rand, comparisonComparators()) : String("equals"),
                        expression_1,
                        expression_2);
                }
                next_condition = fuzzPredicate(next_condition, 30);
                /// Sometimes use multiple conditions
                predicate = predicate ? makeASTFunction((fuzz_rand() % 10) < 3 ? "or" : "and", predicate, next_condition) : next_condition;
                predicate = fuzzPredicate(predicate, 50);
            }
            return predicate;
        }
    }
    else if (prob == 1)
    {
        return getRandomColumnLike();
    }
    return nullptr;
}

/// Recursive function to extract all predicates from a AND/OR/XOR tree
void QueryFuzzer::extractPredicates(const ASTPtr & node, ASTs & predicates, const std::string & op, const int negProb)
{
    if (const auto * func = node->as<ASTFunction>())
    {
        if (func->name == op && func->arguments)
        {
            /// A degenerate call such as `and()` has nothing to flatten, so it contributes one
            /// opaque leaf instead of nothing, keeping the extraction non-empty
            if (func->arguments->children.empty())
            {
                predicates.emplace_back(node);
                return;
            }
            /// Recursively extract predicates from children
            for (const auto & entry : func->arguments->children)
            {
                extractPredicates(entry, predicates, op, negProb);
            }
            return;
        }
        if (func->name == "and" || func->name == "or" || func->name == "xor")
        {
            /// Hit another AND/OR/XOR tree, permute it recursively
            predicates.emplace_back(permutePredicateClause(node, negProb));
            return;
        }
    }
    /// It's not a AND/OR/XOR function, add it to the list to be shuffled
    predicates.emplace_back(node);
}

/// Permute a list of conditions under a AND/OR/XOR tree
ASTPtr QueryFuzzer::permutePredicateClause(const ASTPtr & predicate, const int negProb)
{
    if (const auto * func = predicate->as<ASTFunction>())
    {
        if (func->name == "and" || func->name == "or" || func->name == "xor")
        {
            /// Nothing to permute in a degenerate call such as `and()`
            if (!func->arguments || func->arguments->children.empty())
                return fuzzPredicate(predicate, negProb);

            ASTs predicates;

            /// Extract all predicates under the current logical operator
            extractPredicates(predicate, predicates, func->name, negProb);
            /// Shuffle them
            std::shuffle(predicates.begin(), predicates.end(), fuzz_rand);
            for (auto & entry : predicates)
            {
                /// Try to negate an entry
                entry = fuzzPredicate(entry, negProb);
            }
            return makeASTFunction(func->name, predicates);
        }
    }
    return fuzzPredicate(predicate, negProb);
}

void QueryFuzzer::fuzzMandatoryPredicate(ASTPtr & predicate, ASTs & children)
{
    if (!predicate)
        return;

    ASTPtr new_pred;
    if (fuzz_rand() % 50 == 0)
        new_pred = generatePredicate();
    else if (fuzz_rand() % 50 == 0)
    {
        auto permuted = permutePredicateClause(predicate, 10);
        if (permuted != predicate)
            new_pred = permuted;
    }

    if (new_pred)
    {
        for (auto & child : children)
            if (child == predicate)
                child = new_pred;
        predicate = new_pred;
    }
}

/// WITH RECURSIVE t USING KEY (a, b) AS (...). The keys must be columns of the first member of the CTE.
void QueryFuzzer::fuzzKeyColumns(ASTWithElement & with_elem)
{
    if (with_elem.key_columns && fuzz_rand() % 4 == 0)
    {
        with_elem.key_columns = {};
        return;
    }

    /// The keys must be columns of the CTE: its aliases, or else the columns of its first SELECT
    const IAST * columns = with_elem.aliases.get();
    const IAST * node = with_elem.subquery.get();
    while (!columns && node)
    {
        if (const auto * select = node->as<ASTSelectQuery>())
            columns = select->select().get();
        node = node->children.empty() ? nullptr : node->children.front().get();
    }
    if (!columns)
        return;

    auto keys = make_intrusive<ASTExpressionList>();
    for (const auto & column : columns->children)
    {
        String name = column->tryGetAlias();
        if (const auto * identifier = column->as<ASTIdentifier>(); identifier && name.empty())
            name = identifier->shortName();
        if (!name.empty())
            keys->children.push_back(make_intrusive<ASTIdentifier>(name));
    }
    if (keys->children.empty())
        return;

    std::shuffle(keys->children.begin(), keys->children.end(), fuzz_rand);
    keys->children.resize(fuzz_rand() % keys->children.size() + 1);
    with_elem.key_columns = std::move(keys);
}

void QueryFuzzer::addStreamTimeAttribute(ASTSelectQuery & select)
{
    bool has_stream = false;
    bool has_window = false;
    if (const auto * tables = select.tables() ? select.tables()->as<ASTTablesInSelectQuery>() : nullptr)
    {
        for (const auto & child : tables->children)
        {
            const auto * elem = child->as<ASTTablesInSelectQueryElement>();
            const auto * table_expr = elem && elem->table_expression ? elem->table_expression->as<ASTTableExpression>() : nullptr;
            has_stream |= table_expr && table_expr->stream_settings;
            has_window |= table_expr && table_expr->stream_settings && table_expr->stream_settings->as<ASTStreamSettings &>().window;
        }
    }
    /// Without a STREAM clause the function is always rejected, so keep that error path rare
    if (fuzz_rand() % (has_window ? 2 : (has_stream ? 5 : 1000)) != 0)
        return;
    /// The bounds of a window exist only after an aggregation
    const bool use_window_bounds = has_window && fuzz_rand() % 4 != 0;

    const auto make_time_attribute = [&]() -> ASTPtr
    {
        auto fn = use_window_bounds ? makeASTFunction(fuzz_rand() % 2 == 0 ? "windowEnd" : "windowStart")
                                    : makeASTFunction(fuzz_rand() % 2 == 0 ? "timeAttribute" : "rowTime");
        /// The function takes no arguments
        if (fuzz_rand() % 30 == 0)
        {
            if (auto arg = getRandomColumnLike())
                fn->mutableChild(fn->arguments).children.push_back(arg);
        }
        return fn;
    };
    const auto make_predicate = [&]() -> ASTPtr
    {
        if (fuzz_rand() % 2 == 0)
            return makeASTFunction("isNotNull", make_time_attribute());
        return makeASTFunction(
            fuzz_rand() % 2 == 0 ? "greaterOrEquals" : "less", make_time_attribute(), makeASTFunction("toDateTime", make_intrusive<ASTLiteral>(UInt64(0))));
    };
    const auto add_predicate = [&](const ASTSelectQuery::Expression expr)
    {
        ASTPtr pred = make_predicate();
        if (ASTPtr old_pred = select.getExpression(expr, false))
            pred = makeASTFunction("and", old_pred, pred);
        select.setExpression(expr, std::move(pred));
    };

    if (use_window_bounds && fuzz_rand() % 10 != 0)
    {
        /// One row per window: without a GROUP BY the projection has to be aggregates only
        if (!select.groupBy() && fuzz_rand() % 2 == 0)
        {
            auto projection = make_intrusive<ASTExpressionList>();
            projection->children = {make_time_attribute(), make_time_attribute(), makeASTFunction("count")};
            select.setExpression(ASTSelectQuery::Expression::SELECT, std::move(projection));
        }
        else if (fuzz_rand() % 3 == 0)
            add_predicate(ASTSelectQuery::Expression::HAVING);
        else if (select.select())
            select.select()->assumeMutableRef().children.push_back(make_time_attribute());
        return;
    }

    switch (fuzz_rand() % 7)
    {
        case 0:
        case 1:
        case 2: {
            static const Strings wrappers = {"any", "max", "min", "toStartOfMinute", "toUnixTimestamp"};
            ASTPtr expr = make_time_attribute();
            if (fuzz_rand() % 3 == 0)
                expr = makeASTFunction(pickRandomly(fuzz_rand, wrappers), expr);
            if (select.select())
                select.select()->assumeMutableRef().children.push_back(expr);
            break;
        }
        case 3:
            add_predicate(ASTSelectQuery::Expression::WHERE);
            break;
        case 4:
            addOrderBy(select, make_time_attribute(), fuzz_rand() % 2 == 0 ? 1 : -1);
            break;
        case 5:
            /// Only extend an existing plain key list: a new GROUP BY breaks every non-aggregated column
            if (ASTPtr group_by = select.groupBy(); group_by && !select.group_by_with_grouping_sets)
                group_by->assumeMutableRef().children.push_back(make_time_attribute());
            break;
        default:
            /// Rejected in PREWHERE
            add_predicate(ASTSelectQuery::Expression::PREWHERE);
    }
}

void QueryFuzzer::addOrReplacePredicate(ASTSelectQuery * sel, const ASTSelectQuery::Expression expr)
{
    /// In oracle mode, never remove the topmost query's WHERE/HAVING — both are
    /// needed for TLP partitioning and TLP HAVING tests. Sub-query WHERE/HAVING
    /// are fine to drop: the oracle only checks the outermost query shape.
    const bool topmost = current_select_nesting <= 1;
    const bool block_remove_for_oracle = oracle_mode && topmost
        && (expr == ASTSelectQuery::Expression::WHERE || expr == ASTSelectQuery::Expression::HAVING);
    if (fuzz_rand() % 50 == 0 && !block_remove_for_oracle)
    {
        /// Remove the predicate
        sel->setExpression(expr, {});
        return;
    }
    ASTPtr new_pred = generatePredicate();

    if (new_pred)
    {
        ASTPtr res = new_pred;
        ASTPtr old_pred = sel->getExpression(expr, false);

        if (old_pred && fuzz_rand() % 3 == 0)
        {
            /// Add to existing predicate
            if (fuzz_rand() % 3 == 0)
            {
                /// Swap sides
                std::swap(old_pred, new_pred);
            }
            res = makeASTFunction((fuzz_rand() % 10) < 3 ? "or" : "and", new_pred, old_pred);
        }
        sel->setExpression(expr, std::move(res));
    }

    ASTPtr pred_expr = sel->getExpression(expr, false);
    if (pred_expr && fuzz_rand() % 10 == 0)
    {
        /// Permute predicate list
        ASTPtr new_pred_expr = permutePredicateClause(pred_expr, 10);

        if (new_pred_expr != pred_expr)
        {
            sel->setExpression(expr, std::move(new_pred_expr));
        }
    }
}

void QueryFuzzer::fuzzJoinType(ASTTableJoin * table_join)
{
    /// Toggle `LATERAL` with any join type. The element drops it afterwards if it would not parse.
    if (fuzz_rand() % 30 == 0)
    {
        table_join->lateral = !table_join->lateral;
    }
    /// Toggle NATURAL JOIN: derives the join condition from common column names automatically.
    /// When switching to natural, clear any explicit ON / USING clause — they are incompatible.
    if (fuzz_rand() % 50 == 0)
    {
        table_join->is_natural = !table_join->is_natural;
        if (table_join->is_natural)
        {
            auto & ch = table_join->children;
            ch.erase(
                std::remove_if(
                    ch.begin(),
                    ch.end(),
                    [&](const ASTPtr & c)
                    { return c.get() == table_join->using_expression_list.get() || c.get() == table_join->on_expression.get(); }),
                ch.end());
            table_join->using_expression_list.reset();
            table_join->on_expression.reset();
        }
    }

    /// Convert any join to a conditionless join (PASTE / CROSS / COMMA): these carry no
    /// ON/USING, strictness, locality or NATURAL, so clear all of them.
    if (fuzz_rand() % 50 == 0)
    {
        static const std::vector<JoinKind> conditionless_kinds = {JoinKind::Paste, JoinKind::Cross, JoinKind::Comma};
        table_join->kind = conditionless_kinds[fuzz_rand() % conditionless_kinds.size()];
        table_join->strictness = JoinStrictness::Unspecified;
        table_join->locality = JoinLocality::Unspecified;
        table_join->is_natural = false;
        auto & ch = table_join->children;
        ch.erase(
            std::remove_if(
                ch.begin(),
                ch.end(),
                [&](const ASTPtr & c)
                { return c.get() == table_join->using_expression_list.get() || c.get() == table_join->on_expression.get(); }),
            ch.end());
        table_join->using_expression_list.reset();
        table_join->on_expression.reset();
    }
    /// Cross/Comma/Paste → regular join (only safe when a condition already exists).
    else if (table_join->kind >= JoinKind::Cross)
    {
        if (fuzz_rand() % 20 == 0 && (table_join->on_expression || table_join->using_expression_list))
        {
            static const std::vector<JoinKind> regular_kinds = {JoinKind::Inner, JoinKind::Left, JoinKind::Right, JoinKind::Full};
            table_join->kind = regular_kinds[fuzz_rand() % regular_kinds.size()];
        }
    }
    else
    {
        static const std::vector<JoinLocality> locality_values = {JoinLocality::Unspecified, JoinLocality::Local, JoinLocality::Global};
        static const std::vector<JoinStrictness> all_strictness_values
            = {JoinStrictness::Unspecified,
               JoinStrictness::Any,
               JoinStrictness::All,
               JoinStrictness::Asof,
               JoinStrictness::Anti,
               JoinStrictness::Semi};
        static const std::vector<JoinStrictness> right_strictness_values
            = {JoinStrictness::Unspecified, JoinStrictness::RightAny, JoinStrictness::All, JoinStrictness::Semi, JoinStrictness::Anti};
        static const std::vector<JoinKind> kind_values = {JoinKind::Inner, JoinKind::Left, JoinKind::Right, JoinKind::Full};

        table_join->locality = locality_values[fuzz_rand() % locality_values.size()];
        table_join->kind = kind_values[fuzz_rand() % kind_values.size()];
        if (fuzz_rand() % 2 == 0)
        {
            table_join->strictness = JoinStrictness::Unspecified;
        }
        else
        {
            switch (table_join->kind)
            {
                case JoinKind::Inner:
                    table_join->strictness = all_strictness_values[fuzz_rand() % (all_strictness_values.size() - 2)];
                    break;
                case JoinKind::Left: table_join->strictness = all_strictness_values[fuzz_rand() % all_strictness_values.size()]; break;
                case JoinKind::Right: table_join->strictness = right_strictness_values[fuzz_rand() % right_strictness_values.size()]; break;
                case JoinKind::Full:
                    table_join->strictness = fuzz_rand() % 2 == 0 ? JoinStrictness::Unspecified : JoinStrictness::All;
                    break;
                default: break;
            }
        }
    }
}

static String getOldALias(const ASTPtr & input)
{
    if (const auto * texp = typeid_cast<const ASTTableExpression *>(input.get()))
    {
        const auto & child = texp->database_and_table_name ? texp->database_and_table_name
                                                           : (texp->table_function ? texp->table_function : texp->subquery);
        const auto * walias = dynamic_cast<const ASTWithAlias *>(child.get());
        return walias ? walias->tryGetAlias() : "";
    }
    else if (const auto * sub = dynamic_cast<const ASTWithAlias *>(input.get()))
    {
        return sub->tryGetAlias();
    }
    else
    {
        chassert(false);
        return "";
    }
}

ASTPtr QueryFuzzer::addJoinClause()
{
    /// Add a join clause to the AST
    colids.clear();
    std::copy_if(column_like.begin(), column_like.end(), std::back_inserter(colids), identifier_lambda);
    if (!table_like.empty() && !colids.empty())
    {
        ASTPtr table_exp;
        ASTPtr join_condition;
        auto table_join = make_intrusive<ASTTableJoin>();

        fuzzJoinType(table_join.get());
        /// Add a table to the query
        auto rand_table = table_like.begin();
        std::advance(rand_table, fuzz_rand() % table_like.size());

        const ASTPtr & input_table = rand_table->second;
        const uint32_t alias_index = alias_counter;
        ++alias_counter;
        const String next_alias = "alias" + std::to_string(alias_index);
        const String old_alias = getOldALias(input_table);

        if (old_alias.empty() || fuzz_rand() % 2 == 0)
        {
            /// It has no alias or overwrite old one
            if (typeid_cast<const ASTTableExpression *>(input_table.get()))
            {
                auto otexp_ptr = input_table->clone();
                auto * otexp = typeid_cast<ASTTableExpression *>(otexp_ptr.get());
                auto & otable_exp_child = otexp->database_and_table_name
                    ? otexp->database_and_table_name
                    : (otexp->table_function ? otexp->table_function : otexp->subquery);
                const auto * otable_exp_alias = dynamic_cast<const ASTWithAlias *>(otable_exp_child.get());
                if (otable_exp_alias)
                {
                    otexp->mutableChild(otable_exp_child).setAlias(next_alias);
                }
                table_exp = std::move(otexp_ptr);
            }
            else if (dynamic_cast<const ASTWithAlias *>(input_table.get()))
            {
                auto child = input_table->clone();
                auto ntexp = make_intrusive<ASTTableExpression>();

                child->setAlias(next_alias);
                ntexp->children.push_back(child);
                if (typeid_cast<const ASTSubquery *>(input_table.get()))
                {
                    ntexp->subquery = ntexp->children.back();
                }
                else if (typeid_cast<const ASTFunction *>(input_table.get()))
                {
                    ntexp->table_function = ntexp->children.back();
                }
                else
                {
                    ntexp->database_and_table_name = ntexp->children.back();
                }
                table_exp = std::move(ntexp);
            }
            else
            {
                chassert(false);
            }
        }
        else
        {
            /// It already has an alias, so make a reference to it
            auto ntexp = make_intrusive<ASTTableExpression>();
            auto new_identifier = make_intrusive<ASTTableIdentifier>(old_alias);
            new_identifier->setAlias(next_alias);
            ntexp->children.push_back(new_identifier);
            ntexp->database_and_table_name = ntexp->children.back();
            table_exp = std::move(ntexp);
        }

        /// NATURAL JOIN and PASTE JOIN do not take ON/USING — only attach a condition for other joins.
        if (!table_join->is_natural && table_join->kind != JoinKind::Paste)
        {
            const int nconditions = (fuzz_rand() % 10) < 8 ? 1 : ((fuzz_rand() % 5) + 1);
            for (int i = 0; i < nconditions; i++)
            {
                /// Pick a random column
                auto rand_col1 = colids.begin();
                std::advance(rand_col1, fuzz_rand() % colids.size());
                const auto * id1 = typeid_cast<const ASTIdentifier *>(rand_col1->second.get());

                /// Use another random column
                /// Most of the times, search from the identifier list
                const auto & to_search = fuzz_rand() % 10 == 0 ? column_like : colids;
                auto rand_col2 = to_search.begin();
                std::advance(rand_col2, fuzz_rand() % to_search.size());

                const String id1_alias = id1->tryGetAlias();
                const String & nidentifier = (id1_alias.empty() || (fuzz_rand() % 2 == 0)) ? id1->shortName() : id1_alias;
                MutableASTPtr expression_1 = make_intrusive<ASTIdentifier>(Strings{next_alias, nidentifier});
                MutableASTPtr expression_2 = rand_col2->second->clone();

                expression_2 = setIdentifierAliasOrNot(expression_2);
                if (fuzz_rand() % 3 == 0)
                {
                    /// Swap sides
                    std::swap(expression_1, expression_2);
                }
                /// Run mostly equi-joins
                ASTPtr next_condition = makeASTFunction(
                    ((fuzz_rand() % 10) < 3) ? pickRandomly(fuzz_rand, comparisonComparators()) : String("equals"),
                    expression_1,
                    expression_2);
                next_condition = fuzzPredicate(next_condition, 30);

                /// Sometimes use multiple conditions
                join_condition = join_condition ? makeASTFunction((fuzz_rand() % 10) == 0 ? "or" : "and", join_condition, next_condition)
                                                : next_condition;
                join_condition = fuzzPredicate(join_condition, 50);
            }
            chassert(join_condition);
            table_join->children.push_back(join_condition);
            table_join->on_expression = table_join->children.back();
        }

        auto table = make_intrusive<ASTTablesInSelectQueryElement>();
        /// Every sub-node must also be in `children`: a generic AST walk visits only that vector,
        /// so a member missing from it hides the joined relation from every visitor.
        table->children.push_back(table_join);
        table->table_join = table->children.back();
        table->children.push_back(table_exp);
        table->table_expression = table->children.back();
        return table;
    }
    return nullptr;
}

ASTPtr QueryFuzzer::addArrayJoinClause()
{
    /// Add an array join clause to the AST
    const ASTPtr arr_join_list = getRandomExpressionList(0);
    if (arr_join_list)
    {
        auto array_join = make_intrusive<ASTArrayJoin>();
        array_join->kind = fuzz_rand() % 2 == 0 ? ASTArrayJoin::Kind::Left : ASTArrayJoin::Kind::Inner;
        array_join->children.push_back(arr_join_list);
        array_join->expression_list = array_join->children.back();

        auto table_join = make_intrusive<ASTTablesInSelectQueryElement>();
        table_join->children.push_back(std::move(array_join));
        table_join->array_join = table_join->children.back();
        return table_join;
    }
    return nullptr;
}

/// Higher-order array functions that accept a lambda or function name as first argument.
/// Shared between swapFuncs and the HOF fuzzing logic below.
static const std::unordered_set<String> & higherOrderArrayFuncs()
{
    static const std::unordered_set<String> higher_order_array_funcs = {
        "arraySort",        "arrayReverseSort", "arrayPartialSort",  "arrayPartialReverseSort",
        "arrayFilter",      "arrayMap",         "arrayCount",        "arrayExists",
        "arrayAll",         "arrayFirst",       "arrayFirstOrNull",  "arrayLast",
        "arrayLastOrNull",  "arrayFirstIndex",  "arrayLastIndex",    "arrayFill",
        "arrayReverseFill", "arraySplit",       "arrayReverseSplit", "arrayFold",
        /// (lambda, array...) bit-packing variants (PR #123478)
        "arrayPackBitsToUInt64", "arrayPackBitsToString",
    };
    return higher_order_array_funcs;
}

/// arrayPackBits/Groups variants with a positional integer (FixedString length / group bit-width)
/// between the lambda and the arrays: shape (lambda, int, array...) (PR #123478).
static const std::unordered_set<String> & arrayPackBitsWidthFuncs()
{
    static const std::unordered_set<String> array_pack_bits_width_funcs = {
        "arrayPackBitsToFixedString", "arrayPackBitGroupsToUInt64", "arrayPackBitGroupsToString",
    };
    return array_pack_bits_width_funcs;
}

/// Window ranking functions (no arguments, window clause required)
static const std::unordered_set<String> & windowRankingFuncs()
{
    static const std::unordered_set<String> window_ranking_funcs = {"cume_dist", "dense_rank", "percent_rank", "rank", "row_number"};
    return window_ranking_funcs;
}

/// Window lag/lead functions (expr[, offset[, default]])
static const std::unordered_set<String> & windowLagLeadFuncs()
{
    static const std::unordered_set<String> window_lag_lead_funcs = {"lag", "lagInFrame", "lead", "leadInFrame"};
    return window_lag_lead_funcs;
}

/// Higher-order map functions (same idea, for Map-typed arguments).
static const std::unordered_set<String> & higherOrderMapFuncs()
{
    static const std::unordered_set<String> higher_order_map_funcs = {
        "mapFilter",
        "mapApply",
        "mapExists",
        "mapAll",
        "mapSort",
        "mapReverseSort",
    };
    return higher_order_map_funcs;
}

/// Every function that accepts a leading lambda or function name, for the HOF fuzzing logic below.
/// Deliberately separate from the two sets above: those are also swapFuncs groups, which answer
/// "which functions are interchangeable", while this answers "which functions take a lambda".
/// Conflating them would force a function into a single swap group just to be lambda-eligible.
/// The extra entries here are the `FunctionArrayMapped` reductions and transforms, which keep
/// their own swapFuncs groups (array scalar reductions, array transforms, map partial sorting).
static const std::unordered_set<String> & lambdaAcceptingFuncs()
{
    static const std::unordered_set<String> lambda_accepting_funcs = []
    {
        std::unordered_set<String> res = higherOrderArrayFuncs();
        res.insert(higherOrderMapFuncs().begin(), higherOrderMapFuncs().end());
        res.insert(arrayPackBitsWidthFuncs().begin(), arrayPackBitsWidthFuncs().end());
        res.insert({
            /// (lambda, int, int, array...): unique shape, lambda-eligible but no swap group (PR #123478)
            "arrayPackBitGroupsToFixedString",
            "arraySum",
            "arrayAvg",
            "arrayMin",
            "arrayMinIndex",
            "arrayMax",
            "arrayMaxIndex",
            "arrayProduct",
            "arrayCompact",
            "arrayCumSum",
            "arrayCumSumNonNegative",
            "arrayDifference",
            "mapPartialSort",
            "mapPartialReverseSort",
        });
        return res;
    }();
    return lambda_accepting_funcs;
}

/// String pattern matching operators. All but the regexp `match` family take an optional `ESCAPE 'c'` 3rd argument
static const std::unordered_set<String> & patternMatchFunctions()
{
    static const std::unordered_set<String> pattern_match_functions
        = {"fullMatch",
           "ilike",
           "like",
           "match",
           "matchCaseInsensitive",
           "notILike",
           "notLike",
           "notMatch",
           "notMatchCaseInsensitive",
           "notSimilarTo",
           "similarTo"};
    return pattern_match_functions;
}

static const std::vector<std::unordered_set<String>> & swapFuncs()
{
    static const std::vector<std::unordered_set<String>> swapFuncs
        = { /// String pattern matching operators
            patternMatchFunctions(),
            /// Set membership operators (renames an existing node, so only the infix-safe spellings)
            std::unordered_set<String>(inInfixVariants().begin(), inInfixVariants().end()),
            /// Their IgnoreSet variants; only the lambda injection below reaches these, never the rename
            {"inIgnoreSet",
             "notInIgnoreSet",
             "globalInIgnoreSet",
             "globalNotInIgnoreSet",
             "nullInIgnoreSet",
             "notNullInIgnoreSet",
             "globalNullInIgnoreSet",
             "globalNotNullInIgnoreSet"},
            /// Null predicate and conversion functions
            {"assumeNotNull", "isNotNull", "isNull", "isNullable", "isZeroOrNull", "toNullable"},
            /// Value selection / clamping / null-coalescing
            {"clamp", "coalesce", "firstNonDefault", "greatest", "ifNull", "least", "nullIf"},
            /// Comparison operators
            comparisonComparators(),
            /// Arithmetic and string operators
            {"concat",
             "concatAssumeInjective",
             "divide",
             "divideExact",
             "divideOrNull",
             "intDiv",
             "intDivOrZero",
             "intDivOrNull",
             "minus",
             "modulo",
             "moduloOrZero",
             "moduloOrNull",
             "moduloLegacy",
             "positiveModulo",
             "positiveModuloOrNull",
             "multiply",
             "plus",
             "max2",
             "min2"},
            /// Decimal-precision arithmetic (a, b, result_scale → Decimal)
            {"multiplyDecimal", "divideDecimal"},
            /// Date/time component extractors and truncators (date/datetime → numeric or date)
            {"monthName",
             "toDayOfMonth",
             "toDayOfWeek",
             "toDayOfYear",
             "toDaysInMonth",
             "toDaysSinceYearZero",
             "toHour",
             "toISOWeek",
             "toISOYear",
             "toLastDayOfMonth",
             "toLastDayOfWeek",
             "toMicrosecond",
             "toMillisecond",
             "toMinute",
             "toMonday",
             "toMonth",
             "toMonthNumSinceEpoch",
             "toNanosecond",
             "toQuarter",
             "toRelativeDayNum",
             "toRelativeHourNum",
             "toRelativeMinuteNum",
             "toRelativeMonthNum",
             "toRelativeQuarterNum",
             "toRelativeSecondNum",
             "toRelativeWeekNum",
             "toRelativeYearNum",
             "toSecond",
             "toStartOfDay",
             "toStartOfFifteenMinutes",
             "toStartOfFiveMinutes",
             "toStartOfHour",
             "toStartOfISOYear",
             "toStartOfMicrosecond",
             "toStartOfMillisecond",
             "toStartOfMinute",
             "toStartOfMonth",
             "toStartOfNanosecond",
             "toStartOfQuarter",
             "toStartOfSecond",
             "toStartOfTenMinutes",
             "toStartOfWeek",
             "toStartOfYear",
             "toUnixTimestamp",
             "toWeek",
             "toYear",
             "toYearNumSinceEpoch",
             "toYearWeek",
             "toYYYYMM",
             "toYYYYMMDD",
             "toYYYYMMDDhhmmss"},
            /// Interval constructors (number → Interval)
            {"toIntervalDay",
             "toIntervalHour",
             "toIntervalMicrosecond",
             "toIntervalMillisecond",
             "toIntervalMinute",
             "toIntervalMonth",
             "toIntervalNanosecond",
             "toIntervalQuarter",
             "toIntervalSecond",
             "toIntervalWeek",
             "toIntervalYear"},
            /// Unix timestamp at sub-second precision (datetime64 → Int64)
            {"toUnixTimestamp64Micro", "toUnixTimestamp64Milli", "toUnixTimestamp64Nano", "toUnixTimestamp64Second"},
            /// Unix timestamp to DateTime64 (Int64 → DateTime64)
            {"fromUnixTimestamp64Micro", "fromUnixTimestamp64Milli", "fromUnixTimestamp64Nano", "fromUnixTimestamp64Second"},
            /// Date/time difference functions (unit, t1, t2 → Int64)
            {"dateDiff", "date_diff", "age"},
            /// Date/time formatters (datetime [, format] → String)
            {"formatDateTime", "formatDateTimeInJodaSyntax"},
            /// Date/time parsers (string [, format] → DateTime / DateTime64)
            {"parseDateTime",
             "parseDateTime64",
             "parseDateTime64OrNull",
             "parseDateTime64OrZero",
             "parseDateTimeOrNull",
             "parseDateTimeOrZero",
             "parseDateTimeInJodaSyntax",
             "parseDateTimeInJodaSyntaxOrNull",
             "parseDateTimeInJodaSyntaxOrZero",
             "parseDateTime64InJodaSyntax",
             "parseDateTime64InJodaSyntaxOrNull",
             "parseDateTime64InJodaSyntaxOrZero"},
            /// Day-count → Date (integer arg)
            {"fromDaysSinceYearZero", "fromModifiedJulianDay", "fromModifiedJulianDayOrNull"},
            /// String → day-count (String/FixedString arg)
            {"toModifiedJulianDay", "toModifiedJulianDayOrNull"},
            /// Unix-time → DateTime
            {"fromUnixTime", "fromUnixTimeInJodaSyntax"},
            /// Date arithmetic: add/subtract intervals (date/datetime, number → datetime)
            {"addDays",         "addHours",       "addInterval",         "addMicroseconds",  "addMilliseconds",      "addMinutes",
             "addMonths",       "addNanoseconds", "addQuarters",         "addSeconds",       "addTupleOfIntervals",  "addWeeks",
             "addYears",        "subtractDays",   "subtractHours",       "subtractInterval", "subtractMicroseconds", "subtractMilliseconds",
             "subtractMinutes", "subtractMonths", "subtractNanoseconds", "subtractQuarters", "subtractSeconds",      "subtractTupleOfIntervals",
             "subtractWeeks",   "subtractYears"},
            /// Decimal type casts (value, precision, scale → Decimal; bare, OrNull, OrZero, OrDefault variants)
            {"toDecimal32",
             "toDecimal32OrNull",
             "toDecimal32OrZero",
             "toDecimal32OrDefault",
             "toDecimal64",
             "toDecimal64OrNull",
             "toDecimal64OrZero",
             "toDecimal64OrDefault",
             "toDecimal128",
             "toDecimal128OrNull",
             "toDecimal128OrZero",
             "toDecimal128OrDefault",
             "toDecimal256",
             "toDecimal256OrNull",
             "toDecimal256OrZero",
             "toDecimal256OrDefault",
             "toDecimal512",
             "toDecimal512OrNull",
             "toDecimal512OrZero",
             "toDecimal512OrDefault"},
            /// Integer type casts (bare, OrNull, OrZero, and OrDefault variants)
            {"toInt8",          "toInt8OrNull",       "toInt8OrZero",   "toInt8OrDefault",   "toInt16",         "toInt16OrNull",
             "toInt16OrZero",   "toInt16OrDefault",   "toInt32",        "toInt32OrNull",     "toInt32OrZero",   "toInt32OrDefault",
             "toInt64",         "toInt64OrNull",      "toInt64OrZero",  "toInt64OrDefault",  "toInt128",        "toInt128OrNull",
             "toInt128OrZero",  "toInt128OrDefault",  "toInt256",       "toInt256OrNull",    "toInt256OrZero",  "toInt256OrDefault",
             "toInt512",        "toInt512OrNull",     "toInt512OrZero", "toInt512OrDefault",
             "toUInt8",         "toUInt8OrNull",      "toUInt8OrZero",  "toUInt8OrDefault",  "toUInt16",        "toUInt16OrNull",
             "toUInt16OrZero",  "toUInt16OrDefault",  "toUInt32",       "toUInt32OrNull",    "toUInt32OrZero",  "toUInt32OrDefault",
             "toUInt64",        "toUInt64OrNull",     "toUInt64OrZero", "toUInt64OrDefault", "toUInt128",       "toUInt128OrNull",
             "toUInt128OrZero", "toUInt128OrDefault", "toUInt256",      "toUInt256OrNull",   "toUInt256OrZero", "toUInt256OrDefault",
             "toUInt512",       "toUInt512OrNull",    "toUInt512OrZero", "toUInt512OrDefault"},
            /// Floating-point type casts (bare, OrNull, OrZero, and OrDefault variants)
            {"toBFloat16",
             "toBFloat16OrNull",
             "toBFloat16OrZero",
             "toFloat32",
             "toFloat32OrNull",
             "toFloat32OrZero",
             "toFloat32OrDefault",
             "toFloat64",
             "toFloat64OrNull",
             "toFloat64OrZero",
             "toFloat64OrDefault",
             "toBool"},
            /// Explicit target-type casts (value, type name[, default] → that type)
            {"reinterpret", "accurateCast", "accurateCastOrNull", "accurateCastOrDefault"},
            /// Value plus a scale/unit argument (value, scale or unit → String/Interval)
            {"toDecimalString", "toInterval"},
            /// Row formatting (format name, columns... → String)
            {"formatRow", "formatRowNoNewline"},
            /// Byte reinterpretation casts (single value → type with the same bytes)
            {"reinterpretAsUInt8",
             "reinterpretAsUInt16",
             "reinterpretAsUInt32",
             "reinterpretAsUInt64",
             "reinterpretAsUInt128",
             "reinterpretAsUInt256",
             "reinterpretAsUInt512",
             "reinterpretAsInt8",
             "reinterpretAsInt16",
             "reinterpretAsInt32",
             "reinterpretAsInt64",
             "reinterpretAsInt128",
             "reinterpretAsInt256",
             "reinterpretAsInt512",
             "reinterpretAsBFloat16",
             "reinterpretAsFloat32",
             "reinterpretAsFloat64",
             "reinterpretAsDate",
             "reinterpretAsDateTime",
             "reinterpretAsString",
             "reinterpretAsFixedString",
             "reinterpretAsUUID"},
            /// Date/datetime type casts
            {"toDate",
             "toDate32",
             "toDateTime",
             "toDateTime32",
             "toDateTime64",
             "toTime",
             "toTime64",
             "toDateOrNull",
             "toDateOrZero",
             "toDateOrDefault",
             "toDate32OrNull",
             "toDate32OrZero",
             "toDate32OrDefault",
             "toDateTimeOrNull",
             "toDateTimeOrZero",
             "toDateTimeOrDefault",
             "toDateTime64OrNull",
             "toDateTime64OrZero",
             "toDateTime64OrDefault",
             "toTimeOrNull",
             "toTimeOrZero",
             "toTimeOrDefault",
             "toTime64OrDefault",
             "toTime64OrNull",
             "toTime64OrZero"},
            /// Rounding functions (number → number)
            {"ceil", "floor", "round", "roundBankers", "roundDown", "trunc", "roundAge", "roundDuration", "roundToExp2"},
            /// Bitwise binary operators and bit predicates (integer, integer[, ...] → integer/UInt8)
            {"bitAnd", "bitOr", "bitXor", "bitHammingDistance", "bitTest", "bitTestAll", "bitTestAny"},
            /// Bit shift and rotate operators (value, N → value)
            {"bitShiftLeft", "bitShiftRight", "bitRotateLeft", "bitRotateRight"},
            /// String case, validity and normalization functions (string → string or UInt8)
            stringCaseFunctions(),
            /// String left/right extraction and padding
            {"right", "rightPad", "rightPadUTF8", "rightUTF8", "left", "leftPad", "leftPadUTF8", "leftUTF8"},
            /// Whitespace trimming
            {"trim", "trimBoth", "trimLeft", "trimRight"},
            /// Emptiness and length predicates (String, Array, or Map → UInt8/UInt64; all single-arg)
            {"empty", "notEmpty", "length", "lengthUTF8"},
            /// Array/string containment checks
            {"has",
             "notHas",
             "hasAll",
             "hasAny",
             "hasToken",
             "hasTokenCaseInsensitive",
             "hasTokenCaseInsensitiveOrNull",
             "hasTokenOrNull",
             "hasPhrase",
             "hasAnyToken",
             "hasAnyTokens",
             "hasAllToken",
             "hasAllTokens"},
            /// Map containment checks
            {"mapContains", "mapContainsKey", "mapContainsKeyLike", "mapContainsValue", "mapContainsValueLike", "mapContainsKeyValue"},
            /// Prefix/suffix predicates (string, string → UInt8)
            {"startsWith",
             "startsWithUTF8",
             "startsWithCaseInsensitive",
             "startsWithCaseInsensitiveUTF8",
             "endsWith",
             "endsWithUTF8",
             "endsWithCaseInsensitive",
             "endsWithCaseInsensitiveUTF8",
             "extract",
             "extractAll"},
            /// Vector distance metrics
            {"cosineDistance", "L1Distance", "L2Distance", "L2SquaredDistance", "LinfDistance"},
            /// QBit transposed distance metrics (shared signature within the family)
            {"cosineDistanceTransposed", "L2DistanceTransposed", "dotProductTransposed"},
            /// QBit transposed-quantized distance metrics (shared signature within the family)
            {"cosineDistanceTransposedQuantized", "L2DistanceTransposedQuantized", "dotProductTransposedQuantized"},
            /// Vector norms (single array → Float64)
            {"L1Norm", "L2Norm", "L2SquaredNorm", "LinfNorm"},
            /// Vector normalization (single array → array)
            {"L1Normalize", "L2Normalize", "LinfNormalize"},
            /// Lp vector functions taking the extra `p` degree argument
            {"LpNorm", "LpNormalize"},
            /// Array pair reductions (two arrays -> scalar/array)
            {"arrayDotProduct", "arrayNormalizedGini", "hasSubstr"},
            /// Array top/bottom-K selection (array, k -> array)
            {"arrayTopK", "arrayBottomK"},
            /// Ranked array enumeration (array[, depth...] -> array)
            {"arrayEnumerateDenseRanked", "arrayEnumerateUniqRanked"},
            /// Array construction from a length and a value (n, value -> Array)
            {"arrayWithConstant", "range"},
            /// Array scalar reductions (array → scalar)
            {"arrayMin",
             "arrayMinIndex",
             "arrayMax",
             "arrayMaxIndex",
             "arraySum",
             "arrayProduct",
             "arrayAvg",
             "arrayUniq",
             "arrayFlattenedLength",
             "arrayAutocorrelation"},
            /// Array transform functions (array → array, no lambda)
            {"arrayReverse",
             "arrayShuffle",
             "arrayPartialShuffle",
             "arrayEnumerateDense",
             "arrayExcept",
             "arrayRemove",
             "arrayRemoveAt",
             "arrayResize",
             "emptyArrayToSingle",
             "arrayDistinct",
             "arrayCompact",
             "arrayFlatten",
             "arrayConcat",
             "arrayIntersect",
             "arrayPopFront",
             "arrayPopBack",
             "arrayPushFront",
             "arrayPushBack",
             "arrayRotateLeft",
             "arrayRotateRight",
             "arraySlice",
             "arrayZip",
             "arrayEnumerate",
             "arrayEnumerateUniq",
             "arrayCumSum",
             "arrayCumSumNonNegative",
             "arrayDifference",
             "arrayTranspose",
             "arrayJaccardIndex",
             "arrayRandomSample",
             "arrayShingles",
             "arrayPermutations",
             "arrayPartialPermutations",
             "arrayCombinations",
             "arrayShiftLeft",
             "arrayShiftRight",
             "arrayUnion",
             "arraySymmetricDifference",
             "arrayZipUnaligned"},
            /// URL hierarchy generators (url → Array(String))
            {"URLHierarchy", "URLPathHierarchy", "extractURLParameters", "extractURLParameterNames"},
            /// Unary trig functions, logarithms, exponentials and roots (number → Float64)
            {"sin",   "sinh",    "cos",     "cosh",  "tan",   "tanh",   "asin",     "asinh",   "acos",   "acosh", "atan",
             "atanh", "log",     "log2",    "log1p", "log10", "lgamma", "intExp10", "intExp2", "ln",     "exp",   "exp2",
             "exp10", "degrees", "radians", "sqrt",  "cbrt",  "erf",    "erfc",     "tgamma",  "sigmoid"},
            /// Binary math functions (number, number → Float64)
            {"atan2", "hypot", "power"},
            /// Non-cryptographic hash functions (→ UInt32/UInt64)
            noncryptoHashFunctions(),
            /// Non-cryptographic 128-bit hash functions (→ FixedString(16))
            {"sipHash128", "sipHash128Reference", "murmurHash3_128", "xxh3_128"},
            /// Cryptographic hashes (string → FixedString)
            {"MD4", "MD5", "SHA1", "SHA224", "SHA256", "SHA384", "SHA512", "SHA512_256", "BLAKE3", "RIPEMD160", "keccak256"},
            /// String-oriented non-cryptographic hashes (single String → integer)
            {"URLHash", "hiveHash", "javaHash", "javaHashUTF16LE", "kafkaMurmurHash", "icebergHash"},
            /// SimHash text fingerprints (string[, size] → UInt64)
            {"ngramSimHash",
             "ngramSimHashUTF8",
             "ngramSimHashCaseInsensitive",
             "ngramSimHashCaseInsensitiveUTF8",
             "wordShingleSimHash",
             "wordShingleSimHashUTF8",
             "wordShingleSimHashCaseInsensitive",
             "wordShingleSimHashCaseInsensitiveUTF8"},
            /// MinHash text fingerprints (string[, size, hashnum] → Tuple(UInt64, UInt64))
            {"ngramMinHash",
             "ngramMinHashUTF8",
             "ngramMinHashCaseInsensitive",
             "ngramMinHashCaseInsensitiveUTF8",
             "wordShingleMinHash",
             "wordShingleMinHashUTF8",
             "wordShingleMinHashCaseInsensitive",
             "wordShingleMinHashCaseInsensitiveUTF8"},
            /// MinHashArg text fingerprints (string[, size, hashnum] → Tuple(Array, Array))
            {"ngramMinHashArg",
             "ngramMinHashArgUTF8",
             "ngramMinHashArgCaseInsensitive",
             "ngramMinHashArgCaseInsensitiveUTF8",
             "wordShingleMinHashArg",
             "wordShingleMinHashArgUTF8",
             "wordShingleMinHashArgCaseInsensitive",
             "wordShingleMinHashArgCaseInsensitiveUTF8"},
            /// String position search (haystack, needle → UInt64)
            {"position", "positionCaseInsensitive", "positionUTF8", "positionCaseInsensitiveUTF8", "locate", "regexpPosition"},
            /// Subsequence containment checks (haystack, needle → UInt8)
            {"hasSubsequence", "hasSubsequenceUTF8", "hasSubsequenceCaseInsensitive", "hasSubsequenceCaseInsensitiveUTF8"},
            /// String character translation (str, from, to → String)
            {"translate", "translateUTF8", "regexpQuoteMeta"},
            /// URL component extractors (url → String or UInt16)
            {"domain",
             "domainWithoutWWW",
             "domainWithoutWWWRFC",
             "topLevelDomain",
             "topLevelDomainRFC",
             "protocol",
             "port",
             "path",
             "queryString",
             "queryStringAndFragment",
             "fragment",
             "firstSignificantSubdomain",
             "firstSignificantSubdomainRFC",
             "cutToFirstSignificantSubdomain",
             "cutToFirstSignificantSubdomainRFC",
             "cutToFirstSignificantSubdomainWithWWW",
             "cutToFirstSignificantSubdomainWithWWWRFC",
             "domainRFC",
             "netloc",
             "pathFull",
             "portRFC"},
            /// URL component extractors taking a custom TLD list (url, tld_list_name -> String)
            {"cutToFirstSignificantSubdomainCustom",
             "cutToFirstSignificantSubdomainCustomRFC",
             "cutToFirstSignificantSubdomainCustomWithWWW",
             "cutToFirstSignificantSubdomainCustomWithWWWRFC",
             "firstSignificantSubdomainCustom",
             "firstSignificantSubdomainCustomRFC"},
            /// URL query-parameter access (url, parameter name -> String)
            {"extractURLParameter", "cutURLParameter"},
            /// URL strip functions (url → url with component removed)
            {"cutFragment", "cutQueryString", "cutQueryStringAndFragment", "cutWWW", "removeGarbageParametersFromURL"},
            /// Concatenation with a separator (separator, values... → String)
            {"concat_ws", "concatWithSeparator", "concatWithSeparatorAssumeInjective", "concatWithSeparatorIgnoreNulls"},
            /// CSS-selector extraction from HTML (html, selector → String / Array(String))
            {"extractHTMLAll", "extractHTMLOne"},
            /// Float classification (arity mismatch intentional: ifNotFinite takes (x, alternative))
            {"isNaN", "isInfinite", "isFinite", "ifNotFinite"},
            /// Map accessors (map → array)
            {"mapKeys", "mapValues", "mapEntries"},
            /// Numeric map arithmetic (map, map → map, element-wise). `mapUpdate` and `mapConcat` take
            /// the same two-map shape but merge instead of adding.
            {"mapAdd", "mapSubtract", "mapUpdate", "mapConcat"},
            /// Map filtering by pattern or key (map, pattern/key → map)
            {"mapExtractKeyLike", "mapExtractValueLike", "mapRemove"},
            /// Two-array map builders (key array, value array[, extra] → map)
            {"mapFromArrays", "mapPopulateSeries"},
            /// Key-value text parsers (String → Map)
            {"extractKeyValuePairs", "extractKeyValuePairsWithEscaping"},
            /// Map partial sorting (shared signature: limit, map → map)
            {"mapPartialSort", "mapPartialReverseSort"},
            /// Higher-order map functions (lambda, map → map or UInt8)
            higherOrderMapFuncs(),
            /// Binary encoding (bytes → encoded String)
            {"hex", "bin", "base32Encode", "base58Encode", "base64Encode", "base64URLEncode", "encodeQuotedPrintable"},
            /// Binary decoding (encoded String → bytes)
            {"unhex",
             "unbin",
             "base32Decode",
             "tryBase32Decode",
             "base58Decode",
             "tryBase58Decode",
             "base64Decode",
             "base64URLDecode",
             "tryBase64Decode",
             "tryBase64URLDecode",
             "decodeQuotedPrintable"},
            /// Integer bitmask expansion (single number → array/list of set bits)
            {"bitPositionsToArray", "bitmaskToArray", "bitmaskToList"},
            /// Space-filling curve decoders (tuple_size, code → tuple)
            {"hilbertDecode", "mortonDecode"},
            /// Space-filling curve encoders (variadic numbers → UInt64)
            {"hilbertEncode", "mortonEncode"},
            /// Variadic encoders returning String
            {"char", "sqidEncode", "bech32Encode"},
            /// Single-String decoders returning a structured value
            {"bech32Decode", "sqidDecode"},
            /// NumericIndexedVector pointwise operations (two vectors, or vector and scalar → vector)
            {"numericIndexedVectorPointwiseAdd",
             "numericIndexedVectorPointwiseSubtract",
             "numericIndexedVectorPointwiseMultiply",
             "numericIndexedVectorPointwiseDivide",
             "numericIndexedVectorPointwiseEqual",
             "numericIndexedVectorPointwiseNotEqual",
             "numericIndexedVectorPointwiseLess",
             "numericIndexedVectorPointwiseLessEqual",
             "numericIndexedVectorPointwiseGreater",
             "numericIndexedVectorPointwiseGreaterEqual"},
            /// NumericIndexedVector single-vector accessors (vector → scalar/Map/String)
            {"numericIndexedVectorAllValueSum",
             "numericIndexedVectorCardinality",
             "numericIndexedVectorShortDebugString",
             "numericIndexedVectorToMap"},
            /// Sign/magnitude
            {"abs", "sign", "negate", "byteSwap", "sqr"},
            /// JSONExtract* family (json, path → typed value)
            {"JSONExtract",
             "JSONExtractArrayRaw",
             "JSONExtractArrayRawCaseInsensitive",
             "JSONExtractBool",
             "JSONExtractBoolCaseInsensitive",
             "JSONExtractCaseInsensitive",
             "JSONExtractFloat",
             "JSONExtractFloatCaseInsensitive",
             "JSONExtractInt",
             "JSONExtractIntCaseInsensitive",
             "JSONExtractRaw",
             "JSONExtractRawCaseInsensitive",
             "JSONExtractString",
             "JSONExtractStringCaseInsensitive",
             "JSONExtractUInt",
             "JSONExtractUIntCaseInsensitive",
             "JSONRemove"},
            /// JSON predicates / metadata (json[, path] → scalar)
            {"JSONHas", "JSONLength", "JSONType", "JSONKey", "isValidJSON", "JSONArrayLength"},
            /// JSON-typed column path/value introspection (JSON column -> Array/Map)
            {"JSONAllPaths",
             "JSONAllPathsWithTypes",
             "JSONAllValues",
             "JSONDynamicPaths",
             "JSONDynamicPathsWithTypes",
             "JSONSharedDataPaths",
             "JSONSharedDataPathsWithTypes"},
            /// Value -> JSON text (single value -> String)
            {"toJSONString", "prettyPrintJSON"},
            /// Dynamic column introspection (Dynamic -> String/UInt8)
            {"dynamicType", "isDynamicElementInSharedData"},
            /// JSON keys / keys-and-values extractors (json[, path] → Array(...) / Map(...))
            {"JSONExtractKeys",
             "JSONExtractKeysCaseInsensitive",
             "JSONExtractKeysAndValues",
             "JSONExtractKeysAndValuesCaseInsensitive",
             "JSONExtractKeysAndValuesRaw",
             "JSONExtractKeysAndValuesRawCaseInsensitive"},
            /// SQL/JSON standard functions
            {"JSON_EXISTS", "JSON_VALUE", "JSON_QUERY"},
            /// simpleJSON* family (json, path → typed value, no schema)
            {"simpleJSONHas",
             "simpleJSONExtractBool",
             "simpleJSONExtractFloat",
             "simpleJSONExtractInt",
             "simpleJSONExtractRaw",
             "simpleJSONExtractString",
             "simpleJSONExtractUInt"},
            /// String substring extraction (str, offset[, length] → String)
            {"substring", "substringUTF8", "mid", "substr", "bitSlice"},
            /// String replacement (str, pattern, replacement → String); overlay* replace by position
            /// instead of by pattern but share the three-argument shape
            {"replaceAll", "replaceOne", "replaceRegexpAll", "replaceRegexpOne", "overlay", "overlayUTF8"},
            /// Format-string interpolation (format/pattern, args... → String)
            {"format", "printf"},
            /// String splitting / tokenizing (str[, sep or tokenizer] → Array(String)). `tokenizeQuery`
            /// lexes SQL and returns Array(Tuple(...)) instead; it is here because this is the only way
            /// the fuzzer ever calls it, and the group already swaps across mismatched arities anyway.
            {"splitByChar",
             "splitByString",
             "splitByRegexp",
             "splitByWhitespace",
             "splitByNonAlpha",
             "alphaTokens",
             "tokenizeQuery",
             "tokens",
             "tokensForLikePattern"},
            /// Two-argument String→Array extractors (str, pattern/separator)
            {"extractAllGroupsVertical", "extractAllGroupsHorizontal", "extractGroups", "reverseBySeparator"},
            /// Substring occurrence count (haystack, needle → UInt64); swapping `countMatches`
            /// in exercises regex compilation of needles that were meant as plain substrings.
            {"countMatches",
             "countMatchesCaseInsensitive",
             "countSubstrings",
             "countSubstringsCaseInsensitive",
             "countSubstringsCaseInsensitiveUTF8"},
            /// Multi-pattern search / match (haystack, [needles or patterns] → UInt8/UInt64/Array).
            /// multiMatch* treat the array as regexps and multiSearch* as plain substrings, so swapping
            /// between them exercises regex compilation of literals and vice versa.
            {"multiSearchAny",
             "multiSearchAnyUTF8",
             "multiSearchAnyCaseInsensitive",
             "multiSearchAnyCaseInsensitiveUTF8",
             "multiSearchFirstIndex",
             "multiSearchFirstIndexUTF8",
             "multiSearchFirstIndexCaseInsensitive",
             "multiSearchFirstIndexCaseInsensitiveUTF8",
             "multiSearchFirstPosition",
             "multiSearchFirstPositionUTF8",
             "multiSearchFirstPositionCaseInsensitive",
             "multiSearchFirstPositionCaseInsensitiveUTF8",
             "multiSearchAllPositions",
             "multiSearchAllPositionsUTF8",
             "multiSearchAllPositionsCaseInsensitive",
             "multiSearchAllPositionsCaseInsensitiveUTF8",
             "multiMatchAny",
             "multiMatchAnyIndex",
             "multiMatchAllIndices",
             "highlight"},
            /// Fuzzy multi-pattern match (haystack, edit distance, [patterns] → UInt8/UInt64/Array)
            {"multiFuzzyMatchAny", "multiFuzzyMatchAnyIndex", "multiFuzzyMatchAllIndices"},
            /// Integer GCD / LCM
            {"gcd", "lcm"},
            /// Time-series group/id single-argument accessors (group or id → Map/Array/String).
            /// `timeSeriesTagsGroupToTags` and `timeSeriesIdToTagsGroup` are aliases of two of these.
            {"timeSeriesGroupToTags",
             "timeSeriesGroupToSamplingKey",
             "timeSeriesIdToGroup",
             "timeSeriesIdToTags",
             "timeSeriesExtractTag",
             "timeSeriesTagsToGroup",
             "timeSeriesTagsGroupToTags",
             "timeSeriesIdToTagsGroup"},
            /// Time-series tag removal (group, tag(s) → group)
            {"timeSeriesRemoveTag", "timeSeriesRemoveTags", "timeSeriesRemoveAllTagsExcept"},
            /// Time-series tag copying (dest_group, src_group, tag(s) → group)
            {"timeSeriesCopyTag", "timeSeriesCopyTags"},
            /// Time-series grid aggregates: all take the same four parameters (start_timestamp,
            /// end_timestamp, step, window) and the same samples arguments, so only the name differs.
            /// `timeSeriesPredictLinearToGrid` is deliberately absent: it takes a fifth parameter.
            {"timeSeriesAvgToGrid",
             "timeSeriesChangesToGrid",
             "timeSeriesCountToGrid",
             "timeSeriesDeltaToGrid",
             "timeSeriesFirstToGrid",
             "timeSeriesLinearRegressionToGrid",
             "timeSeriesMadToGrid",
             "timeSeriesPresentToGrid",
             "timeSeriesStddevToGrid",
             "timeSeriesStdvarToGrid",
             "timeSeriesTimestampOfFirstToGrid",
             "timeSeriesTimestampOfLastToGrid",
             "timeSeriesDerivToGrid",
             "timeSeriesIncreaseToGrid",
             "timeSeriesInstantDeltaToGrid",
             "timeSeriesInstantRateToGrid",
             "timeSeriesLastSampleToGrid",
             "timeSeriesLastToGrid",
             "timeSeriesMaxToGrid",
             "timeSeriesMinToGrid",
             "timeSeriesRateToGrid",
             "timeSeriesResampleToGridWithStaleness",
             "timeSeriesResetsToGrid",
             "timeSeriesSumToGrid",
             "timeSeriesTimestampOfMaxToGrid",
             "timeSeriesTimestampOfMinToGrid"},
            /// Time-series top-k masks over a grid ((k)(key, values) → Array masks)
            {"timeSeriesTopKMasks", "timeSeriesBottomKMasks", "timeSeriesLimitKMasks"},
            /// Time-series aggregates over sample pairs (timestamp, value → samples)
            {"timeSeriesGroupArray", "timeSeriesLastTwoSamples"},
            /// Aggregates over geometries (geometry[, correct_geometry] → Polygon/MultiPolygon)
            {"groupConvexHull", "groupPolygonIntersection", "groupPolygonUnion"},
            /// Event-pattern aggregates ((pattern)(timestamp, cond1, ...))
            {"sequenceCount", "sequenceMatch", "sequenceMatchEvents"},
            /// Series analysis over a numeric array (array[, extra params] → Array/number)
            {"seriesDecomposeSTL", "seriesOutliersDetectTukey", "seriesPeriodDetectFFT"},
            /// Tumbling time windows (time_attr, interval[, timezone] → Tuple/DateTime)
            {"tumble", "tumbleStart", "tumbleEnd"},
            /// Hopping time windows (time_attr, hop_interval, window_interval[, timezone] → Tuple/DateTime)
            {"hop", "hopStart", "hopEnd"},
            /// Bitwise unary (integer → integer)
            {"bitNot", "bitCount"},
            /// Bitmap binary operations (Bitmap, Bitmap → Bitmap)
            {"bitmapAnd", "bitmapOr", "bitmapXor", "bitmapAndnot"},
            /// Bitmap ↔ Array conversion (single-arg)
            {"bitmapBuild", "bitmapToArray"},
            /// IP address type casts (String → IPv4/IPv6)
            {"toIPv4", "toIPv4OrNull", "toIPv4OrZero", "toIPv4OrDefault"},
            {"toIPv6", "toIPv6OrNull", "toIPv6OrZero", "toIPv6OrDefault"},
            /// IP value → text conversions (single IP/numeric argument → String)
            {"IPv4NumToString", "IPv4NumToStringClassC", "IPv6NumToString", "IPv4ToIPv6"},
            /// Text → IP numeric conversions (single String argument; bare, OrNull and OrDefault variants)
            {"IPv4StringToNum",
             "IPv4StringToNumOrNull",
             "IPv4StringToNumOrDefault",
             "IPv6StringToNum",
             "IPv6StringToNumOrNull",
             "IPv6StringToNumOrDefault"},
            /// Best-effort datetime parsers (string → DateTime/DateTime64; all accept 1 arg)
            {"parseDateTimeBestEffort",
             "parseDateTimeBestEffortOrNull",
             "parseDateTimeBestEffortOrZero",
             "parseDateTimeBestEffortUS",
             "parseDateTimeBestEffortUSOrNull",
             "parseDateTimeBestEffortUSOrZero",
             "parseDateTime32BestEffort",
             "parseDateTime32BestEffortOrNull",
             "parseDateTime32BestEffortOrZero",
             "parseDateTime64BestEffort",
             "parseDateTime64BestEffortUS",
             "parseDateTime64BestEffortOrNull",
             "parseDateTime64BestEffortOrZero",
             "parseDateTime64BestEffortUSOrNull",
             "parseDateTime64BestEffortUSOrZero"},
            /// Logical binary operators (same variadic Boolean signature)
            {"and", "or", "xor"},
            /// Conditional branching (if: 3 args; multiIf: 2n+1 args; caseWithExpression: subject + 2n+1 args — errors on mismatch are fine)
            {"if", "multiIf", "caseWithExpression"},
            /// Array higher-order functions ([lambda,] array → array or scalar)
            higherOrderArrayFuncs(),
            /// arrayPackBits/Groups with a positional width arg (lambda, int, array...) — PR #123478
            arrayPackBitsWidthFuncs(),
            windowRankingFuncs(),
            windowLagLeadFuncs(),
            /// Array search / index (array, value → UInt64)
            {"indexOf", "array_position", "countEqual", "indexOfAssumeSorted"},
            /// The n-th point of a line or the n-th inner ring of a polygon (geometry, n → geometry)
            {"pointN", "interiorRingN"},
            /// A setting by name (name → value)
            {"getSetting", "current_setting"},
            /// Human-readable formatting (number → String)
            {"formatReadableSize", "formatReadableQuantity", "formatReadableTimeDelta", "formatReadableDecimalSize"},
            /// Bitmap scalar reductions (Bitmap → UInt64)
            {"bitmapCardinality", "bitmapMin", "bitmapMax"},
            /// Bitmap membership tests (Bitmap, Bitmap → UInt8)
            {"bitmapContains", "bitmapHasAny", "bitmapHasAll"},
            /// UUID type casts (String → UUID, with error-handling variants)
            {"toUUID", "toUUIDOrDefault", "toUUIDOrNull", "toUUIDOrZero"},
            /// String/type conversion (arity mismatch for toFixedString is intentional)
            {"toString", "toFixedString", "toStringCutToZero"},
            /// Type name introspection (any → String)
            {"toTypeName", "toColumnTypeName"},
            /// URL percent-encoding (String → String)
            {"encodeURLComponent", "encodeURLFormComponent", "decodeURLComponent", "decodeURLFormComponent"},
            /// XML encoding (String → String)
            {"encodeXMLComponent", "decodeXMLComponent"},
            /// Text classification (arity mismatch is intentional: naiveBayesClassifier takes (model, text), the rest take (text))
            {"naiveBayesClassifier",
             "naiveBayesClassifierWithProb",
             "naiveBayesClassifierWithAllProbs",
             "detectLanguage",
             "detectLanguageMixed"},
            /// Word-level NLP (language/extension + word)
            {"stem", "lemmatize"},
            /// AI functions over (text, const String arg, [params]): instruction / condition / language / model
            {"aiEmbed", "aiExtract", "aiFilter", "aiTranslate"},
            /// AI functions over (text, const Array(String) categories, [params])
            {"aiClassify", "aiRedact"},
            /// AI functions with their own arity (prompt alone, and a text pair): the mismatch is
            /// intentional, it fuzzes the hand-written variadic validation these functions all use
            {"aiGenerate", "aiSimilarity"},
            /// Geo distance functions (lon1, lat1, lon2, lat2 → Float64)
            {"greatCircleDistance", "geoDistance", "greatCircleAngle"},
            /// Geo coordinate projections (longitude, latitude[, zone/precision] → Tuple/String)
            {"geoToUTM", "geoToMGRS"},
            /// Consistent hash functions (value, num_buckets → Int32)
            {"jumpConsistentHash", "kostikConsistentHash"},
            /// Keyed SipHash functions (key_tuple, value... → hash)
            {"sipHash64Keyed", "sipHash128Keyed", "sipHash128ReferenceKeyed"},
            /// Bitmap binary cardinality (Bitmap, Bitmap → UInt64)
            {"bitmapAndCardinality", "bitmapOrCardinality", "bitmapXorCardinality", "bitmapAndnotCardinality"},
            /// Bitmap three-argument transforms (Bitmap, arg, arg → Bitmap)
            {"bitmapSubsetInRange", "bitmapSubsetLimit", "subBitmap", "bitmapTransform"},
            /// Tuple element-wise arithmetic (Tuple, Tuple → Tuple)
            {"tupleDivide", "tupleIntDiv", "tupleIntDivOrZero", "tupleMinus", "tupleModulo", "tupleMultiply", "tuplePlus", "tupleConcat"},
            /// Tuple-scalar arithmetic (Tuple, Number → Tuple)
            {"tupleMultiplyByNumber",
             "tupleDivideByNumber",
             "tupleModuloByNumber",
             "tupleIntDivByNumber",
             "tupleIntDivOrZeroByNumber",
             "tuplePositiveModuloByNumber"},
            /// Tuple pair reductions (Tuple, Tuple → number)
            {"dotProduct", "tupleHammingDistance"},
            /// Single-tuple transforms (Tuple → Tuple/Array). `untuple` expands into several columns,
            /// so swapping it in also exercises rejection outside a top-level SELECT expression.
            {"tupleNegate", "flattenTuple", "tupleNames", "tupleToNameValuePairs", "untuple"},
            /// Snowflake ID → date-time (UInt64 → DateTime/DateTime64)
            {"snowflakeIDToDateTime", "snowflakeIDToDateTime64", "UUIDv7ToDateTime"},
            /// Date-time → Snowflake ID / UUIDv7 (DateTime/DateTime64 → UInt64/UUID)
            {"dateTimeToSnowflakeID", "dateTime64ToSnowflakeID", "dateTimeToUUIDv7"},
            /// UUID binary/text conversion (UUID or String[, variant] → String/FixedString)
            {"UUIDStringToNum", "UUIDNumToString", "UUIDToNum"},
            /// Random ID generators (optional dummy expression → UUID/UInt64)
            {"generateUUIDv4", "generateUUIDv7", "generateSnowflakeID"},
            /// IP CIDR range functions (IP, UInt8 → Tuple)
            {"IPv4CIDRToRange", "IPv6CIDRToRange"},
            /// IP string predicates (→ UInt8); arity mismatch is intentional:
            /// isIPAddressInRange takes (address, prefix), the rest take (address)
            {"isIPv4String", "isIPv6String", "isIPAddressInRange"},
            /// Geobase region lookups (region id[, geobase or language] -> id/name/number/Array);
            /// regionIn is included despite taking (lhs, rhs) - it shares the two-argument shape
            {"regionToName",
             "regionToCity",
             "regionToArea",
             "regionToDistrict",
             "regionToCountry",
             "regionToContinent",
             "regionToTopContinent",
             "regionToPopulation",
             "regionHierarchy",
             "regionIn"},
            /// Optimizer barriers (any → same value): change what the planner may fold,
            /// eliminate or use for index analysis without changing the result shape
            {"identity", "indexHint", "materialize"},
            /// Encryption functions (mode, data, key[, iv]); `encrypt` → `decrypt` feeds
            /// plaintext into ciphertext validation, `tryDecrypt` adds the nullable path
            {"aes_decrypt_mysql", "aes_encrypt_mysql", "decrypt", "encrypt", "tryDecrypt"},
            /// IP address encryption (ip, key → IP or String); the prefix variants keep the address family
            {"ipcryptEncrypt", "ipcryptDecrypt", "ipcryptPrefixEncrypt", "ipcryptPrefixDecrypt"},
            /// String distance / similarity metrics (String, String → number)
            {"byteHammingDistance",
             "damerauLevenshteinDistance",
             "editDistance",
             "editDistanceUTF8",
             "editDistanceRatio",
             "editDistanceRatioUTF8",
             "jaroSimilarity",
             "jaroWinklerSimilarity",
             "stringJaccardIndex",
             "stringJaccardIndexUTF8",
             "stringSimilarityRatio",
             "stringSimilarityRatioUTF8"},
            /// N-gram distance / search (haystack, needle → Float32)
            {"ngramDistance",
             "ngramDistanceCaseInsensitive",
             "ngramDistanceCaseInsensitiveUTF8",
             "ngramDistanceUTF8",
             "ngramSearch",
             "ngramSearchCaseInsensitive",
             "ngramSearchCaseInsensitiveUTF8",
             "ngramSearchUTF8"},
            /// Punycode / IDNA conversions (String → String); encode ↔ decode swaps hit
            /// malformed-input error paths, `try*` variants the null paths
            {"idnaDecode", "idnaEncode", "punycodeDecode", "punycodeEncode", "tryIdnaEncode", "tryPunycodeDecode"},
            /// Readable size / duration parsers (String → number; bare, OrNull and OrZero variants)
            {"parseReadableSize", "parseReadableSizeOrNull", "parseReadableSizeOrZero", "parseTimeDelta"},
            /// Polygon scalar predicates and measures (polygon(s) → number/UInt8),
            /// Cartesian ↔ Spherical pairs. The unprefixed `area`/`perimeter` functions are the
            /// generic-geometry equivalents of the `polygonArea`/`polygonPerimeter` ones.
            {"areaCartesian",
             "areaSpherical",
             "perimeterCartesian",
             "perimeterSpherical",
             "lengthCartesian",
             "lengthSpherical",
             "lengthSpheroid",
             "wkt",
             "exteriorRing",
             "polygonConvexHullCartesian",
             "polygonAreaCartesian",
             "polygonAreaSpherical",
             "polygonPerimeterCartesian",
             "polygonPerimeterSpherical",
             "polygonsDistanceCartesian",
             "polygonsDistanceSpherical",
             "polygonsEqualsCartesian",
             "polygonsIntersectCartesian",
             "polygonsIntersectSpherical",
             "polygonsWithinCartesian",
             "polygonsWithinSpherical"},
            /// WKT/WKB geometry parsers (single String → geometry)
            {"readWKTPoint",
             "readWKTRing",
             "readWKTLineString",
             "readWKTMultiLineString",
             "readWKTPolygon",
             "readWKTMultiPolygon",
             "readWKTMultiPoint",
             "readWKTGeometryCollection",
             "readWKBPoint",
             "readWKBLineString",
             "readWKBMultiLineString",
             "readWKBPolygon",
             "readWKBMultiPolygon",
             "readWKBMultiPoint",
             "readWKBGeometryCollection"},
            /// Polygon set operations (polygon, polygon → polygon), Cartesian ↔ Spherical pairs
            {"polygonsIntersectionCartesian",
             "polygonsIntersectionSpherical",
             "polygonsSymDifferenceCartesian",
             "polygonsSymDifferenceSpherical",
             "polygonsUnionCartesian",
             "polygonsUnionSpherical"},
            /// H3 per-resolution metrics (resolution UInt8 → number)
            {"h3EdgeAngle", "h3EdgeLengthKm", "h3EdgeLengthM", "h3HexAreaKm2", "h3HexAreaM2", "h3NumHexagons"},
            /// H3 per-cell metrics and predicates (h3 index UInt64 → number/String)
            {"h3CellAreaM2",
             "h3CellAreaRads2",
             "h3GetResolution",
             "h3IsValid",
             "h3IsPentagon",
             "h3IsResClassIII",
             "h3GetBaseCell",
             "h3ToString",
             "h3ExactEdgeLengthKm",
             "h3ExactEdgeLengthM",
             "h3ExactEdgeLengthRads",
             "h3UnidirectionalEdgeIsValid",
             "h3GetOriginIndexFromUnidirectionalEdge",
             "h3GetDestinationIndexFromUnidirectionalEdge"},
            /// H3 single-cell composite accessors (h3 index UInt64 → Array/Tuple)
            {"h3ToGeo",
             "h3ToGeoBoundary",
             "h3GetFaces",
             "h3GetIndexesFromUnidirectionalEdge",
             "h3GetUnidirectionalEdgesFromHexagon",
             "h3GetUnidirectionalEdgeBoundary"},
            /// H3 hierarchy and ring traversal (h3 index, resolution or k → index/Array)
            {"h3ToParent", "h3ToCenterChild", "h3ToChildren", "h3kRing", "h3HexRing"},
            /// Cell-pair relations (two cell indexes → number/Array)
            {"h3IndexesAreNeighbors", "h3Distance", "h3Line", "h3GetUnidirectionalEdge", "s2CellsIntersect"},
            /// H3 point distances (lat1, lon1, lat2, lon2 → Float64)
            {"h3PointDistKm", "h3PointDistM", "h3PointDistRads"},
            /// H3 polygon-to-cells (geometry, resolution[, flags] → Array)
            {"h3PolygonToCells", "h3PolygonToCellsWithContainment"},
            /// Coordinate encoders (longitude/latitude plus optional resolution/precision → index/String)
            {"geoToH3", "geohashEncode", "geoToS2"},
            /// Single-String geo decoders (String → Tuple/index)
            {"geohashDecode", "stringToH3"},
            /// S2 single-cell accessors (s2 index → Tuple/Array)
            {"s2ToGeo", "s2GetNeighbors"},
            /// S2 cap/rect predicates and extension (three index/degree arguments → UInt8/Tuple)
            {"s2CapContains", "s2RectAdd", "s2RectContains"},
            /// S2 cap/rect combinations (two index/radius pairs → Tuple)
            {"s2CapUnion", "s2RectIntersection", "s2RectUnion"},
            /// Session introspection constants (no arguments → String)
            {"currentDatabase", "currentUser", "hostName", "serverUUID"},
            /// Session profile / role introspection (no arguments → Array(String))
            {"currentProfiles", "currentRoles", "defaultProfiles", "defaultRoles", "enabledProfiles", "enabledRoles"},
            /// Block introspection (no arguments → number); breaks assumptions about
            /// block boundaries, sparse blocks and virtual columns
            {"blockNumber", "blockSize", "rowNumberInAllBlocks", "rowNumberInBlock"},
            /// Dictionary attribute accessors (dict, attr, key → value); the typed variants
            /// additionally validate the attribute type, `dictGetAll` requires a regexp tree layout
            {"dictGet",
             "dictGetAll",
             "dictGetDate",
             "dictGetDateTime",
             "dictGetFloat32",
             "dictGetFloat64",
             "dictGetIPv4",
             "dictGetIPv6",
             "dictGetInt16",
             "dictGetInt32",
             "dictGetInt64",
             "dictGetInt8",
             "dictGetOrNull",
             "dictGetString",
             "dictGetUInt16",
             "dictGetUInt32",
             "dictGetUInt64",
             "dictGetUInt8",
             "dictGetUUID"},
            /// Same accessors with an explicit fallback (dict, attr, key, default → value)
            {"dictGetDateOrDefault",
             "dictGetDateTimeOrDefault",
             "dictGetFloat32OrDefault",
             "dictGetFloat64OrDefault",
             "dictGetIPv4OrDefault",
             "dictGetIPv6OrDefault",
             "dictGetInt16OrDefault",
             "dictGetInt32OrDefault",
             "dictGetInt64OrDefault",
             "dictGetInt8OrDefault",
             "dictGetOrDefault",
             "dictGetStringOrDefault",
             "dictGetUInt16OrDefault",
             "dictGetUInt32OrDefault",
             "dictGetUInt64OrDefault",
             "dictGetUInt8OrDefault",
             "dictGetUUIDOrDefault"},
            /// Dictionary key probes and hierarchy walks (dict, key[, level/ancestor key]);
            /// the hierarchy functions additionally require a hierarchical layout
            {"dictGetChildren", "dictGetDescendants", "dictGetHierarchy", "dictGetRoot", "dictHas", "dictIsIn"},
            /// Geometry intersection: Cartesian vs Spherical point model, identical (geom1, geom2) signature
            {"geometryIntersectCartesian", "geometryIntersectSpherical"},
            /// Empty array constructors (no arguments); every swap changes only the element type
            {"emptyArrayDate",
             "emptyArrayDateTime",
             "emptyArrayFloat32",
             "emptyArrayFloat64",
             "emptyArrayInt16",
             "emptyArrayInt32",
             "emptyArrayInt64",
             "emptyArrayInt8",
             "emptyArrayString",
             "emptyArrayUInt16",
             "emptyArrayUInt32",
             "emptyArrayUInt64",
             "emptyArrayUInt8"},
            /// Parser and formatter over a query string (query → text/JSON). The seeded ones
            /// (fuzzQuery, obfuscateQueryWithSeed) are left out: they take two arguments and are random
            {"formatQuery",
             "formatQueryOrNull",
             "formatQuerySingleLine",
             "formatQuerySingleLineOrNull",
             "highlightQuery",
             "normalizeQuery",
             "normalizeQueryKeepNames",
             "obfuscateQuery",
             "parseQueryToJSON"},
            /// Literal-insensitive hashes of a query string (query → UInt64)
            {"normalizedQueryHash", "normalizedQueryHashKeepNames", "normalizedQueryHashUnordered"},
            /// Iceberg partition transforms over a date/time (date → integer)
            {"icebergDay", "icebergHour", "icebergMonth", "icebergYear"},
            /// Iceberg partition transforms taking a width (value, n → bucket/truncated value)
            {"icebergBucket", "icebergTruncate"},
            /// Packed-decimal date/time constructors (integer → Date/DateTime)
            {"YYYYMMDDToDate", "YYYYMMDDToDate32", "YYYYMMDDhhmmssToDateTime", "YYYYMMDDhhmmssToDateTime64"},
            /// Colour space conversions (tuple of three components → tuple of three components)
            {"colorOKLABToSRGB", "colorOKLCHToSRGB", "colorSRGBToOKLAB", "colorSRGBToOKLCH"},
            /// Primality tests: exact vs Miller-Rabin
            {"isPrime", "isProbablePrime"},
            /// Substring up to the nth delimiter (s, delimiter, count); distinct from the `substring`
            /// group above, whose second argument is an offset rather than a delimiter
            {"substringIndex", "substringIndexUTF8"},
            /// Byte-distribution measures over a string (String → number)
            {"stringBytesEntropy", "stringBytesUniq"},
            /// Area under the ROC or precision-recall curve (scores, labels)
            {"arrayAUC", "arrayAUCPR", "arrayPRAUC", "arrayROCAUC"}};
    return swapFuncs;
}

/// Drop `IN PARTITION` of a DELETE / UPDATE (both carriers), widening the mutation to the whole table, or turn
/// `IN PARTITION p` into the list `p, p` and a list back into its first partition (a one-element list parses as `partition`).
/// `IAST::set` / `IAST::reset` handle both the `ASTPtr` fields of the lightweight queries and the raw ones of `ASTAlterCommand`.
template <typename Query>
static void fuzzInPartition(Query & query, pcg64 & rand)
{
    if ((query.partition || query.partitions) && rand() % 20 == 0)
    {
        query.reset(query.partition);
        query.reset(query.partitions);
    }
    else if (query.partition && !query.partitions && rand() % 20 == 0)
    {
        auto list = make_intrusive<ASTExpressionList>();
        list->children = {ASTPtr(query.partition), query.partition->clone()};
        query.reset(query.partition);
        query.set(query.partitions, list);
    }
    else if (query.partitions && !query.partitions->children.empty() && rand() % 20 == 0)
    {
        ASTPtr first = query.partitions->children.front();
        query.reset(query.partitions);
        query.set(query.partition, first);
    }
}

static ASTPtr makeAssignment(const String & column, ASTPtr expr)
{
    auto assignment = make_intrusive<ASTAssignment>();
    assignment->column_name = column;
    assignment->children.push_back(std::move(expr));
    return assignment;
}

/// Rewrite a lightweight `DELETE FROM` / `UPDATE` into the equivalent `ALTER TABLE` mutation,
/// feeding the same payload through the other pipeline; the trailing query `SETTINGS` clause is
/// carried over (both forms share the ASTQueryWithOutput path) so e.g. `mutations_sync` is kept.
static MutableASTPtr lightweightToAlterMutation(
    const ASTQueryWithTableAndOutput & source,
    const String & cluster,
    ASTAlterCommand::Type type,
    const ASTPtr & predicate,
    const ASTPtr & partition,
    const ASTPtr & partitions,
    const ASTPtr & assignments)
{
    auto command = make_intrusive<ASTAlterCommand>();
    command->type = type;
    const auto fill_member = [&](const IAST *& member, const ASTPtr & source_member)
    {
        if (source_member)
            command->set(member, source_member->clone());
    };
    fill_member(command->predicate, predicate);
    fill_member(command->partition, partition);
    fill_member(command->partitions, partitions);
    fill_member(command->update_assignments, assignments);

    auto command_list = make_intrusive<ASTExpressionList>();
    command_list->children.push_back(command);

    auto alter = make_intrusive<ASTAlterQuery>();
    alter->alter_object = ASTAlterQuery::AlterObjectType::TABLE;
    alter->set(alter->command_list, command_list);
    if (source.table)
        alter->setTable(source.getTable());
    if (source.database)
        alter->setDatabase(source.getDatabase());
    alter->uuid = source.uuid;
    alter->cluster = cluster;
    if (source.settings_ast)
        alter->set(alter->settings_ast, source.settings_ast->clone());
    return alter;
}

/// The reverse rewrite: a single-command `ALTER TABLE ... DELETE / UPDATE` becomes the
/// lightweight form. Multi-command ALTERs have no lightweight equivalent and are left alone.
/// Returns nullptr when the ALTER does not have the convertible shape.
static ASTPtr alterMutationToLightweight(const ASTAlterQuery & alter)
{
    if (alter.alter_object != ASTAlterQuery::AlterObjectType::TABLE || !alter.table || !alter.command_list
        || alter.command_list->children.size() != 1)
        return nullptr;

    const auto * command = typeid_cast<const ASTAlterCommand *>(alter.command_list->children.front().get());
    if (!command || !command->predicate)
        return nullptr;

    const auto fill_member = [](auto & query, const IAST * member, ASTPtr & target)
    {
        if (member)
            query->set(target, member->clone());
    };

    const auto fill_table = [&](auto & query)
    {
        query->setTable(alter.getTable());
        if (alter.database)
            query->setDatabase(alter.getDatabase());
        query->uuid = alter.uuid;
        query->cluster = alter.cluster;
    };

    if (command->type == ASTAlterCommand::DELETE)
    {
        auto query = make_intrusive<ASTDeleteQuery>();
        fill_member(query, command->partition, query->partition);
        fill_member(query, command->partitions, query->partitions);
        fill_member(query, command->predicate, query->predicate);
        fill_table(query);
        fill_member(query, alter.settings_ast.get(), query->settings_ast);
        return query;
    }

    if (command->type == ASTAlterCommand::UPDATE && command->update_assignments)
    {
        auto query = make_intrusive<ASTUpdateQuery>();
        fill_member(query, command->partition, query->partition);
        fill_member(query, command->partitions, query->partitions);
        fill_member(query, command->predicate, query->predicate);
        fill_member(query, command->update_assignments, query->assignments);
        fill_table(query);
        fill_member(query, alter.settings_ast.get(), query->settings_ast);
        return query;
    }

    return nullptr;
}

/// Remove, add, duplicate (a repeated column is rejected) or shuffle the `SET` assignments of an UPDATE
void QueryFuzzer::fuzzAssignments(ASTs & assignments)
{
    if (assignments.size() > 1 && fuzz_rand() % 50 == 0)
        assignments.erase(assignments.begin() + fuzz_rand() % assignments.size());
    if (fuzz_rand() % 50 == 0)
        if (const auto * col = getRandomColumnIdentifier())
            assignments.push_back(makeAssignment(col->name(), getRandomColumnLike()));
    if (!assignments.empty() && fuzz_rand() % 50 == 0)
    {
        auto copy = assignments[fuzz_rand() % assignments.size()]->clone();
        assignments.insert(assignments.begin() + fuzz_rand() % (assignments.size() + 1), std::move(copy));
    }
    if (assignments.size() > 1 && fuzz_rand() % 50 == 0)
        std::shuffle(assignments.begin(), assignments.end(), fuzz_rand);
}

/// Turn an UPDATE mutation into a DELETE with the same predicate and partitions, or a DELETE into a self-assigning UPDATE
void QueryFuzzer::swapDeleteUpdate(ASTAlterCommand & command)
{
    if (command.type == ASTAlterCommand::UPDATE)
    {
        command.reset(command.update_assignments);
        command.type = ASTAlterCommand::DELETE;
    }
    else if (const auto * col = getRandomColumnIdentifier())
    {
        auto list = make_intrusive<ASTExpressionList>();
        list->children.push_back(makeAssignment(col->name(), col->clone()));
        command.set(command.update_assignments, list);
        command.type = ASTAlterCommand::UPDATE;
    }
}

/// A lightweight mutation rewritten into `ALTER`: sometimes swap DELETE ↔ UPDATE, then half of the time go back to the lightweight form
ASTPtr QueryFuzzer::fuzzMutationForm(MutableASTPtr alter)
{
    if (fuzz_rand() % 3 != 0)
        return alter;
    auto & query = alter->as<ASTAlterQuery &>();
    swapDeleteUpdate(query.mutableChild(query.command_list).mutableChild(0).as<ASTAlterCommand &>());
    if (fuzz_rand() % 2 == 0)
        if (auto lightweight = alterMutationToLightweight(query))
            return lightweight;
    return alter;
}

/// Access-entity queries accept IF EXISTS only on ALTER and IF NOT EXISTS / OR REPLACE only on
/// CREATE; clear whatever does not parse for the current verb (keeping the latter two exclusive).
static void normalizeAccessEntityMode(bool alter, bool & if_exists, bool & if_not_exists, bool & or_replace)
{
    if (alter)
    {
        if_not_exists = false;
        or_replace = false;
    }
    else
    {
        if_exists = false;
        if (if_not_exists)
            or_replace = false;
    }
}

void QueryFuzzer::fuzz(ASTPtr & ast)
{
    if (!ast)
        return;

    checkIterationLimit();

    // Check for exceeding max depth.
    ScopedIncrement depth_increment(current_ast_depth);
    if (current_ast_depth > 500)
    {
        // The AST is too deep (see the comment for current_ast_depth). Throw
        // an exception to fail fast and not use this query as an etalon, or we'll
        // end up in a very slow and useless loop. It also makes sense to set it
        // lower than the default max parse depth on the server (1000), so that
        // we don't get the useless error about parse depth from the server either.
        throw Exception(ErrorCodes::TOO_DEEP_RECURSION, "AST depth exceeded while fuzzing ({})", current_ast_depth);
    }

    // Check for loops. The node is kept alive by the map until the end of this fuzzMain call, so
    // that an address freed in the meantime cannot be reused and mistaken for a loop.
    auto [_, inserted] = debug_visited_nodes.emplace(ast.get(), ast);
    if (!inserted)
    {
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
        fmt::print(
            stderr,
            "The AST node '{}' was already visited before."
            " Depth {}, {} visited nodes, current top AST:\n{}\n",
            ast->getID(),
            current_ast_depth,
            debug_visited_nodes.size(),
            (*debug_top_ast)->dumpTree());
#pragma clang diagnostic pop
        std::abort();
    }

    // The fuzzing.
    if (auto * with_union = typeid_cast<ASTSelectWithUnionQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 20 == 0)
        {
            /// The formatter reads `list_of_modes`, and `union_mode` only for a normalized query
            const auto mode = static_cast<SelectUnionMode>(fuzz_rand() % (static_cast<int>(SelectUnionMode::INTERSECT_DISTINCT) + 1));
            if (!with_union->is_normalized && !with_union->list_of_modes.empty())
                with_union->list_of_modes[fuzz_rand() % with_union->list_of_modes.size()] = mode;
            else
                with_union->union_mode = mode;
        }
        auto & union_members = with_union->list_of_selects->assumeMutableRef().children;
        if (union_members.size() > 1 && fuzz_rand() % 100 == 0)
        {
            /// Drop a random member from the UNION; rebuild modes to keep sizes in sync.
            /// After normalization, list_of_modes may be stale (wrong size), so we
            /// rebuild it entirely from union_mode rather than trying to erase one entry.
            union_members.erase(union_members.begin() + fuzz_rand() % union_members.size());
            with_union->list_of_modes.assign(union_members.empty() ? 0 : union_members.size() - 1, with_union->union_mode);
            with_union->is_normalized = false;
        }
        else if (!union_members.empty() && fuzz_rand() % 100 == 0)
        {
            /// Duplicate a random member; rebuild modes to keep sizes in sync.
            union_members.push_back(union_members[fuzz_rand() % union_members.size()]->clone());
            with_union->list_of_modes.assign(union_members.size() - 1, with_union->union_mode);
        }
        else if (union_members.size() > 1 && fuzz_rand() % 100 == 0)
        {
            /// Reorder the branches, leaving `list_of_modes` alone so each branch pairs with a
            /// different mode. The sizes don't change, so the two stay in sync on their own.
            std::shuffle(union_members.begin(), union_members.end(), fuzz_rand);
        }

        fuzz(with_union->list_of_selects);

        /// Duplicate ASTPtr siblings in a UNION are invalid fuzzer output. If such sharing
        /// reaches the analyzer, the resulting QueryTree can also contain shared nodes;
        /// when the planner then registers column identifiers in the shared GlobalPlannerContext,
        /// the second branch throws a LOGICAL_ERROR ("Column identifier is already registered").
        /// Normalize any duplicate siblings by cloning them.
        {
            std::unordered_set<const IAST *> seen;
            for (auto & member : union_members)
                if (!seen.insert(member.get()).second)
                    member = member->clone();
        }

        /// Fuzzing SELECT query to EXPLAIN query randomly.
        /// And we only fuzz the root query into an EXPLAIN query, not fuzzing subquery.
        /// In oracle mode, never convert to EXPLAIN — it makes the query untestable.
        if (!oracle_mode && fuzz_rand() % 20 == 0 && current_ast_depth <= 1)
        {
            auto explain = make_intrusive<ASTExplainQuery>(fuzzExplainKind());

            auto settings_ast = make_intrusive<ASTSetQuery>();
            settings_ast->is_standalone = false;
            fuzzExplainSettings(*settings_ast, explain->getKind());
            explain->setSettings(settings_ast);

            explain->setExplainedQuery(ast);
            debug_visited_nodes.erase(ast.get());
            ast = explain;
        }
    }
    else if (auto * with_intersect_except = typeid_cast<ASTSelectIntersectExceptQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 20 == 0)
        {
            with_intersect_except->final_operator = static_cast<ASTSelectIntersectExceptQuery::Operator>(
                fuzz_rand() % (static_cast<int>(ASTSelectIntersectExceptQuery::Operator::INTERSECT_DISTINCT) + 1));
        }
        fuzz(with_intersect_except->children);
        /// Combine with an extra cloned-and-fuzzed operand through a random one of the three
        /// set operations: `A EXCEPT B` can become `A EXCEPT B EXCEPT B'` (flat append when
        /// the rolled operator matches the node's own), `(A EXCEPT B) INTERSECT B'` or
        /// `(A EXCEPT B) UNION B'` (wrapped otherwise; the formatter parenthesizes nested
        /// set operations). `UNKNOWN` formats to an empty operator producing unparseable
        /// output, so only combine when a real operator is set.
        if (!with_intersect_except->children.empty()
            && with_intersect_except->final_operator != ASTSelectIntersectExceptQuery::Operator::UNKNOWN && fuzz_rand() % 20 == 0)
        {
            auto & members = with_intersect_except->children;
            ASTPtr extra = members[fuzz_rand() % members.size()]->clone();
            fuzz(extra);

            if (fuzz_rand() % 3 == 0)
            {
                /// UNION: wrap both operands into a new ASTSelectWithUnionQuery
                const auto mode = fuzz_rand() % 2 == 0 ? SelectUnionMode::UNION_ALL : SelectUnionMode::UNION_DISTINCT;
                auto union_query = makeSelectWithUnion({ast, extra}, mode);

                debug_visited_nodes.erase(ast.get());
                ast = union_query;
            }
            else
            {
                /// INTERSECT / EXCEPT with a random ALL / DISTINCT variant
                const auto op = static_cast<ASTSelectIntersectExceptQuery::Operator>(
                    1 + fuzz_rand() % static_cast<int>(ASTSelectIntersectExceptQuery::Operator::INTERSECT_DISTINCT));
                if (op == with_intersect_except->final_operator)
                {
                    members.push_back(extra);
                }
                else
                {
                    auto wrap = make_intrusive<ASTSelectIntersectExceptQuery>();
                    wrap->final_operator = op;
                    wrap->children.push_back(ast);
                    wrap->children.push_back(extra);
                    debug_visited_nodes.erase(ast.get());
                    ast = wrap;
                }
            }
        }
    }
    else if (auto * tables = typeid_cast<ASTTablesInSelectQuery *>(mutableNode(ast)))
    {
        fuzz(tables->children);
    }
    else if (auto * tables_element = typeid_cast<ASTTablesInSelectQueryElement *>(mutableNode(ast)))
    {
        fuzz(tables_element->table_join);
        fuzz(tables_element->table_expression);
        fuzz(tables_element->array_join);
    }
    else if (auto * table_expr = typeid_cast<ASTTableExpression *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 30 == 0)
        {
            table_expr->final = !table_expr->final;
        }
        fuzzTableName(*table_expr);
        wrapTableAsDistributed(*table_expr);
        wrapTableAsMerge(*table_expr);
        fuzzTableFunctionName(table_expr->table_function);

        /// Fuzz SAMPLE clause
        if (table_expr->sample_size)
        {
            /// Occasionally remove the SAMPLE clause entirely
            if (fuzz_rand() % 50 == 0)
            {
                auto & ch = table_expr->children;
                ch.erase(std::remove(ch.begin(), ch.end(), table_expr->sample_size), ch.end());
                if (table_expr->sample_offset)
                    ch.erase(std::remove(ch.begin(), ch.end(), table_expr->sample_offset), ch.end());
                table_expr->sample_size = {};
                table_expr->sample_offset = {};
            }
        }
        else if (fuzz_rand() % 50 == 0)
        {
            /// Add a random SAMPLE clause
            static const std::vector<std::pair<UInt64, UInt64>> sample_ratios = {{1, 2}, {1, 10}, {1, 100}, {1, 1000}, {1, 1}, {2, 10}};
            const auto & [num, den] = sample_ratios[fuzz_rand() % sample_ratios.size()];
            ASTSampleRatio::Rational r;
            r.numerator = num;
            r.denominator = den;
            auto sample_node = make_intrusive<ASTSampleRatio>(r);
            table_expr->sample_size = sample_node;
            table_expr->children.push_back(sample_node);

            /// Occasionally also add SAMPLE k OFFSET m
            if (fuzz_rand() % 3 == 0)
            {
                static const std::vector<std::pair<UInt64, UInt64>> offset_ratios = {{0, 1}, {1, 10}, {1, 2}, {2, 10}, {9, 10}};
                const auto & [onum, oden] = offset_ratios[fuzz_rand() % offset_ratios.size()];
                ASTSampleRatio::Rational off;
                off.numerator = onum;
                off.denominator = oden;
                auto offset_node = make_intrusive<ASTSampleRatio>(off);
                table_expr->sample_offset = offset_node;
                table_expr->children.push_back(offset_node);
            }
        }

        /// Fuzz STREAM [BOUNDED] [CURSOR {...}] modifier (streaming queries). The cursor is a map of
        /// partition_id -> {block_number, block_offset}; values must stay within Int64 range
        /// because the formatter renders them via Int64 and negatives would not reparse.
        auto make_random_cursor = [&]() -> Map
        {
            static const Strings cursor_partition_ids = {"all", "0", "1", "20260101", "invalid_partition"};
            static const UInt64 cursor_positions[] = {0, 1, 2, 10, 1000, 1000000};
            Map cursor;
            const size_t num_partitions = fuzz_rand() % 2 + 1;
            /// Distinct partition ids: a flat leaf and a nested object under the same
            /// key would collide in buildCursorTree.
            const size_t base = fuzz_rand() % cursor_partition_ids.size();
            for (size_t i = 0; i < num_partitions; ++i)
            {
                const String & partition = cursor_partition_ids[(base + i) % cursor_partition_ids.size()];
                const auto position = [&] { return cursor_positions[fuzz_rand() % std::size(cursor_positions)]; };
                switch (fuzz_rand() % 8)
                {
                    case 0: /// Flat leaf instead of a {block_number, block_offset} object
                        cursor.push_back(Tuple{partition, position()});
                        break;
                    case 1: /// Unknown leaf name
                        cursor.push_back(Tuple{partition + ".unknown_field", position()});
                        break;
                    case 2: /// Missing block_number (only the optional block_offset)
                        cursor.push_back(Tuple{partition + ".block_offset", position()});
                        break;
                    case 3: /// Extra nesting level
                        cursor.push_back(Tuple{partition + ".nested.block_number", position()});
                        break;
                    default: /// Valid shape
                        cursor.push_back(Tuple{partition + ".block_number", position()});
                        if (fuzz_rand() % 2 == 0)
                            cursor.push_back(Tuple{partition + ".block_offset", position()});
                }
            }
            return cursor;
        };
        /// WATERMARK FOR <col> AS <expr> | PROCTIME [IDLE TIMEOUT INTERVAL n MILLISECOND]. `setTime`
        /// registers `watermark_expression` as a child of the ASTStreamSettings node, so any caller that
        /// clears or replaces existing time settings must erase that child itself first.
        auto make_random_time_settings = [&]() -> TimeSettingsPtr
        {
            if (fuzz_rand() % 4 == 0)
            {
                auto proctime = std::make_shared<TimeSettings>();
                proctime->proctime = true;
                if (fuzz_rand() % 2 == 0)
                    proctime->idle_timeout = std::chrono::milliseconds((fuzz_rand() % 1000 + 1) * 1000);
                return proctime;
            }
            auto expr = getRandomColumnLike();
            if (!expr)
                return nullptr;
            /// Shapes that a watermark expression must not have: it is evaluated per row while reading
            switch (fuzz_rand() % 16)
            {
                case 0:
                    expr = makeASTFunction("arrayJoin", makeASTFunction("array", expr, expr->clone()));
                    break;
                case 1:
                case 2: {
                    static const Strings aggregates = {"any", "argMax", "max", "min"};
                    const String & name = pickRandomly(fuzz_rand, aggregates);
                    auto agg = name == "argMax" ? makeASTFunction(name, expr, expr->clone()) : makeASTFunction(name, expr);
                    if (fuzz_rand() % 2 == 0)
                    {
                        agg->setIsWindowFunction(true);
                        agg->window_definition = make_intrusive<ASTWindowDefinition>();
                        agg->children.push_back(agg->window_definition);
                    }
                    expr = agg;
                    break;
                }
                case 3:
                    expr = makeScalarSubquery(expr);
                    break;
                case 4:
                    expr = makeASTFunction(fuzz_rand() % 2 == 0 ? "timeAttribute" : "rowTime");
                    break;
                default:
                    break;
            }
            auto time_settings = std::make_shared<TimeSettings>();
            time_settings->event_time_column = getRandomColumnName();
            /// The type of the expression must match the column, which the column itself always does
            if (fuzz_rand() % 3 == 0)
                expr = make_intrusive<ASTIdentifier>(time_settings->event_time_column);
            time_settings->watermark_expression = expr;
            if (fuzz_rand() % 2 == 0)
                time_settings->idle_timeout = std::chrono::milliseconds((fuzz_rand() % 1000 + 1) * 1000);
            return time_settings;
        };
        /// TUMBLE INTERVAL n unit | HOP INTERVAL n unit EVERY INTERVAL n unit
        auto make_random_window = [&]() -> WindowSettingsPtr
        {
            static const IntervalKind::Kind fixed_kinds[]
                = {IntervalKind::Kind::Second, IntervalKind::Kind::Minute, IntervalKind::Kind::Hour, IntervalKind::Kind::Day, IntervalKind::Kind::Week};
            static const IntervalKind::Kind other_kinds[]
                = {IntervalKind::Kind::Nanosecond, IntervalKind::Kind::Microsecond, IntervalKind::Kind::Millisecond, IntervalKind::Kind::Month, IntervalKind::Kind::Quarter, IntervalKind::Kind::Year};
            static const UInt64 edge_sizes[] = {0, 1500, 86400000, std::numeric_limits<Int64>::max(), std::numeric_limits<UInt64>::max()};
            /// Mostly whole seconds: an interval shorter than the unit of the time column is rejected, and so are months
            const auto random_kind = [&]() -> IntervalKind
            {
                if (fuzz_rand() % 10 == 0)
                    return other_kinds[fuzz_rand() % std::size(other_kinds)];
                return fixed_kinds[fuzz_rand() % std::size(fixed_kinds)];
            };
            const auto random_size = [&]() -> UInt64
            { return fuzz_rand() % 20 == 0 ? edge_sizes[fuzz_rand() % std::size(edge_sizes)] : fuzz_rand() % 20 + 1; };

            auto window = std::make_shared<WindowSettings>();
            window->size_kind = window->slide_kind = random_kind();
            window->size = window->slide = random_size();
            if (fuzz_rand() % 10 == 0)
            {
                /// Unrelated units, the slide may be above the size
                window->slide_kind = random_kind();
                window->slide = random_size();
            }
            else if (window->size && fuzz_rand() % 2 == 0)
            {
                window->slide = fuzz_rand() % window->size + 1;
            }
            return window;
        };
        /// A window needs an ordered stream that has a time and doesn't end
        auto add_random_window = [&](ASTStreamSettings & stream)
        {
            if (!stream.time)
            {
                if (auto time_settings = make_random_time_settings())
                    stream.setTime(time_settings);
            }
            if (fuzz_rand() % 10 != 0)
            {
                stream.setSubscribeForUpdates(true);
                stream.setUnordered(false);
            }
            stream.setWindow(make_random_window());
        };
        if (table_expr->stream_settings)
        {
            if (fuzz_rand() % 50 == 0)
            {
                /// Occasionally remove the STREAM clause entirely
                auto & ch = table_expr->children;
                ch.erase(std::remove(ch.begin(), ch.end(), table_expr->stream_settings), ch.end());
                table_expr->stream_settings = {};
            }
            else
            {
                auto & stream = table_expr->stream_settings->assumeMutableRef().as<ASTStreamSettings &>();
                if (fuzz_rand() % 10 == 0)
                {
                    /// Toggle between bare STREAM, STREAM TAIL and STREAM CURSOR, or regenerate the cursor
                    if (fuzz_rand() % 4 == 0)
                    {
                        stream.setTail(!stream.tail);
                        stream.cursor.reset();
                    }
                    else if (stream.cursor && fuzz_rand() % 2 == 0)
                    {
                        stream.cursor.reset();
                    }
                    else
                    {
                        stream.setTail(false);
                        stream.setCursor(buildCursorTree(make_random_cursor()));
                    }
                }
                /// BOUNDED stops after the first snapshot, so setting it is cheap. Clearing it
                /// turns the read into a tail that only ends at `max_execution_time`, so it is rare.
                /// Both are rejected together with a window, so they are rare for a stream that has one.
                if (fuzz_rand() % (stream.window ? 40 : 4) == 0)
                    stream.setSubscribeForUpdates(fuzz_rand() % 16 == 0);
                /// UNORDERED only relaxes intra-snapshot ordering, so toggling it is always safe
                if (fuzz_rand() % (stream.window ? 40 : 4) == 0)
                    stream.setUnordered(!stream.unordered);
                if (stream.time && fuzz_rand() % 10 == 0)
                {
                    auto & wch = stream.children;
                    wch.erase(std::remove(wch.begin(), wch.end(), stream.time->watermark_expression), wch.end());
                    stream.time.reset();
                }
                else if (!stream.time && fuzz_rand() % 20 == 0)
                {
                    if (auto time_settings = make_random_time_settings())
                        stream.setTime(time_settings);
                }
                /// Replace or remove a window, or add one. The last makes the stream unbounded, so it is rare.
                if (stream.window && fuzz_rand() % 10 == 0)
                    stream.setWindow(fuzz_rand() % 5 == 0 ? nullptr : make_random_window());
                else if (!stream.window && fuzz_rand() % 40 == 0)
                    add_random_window(stream);
            }
        }
        else if (table_expr->database_and_table_name && fuzz_rand() % 50 == 0)
        {
            /// Add STREAM [BOUNDED] [UNORDERED] [CURSOR {...}], preferring BOUNDED: an unbounded
            /// stream tails new data until `max_execution_time`, so that form stays as rare as before.
            auto stream_node = make_intrusive<ASTStreamSettings>();
            stream_node->setSubscribeForUpdates(fuzz_rand() % 5 == 0);
            stream_node->setUnordered(fuzz_rand() % 4 == 0);
            if (fuzz_rand() % 2 == 0)
                stream_node->setCursor(buildCursorTree(make_random_cursor()));
            if (fuzz_rand() % 3 == 0)
            {
                if (auto time_settings = make_random_time_settings())
                    stream_node->setTime(time_settings);
            }
            if (fuzz_rand() % 10 == 0)
                add_random_window(*stream_node);
            table_expr->stream_settings = stream_node;
            table_expr->children.push_back(stream_node);
        }

        /// The table function can be replaced (e.g. by the -State wrappers), the other members are not
        fuzzChildrenWithAlias(*table_expr, table_expr->table_function);

        /// Built after the pass above, which would otherwise deform the `param = value` assignments:
        /// `fuzzColumnLikeExpressionList` adds and removes arguments, and an assignment that no longer
        /// reads as `equals(identifier, value)` binds nothing, leaving its placeholder unset.
        callTableAsParameterizedView(*table_expr);
    }
    else if (auto * expr_list = typeid_cast<ASTExpressionList *>(mutableNode(ast)))
    {
        fuzzExpressionList(*expr_list);
    }
    else if (auto * storage_order_by_element = typeid_cast<ASTStorageOrderByElement *>(mutableNode(ast)))
    {
        /// Toggle ASC ↔ DESC on individual MergeTree ORDER BY key columns
        if (fuzz_rand() % 10 == 0)
            storage_order_by_element->direction = -storage_order_by_element->direction;
        fuzz(storage_order_by_element->children);
    }
    else if (auto * order_by_element = typeid_cast<ASTOrderByElement *>(mutableNode(ast)))
    {
        fuzzOrderByElement(order_by_element);
        fuzz(order_by_element->children);
    }
    else if (auto * fn = typeid_cast<ASTFunction *>(mutableNode(ast)))
    {
        static const std::unordered_set<String> cast_functions = {"_CAST", "CAST", "accurateCast", "accurateCastOrNull"};

        fuzzColumnLikeExpressionList(mutableNode(fn->arguments));
        fuzzColumnLikeExpressionList(mutableNode(fn->parameters));

        /// Swap the whole arguments/parameters lists, e.g. turning quantile(0.9)(x) into quantile(x)(0.9)
        if (fn->arguments && fn->parameters && fuzz_rand() % 100 == 0)
            std::swap(fn->arguments, fn->parameters);

        /// fuzzColumnLikeExpressionList may add or remove arguments
        const size_t nargs = fn->arguments ? fn->arguments->children.size() : 0;

        if (nargs == 2 && fuzz_rand() % 30 == 0 && cast_functions.contains(fn->name))
        {
            /// Fuzz casts. The parser stores the type as a String literal, `CAST(x, 'T')`.
            DataTypePtr old_type;
            if (const auto * type_literal = typeid_cast<const ASTLiteral *>(fn->arguments->children[1].get());
                type_literal && type_literal->value.getType() == Field::Types::String)
                old_type = DataTypeFactory::instance().tryGet(type_literal->value.safeGet<String>());
            const auto new_type = old_type ? fuzzDataType(old_type) : getRandomType();

            fn->arguments->assumeMutableRef().children[1] = make_intrusive<ASTLiteral>(new_type->getName());
        }
        else if (AggregateUtils::isAggregateFunction(*fn))
        {
            if (nargs > 0)
            {
                if (nargs < 3 && fuzz_rand() % 30 == 0)
                {
                    /// Replace aggregate function, keeping the combinators after the longest matching base
                    /// name, e.g. `quantileTDigestIf` is `quantileTDigest` + `If`, not `quantile` + `TDigestIf`
                    const Strings & commonAggrs = swapAggregateNames().at(nargs);
                    const Strings & parametricAggrs = swapParametricAggregateNames().at(nargs);
                    size_t base_length = 0;

                    for (const auto * list : {&commonAggrs, &parametricAggrs})
                        for (const auto & entry : *list)
                            if (entry.length() > base_length && startsWith(fn->name, entry))
                                base_length = entry.length();
                    if (base_length > 0)
                    {
                        const bool has_parameters = fn->parameters && !fn->parameters->children.empty();
                        const size_t pool_size = commonAggrs.size() + (has_parameters ? parametricAggrs.size() : 0);
                        const size_t pick = fuzz_rand() % pool_size;

                        fn->name = (pick < commonAggrs.size() ? commonAggrs[pick] : parametricAggrs[pick - commonAggrs.size()])
                            + fn->name.substr(base_length);
                    }
                }
                if (fuzz_rand() % 30 == 0)
                {
                    /// The same-signature aggregate groups of `swapFuncs`, like the `timeSeries*ToGrid` family:
                    /// the function-name swap below only runs for non-aggregates
                    for (const auto & entry : swapFuncs())
                    {
                        if (entry.contains(fn->name))
                        {
                            fn->name = pickRandomly(fuzz_rand, entry);
                            break;
                        }
                    }
                }
                if (fuzz_rand() % 30 == 0)
                {
                    /// `fMerge(state)` to `merge(state)`, which takes the function and its parameters from the state type.
                    /// The combinators after `Merge` stay, like `sumMergeIf` to `mergeIf`
                    if (const auto pos = fn->name.rfind("Merge"); pos != String::npos && pos > 0)
                    {
                        fn->name = "merge" + fn->name.substr(pos + 5);
                        if (fn->parameters)
                        {
                            fn->children.erase(std::remove(fn->children.begin(), fn->children.end(), fn->parameters), fn->children.end());
                            fn->parameters = nullptr;
                        }
                    }
                }
                if (fuzz_rand() % 30 == 0)
                {
                    /// Add or remove distinct to aggregate
                    static constexpr std::string_view distinctSuffix = "Distinct";

                    if (const auto pos = fn->name.find(distinctSuffix); pos != String::npos)
                        fn->name.erase(pos, distinctSuffix.size());
                    else
                        fn->name += distinctSuffix;
                }
                if (fuzz_rand() % 20 == 0)
                {
                    /// Add or remove a single aggregate combinator suffix.
                    /// Deliberately a subset of `aggregateCombinatorSuffixes`
                    /// (QueryFuzzer.h): each entry here has matching
                    /// argument-fixup logic below (`If` appends a condition,
                    /// `ArgMin`/`ArgMax`/`Resample` a key, `Tuple` wraps arguments), and
                    /// combinators without such logic would only produce
                    /// unresolvable names.
                    static const Strings combinators
                        = {"If", "Array", "State", "SimpleState", "Merge", "ForEach", "ArgMin", "ArgMax", "Map", "Tuple", "Resample"};
                    const String & combo = combinators[fuzz_rand() % combinators.size()];
                    if (endsWith(fn->name, combo))
                    {
                        fn->name = fn->name.substr(0, fn->name.size() - combo.size());
                        /// When removing If/ArgMin/ArgMax/Resample: drop the last argument
                        if ((combo == "If" || combo == "ArgMin" || combo == "ArgMax" || combo == "Resample") && fn->arguments
                            && !fn->arguments->children.empty())
                            fn->arguments->assumeMutableRef().children.pop_back();
                        /// `Resample` also appended its `(start, end, step)` parameters. An empty list would format as `f()(x)`
                        if (combo == "Resample" && fn->parameters)
                        {
                            auto & params = fn->parameters->assumeMutableRef().children;
                            params.resize(params.size() > 3 ? params.size() - 3 : 0);
                            if (params.empty())
                            {
                                fn->children.erase(
                                    std::remove(fn->children.begin(), fn->children.end(), fn->parameters), fn->children.end());
                                fn->parameters = nullptr;
                            }
                        }
                    }
                    else
                    {
                        auto applyCombinator = [&](const String & c)
                        {
                            /// -Tuple requires at least one argument, each a Tuple of the same size.
                            /// A zero-arg base aggregate like count() would become an invalid
                            /// countTuple(), so skip -Tuple entirely when there are no arguments.
                            if (c == "Tuple" && (!fn->arguments || fn->arguments->children.empty()))
                                return;
                            /// If appends a random predicate as the condition, ArgMin/ArgMax/Resample a random column-like as
                            /// the key. Without that argument the suffix only gives a wrong number of arguments.
                            const bool needs_extra_argument = c == "If" || c == "ArgMin" || c == "ArgMax" || c == "Resample";
                            ASTPtr extra_argument;
                            if (needs_extra_argument && fn->arguments)
                                extra_argument = c == "If" ? generatePredicate() : getRandomColumnLike();
                            if (needs_extra_argument && !extra_argument)
                                return;
                            fn->name += c;
                            if (c == "Resample")
                            {
                                /// `Resample(start, end, step)` parameters come after the nested function's own ones
                                if (!fn->parameters)
                                {
                                    fn->parameters = make_intrusive<ASTExpressionList>();
                                    fn->children.push_back(fn->parameters);
                                }
                                /// Mostly non-negative: a negative start over an unsigned key is always an empty range
                                const Int64 start = static_cast<Int64>(fuzz_rand() % 11) - (fuzz_rand() % 5 == 0 ? 10 : 0);
                                fn->parameters->assumeMutableRef().children.push_back(make_intrusive<ASTLiteral>(start));
                                const Int64 end = start + static_cast<Int64>(fuzz_rand() % 100);
                                fn->parameters->assumeMutableRef().children.push_back(make_intrusive<ASTLiteral>(end));
                                fn->parameters->assumeMutableRef().children.push_back(make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 10)));
                            }
                            if (extra_argument)
                            {
                                fn->arguments->assumeMutableRef().children.push_back(std::move(extra_argument));
                            }
                            /// When adding Tuple: every argument must be a Tuple of the same size,
                            /// so wrap each in a 1-element tuple to keep the call valid.
                            else if (c == "Tuple")
                            {
                                for (auto & arg : fn->arguments->assumeMutableRef().children)
                                    arg = makeASTFunction("tuple", arg);
                            }
                        };
                        applyCombinator(combo);
                        /// Occasionally stack a second combinator (e.g. produce -ArrayIf / -MergeState)
                        /// deliberately instead of relying on accumulation across fuzzing iterations.
                        if (fuzz_rand() % 4 == 0)
                            applyCombinator(combinators[fuzz_rand() % combinators.size()]);
                    }
                }
                if (fuzz_rand() % 20 == 0)
                {
                    /// Toggle OrNull / OrDefault suffix (mutually exclusive return-on-empty variants)
                    static const std::array<String, 2> orVariants = {"OrNull", "OrDefault"};
                    bool found = false;
                    for (size_t i = 0; i < orVariants.size(); ++i)
                    {
                        if (endsWith(fn->name, orVariants[i]))
                        {
                            const String base = fn->name.substr(0, fn->name.size() - orVariants[i].size());
                            fn->name = (fuzz_rand() % 2 == 0) ? base + orVariants[1 - i] : base;
                            found = true;
                            break;
                        }
                    }
                    if (!found)
                        fn->name += orVariants[fuzz_rand() % orVariants.size()];
                }
            }
            /// Fuzz parametric-aggregate parameters toward boundary values, e.g. the level of
            /// quantile(0.9) or the k of topK(k). Child recursion mutates the argument literals
            /// but the parameter list (the first `(...)`) is otherwise only column-shuffled.
            /// More often than argument literals: parameters are sizes and counts, the usual overflow targets.
            if (fn->parameters && fuzz_rand() % 8 == 0)
            {
                for (const auto & p : fn->parameters->children)
                    if (auto * lit = p->assumeMutableRef().as<ASTLiteral>())
                        lit->value = fuzzField(lit->value);
            }
            /// The parameter of `groupFormat(format)(...)` is an output format name
            if (startsWith(fn->name, "groupFormat") && fn->parameters && !fn->parameters->children.empty() && fuzz_rand() % 4 == 0)
                fn->parameters->assumeMutableRef().children[0] = make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, dataFormats()));
            fn->setNullsAction(fuzzNullsAction(fn->getNullsAction()));
        }
        else if (fuzz_rand() % 30 == 0)
        {
            /// Swap function name
            for (const auto & entry : swapFuncs())
            {
                if (entry.contains(fn->name))
                {
                    fn->name = pickRandomly(fuzz_rand, entry);
                    break;
                }
            }
        }

        if (fn->arguments && fuzz_rand() % 20 == 0)
        {
            /// `processTextIndexFunction` only rewrites text-search calls with exactly two arguments,
            /// so drop their optional tokenizer rather than re-rolling it off the text-index path.
            static const std::unordered_set<String> text_search_functions
                = {"hasAnyToken", "hasAnyTokens", "hasAllToken", "hasAllTokens", "hasPhrase"};

            if (fn->name == "tokens" && !fn->arguments->children.empty())
            {
                /// The tokenizer must agree with the text index's own for the index to be used. The
                /// nested spec carries its own parameters, so drop the flat trailing ones that `tokens`
                /// also accepts (`tokens(s, 'icu', 'ja')`) rather than leaving them dangling.
                fn->arguments->assumeMutableRef().children.resize(1);
                fn->arguments->assumeMutableRef().children.push_back(make_intrusive<ASTLiteral>(makeTextTokenizerArgument()));
            }
            else if (text_search_functions.contains(fn->name) && fn->arguments->children.size() > 2)
                fn->arguments->assumeMutableRef().children.resize(2);
        }

        /// Add, replace or drop the `ESCAPE 'c'` argument of the `LIKE` / `SIMILAR TO` family
        if (fn->arguments && !fn->name.contains("atch") && patternMatchFunctions().contains(fn->name) && fuzz_rand() % 20 == 0)
        {
            /// "!" goes last: the style check rejects an exclamation mark followed by `",`.
            static const Strings escapes = {"#", "\\", "%", "_", "|", "[", "'", "$", "a", "", "ab", "!"};
            auto & args = fn->arguments->assumeMutableRef().children;

            if (args.size() == 3 && fuzz_rand() % 3 == 0)
            {
                args.resize(2);
            }
            else if (args.size() == 2 || args.size() == 3)
            {
                args.resize(2);
                args.push_back(make_intrusive<ASTLiteral>(escapes[fuzz_rand() % escapes.size()]));
            }
        }

        /// ClickHouse HOFs accept a bare function name instead of a lambda, e.g. arrayMap(toUInt64, arr).
        /// Two mutations: (1) replace an existing lambda with a function name,
        /// (2) prepend a function name to a HOF that currently has no lambda/identifier first arg.
        if (fn->arguments && !fn->arguments->children.empty() && fuzz_rand() % 30 == 0)
        {
            const auto * first_arg = fn->arguments->children[0]->as<ASTFunction>();
            if (first_arg && first_arg->name == "lambda")
            {
                const auto & group = swapFuncs()[fuzz_rand() % swapFuncs().size()];
                fn->arguments->assumeMutableRef().children[0] = make_intrusive<ASTIdentifier>(pickRandomly(fuzz_rand, group));
            }
            else if (
                lambdaAcceptingFuncs().contains(fn->name) && !(first_arg && first_arg->name == "lambda")
                && !fn->arguments->children[0]->as<ASTIdentifier>())
            {
                const auto & group = swapFuncs()[fuzz_rand() % swapFuncs().size()];
                fn->arguments->assumeMutableRef().children.insert(
                    fn->arguments->children.begin(), make_intrusive<ASTIdentifier>(pickRandomly(fuzz_rand, group)));
            }
        }

        /// The function composition operator `f | g`: chain a placeholder call `g(_)` after the function
        /// argument of a HOF, or drop a stage of an existing chain.
        if (fn->arguments && !fn->arguments->children.empty() && lambdaAcceptingFuncs().contains(fn->name) && fuzz_rand() % 30 == 0)
        {
            auto & first = fn->arguments->assumeMutableRef().children[0];
            const auto * first_fn = first->as<ASTFunction>();
            const bool is_compose = first_fn && first_fn->name == "__compose" && first_fn->isOperator() && first_fn->arguments
                && first_fn->arguments->children.size() == 2;

            if (is_compose && fuzz_rand() % 2 == 0)
            {
                ASTPtr stage = first_fn->arguments->children[fuzz_rand() % 2];
                first = stage;
            }
            else if (is_compose || (first_fn && first_fn->name == "lambda") || first->as<ASTIdentifier>())
            {
                const auto & group = swapFuncs()[fuzz_rand() % swapFuncs().size()];
                auto compose = makeASTFunction(
                    "__compose", first, makeASTFunction(pickRandomly(fuzz_rand, group), make_intrusive<ASTIdentifier>("_")));
                compose->setIsOperator(true);
                first = compose;
            }
        }

        /// Swap between aggregate and window functions: drop the `OVER` clause or rename a window function to an aggregate,
        /// add `OVER ()` to an aggregate or also rename it to a window-only function
        if (fuzz_rand() % 50 == 0)
        {
            if (fn->isWindowFunction())
            {
                if (fuzz_rand() % 2 == 0)
                {
                    fn->reset(fn->window_definition);
                    fn->window_name.clear();
                    fn->setIsWindowFunction(false);
                    fn->setKind(ASTFunction::Kind::ORDINARY_FUNCTION);
                }
                else
                {
                    fn->name = pickRandomly(fuzz_rand, swapAggregateNames().at(nargs == 2 ? 2 : 1));
                }
            }
            else if (AggregateUtils::isAggregateFunction(*fn))
            {
                if (fuzz_rand() % 2 == 0)
                    fn->name = pickRandomly(fuzz_rand, fuzz_rand() % 2 == 0 ? windowRankingFuncs() : windowLagLeadFuncs());
                fn->setIsWindowFunction(true);
                fn->setKind(ASTFunction::Kind::WINDOW_FUNCTION);
                fn->set(fn->window_definition, make_intrusive<ASTWindowDefinition>());
            }
        }

        if (fn->isWindowFunction() && fn->window_definition)
        {
            auto & def = fn->window_definition->assumeMutableRef().as<ASTWindowDefinition &>();
            fuzzWindowDefinition(def);
        }

        fuzzCodecFunction(*fn);
        fuzz(fn->children);

        /// Use the state of a `-State` aggregate or window call inside the expression itself: finalize it,
        /// intersect or merge it with copies of itself, or multiply it. `-SimpleState` is excluded:
        /// these functions reject `SimpleAggregateFunction` arguments.
        if (endsWith(fn->name, "State") && !endsWith(fn->name, "SimpleState") && fuzz_rand() % 20 == 0
            && AggregateUtils::isAggregateFunction(*fn))
        {
            bool can_finalize = true;
            switch (fuzz_rand() % 6)
            {
                case 0: {
                    /// Exact for the set-like states (`uniqExact`, `groupUniqArray`, `groupBitmap` ...), `NOT_IMPLEMENTED` otherwise
                    auto intersect = makeASTFunction("intersectAggregations", ast, ast->clone());
                    if (fuzz_rand() % 3 == 0)
                        intersect->mutableChild(intersect->arguments).children.push_back(ast->clone());
                    ast = intersect;
                    break;
                }
                case 1:
                    /// `+` merges two states of the same type
                    ast = makeASTFunction("plus", ast, ast->clone());
                    break;
                case 2: {
                    /// `*` merges the state with itself that many times, 0 gives the empty state
                    static const std::array<UInt64, 5> multipliers = {0, 1, 2, 3, 10};
                    ast = makeASTFunction("multiply", ast, make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, multipliers)));
                    break;
                }
                case 3:
                    ast = makeASTFunction("runningAccumulate", ast);
                    can_finalize = false;
                    break;
                default:
                    break;
            }
            if (can_finalize && fuzz_rand() % 2 == 0)
                ast = makeASTFunction("finalizeAggregation", ast);
        }
        /// `f(x, ...)` as `arrayReduce('f', groupArray(x), ...)`, or `arrayReduceInRanges` over one range of it.
        /// The parameters, the NULLS action and the window have no place in the function name string.
        else if (
            fn->arguments && !fn->arguments->children.empty() && !fn->parameters && !fn->isWindowFunction()
            && fn->getNullsAction() == NullsAction::EMPTY && fuzz_rand() % 50 == 0 && AggregateUtils::isAggregateFunction(*fn))
        {
            /// Rewritten in place: a parent can keep a raw pointer to this node, e.g. `ASTCreateQuery::as_table_function`.
            const bool in_ranges = fuzz_rand() % 3 == 0;
            ASTs args;
            args.swap(fn->arguments->assumeMutableRef().children);
            auto & new_args = fn->arguments->assumeMutableRef().children;
            new_args.push_back(make_intrusive<ASTLiteral>(fn->name));
            fn->name = in_ranges ? "arrayReduceInRanges" : "arrayReduce";
            if (in_ranges)
            {
                const UInt64 start = 1 + fuzz_rand() % 3;
                new_args.push_back(make_intrusive<ASTLiteral>(Array{Tuple{start, UInt64(fuzz_rand() % 5)}}));
            }
            for (const auto & arg : args)
                new_args.push_back(makeASTFunction("groupArray", arg));
        }
    }
    else if (auto * aj = typeid_cast<ASTArrayJoin *>(mutableNode(ast)))
    {
        fuzzColumnLikeExpressionList(mutableNode(aj->expression_list));

        if (fuzz_rand() % 30 == 0)
        {
            aj->kind = aj->kind == ASTArrayJoin::Kind::Inner ? ASTArrayJoin::Kind::Left : ASTArrayJoin::Kind::Inner;
        }
        /// fuzzColumnLikeExpressionList does not recurse into child expressions
        if (aj->expression_list)
            fuzz(aj->expression_list);
    }
    else if (auto * tj = typeid_cast<ASTTableJoin *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 30 == 0)
        {
            fuzzJoinType(tj);
        }
        /// ON → USING: replace the ON predicate with a USING column list.
        if (fuzz_rand() % 50 == 0 && tj->on_expression && tj->kind != JoinKind::Paste)
        {
            colids.clear();
            std::copy_if(column_like.begin(), column_like.end(), std::back_inserter(colids), identifier_lambda);
            if (!colids.empty())
            {
                auto using_list = make_intrusive<ASTExpressionList>();
                const size_t ncols = 1 + fuzz_rand() % std::min<size_t>(3, colids.size());
                for (size_t i = 0; i < ncols; i++)
                {
                    auto it = colids.begin();
                    std::advance(it, fuzz_rand() % colids.size());
                    using_list->children.push_back(it->second->clone());
                }
                tj->children.erase(std::remove(tj->children.begin(), tj->children.end(), tj->on_expression), tj->children.end());
                tj->on_expression.reset();
                tj->children.push_back(using_list);
                tj->using_expression_list = tj->children.back();
            }
        }
        /// USING → ON: replace the USING column list with a generated predicate.
        else if (fuzz_rand() % 50 == 0 && tj->using_expression_list && tj->kind != JoinKind::Paste)
        {
            if (ASTPtr pred = generatePredicate())
            {
                tj->children.erase(std::remove(tj->children.begin(), tj->children.end(), tj->using_expression_list), tj->children.end());
                tj->using_expression_list.reset();
                tj->children.push_back(pred);
                tj->on_expression = tj->children.back();
            }
        }
        else if (fuzz_rand() % 20 == 0)
        {
            if (tj->using_expression_list)
            {
                fuzzColumnLikeExpressionList(mutableNode(tj->using_expression_list));
            }
            else if (tj->on_expression)
            {
                const ASTPtr & original_on_expression = tj->on_expression;
                const ASTPtr new_on_expression = permutePredicateClause(original_on_expression, 30);

                if (new_on_expression != original_on_expression)
                {
                    tj->children = {new_on_expression};
                    tj->on_expression = tj->children.back();
                }
            }
        }
        /// Same as ASTArrayJoin above: the generic fallback is never reached, so recurse explicitly.
        if (tj->using_expression_list)
            fuzz(tj->using_expression_list);
        else if (tj->on_expression)
            fuzz(tj->on_expression);
    }
    else if (auto * select = typeid_cast<ASTSelectQuery *>(mutableNode(ast)))
    {
        /// Track SELECT-query nesting (1 = the outermost SELECT). The raw
        /// `current_ast_depth` cannot identify the outer query: a plain SELECT
        /// parses as `ASTSelectWithUnionQuery` -> `ASTExpressionList` ->
        /// `ASTSelectQuery`, so the real top-level SELECT already sits at AST
        /// depth 3. The oracle-mode guards below must fire exactly for the
        /// outermost SELECT (preserve its WHERE / HAVING / shape), so they key
        /// off this counter instead of the AST depth. The increment spans the
        /// recursive `fuzz(select->children)` at the end of this branch, so
        /// subqueries see a nesting level greater than 1.
        ScopedIncrement select_nesting_increment(current_select_nesting);

        fuzzColumnLikeExpressionList(mutableNode(select->select()));

        if (fuzz_rand() % 50 == 0)
        {
            select->distinct = !select->distinct;
        }

        /// Fuzz WITH (CTE) clause
        if (select->with())
        {
            if (fuzz_rand() % 50 == 0)
            {
                /// Drop the entire WITH clause
                select->setExpression(ASTSelectQuery::Expression::WITH, {});
            }
            else
            {
                if (fuzz_rand() % 200 == 0)
                    select->recursive_with = !select->recursive_with;
                /// Remove a random CTE element if multiple exist
                auto & with_children = select->with()->assumeMutableRef().children;
                if (with_children.size() > 1 && fuzz_rand() % 50 == 0)
                    with_children.erase(with_children.begin() + fuzz_rand() % with_children.size());
                /// A CTE may reference an earlier one, so permuting them makes forward references
                if (with_children.size() > 1 && fuzz_rand() % 50 == 0)
                    std::shuffle(with_children.begin(), with_children.end(), fuzz_rand);
                /// Which row of a key is kept may depend on the read order, so the oracles cannot compare the results.
                /// Keys are always rejected without RECURSIVE.
                for (const auto & child : with_children)
                    if (auto * with_elem = child->assumeMutableRef().as<ASTWithElement>();
                        with_elem && !oracle_mode && fuzz_rand() % (select->recursive_with ? 10 : 1000) == 0)
                        fuzzKeyColumns(*with_elem);
            }
        }
        if (select->tables().get())
        {
            const int next_action = fuzz_rand() % 30;

            /// Add a join or remove a table only when tables in FROM are already present
            if (next_action == 0 && !select->refTables()->children.empty())
            {
                if (ASTPtr new_join = addJoinClause())
                    select->refTables()->assumeMutableRef().children.emplace_back(new_join);
            }
            else if (next_action == 1 && select->refTables()->children.size() > 1)
            {
                auto & children = select->refTables()->assumeMutableRef().children;

                /// Don't remove first FROM table
                children.erase(children.begin() + (fuzz_rand() % (children.size() - 1)) + 1);
            }
            else if (next_action == 2 && select->refTables()->children.size() > 1)
            {
                auto & children = select->refTables()->assumeMutableRef().children;

                if (children.size() > 2 && fuzz_rand() % 2 == 0)
                {
                    /// Permute the chain: every element but the first owns its own JOIN or ARRAY JOIN
                    /// clause and moves with it, while the first one has none and must stay in place.
                    std::shuffle(children.begin() + 1, children.end(), fuzz_rand);
                }
                else
                {
                    /// Permute only the tables, leaving every join clause where it is. Unlike the
                    /// branch above this reorders a two-table chain too, since the first element
                    /// keeps having no clause. ARRAY JOIN elements carry no table to move.
                    std::vector<ASTTablesInSelectQueryElement *> elements;
                    ASTs table_expressions;

                    for (const auto & child : children)
                    {
                        auto * element = typeid_cast<ASTTablesInSelectQueryElement *>(mutableNode(child));
                        if (element && element->table_expression)
                        {
                            elements.push_back(element);
                            table_expressions.push_back(element->table_expression);
                        }
                    }
                    std::shuffle(table_expressions.begin(), table_expressions.end(), fuzz_rand);
                    for (size_t i = 0; i < elements.size(); i++)
                        elements[i]->replace(elements[i]->table_expression, table_expressions[i]);
                }
            }
            /// Add array join
            if (fuzz_rand() % 30 == 0 && !select->refTables()->children.empty())
            {
                if (ASTPtr arr_join = addArrayJoinClause())
                    select->refTables()->assumeMutableRef().children.emplace_back(arr_join);
            }
        }
        if (select->groupBy().get())
        {
            /// In oracle mode, never remove GROUP BY — it destroys testability
            /// for TLP GROUP BY, TLP HAVING, and TLP Aggregate oracles.
            if (!oracle_mode && fuzz_rand() % 50 == 0)
            {
                select->groupBy()->assumeMutableRef().children.clear();
                select->setExpression(ASTSelectQuery::Expression::GROUP_BY, {});
                select->group_by_with_grouping_sets = false;
                select->group_by_with_rollup = false;
                select->group_by_with_cube = false;
                select->group_by_with_totals = true;
            }
            else if (fuzz_rand() % 100 == 0)
            {
                select->group_by_with_grouping_sets = !select->group_by_with_grouping_sets;
            }
            else if (fuzz_rand() % 100 == 0)
            {
                select->group_by_with_rollup = !select->group_by_with_rollup;
            }
            else if (fuzz_rand() % 100 == 0)
            {
                select->group_by_with_cube = !select->group_by_with_cube;
            }
            else if (fuzz_rand() % 100 == 0)
            {
                select->group_by_with_totals = !select->group_by_with_totals;
            }
            if (select->groupBy().get() && !select->groupBy()->children.empty() && fuzz_rand() % 20 == 0)
            {
                /// Permute GROUP BY list
                auto * list = assert_cast<ASTExpressionList *>(mutableNode(select->groupBy()));

                std::shuffle(list->children.begin(), list->children.end(), fuzz_rand);
            }
            if (select->groupBy().get())
            {
                auto * outer = assert_cast<ASTExpressionList *>(mutableNode(select->groupBy()));
                if (select->group_by_with_grouping_sets)
                {
                    auto & sets = outer->children;

                    /// Inject an empty grouping set () — valid in GROUPING SETS, produces totals row
                    if (fuzz_rand() % 50 == 0)
                    {
                        auto empty_set = make_intrusive<ASTExpressionList>();
                        auto pos = sets.empty() ? sets.begin() : sets.begin() + fuzz_rand() % sets.size();
                        sets.insert(pos, std::move(empty_set));
                    }
                    /// Clone an existing set (possibly with one expression removed) and insert it
                    if (!sets.empty() && fuzz_rand() % 30 == 0)
                    {
                        const auto & src = sets[fuzz_rand() % sets.size()];
                        if (typeid_cast<const ASTExpressionList *>(src.get()))
                        {
                            auto cloned = src->clone();
                            auto * clone_list = assert_cast<ASTExpressionList *>(cloned.get());
                            if (!clone_list->children.empty() && fuzz_rand() % 2 == 0)
                                clone_list->children.erase(clone_list->children.begin() + fuzz_rand() % clone_list->children.size());
                            auto pos = sets.begin() + fuzz_rand() % (sets.size() + 1);
                            sets.insert(pos, std::move(cloned));
                        }
                    }
                    /// Remove one grouping set (keep at least one to avoid empty GROUPING SETS)
                    if (sets.size() > 1 && fuzz_rand() % 30 == 0)
                        sets.erase(sets.begin() + fuzz_rand() % sets.size());
                    /// Per-set: add or remove one expression
                    for (auto & set_ast : sets)
                    {
                        if (auto * set_list = typeid_cast<ASTExpressionList *>(mutableNode(set_ast)))
                        {
                            if (!set_list->children.empty() && fuzz_rand() % 20 == 0)
                                set_list->children.erase(set_list->children.begin() + fuzz_rand() % set_list->children.size());
                            if (fuzz_rand() % 20 == 0)
                            {
                                if (auto col = getRandomColumnLike())
                                {
                                    auto pos = set_list->children.empty()
                                        ? set_list->children.begin()
                                        : set_list->children.begin() + fuzz_rand() % set_list->children.size();
                                    set_list->children.insert(pos, std::move(col));
                                }
                            }
                        }
                    }
                }
                else
                {
                    /// For ROLLUP / CUBE / plain GROUP BY: add or remove one top-level expression. Keep the last
                    /// one: an empty list formats as a bare `GROUP BY`, and removing the clause is done above.
                    if (outer->children.size() > 1 && fuzz_rand() % 20 == 0)
                        outer->children.erase(outer->children.begin() + fuzz_rand() % outer->children.size());
                    if (fuzz_rand() % 20 == 0)
                    {
                        if (auto col = getRandomColumnLike())
                        {
                            auto pos = outer->children.empty() ? outer->children.begin()
                                                               : outer->children.begin() + fuzz_rand() % outer->children.size();
                            outer->children.insert(pos, std::move(col));
                        }
                    }
                }
            }
            if (select->having().get())
            {
                if (fuzz_rand() % 50 == 0)
                {
                    addOrReplacePredicate(select, ASTSelectQuery::Expression::HAVING);
                }
            }
            else if (fuzz_rand() % 50 == 0)
            {
                addOrReplacePredicate(select, ASTSelectQuery::Expression::HAVING);
            }
        }
        else if ((!oracle_mode || current_select_nesting > 1) && fuzz_rand() % 50 == 0)
        {
            /// Adding a random GROUP BY to the topmost query changes the
            /// SELECT-list shape under the oracle's feet, so the oracle's
            /// rewrites (e.g. TLP's per-partition UNION) become structurally
            /// invalid. In a subquery this is fine — the outer SELECT-list
            /// shape is what the oracle checks, and subquery GROUP BY just
            /// changes the row count of the inner result (which the outer
            /// query has to deal with anyway).
            select->setExpression(ASTSelectQuery::Expression::GROUP_BY, getRandomExpressionList(select->select()->children.size()));
        }

        /// Toggle GROUP BY ALL. It is mutually exclusive with an explicit key list and with the
        /// ROLLUP/CUBE/GROUPING SETS modifiers, so drop those when enabling it.
        if (fuzz_rand() % 100 == 0)
        {
            select->group_by_all = !select->group_by_all;
            if (select->group_by_all)
            {
                select->setExpression(ASTSelectQuery::Expression::GROUP_BY, {});
                select->group_by_with_grouping_sets = false;
                select->group_by_with_rollup = false;
                select->group_by_with_cube = false;
            }
        }
        if (select->where().get())
        {
            if (fuzz_rand() % 50 == 0)
            {
                addOrReplacePredicate(select, ASTSelectQuery::Expression::WHERE);
            }
            else if (!select->prewhere().get() && (!oracle_mode || current_select_nesting > 1))
            {
                /// In oracle mode, don't create PREWHERE on the topmost query at
                /// all: `isSafeForOracle` rejects PREWHERE (its interaction with
                /// WHERE produces legitimate result differences), so a topmost
                /// PREWHERE locks the whole TLP family out for the rest of the
                /// mutation chain. Subqueries keep full PREWHERE coverage.
                if (fuzz_rand() % 50 == 0)
                {
                    select->setExpression(ASTSelectQuery::Expression::PREWHERE, select->where()->clone());

                    /// In oracle mode, never remove WHERE when converting to PREWHERE —
                    /// keep both so the oracle can still partition on WHERE.
                    if (!oracle_mode && fuzz_rand() % 2 == 0)
                    {
                        select->setExpression(ASTSelectQuery::Expression::WHERE, {});
                    }
                }
            }
        }
        else if (fuzz_rand() % ((oracle_mode && current_select_nesting <= 1) ? 10 : 50) == 0)
        {
            /// In oracle mode, add a WHERE to the topmost query much more
            /// eagerly: every TLP oracle and Identity WHERE require one, and
            /// only about half of fuzzed candidates have it otherwise.
            addOrReplacePredicate(select, ASTSelectQuery::Expression::WHERE);
        }

        if (select->prewhere().get())
        {
            if (fuzz_rand() % 50 == 0)
            {
                addOrReplacePredicate(select, ASTSelectQuery::Expression::PREWHERE);
            }
            else if (!select->where().get())
            {
                if (fuzz_rand() % 50 == 0)
                {
                    select->setExpression(ASTSelectQuery::Expression::WHERE, select->prewhere()->clone());

                    if (fuzz_rand() % 2 == 0)
                    {
                        select->setExpression(ASTSelectQuery::Expression::PREWHERE, {});
                    }
                }
            }
        }
        else if ((!oracle_mode || current_select_nesting > 1) && fuzz_rand() % 50 == 0)
        {
            /// Same rationale as above: no topmost PREWHERE in oracle mode.
            addOrReplacePredicate(select, ASTSelectQuery::Expression::PREWHERE);
        }

        if (select->qualify().get())
        {
            if (fuzz_rand() % 50 == 0)
            {
                addOrReplacePredicate(select, ASTSelectQuery::Expression::QUALIFY);
            }
        }
        else if (fuzz_rand() % 50 == 0)
        {
            addOrReplacePredicate(select, ASTSelectQuery::Expression::QUALIFY);
        }

        if (select->orderBy().get())
        {
            if (fuzz_rand() % 50 == 0)
            {
                select->orderBy()->assumeMutableRef().children.clear();
                select->setExpression(ASTSelectQuery::Expression::ORDER_BY, {});
                select->order_by_all = false;
            }
            else
            {
                if (fuzz_rand() % 50 == 0)
                {
                    select->order_by_all = !select->order_by_all;
                }
                fuzzOrderByList(mutableNode(select->orderBy()), select->select()->children.size());
            }
        }
        /// `SHUFFLE` in place of `ORDER BY` returns the rows in random order, so not in the oracle mode.
        if (select->shuffle)
        {
            if (fuzz_rand() % 50 == 0)
                select->shuffle = false;
        }
        else if (!oracle_mode && !select->orderBy() && fuzz_rand() % 100 == 0)
            select->shuffle = true;
        if (select->limitLength())
        {
            if (fuzz_rand() % 50 == 0)
                select->limit_with_ties = !select->limit_with_ties;
            /// Occasionally drop LIMIT (and OFFSET too). In oracle mode drop it
            /// much more eagerly at the topmost level: seed corpora (stateless
            /// tests) carry LIMIT on most SELECTs and a topmost LIMIT excludes
            /// every oracle except Subquery wrap, so shedding it re-opens the
            /// query for the whole suite.
            if (fuzz_rand() % ((oracle_mode && current_select_nesting <= 1) ? 10 : 50) == 0)
            {
                select->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, {});
                select->setExpression(ASTSelectQuery::Expression::LIMIT_OFFSET, {});
            }
            else
            {
                /// Add/remove LIMIT OFFSET
                if (select->limitOffset())
                {
                    if (fuzz_rand() % 50 == 0)
                        select->setExpression(ASTSelectQuery::Expression::LIMIT_OFFSET, {});
                }
                else if (fuzz_rand() % 50 == 0)
                {
                    /// Negative offsets exercise error-handling paths in the server.
                    auto val = fuzz_rand() % 2 == 0 ? Field(-static_cast<Int64>(fuzz_rand() % 1001))
                                                    : Field(static_cast<UInt64>(fuzz_rand() % 1001));
                    select->setExpression(ASTSelectQuery::Expression::LIMIT_OFFSET, makeLimitExpression(val));
                }
            }
        }
        else if (fuzz_rand() % (oracle_mode ? 200 : 50) == 0)
        {
            /// Add a LIMIT clause (negative values half the time, like LIMIT OFFSET above).
            /// The outer `oracle_mode ? 200 : 50` keeps this rare in oracle mode (LIMIT blocks most oracles).
            auto val
                = fuzz_rand() % 10 == 0 ? Field(-static_cast<Int64>(fuzz_rand() % 1001)) : Field(static_cast<UInt64>(fuzz_rand() % 1001));
            select->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, makeLimitExpression(val));
        }

        /// Fuzz LIMIT AFTER and LIMIT UNTIL clauses.
        if (select->limitAfter() && fuzz_rand() % 50 == 0)
        {
            select->setExpression(ASTSelectQuery::Expression::LIMIT_AFTER, {});
            select->limit_after_all = false;
        }
        else if (fuzz_rand() % 200 == 0)
        {
            addOrReplacePredicate(select, ASTSelectQuery::Expression::LIMIT_AFTER);
        }
        if (select->limitAfter() && fuzz_rand() % 20 == 0)
            select->limit_after_all = !select->limit_after_all;
        if (select->limitUntil() && fuzz_rand() % 50 == 0)
        {
            select->setExpression(ASTSelectQuery::Expression::LIMIT_UNTIL, {});
        }
        else if (fuzz_rand() % 200 == 0)
        {
            addOrReplacePredicate(select, ASTSelectQuery::Expression::LIMIT_UNTIL);
        }

        /// Fuzz LIMIT BY offset/length
        if (select->limitBy())
        {
            if (select->limitByLength())
            {
                if (fuzz_rand() % 50 == 0)
                    select->setExpression(ASTSelectQuery::Expression::LIMIT_BY_LENGTH, {});
            }
            else if (fuzz_rand() % 50 == 0)
            {
                auto val = fuzz_rand() % 10 == 0 ? Field(-static_cast<Int64>(fuzz_rand() % 1001))
                                                 : Field(static_cast<UInt64>(fuzz_rand() % 1001));
                select->setExpression(ASTSelectQuery::Expression::LIMIT_BY_LENGTH, makeLimitExpression(val));
            }
            if (select->limitByOffset())
            {
                if (fuzz_rand() % 50 == 0)
                    select->setExpression(ASTSelectQuery::Expression::LIMIT_BY_OFFSET, {});
            }
            else if (fuzz_rand() % 50 == 0)
            {
                auto val = fuzz_rand() % 10 == 0 ? Field(-static_cast<Int64>(fuzz_rand() % 1001))
                                                 : Field(static_cast<UInt64>(fuzz_rand() % 1001));
                select->setExpression(ASTSelectQuery::Expression::LIMIT_BY_OFFSET, makeLimitExpression(val));
            }
            /// Toggle LIMIT BY ALL. The flag and the LIMIT_BY list must stay in sync
            /// (ALL = flag + empty list, explicit = no flag + non-empty list): flipping only
            /// the flag formats as `LIMIT n BY` with no keys, or leaves stale unrendered keys.
            if (fuzz_rand() % 50 == 0)
            {
                if (select->isLimitByAll())
                {
                    /// ALL -> explicit: attach at least one key, since ALL mode left the list empty.
                    /// Reuse a selected expression (any is valid as a BY key, including `*`) or fall
                    /// back to a constant when there is nothing to reuse.
                    ASTPtr key;
                    if (select->select() && !select->select()->children.empty())
                    {
                        const auto & sel = select->select()->children;
                        key = sel[fuzz_rand() % sel.size()]->clone();
                    }
                    else
                        key = make_intrusive<ASTLiteral>(Field(static_cast<UInt64>(1)));

                    auto keys = make_intrusive<ASTExpressionList>();
                    keys->children.push_back(std::move(key));
                    select->setExpression(ASTSelectQuery::Expression::LIMIT_BY, std::move(keys));
                    select->setIsLimitByAll(false);
                }
                else
                {
                    /// explicit -> ALL: drop the now-unrendered explicit keys, matching how the
                    /// parser leaves an empty LIMIT_BY list in ALL mode.
                    select->setExpression(ASTSelectQuery::Expression::LIMIT_BY, make_intrusive<ASTExpressionList>());
                    select->setIsLimitByAll(true);
                }
            }
        }
        fuzzColumnLikeExpressionList(mutableNode(select->limitBy()));

        /// Fuzz WINDOW clause
        if (select->window())
        {
            auto & window_children = select->window()->assumeMutableRef().children;
            if (!window_children.empty() && fuzz_rand() % 100 == 0)
            {
                /// Drop the entire WINDOW clause
                select->setExpression(ASTSelectQuery::Expression::WINDOW, {});
            }
            else if (window_children.size() > 1 && fuzz_rand() % 50 == 0)
            {
                /// Remove one window definition (exercises dangling window-name references)
                window_children.erase(window_children.begin() + fuzz_rand() % window_children.size());
            }
            else if (window_children.size() > 1 && fuzz_rand() % 50 == 0)
            {
                /// A window may extend an earlier one by name, so permuting the definitions
                /// turns those into forward references
                std::shuffle(window_children.begin(), window_children.end(), fuzz_rand);
            }
        }
        /// Add a brand-new named window definition (the block above only ever drops/removes
        /// windows). Also synthesizes a WINDOW clause when none exists. The definition is
        /// re-fuzzed by the ASTWindowDefinition dispatch during the recursive fuzz() below.
        if (fuzz_rand() % 50 == 0)
        {
            auto def = make_intrusive<ASTWindowDefinition>();
            if (fuzz_rand() % 2 == 0)
            {
                if (auto part = getRandomExpressionList(0))
                {
                    def->partition_by = part;
                    def->children.push_back(def->partition_by);
                }
            }
            fuzzWindowDefinition(*def);

            auto elem = make_intrusive<ASTWindowListElement>();
            const uint32_t alias_index = alias_counter;
            ++alias_counter;
            elem->name = "w_fuzz_" + std::to_string(alias_index);
            elem->definition = def;
            elem->children.push_back(elem->definition);

            if (select->window())
            {
                select->window()->assumeMutableRef().children.push_back(std::move(elem));
            }
            else
            {
                auto list = make_intrusive<ASTExpressionList>();
                list->children.push_back(std::move(elem));
                select->setExpression(ASTSelectQuery::Expression::WINDOW, std::move(list));
            }
        }

        /// Fuzz inline SETTINGS clause
        if (select->settings())
        {
            if (fuzz_rand() % 100 == 0)
                select->setExpression(ASTSelectQuery::Expression::SETTINGS, {});
        }

        /// Fuzz INTERPOLATE clause (used with ORDER BY ... WITH FILL)
        if (select->interpolate())
        {
            if (fuzz_rand() % 100 == 0)
                select->setExpression(ASTSelectQuery::Expression::INTERPOLATE, {});
            else
            {
                auto & interpolate_children = select->interpolate()->assumeMutableRef().children;
                if (interpolate_children.size() > 1 && fuzz_rand() % 50 == 0)
                    interpolate_children.erase(interpolate_children.begin() + fuzz_rand() % interpolate_children.size());
                /// An interpolate expression may read another interpolated column, so permuting
                /// them changes which value each one sees
                if (interpolate_children.size() > 1 && fuzz_rand() % 50 == 0)
                    std::shuffle(interpolate_children.begin(), interpolate_children.end(), fuzz_rand);
            }
        }

        /// The topmost query shape is what the oracles compare, so leave it alone in oracle mode
        if (!oracle_mode || current_select_nesting > 1)
            addStreamTimeAttribute(*select);

        fuzz(select->children);
    }
    else if (auto * set = typeid_cast<ASTSetQuery *>(mutableNode(ast)))
    {
        /// Permute the settings order (reparse-safe; stresses order-dependent settings application)
        if (set->changes.size() > 1 && fuzz_rand() % 20 == 0)
            std::shuffle(set->changes.begin(), set->changes.end(), fuzz_rand);
    }
    else if (auto * param = typeid_cast<ASTQueryParameter *>(mutableNode(ast)))
    {
        /// Occasionally mutate the declared type of the parameter, stressing the substitution
        /// and type-coercion code paths.
        if (fuzz_rand() % 20 == 0)
        {
            param->type = getRandomType()->getName();
            last_query_parameters[param->name] = generateParamValue();
        }
        else if (fuzz_rand() % 5 == 0)
        {
            /// Re-fuzz the stored value without changing the type (boundary/edge-case sweep).
            last_query_parameters[param->name] = generateParamValue();
        }
    }
    else if (auto * literal = typeid_cast<ASTLiteral *>(mutableNode(ast)))
    {
        // There is a caveat with fuzzing the children: many ASTs also keep the
        // links to particular children in own fields. This means that replacing
        // the child with another object might lead to error. Many of these fields
        // are ASTPtr -- this is redundant ownership, but hides the error if the
        // child field is replaced. Others can be ASTLiteral * or the like, which
        // leads to segfault if the pointed-to AST is replaced.
        // Replacing children is safe in case of ASTExpressionList (done in fuzzExpressionList). In a more
        // general case, we can change the value of ASTLiteral, which is what we do here
        if (fuzz_rand() % 11 == 0)
        {
            literal->value = fuzzField(literal->value);
        }
    }
    else if (auto * create_query = typeid_cast<ASTCreateQuery *>(mutableNode(ast)))
    {
        /// Toggle CREATE ↔ ATTACH to exercise the attach path with the same schema
        if (fuzz_rand() % 100 == 0)
        {
            create_query->attach = !create_query->attach;
            /// `FROM 'path'` is only valid for ATTACH, not CREATE
            if (!create_query->attach)
            {
                create_query->has_attach_from_path = false;
                create_query->attach_from_path.clear();
            }
        }
        fuzzCreateQuery(*create_query);
    }
    else if (auto * drop_query = typeid_cast<ASTDropQuery *>(mutableNode(ast)))
    {
        /// Cycle between DROP / DETACH / TRUNCATE. The [ALL] TABLES form parses only for TRUNCATE and
        /// multiple table names only for DROP, so skip the flip when either is present.
        const bool multi_table = drop_query->database_and_tables && drop_query->database_and_tables->children.size() > 1;
        if (!drop_query->has_tables && !drop_query->has_all && !multi_table && fuzz_rand() % 100 == 0)
        {
            /// DETACH of a TEMPORARY table is always rejected (SYNTAX_ERROR), so keep DROP / TRUNCATE for it.
            if (drop_query->isTemporary())
                drop_query->kind = (fuzz_rand() % 2) ? ASTDropQuery::Truncate : ASTDropQuery::Drop;
            else
                drop_query->kind = static_cast<ASTDropQuery::Kind>(fuzz_rand() % 3);
            /// TRUNCATE DICTIONARY / VIEW does not reparse
            if (drop_query->kind == ASTDropQuery::Truncate)
            {
                drop_query->is_dictionary = false;
                drop_query->is_view = false;
            }
            /// PERMANENTLY parses only for DETACH
            if (drop_query->kind != ASTDropQuery::Detach)
                drop_query->permanently = false;
        }
        if (fuzz_rand() % 20 == 0)
            drop_query->if_exists = !drop_query->if_exists;
        /// DROP IF EMPTY: only drops when the table has no rows
        if (drop_query->kind == ASTDropQuery::Drop && fuzz_rand() % 20 == 0)
            drop_query->if_empty = !drop_query->if_empty;
        /// Rotate the object kind (TABLE / VIEW / DICTIONARY); mismatches are rejected cleanly
        if (drop_query->kind != ASTDropQuery::Truncate && drop_query->table && !drop_query->isTemporary() && fuzz_rand() % 20 == 0)
        {
            const int obj = fuzz_rand() % 3;
            drop_query->is_dictionary = obj == 1;
            drop_query->is_view = obj == 2;
        }
        /// DETACH TEMPORARY is rejected outright and DROP TEMPORARY resolves only against session
        /// temporary tables, so adding TEMPORARY to a regular db.t target just yields SYNTAX_ERROR /
        /// UNKNOWN_TABLE. Only clear the flag from an already-temporary target (a valid regular drop).
        if (drop_query->isTemporary() && fuzz_rand() % 20 == 0)
            drop_query->setIsTemporary(false);
        /// TRUNCATE [ALL] TABLES FROM: flip the ALL modifier and the LIKE pattern flags
        if (drop_query->has_tables)
        {
            if (fuzz_rand() % 20 == 0)
                drop_query->has_all = !drop_query->has_all;
            if (!drop_query->like.empty())
            {
                if (fuzz_rand() % 20 == 0)
                    drop_query->not_like = !drop_query->not_like;
                if (fuzz_rand() % 20 == 0)
                    drop_query->case_insensitive_like = !drop_query->case_insensitive_like;
                if (fuzz_rand() % 20 == 0)
                    drop_query->like = makeFuzzedLikePattern();
            }
        }
        /// Multi-table DROP t1, t2: remove, duplicate or shuffle entries (table identifiers
        /// only — the formatter rejects anything else). Growing the list is DROP-only.
        if (drop_query->database_and_tables)
        {
            auto & tabs = drop_query->database_and_tables->assumeMutableRef().children;
            if (tabs.size() > 1 && fuzz_rand() % 50 == 0)
                tabs.erase(tabs.begin() + fuzz_rand() % tabs.size());
            if (drop_query->kind == ASTDropQuery::Drop && !tabs.empty() && fuzz_rand() % 50 == 0)
                tabs.insert(tabs.begin() + fuzz_rand() % (tabs.size() + 1), tabs[fuzz_rand() % tabs.size()]->clone());
            if (tabs.size() > 1 && fuzz_rand() % 50 == 0)
                std::shuffle(tabs.begin(), tabs.end(), fuzz_rand);
        }
        /// DETACH PERMANENTLY: object survives server restart without re-attach
        if (drop_query->kind == ASTDropQuery::Detach && fuzz_rand() % 30 == 0)
            drop_query->permanently = !drop_query->permanently;
        /// DROP SYNC: wait for all mutations/merges to finish before returning
        if (drop_query->kind == ASTDropQuery::Drop && fuzz_rand() % 20 == 0)
            drop_query->sync = !drop_query->sync;
        /// Empty the table with `ALTER TABLE ... DELETE WHERE 1` or the lightweight `DELETE FROM ... WHERE 1` instead
        if (drop_query->kind == ASTDropQuery::Truncate && drop_query->table && !drop_query->has_tables && fuzz_rand() % 30 == 0)
        {
            debug_visited_nodes.erase(ast.get());
            auto alter = lightweightToAlterMutation(
                *drop_query, drop_query->cluster, ASTAlterCommand::DELETE, make_intrusive<ASTLiteral>(1), nullptr, nullptr, nullptr);
            auto lightweight = fuzz_rand() % 2 == 0 ? alterMutationToLightweight(alter->as<ASTAlterQuery &>()) : nullptr;
            ast = lightweight ? lightweight : alter;
        }
        /// Turn a single-table DROP into UNDROP TABLE for the same target. Exercises the Atomic
        /// database delayed-cleanup / UUID-resurrection path (undrop only makes sense right after a
        /// drop, so replacing an emitted DROP is a natural place to probe it).
        else if (drop_query->kind == ASTDropQuery::Drop && !drop_query->is_dictionary && !drop_query->is_view && !drop_query->isTemporary()
            && drop_query->table && !drop_query->database_and_tables && fuzz_rand() % 50 == 0)
        {
            auto undrop = make_intrusive<ASTUndropQuery>();
            if (!drop_query->getDatabase().empty())
                undrop->setDatabase(drop_query->getDatabase());
            undrop->setTable(drop_query->getTable());
            if (drop_query->uuid != UUIDHelpers::Nil)
                undrop->uuid = drop_query->uuid;
            debug_visited_nodes.erase(ast.get());
            ast = std::move(undrop);
        }
    }
    else if (auto * create_index_query = typeid_cast<ASTCreateIndexQuery *>(mutableNode(ast)))
    {
        fuzzTableName(*create_index_query);
        /// Apply the same index-specific mutations as CREATE TABLE and ALTER TABLE ADD INDEX
        if (create_index_query->index_decl)
            if (auto * idx = create_index_query->index_decl->assumeMutableRef().as<ASTIndexDeclaration>())
                fuzzIndexDeclaration(*idx);
        if (fuzz_rand() % 20 == 0)
            create_index_query->if_not_exists = !create_index_query->if_not_exists;
        fuzzChildrenWithAlias(*create_index_query, create_index_query->index_decl);
    }
    else if (auto * drop_index_query = typeid_cast<ASTDropIndexQuery *>(mutableNode(ast)))
    {
        fuzzTableName(*drop_index_query);
        if (fuzz_rand() % 20 == 0)
            drop_index_query->if_exists = !drop_index_query->if_exists;
        /// Every child is a bare identifier, and `fuzz` has no branch for those, so there is nothing
        /// here to recurse into.
    }
    else if (auto * insert_query = typeid_cast<ASTInsertQuery *>(mutableNode(ast)))
    {
        /// The inline data is never rewritten, so its pointers into the original query text stay valid;
        /// the per-table copies `getQueriesForFuzzedTables` emits are unfuzzed.
        fuzzTableName(*insert_query);
        /// Insert through `remote` or `cluster` over loopback, with a sharding key so that several shards can be
        /// written, or back into the table such a function names
        if (const auto * table_ident = insert_query->table ? insert_query->table->as<ASTIdentifier>() : nullptr;
            table_ident && !table_ident->isParam() && !insert_query->table_function && fuzz_rand() % 40 == 0)
        {
            const auto * database_ident = insert_query->database ? insert_query->database->as<ASTIdentifier>() : nullptr;
            if (!insert_query->database || (database_ident && !database_ident->isParam()))
            {
                ASTs args = {makeDatabaseArgument(insert_query->getDatabase()), make_intrusive<ASTLiteral>(insert_query->getTable())};
                if (fuzz_rand() % 2 == 0)
                    args.push_back(makeShardingKey());
                insert_query->setDatabase("");
                insert_query->setTable("");
                insert_query->set(insert_query->table_function, makeLoopbackTableFunction(args));
            }
        }
        else if (insert_query->table_function && fuzz_rand() % 40 == 0)
        {
            const auto name_of = [](const ASTPtr & arg) -> std::optional<String>
            {
                if (const auto * lit = arg->as<ASTLiteral>(); lit && lit->value.getType() == Field::Types::String)
                    return lit->value.safeGet<String>();
                if (const auto * ident = arg->as<ASTIdentifier>(); ident && !ident->isParam())
                    return ident->name();
                return {};
            };
            const auto * table_fn = insert_query->table_function->as<ASTFunction>();
            /// `remote(addresses, database, table[, ...])` or `cluster(name, database, table[, ...])`
            if (table_fn && (remoteFuncs().contains(table_fn->name) || clusterNameFuncs().contains(table_fn->name)) && table_fn->arguments
                && table_fn->arguments->children.size() >= 3)
            {
                const auto & args = table_fn->arguments->children;
                const auto database = tryGetFunctionName(args[1]) == "currentDatabase" ? std::optional<String>(String()) : name_of(args[1]);
                const auto table = name_of(args[2]);
                if (database && table && !table->empty())
                {
                    /// `PARTITION BY` is only accepted after a table function
                    insert_query->reset(insert_query->table_function);
                    insert_query->reset(insert_query->partition_by);
                    insert_query->setDatabase(*database);
                    insert_query->setTable(*table);
                }
            }
        }
        /// A `SELECT` of the inserted `SELECT ... UNION ...` with a non-empty list, or nullptr
        const auto random_inserted_select = [&]() -> ASTSelectQuery *
        {
            const auto * select_union = insert_query->select ? insert_query->select->as<ASTSelectWithUnionQuery>() : nullptr;
            if (!select_union || !select_union->list_of_selects || select_union->list_of_selects->children.empty())
                return nullptr;
            const auto & selects = select_union->list_of_selects->children;
            auto * select_query = selects[fuzz_rand() % selects.size()]->assumeMutableRef().as<ASTSelectQuery>();
            return select_query && select_query->select() && !select_query->select()->children.empty() ? select_query : nullptr;
        };
        /// Wrap a value of the `SELECT` list in a scalar subquery, keeping its alias outside
        if (fuzz_rand() % 10 == 0)
        {
            if (auto * select_query = random_inserted_select())
            {
                auto & value = select_query->select()->assumeMutableRef().children[fuzz_rand() % select_query->select()->children.size()];
                /// Asterisks and column matchers have no alias and can't be a scalar subquery
                if (const auto * with_alias = dynamic_cast<const ASTWithAlias *>(value.get()))
                {
                    const String alias = with_alias->alias;
                    auto inner = value->clone();
                    inner->setAlias("");
                    auto subquery = makeScalarSubquery(std::move(inner));
                    subquery->setAlias(alias);
                    value = std::move(subquery);
                }
            }
        }
        /// Remove a column from the explicit column list (exercises DEFAULT filling)
        if (insert_query->columns && insert_query->columns->children.size() > 1 && fuzz_rand() % 100 == 0)
        {
            insert_query->columns->assumeMutableRef().children.erase(
                insert_query->columns->children.begin() + fuzz_rand() % insert_query->columns->children.size());
        }
        /// Drop the column list, repeat a column, add a column of the pool that the table may lack, or put a matcher such as
        /// `*`, `* EXCEPT (c)` or `COLUMNS('re')` in it
        if (insert_query->columns && !insert_query->columns->children.empty() && fuzz_rand() % 50 == 0)
        {
            auto & listed = insert_query->columns->assumeMutableRef().children;
            switch (fuzz_rand() % 4)
            {
                case 0:
                    insert_query->reset(insert_query->columns);
                    break;
                case 1:
                    listed.push_back(listed[fuzz_rand() % listed.size()]->clone());
                    break;
                case 2:
                    if (const auto * column = getRandomColumnIdentifier())
                        listed.insert(listed.begin() + fuzz_rand() % (listed.size() + 1), column->clone());
                    break;
                default:
                    listed[fuzz_rand() % listed.size()] = makeFuzzedAsteriskLikeMatcher();
                    break;
            }
        }
        else if (!insert_query->columns && fuzz_rand() % 50 == 0)
        {
            auto listed = make_intrusive<ASTExpressionList>();
            if (fuzz_rand() % 2 == 0)
            {
                listed->children.push_back(makeFuzzedAsteriskLikeMatcher());
            }
            else
            {
                for (size_t i = 0, n = 1 + fuzz_rand() % 3; i < n; ++i)
                    if (const auto * column = getRandomColumnIdentifier())
                        listed->children.push_back(column->clone());
            }
            if (!listed->children.empty())
                insert_query->set(insert_query->columns, listed);
        }
        /// Read the `SELECT` through a subquery, or sort one of its `SELECT`s by a position: both change the inserted blocks
        if (insert_query->select && fuzz_rand() % 30 == 0)
        {
            if (fuzz_rand() % 2 == 0)
            {
                insert_query->replace(insert_query->select, wrapSelectInSubquery(insert_query->select));
            }
            else if (auto * select_query = random_inserted_select())
            {
                const UInt64 position = 1 + fuzz_rand() % select_query->select()->children.size();
                addOrderBy(*select_query, make_intrusive<ASTLiteral>(position), fuzz_rand() % 2 == 0 ? 1 : -1);
            }
        }
        /// `FROM INFILE`: swap the compression method, or drop `COMPRESSION` so it is taken from the file extension
        if (insert_query->infile && fuzz_rand() % 10 == 0)
        {
            insert_query->reset(insert_query->compression);
            if (fuzz_rand() % 4 != 0)
                insert_query->set(insert_query->compression, make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, compressionMethods())));
        }
        /// Swap format string — only safe when there is no inline data
        if (!insert_query->hasInlinedData() && !insert_query->format.empty() && fuzz_rand() % 20 == 0)
        {
            insert_query->format = insertFormats()[fuzz_rand() % insertFormats().size()];
        }
        /// Occasionally drop inline SETTINGS
        if (insert_query->settings_ast && fuzz_rand() % 100 == 0)
        {
            insert_query->reset(insert_query->settings_ast);
        }
        /// Shuffle the explicit column list (permutes the column <-> value mapping)
        if (insert_query->columns && insert_query->columns->children.size() > 1 && fuzz_rand() % 50 == 0)
        {
            auto & listed = insert_query->columns->assumeMutableRef().children;
            std::shuffle(listed.begin(), listed.end(), fuzz_rand);
        }
        /// Drop `RETURNING (SELECT ...)`, or add one reading `*`, `count()` or a listed column of the target table
        if (insert_query->returning && fuzz_rand() % 20 == 0)
        {
            insert_query->reset(insert_query->returning);
        }
        else if (!insert_query->returning && insert_query->table && fuzz_rand() % 30 == 0)
        {
            auto select_list = make_intrusive<ASTExpressionList>();
            if (insert_query->columns && !insert_query->columns->children.empty() && fuzz_rand() % 3 == 0)
                select_list->children.push_back(
                    insert_query->columns->children[fuzz_rand() % insert_query->columns->children.size()]->clone());
            else if (fuzz_rand() % 2 == 0)
                select_list->children.push_back(makeASTFunction("count"));
            else
                select_list->children.push_back(make_intrusive<ASTAsterisk>());

            auto select_query = make_intrusive<ASTSelectQuery>();
            select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_list));
            select_query->replaceDatabaseAndTable(insert_query->getDatabase(), insert_query->getTable());

            insert_query->set(insert_query->returning, makeSelectWithUnion({std::move(select_query)}));
        }
        /// INSERT INTO FUNCTION: drop `PARTITION BY`, or add a listed column, a column-like or a stateful expression
        if (insert_query->table_function && insert_query->partition_by && fuzz_rand() % 20 == 0)
        {
            insert_query->reset(insert_query->partition_by);
        }
        else if (insert_query->table_function && !insert_query->partition_by && fuzz_rand() % 30 == 0)
        {
            MutableASTPtr expr;
            const auto option = fuzz_rand() % 2;

            if (option == 0 && insert_query->columns && !insert_query->columns->children.empty())
                expr = insert_query->columns->children[fuzz_rand() % insert_query->columns->children.size()]->clone();
            /// A listed matcher is no expression
            if (!dynamic_cast<const ASTWithAlias *>(expr.get()))
                expr = getRandomColumnLike();
            if (expr && fuzz_rand() % 5 == 0)
                expr = makeScalarSubquery(expr);
            if (expr)
            {
                /// Printed in parentheses, otherwise `c0 (c0, c1)` parses back as a call
                expr->setParenthesized(true);
                insert_query->set(insert_query->partition_by, expr);
            }
            /// Without `{_partition_id}` in the path, `file` and `url` ignore the clause. Add it to the first
            /// path argument, positional or `filename`/`url`/`path`/`blob_path` key-value, when it has no glob
            static const std::unordered_set<String> partitioned_writers = {"file", "url", "s3", "gcs", "azureBlobStorage", "hdfs"};
            const auto * tf_fn = insert_query->table_function->as<ASTFunction>();
            if (expr && tf_fn && tf_fn->arguments && partitioned_writers.contains(tf_fn->name) && fuzz_rand() % 4 != 0)
            {
                for (const auto & arg : tf_fn->arguments->children)
                {
                    ASTLiteral * path_literal = arg->assumeMutableRef().as<ASTLiteral>();
                    if (const auto * eq = arg->as<ASTFunction>(); eq && eq->name == "equals" && eq->arguments && eq->arguments->children.size() == 2)
                    {
                        const auto * key = eq->arguments->children[0]->as<ASTIdentifier>();
                        if (key && (key->name() == "filename" || key->name() == "url" || key->name() == "path" || key->name() == "blob_path"))
                            path_literal = eq->arguments->children[1]->assumeMutableRef().as<ASTLiteral>();
                    }
                    if (path_literal && path_literal->value.getType() == Field::Types::String)
                    {
                        String path = path_literal->value.safeGet<String>();
                        if (path.find_first_of("*?{") == String::npos)
                        {
                            const size_t slash = path.rfind('/');
                            const size_t dot = path.rfind('.');
                            path.insert((dot != String::npos && (slash == String::npos || dot > slash)) ? dot : path.size(), "_{_partition_id}");
                            path_literal->value = Field(path);
                        }
                        break;
                    }
                }
            }
        }
        /// INSERT INTO FUNCTION: swap the table function within its group
        fuzzTableFunctionName(insert_query->table_function);
        /// The table function and PARTITION BY can be replaced (e.g. by the -State wrappers), the others are names, lists or deep queries
        for (auto & child : insert_query->children)
        {
            const bool is_table_function = child == insert_query->table_function;
            const bool is_partition_by = child == insert_query->partition_by;
            fuzz(child);
            if (is_table_function)
                insert_query->table_function = child;
            if (is_partition_by)
                insert_query->partition_by = child;
        }

        /// Wrap an `INSERT ... SELECT` into a plain table in `EXPLAIN PLAN` / `EXPLAIN PIPELINE`
        /// (the non-executing kinds) to exercise the insert-select pipeline planner.
        if (insert_query->select && !insert_query->hasInlinedData() && !insert_query->infile && !insert_query->table_function
            && current_ast_depth <= 1 && fuzz_rand() % 40 == 0)
        {
            const auto kind = fuzz_rand() % 2 == 0 ? ASTExplainQuery::ExplainKind::QueryPlan : ASTExplainQuery::ExplainKind::QueryPipeline;
            auto explain = make_intrusive<ASTExplainQuery>(kind);

            auto settings_ast = make_intrusive<ASTSetQuery>();
            settings_ast->is_standalone = false;
            fuzzExplainSettings(*settings_ast, kind);
            explain->setSettings(settings_ast);

            explain->setExplainedQuery(ast);
            debug_visited_nodes.erase(ast.get());
            ast = explain;
        }
    }
    else if (auto * delete_query = typeid_cast<ASTDeleteQuery *>(mutableNode(ast)))
    {
        fuzzTableName(*delete_query);
        fuzzMandatoryPredicate(delete_query->predicate, delete_query->children);
        fuzzInPartition(*delete_query, fuzz_rand);
        fuzzChildrenAndUpdatePointers(*delete_query);
        /// Occasionally rewrite into the equivalent `ALTER TABLE ... DELETE` mutation
        if (delete_query->table && delete_query->predicate && fuzz_rand() % 10 == 0)
        {
            debug_visited_nodes.erase(ast.get());
            ast = fuzzMutationForm(lightweightToAlterMutation(
                *delete_query,
                delete_query->cluster,
                ASTAlterCommand::DELETE,
                delete_query->predicate,
                delete_query->partition,
                delete_query->partitions,
                nullptr));
        }
    }
    else if (auto * update_query = typeid_cast<ASTUpdateQuery *>(mutableNode(ast)))
    {
        fuzzTableName(*update_query);
        fuzzMandatoryPredicate(update_query->predicate, update_query->children);
        if (update_query->assignments)
            fuzzAssignments(update_query->assignments->assumeMutableRef().children);
        fuzzInPartition(*update_query, fuzz_rand);
        fuzzChildrenAndUpdatePointers(*update_query);
        /// Occasionally rewrite into the equivalent `ALTER TABLE ... UPDATE` mutation
        if (update_query->table && update_query->predicate && update_query->assignments && fuzz_rand() % 10 == 0)
        {
            debug_visited_nodes.erase(ast.get());
            ast = fuzzMutationForm(lightweightToAlterMutation(
                *update_query,
                update_query->cluster,
                ASTAlterCommand::UPDATE,
                update_query->predicate,
                update_query->partition,
                update_query->partitions,
                update_query->assignments));
        }
    }
    else if (auto * alter_query = typeid_cast<ASTAlterQuery *>(mutableNode(ast)))
    {
        fuzzTableName(*alter_query);
        if (alter_query->command_list)
        {
            auto & cmds = mutableNode(alter_query->command_list)->children;
            /// Remove a random command from a multi-command ALTER (exercises partial-ALTER paths)
            if (cmds.size() > 1 && fuzz_rand() % 100 == 0)
                cmds.erase(cmds.begin() + fuzz_rand() % cmds.size());
            /// Duplicate a command; both copies are fuzzed independently below and may diverge
            if (!cmds.empty() && fuzz_rand() % 100 == 0)
                cmds.insert(cmds.begin() + fuzz_rand() % (cmds.size() + 1), cmds[fuzz_rand() % cmds.size()]->clone());
            /// Permute the command order (commands within one ALTER are order-sensitive)
            if (cmds.size() > 1 && fuzz_rand() % 100 == 0)
                std::shuffle(cmds.begin(), cmds.end(), fuzz_rand);
        }
        fuzz(alter_query->children);
        /// Occasionally rewrite a single-command DELETE / UPDATE mutation into the lightweight form
        if (fuzz_rand() % 10 == 0)
        {
            if (auto lightweight = alterMutationToLightweight(*alter_query))
            {
                debug_visited_nodes.erase(ast.get());
                ast = lightweight;
            }
        }
    }
    else if (auto * alter_cmd = typeid_cast<ASTAlterCommand *>(mutableNode(ast)))
    {
        /// Replace a raw-pointer member expression (order_by/sample_by/ttl/...) that is also owned
        /// in `children`: swap the child slot and repoint the member so the two stay in sync.
        /// The new node is fuzzed by the recursive fuzzChildrenAndUpdatePointers(*alter_cmd) at the end of this branch.
        auto replaceCommandMember = [&](const IAST *& member, ASTPtr new_node)
        {
            if (!member || !new_node)
                return;
            for (auto & child : alter_cmd->children)
            {
                if (child.get() == member)
                {
                    child = new_node;
                    member = child.get();
                    return;
                }
            }
        };

        /// `part` picks the payload grammar: `ParserPartition` for PARTITION, a string part name
        /// for PART. The formatter only swaps the keyword, so turning the flag on must install a
        /// name too; off needs nothing, since a part name is already a partition expression.
        auto flipPartFlag = [&]
        {
            if (!alter_cmd->partition)
                return;
            if (!alter_cmd->part)
                replaceCommandMember(alter_cmd->partition, makeFuzzedPartName());
            alter_cmd->part = !alter_cmd->part;
            /// Only `DROP DETACHED PART` takes `LIKE`
            alter_cmd->part_like = false;
        };

        switch (alter_cmd->type)
        {
            case ASTAlterCommand::DELETE:
            case ASTAlterCommand::UPDATE:
                /// WHERE predicate is mandatory — replace or permute, never remove
                if (alter_cmd->predicate)
                {
                    for (auto & child : alter_cmd->children)
                    {
                        if (child.get() == alter_cmd->predicate)
                        {
                            fuzzMandatoryPredicate(child, alter_cmd->children);
                            alter_cmd->predicate = child.get();
                            break;
                        }
                    }
                }
                if (alter_cmd->type == ASTAlterCommand::UPDATE && alter_cmd->update_assignments)
                    fuzzAssignments(mutableNode(alter_cmd->update_assignments)->children);
                fuzzInPartition(*alter_cmd, fuzz_rand);
                if (fuzz_rand() % 30 == 0)
                    swapDeleteUpdate(*alter_cmd);
                break;
            case ASTAlterCommand::ADD_COLUMN:
            case ASTAlterCommand::MODIFY_COLUMN:
                /// fuzzColumnDeclaration is normally only called from fuzzCreateQuery;
                /// exercise it here too so ALTER ADD/MODIFY COLUMN paths get the same coverage
                if (alter_cmd->col_decl)
                    if (auto * col = alter_cmd->col_decl->assumeMutableRef().as<ASTColumnDeclaration>())
                    {
                        fuzzColumnDeclaration(*col);
                        /// `MODIFY COLUMN <subcolumn> CODEC(...)` and `... REMOVE CODEC` change the codec of one stream
                        if (alter_cmd->type == ASTAlterCommand::MODIFY_COLUMN && (col->getCodec() || alter_cmd->remove_property == "CODEC")
                            && fuzz_rand() % 10 == 0)
                            fuzzCodecTarget(col->name);
                    }
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->first = !alter_cmd->first;
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->if_not_exists = !alter_cmd->if_not_exists;
                break;
            case ASTAlterCommand::DROP_COLUMN:
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->clear_column = !alter_cmd->clear_column;
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->if_exists = !alter_cmd->if_exists;
                break;
            case ASTAlterCommand::ADD_INDEX:
                /// Apply the same index-specific mutations as fuzzCreateQuery does for CREATE TABLE
                if (alter_cmd->index_decl)
                    if (auto * idx = alter_cmd->index_decl->assumeMutableRef().as<ASTIndexDeclaration>())
                        fuzzIndexDeclaration(*idx);
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->first = !alter_cmd->first;
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->if_not_exists = !alter_cmd->if_not_exists;
                break;
            case ASTAlterCommand::DROP_INDEX:
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->clear_index = !alter_cmd->clear_index;
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->if_exists = !alter_cmd->if_exists;
                break;
            case ASTAlterCommand::ADD_CONSTRAINT:
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->if_not_exists = !alter_cmd->if_not_exists;
                break;
            case ASTAlterCommand::ADD_PROJECTION:
            case ASTAlterCommand::MODIFY_PROJECTION:
                /// Apply the same projection-specific mutations as fuzzCreateQuery
                if (alter_cmd->projection_decl)
                    if (auto * proj = alter_cmd->projection_decl->assumeMutableRef().as<ASTProjectionDeclaration>())
                        fuzzProjectionDeclaration(*proj);
                if (fuzz_rand() % 20 == 0)
                {
                    if (alter_cmd->type == ASTAlterCommand::ADD_PROJECTION)
                        alter_cmd->if_not_exists = !alter_cmd->if_not_exists;
                    else
                        alter_cmd->if_exists = !alter_cmd->if_exists;
                }
                /// Both take the same declaration. `MODIFY` has no `FIRST` / `AFTER`, so flip only without them.
                if (fuzz_rand() % 20 == 0)
                {
                    if (alter_cmd->type == ASTAlterCommand::MODIFY_PROJECTION)
                    {
                        alter_cmd->type = ASTAlterCommand::ADD_PROJECTION;
                        alter_cmd->if_not_exists = std::exchange(alter_cmd->if_exists, false);
                    }
                    else if (!alter_cmd->first && !alter_cmd->projection)
                    {
                        alter_cmd->type = ASTAlterCommand::MODIFY_PROJECTION;
                        alter_cmd->if_exists = std::exchange(alter_cmd->if_not_exists, false);
                    }
                }
                break;
            case ASTAlterCommand::DROP_PROJECTION:
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->clear_projection = !alter_cmd->clear_projection;
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->if_exists = !alter_cmd->if_exists;
                break;
            case ASTAlterCommand::ADD_STATISTICS:
            case ASTAlterCommand::MODIFY_STATISTICS:
                /// Stat type fuzzing is handled by the ASTStatisticsDeclaration dispatch in fuzz().
                break;
            case ASTAlterCommand::DROP_STATISTICS:
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->clear_statistics = !alter_cmd->clear_statistics;
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->if_exists = !alter_cmd->if_exists;
                break;
            case ASTAlterCommand::RESET_SETTING:
                /// Occasionally drop a setting name from the reset list
                if (alter_cmd->settings_resets && alter_cmd->settings_resets->children.size() > 1 && fuzz_rand() % 20 == 0)
                {
                    auto & resets = mutableNode(alter_cmd->settings_resets)->children;
                    resets.erase(resets.begin() + fuzz_rand() % resets.size());
                }
                break;
            case ASTAlterCommand::REPLACE_PARTITION:
                /// Toggle between REPLACE PARTITION FROM and ATTACH PARTITION FROM
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->replace = !alter_cmd->replace;
                break;
            case ASTAlterCommand::DROP_PARTITION:
            case ASTAlterCommand::ATTACH_PARTITION:
            case ASTAlterCommand::DROP_DETACHED_PARTITION:
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->detach = !alter_cmd->detach;
                if (fuzz_rand() % 20 == 0)
                    flipPartFlag();
                /// `DROP DETACHED PART 'name'` <-> `DROP DETACHED PART LIKE 'pattern'`
                if (alter_cmd->type == ASTAlterCommand::DROP_DETACHED_PARTITION && alter_cmd->part && fuzz_rand() % 5 == 0)
                {
                    static const Strings part_patterns = {"%", R"(%\_0)", R"(%\_1\_1\_%)", "all%", "broken%", R"(all\_1\_1\__)"};

                    alter_cmd->part_like = fuzz_rand() % 4 != 0;
                    ASTPtr name = makeFuzzedPartName();
                    if (alter_cmd->part_like)
                        name = make_intrusive<ASTLiteral>(
                            fuzz_rand() % 5 == 0 ? makeFuzzedLikePattern() : pickRandomly(fuzz_rand, part_patterns));
                    replaceCommandMember(alter_cmd->partition, std::move(name));
                }
                break;
            case ASTAlterCommand::MOVE_PARTITION:
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->detach = !alter_cmd->detach;
                if (fuzz_rand() % 20 == 0)
                    flipPartFlag();
                /// Cycle move destination type. `TO TABLE` needs a destination table to render.
                if (fuzz_rand() % 10 == 0)
                {
                    static constexpr DataDestinationType dest_types[] = {
                        DataDestinationType::DISK,
                        DataDestinationType::VOLUME,
                        DataDestinationType::SHARD,
                        DataDestinationType::TABLE,
                    };
                    const DataDestinationType picked = dest_types[fuzz_rand() % std::size(dest_types)];
                    if (picked != DataDestinationType::TABLE || !alter_cmd->to_table.empty())
                        alter_cmd->move_destination_type = picked;
                }
                /// `TO SHARD` parses only after MOVE PART and `TO TABLE` only after MOVE PARTITION,
                /// so the flag follows the destination: either mutation above can otherwise leave a
                /// pair that no grammar branch accepts.
                if (alter_cmd->move_destination_type == DataDestinationType::SHARD && !alter_cmd->part)
                    flipPartFlag();
                else if (alter_cmd->move_destination_type == DataDestinationType::TABLE && alter_cmd->part)
                    flipPartFlag();
                break;
            case ASTAlterCommand::DROP_CONSTRAINT:
            case ASTAlterCommand::MODIFY_CONSTRAINT:
            case ASTAlterCommand::COMMENT_COLUMN:
            case ASTAlterCommand::RENAME_COLUMN:
            case ASTAlterCommand::MATERIALIZE_COLUMN:
            case ASTAlterCommand::MATERIALIZE_INDEX:
            case ASTAlterCommand::MATERIALIZE_PROJECTION:
            case ASTAlterCommand::MATERIALIZE_STATISTICS:
            case ASTAlterCommand::MATERIALIZE_TTL:
                /// IN PARTITION sub-expressions are exercised via the recursive fuzzChildrenAndUpdatePointers(*alter_cmd) below.
                if (fuzz_rand() % 20 == 0)
                    alter_cmd->if_exists = !alter_cmd->if_exists;
                break;
            case ASTAlterCommand::FREEZE_PARTITION:
            case ASTAlterCommand::FREEZE_ALL:
            case ASTAlterCommand::UNFREEZE_PARTITION:
            case ASTAlterCommand::UNFREEZE_ALL:
                /// Occasionally rotate the freeze backup name to exercise unrelated-name paths.
                if (fuzz_rand() % 50 == 0)
                    alter_cmd->with_name = "freeze_" + std::to_string(fuzz_rand() % 10);
                break;
            case ASTAlterCommand::EXECUTE_COMMAND:
                /// Occasionally swap the EXECUTE command name between the two registered commands.
                if (fuzz_rand() % 30 == 0)
                {
                    static const Strings real_execute_commands = {"expire_snapshots", "remove_orphan_files"};
                    alter_cmd->execute_command_name = pickRandomly(fuzz_rand, real_execute_commands);
                }
                /// Set or replace a named argument of the Iceberg command
                if (alter_cmd->execute_args && fuzz_rand() % 5 == 0)
                {
                    static const Strings retention_periods = {"0ms", "250ms", "1s", "15s", "30m", "12h", "3d"};
                    static const Strings locations = {"", "data/", "metadata/", "nonexistent/"};
                    String key;
                    ASTPtr value;
                    switch (fuzz_rand() % 4)
                    {
                        case 0:
                            key = "dry_run";
                            value = make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 2));
                            break;
                        case 1:
                            key = "retain_last";
                            value = make_intrusive<ASTLiteral>(UInt64(fuzz_rand() % 6));
                            break;
                        case 2:
                            key = "retention_period";
                            value = make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, retention_periods));
                            break;
                        default:
                            key = "location";
                            value = make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, locations));
                            break;
                    }
                    auto & args = mutableNode(alter_cmd->execute_args)->children;
                    args.erase(
                        std::remove_if(
                            args.begin(),
                            args.end(),
                            [&](const ASTPtr & arg)
                            {
                                const auto * eq = arg->as<ASTFunction>();
                                const auto * name = eq && eq->name == "equals" && eq->arguments && !eq->arguments->children.empty()
                                    ? eq->arguments->children[0]->as<ASTIdentifier>()
                                    : nullptr;
                                return name && name->name() == key;
                            }),
                        args.end());
                    args.push_back(makeASTFunction("equals", make_intrusive<ASTIdentifier>(key), std::move(value)));
                }
                break;
            case ASTAlterCommand::MODIFY_ORDER_BY:
            case ASTAlterCommand::MODIFY_SAMPLE_BY:
                /// Occasionally swap the whole key expression for a random one. Child recursion only
                /// mutates the existing expression's insides; this replaces the whole key, and invalid
                /// keys (non-deterministic, wrong type) exercise the key-validation paths.
                if (fuzz_rand() % 20 == 0)
                    replaceCommandMember(
                        alter_cmd->type == ASTAlterCommand::MODIFY_ORDER_BY ? alter_cmd->order_by : alter_cmd->sample_by,
                        getRandomColumnLike());
                /// MODIFY SAMPLE BY -> REMOVE SAMPLE BY (the stale sample_by child is not rendered)
                else if (alter_cmd->type == ASTAlterCommand::MODIFY_SAMPLE_BY && fuzz_rand() % 20 == 0)
                    alter_cmd->type = ASTAlterCommand::REMOVE_SAMPLE_BY;
                break;
            case ASTAlterCommand::REMOVE_SAMPLE_BY:
                /// REMOVE SAMPLE BY -> MODIFY SAMPLE BY with a synthesized key
                if (fuzz_rand() % 20 == 0)
                {
                    if (!alter_cmd->sample_by)
                        if (ASTPtr new_sample = getRandomColumnLike())
                            alter_cmd->sample_by = alter_cmd->children.emplace_back(std::move(new_sample)).get();
                    if (alter_cmd->sample_by)
                        alter_cmd->type = ASTAlterCommand::MODIFY_SAMPLE_BY;
                }
                break;
            case ASTAlterCommand::MODIFY_TTL:
                /// Swap the whole TTL expression; a bare column is an invalid TTL (needs Date/DateTime)
                /// and hits the TTL-expression validation path.
                if (fuzz_rand() % 20 == 0)
                    replaceCommandMember(alter_cmd->ttl, getRandomColumnLike());
                /// MODIFY TTL -> REMOVE TTL (the stale ttl child is not rendered)
                else if (fuzz_rand() % 20 == 0)
                    alter_cmd->type = ASTAlterCommand::REMOVE_TTL;
                break;
            case ASTAlterCommand::REMOVE_TTL:
                /// REMOVE TTL -> MODIFY TTL with a synthesized (usually invalid) TTL expression
                if (fuzz_rand() % 20 == 0)
                {
                    if (!alter_cmd->ttl)
                        if (ASTPtr new_ttl = getRandomColumnLike())
                            alter_cmd->ttl = alter_cmd->children.emplace_back(std::move(new_ttl)).get();
                    if (alter_cmd->ttl)
                        alter_cmd->type = ASTAlterCommand::MODIFY_TTL;
                }
                break;
            case ASTAlterCommand::APPLY_DELETED_MASK:
            case ASTAlterCommand::APPLY_PATCHES:
            case ASTAlterCommand::REWRITE_PARTS:
                /// All three carry the same payload (an optional IN PARTITION), so rotate freely
                if (fuzz_rand() % 10 == 0)
                {
                    static constexpr ASTAlterCommand::Type partition_scoped[]
                        = {ASTAlterCommand::APPLY_DELETED_MASK, ASTAlterCommand::APPLY_PATCHES, ASTAlterCommand::REWRITE_PARTS};
                    alter_cmd->type = partition_scoped[fuzz_rand() % std::size(partition_scoped)];
                }
                break;
            case ASTAlterCommand::MODIFY_SQL_SECURITY:
                if (alter_cmd->sql_security && fuzz_rand() % 5 == 0)
                    fuzzSQLSecurity(alter_cmd->sql_security->assumeMutableRef().as<ASTSQLSecurity &>());
                break;
            case ASTAlterCommand::MODIFY_COMMENT:
                /// Swap the comment string in place (empty/nasty comments exercise metadata handling).
                if (alter_cmd->comment && fuzz_rand() % 20 == 0)
                    if (auto * lit = alter_cmd->comment->assumeMutableRef().as<ASTLiteral>())
                        lit->value = fuzzField(lit->value);
                break;
            case ASTAlterCommand::MODIFY_REFRESH:
                /// The refresh member is an ASTRefreshStrategy — fuzz it the same way as at CREATE,
                /// except that `checkAlterIsPossible` refuses any change of mode, so an ALTER can
                /// never introduce `INCREMENTAL` on a view that was not created with it.
                if (alter_cmd->refresh)
                    if (auto * strategy = alter_cmd->refresh->assumeMutableRef().as<ASTRefreshStrategy>())
                        fuzzRefreshStrategy(*strategy, false);
                break;
            /// MODIFY_QUERY: the new SELECT body is an owned child, so the recursive
            /// fuzzChildrenAndUpdatePointers(*alter_cmd) at the end of this branch mutates it directly.
            /// case ASTAlterCommand::FETCH_PARTITION:
            /// Do not flip `part` here: FETCH PARTITION and FETCH PART parse different payloads
            /// (ASTPartition vs string part name), so toggling the flag breaks reparse.
            /// break;
            default: break;
        }
        fuzzChildrenAndUpdatePointers(*alter_cmd);
    }
    else if (auto * optimize_query = typeid_cast<ASTOptimizeQuery *>(mutableNode(ast)))
    {
        /// The per-table copies `getQueriesForFuzzedTables` emits are reparsed from the original
        /// text, so this is the only way a fuzzed OPTIMIZE reaches a fuzzed table.
        fuzzTableName(*optimize_query);
        if (fuzz_rand() % 20 == 0)
        {
            optimize_query->final = !optimize_query->final;
        }
        if (fuzz_rand() % 20 == 0)
        {
            optimize_query->deduplicate = !optimize_query->deduplicate;
            /// The formatter renders ` BY cols` even without DEDUPLICATE, which does not reparse
            if (!optimize_query->deduplicate && optimize_query->deduplicate_by_columns)
            {
                auto & ch = optimize_query->children;
                ch.erase(std::remove(ch.begin(), ch.end(), optimize_query->deduplicate_by_columns), ch.end());
                optimize_query->deduplicate_by_columns = {};
            }
        }
        if (fuzz_rand() % 20 == 0)
        {
            optimize_query->cleanup = !optimize_query->cleanup;
        }
        /// Toggle MANIFEST (manifest-only compaction for Iceberg tables)
        if (fuzz_rand() % 30 == 0)
        {
            optimize_query->manifest = !optimize_query->manifest;
        }
        /// Toggle DRY RUN (executes the merge without committing the result)
        if (fuzz_rand() % 20 == 0)
        {
            optimize_query->dry_run = !optimize_query->dry_run;
            /// The formatter prints PARTS ... only inside the DRY RUN branch, so a leftover
            /// parts_list would be silently dropped on reparse
            if (!optimize_query->dry_run && optimize_query->parts_list)
            {
                auto & ch = optimize_query->children;
                ch.erase(std::remove(ch.begin(), ch.end(), optimize_query->parts_list), ch.end());
                optimize_query->parts_list = {};
            }
        }
        /// The parser requires PARTS after DRY RUN, so always synthesize a missing list
        if (optimize_query->dry_run && !optimize_query->parts_list)
        {
            auto list = make_intrusive<ASTExpressionList>();
            const size_t nparts = 1 + fuzz_rand() % 2;
            for (size_t i = 0; i < nparts; ++i)
                list->children.push_back(makeFuzzedPartName());
            optimize_query->parts_list = list;
            optimize_query->children.push_back(optimize_query->parts_list);
        }
        /// The BY list only reparses as short identifiers or asterisk matchers, so shuffle or
        /// drop entries instead of generic expression fuzzing
        if (optimize_query->deduplicate_by_columns && fuzz_rand() % 20 == 0)
        {
            auto & bycols = optimize_query->deduplicate_by_columns->assumeMutableRef().children;
            if (bycols.size() > 1 && fuzz_rand() % 2 == 0)
                bycols.erase(bycols.begin() + fuzz_rand() % bycols.size());
            else
                std::shuffle(bycols.begin(), bycols.end(), fuzz_rand);
        }
        /// Synthesize DEDUPLICATE BY from short column identifiers in the pool
        else if (optimize_query->deduplicate && !optimize_query->deduplicate_by_columns && fuzz_rand() % 20 == 0)
        {
            auto cols = make_intrusive<ASTExpressionList>();
            for (const auto & entry : column_like)
            {
                const auto * id = typeid_cast<const ASTIdentifier *>(entry.second.get());
                if (id && id->isShort() && fuzz_rand() % 4 == 0)
                {
                    auto c = entry.second->clone();
                    c->setAlias("");
                    cols->children.push_back(std::move(c));
                    if (cols->children.size() >= 3)
                        break;
                }
            }
            if (!cols->children.empty())
            {
                optimize_query->deduplicate_by_columns = cols;
                optimize_query->children.push_back(optimize_query->deduplicate_by_columns);
            }
        }
        /// Recurse into the partition expression — the generic fallback is never reached for
        /// ASTOptimizeQuery, so partition sub-expressions would otherwise go unfuzzed.
        if (optimize_query->partition)
            fuzz(optimize_query->partition);
    }
    else if (auto * rename_query = typeid_cast<ASTRenameQuery *>(mutableNode(ast)))
    {
        const auto & elems = rename_query->getElements();

        /// RENAME TABLE <-> RENAME DICTIONARY: both use the same from/to table identifiers.
        if (fuzz_rand() % 10 == 0)
            rename_query->dictionary = !rename_query->dictionary;

        /// RENAME <-> EXCHANGE. EXCHANGE does not accept IF EXISTS (the parser only reads it on the
        /// non-exchange form), so only enable it when no element carries IF EXISTS; disabling is safe.
        if (fuzz_rand() % 10 == 0)
        {
            if (rename_query->exchange)
                rename_query->exchange = false;
            else if (std::none_of(elems.begin(), elems.end(), [](const auto & e) { return e.if_exists; }))
                rename_query->exchange = true;
        }

        /// No RENAME TABLE <-> RENAME DATABASE toggle: the two AST shapes are incompatible
        /// (table elements always carry table slots, database elements never do), so an in-place
        /// flip either drops identifiers on reparse or is inert. It would need an element rebuild.

        /// The from/to database and table identifiers are registered as children.
        fuzz(rename_query->children);
    }
    else if (auto * kill_query = typeid_cast<ASTKillQueryQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
        {
            static const ASTKillQueryQuery::Type kill_types[] = {
                ASTKillQueryQuery::Type::Query,
                ASTKillQueryQuery::Type::Mutation,
                ASTKillQueryQuery::Type::PartMoveToShard,
                ASTKillQueryQuery::Type::Transaction,
            };
            kill_query->type = kill_types[fuzz_rand() % std::size(kill_types)];
        }
        if (fuzz_rand() % 10 == 0)
            kill_query->sync = !kill_query->sync;
        if (fuzz_rand() % 10 == 0)
            kill_query->test = !kill_query->test;
        fuzzChildrenWithAlias(*kill_query, kill_query->where_expression);
    }
    else if (auto * explain_query = typeid_cast<ASTExplainQuery *>(mutableNode(ast)))
    {
        const auto & explained_query = explain_query->getExplainedQuery();
        /// Fuzzing EXPLAIN query to SELECT query randomly
        if (explained_query && explained_query->getQueryKind() == IAST::QueryKind::Select && fuzz_rand() % 20 == 0)
        {
            ASTPtr select_query = explain_query->getExplainedQuery()->clone();
            fuzz(select_query);
            debug_visited_nodes.erase(ast.get());
            ast = select_query;
        }
        else
        {
            fuzzExplainQuery(*explain_query);
        }
    }
    else if (auto * wdef = typeid_cast<ASTWindowDefinition *>(mutableNode(ast)))
    {
        fuzzWindowDefinition(*wdef);
        fuzzChildrenAndUpdatePointers(*wdef);
    }
    else if (auto * with_elem = typeid_cast<ASTWithElement *>(mutableNode(ast)))
    {
        /// Occasionally rename the CTE to exercise unresolved-reference paths
        if (fuzz_rand() % 200 == 0)
            with_elem->name = "cte_" + std::to_string(fuzz_rand() % 10);
        /// Toggle MATERIALIZED: makes the CTE evaluate once and cache the result
        if (fuzz_rand() % 10 == 0)
            with_elem->is_materialized = !with_elem->is_materialized;
        /// `aliases` is never registered as a child, so only `subquery` is reached here.
        fuzzChildrenWithAlias(*with_elem, with_elem->subquery);
    }
    else if (auto * interpolate_elem = typeid_cast<ASTInterpolateElement *>(mutableNode(ast)))
    {
        /// Occasionally rename the target column to exercise unresolved-column paths
        if (fuzz_rand() % 200 == 0)
            interpolate_elem->column = "c" + std::to_string(fuzz_rand() % 10);
        fuzzChildrenWithAlias(*interpolate_elem, interpolate_elem->expr);
    }
    else if (auto * assignment = typeid_cast<ASTAssignment *>(mutableNode(ast)))
    {
        /// Point the assigned column at another known column (self-assign, or a column that resolves
        /// to an ALIAS / MATERIALIZED expression — fertile ground for the mutation analyzer paths), or at a virtual column.
        if (fuzz_rand() % 20 == 0)
        {
            if (fuzz_rand() % 4 == 0)
                assignment->column_name = pickRandomly(fuzz_rand, virtualColumns());
            else if (const auto * id = getRandomColumnIdentifier())
                assignment->column_name = id->name();
        }
        /// Replace the RHS expression with a random column-like expression.
        if (!assignment->children.empty() && fuzz_rand() % 20 == 0)
            if (ASTPtr rhs = getRandomColumnLike())
                assignment->children[0] = std::move(rhs);
        /// Or compute the RHS in a scalar subquery
        if (!assignment->children.empty() && fuzz_rand() % 20 == 0)
            assignment->children[0] = makeScalarSubquery(assignment->children[0]);
        fuzz(assignment->children);
    }
    else if (auto * sample_ratio = typeid_cast<ASTSampleRatio *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 20 == 0)
        {
            static const std::vector<UInt64> sample_values = {1, 2, 5, 10, 100, 1000, 10000};
            sample_ratio->ratio.numerator = sample_values[fuzz_rand() % sample_values.size()];
        }
        if (fuzz_rand() % 20 == 0)
        {
            static const std::vector<UInt64> denom_values = {1, 2, 5, 10, 100, 1000, 10000};
            sample_ratio->ratio.denominator = denom_values[fuzz_rand() % denom_values.size()];
        }
    }
    else if (auto * apply = typeid_cast<ASTColumnsApplyTransformer *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 50 == 0)
            apply->column_name_prefix = fuzz_rand() % 2 == 0 ? "" : "f_";
        /// The lambda or the parameters of the function are among the children.
        fuzzChildrenAndUpdatePointers(*apply);
    }
    else if (auto * except_transformer = typeid_cast<ASTColumnsExceptTransformer *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 50 == 0)
            except_transformer->is_strict = !except_transformer->is_strict;
        fuzz(except_transformer->children);
    }
    else if (auto * replace_transformer = typeid_cast<ASTColumnsReplaceTransformer *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 50 == 0)
            replace_transformer->is_strict = !replace_transformer->is_strict;
        fuzz(replace_transformer->children);
    }
    else if (auto * regexp_matcher = typeid_cast<ASTColumnsRegexpMatcher *>(mutableNode(ast)))
    {
        /// Flip `COLUMNS('re')` <-> `* LIKE/ILIKE 'pattern'` to exercise the matcher parser path
        if (fuzz_rand() % 5 == 0)
            setAsteriskLikeMatcher(*regexp_matcher, fuzz_rand);
        else if (regexp_matcher->format_as_asterisk_like && fuzz_rand() % 3 == 0)
            regexp_matcher->format_as_asterisk_like = false;
        fuzz(regexp_matcher->children);
    }
    else if (auto * qualified_regexp_matcher = typeid_cast<ASTQualifiedColumnsRegexpMatcher *>(mutableNode(ast)))
    {
        /// Flip `t.COLUMNS('re')` <-> `t.* LIKE/ILIKE 'pattern'`
        if (fuzz_rand() % 5 == 0)
            setAsteriskLikeMatcher(*qualified_regexp_matcher, fuzz_rand);
        else if (qualified_regexp_matcher->format_as_asterisk_like && fuzz_rand() % 3 == 0)
            qualified_regexp_matcher->format_as_asterisk_like = false;
        fuzz(qualified_regexp_matcher->children);
    }
    else if (auto * transformer_list = typeid_cast<ASTColumnsTransformerList *>(mutableNode(ast)))
    {
        /// Every matcher below keeps its transformers in `children`, so this one case covers
        /// them all. `APPLY` transformers compose in order and an `EXCEPT` ahead of one changes
        /// the columns it sees, so the permutation is not a no-op.
        if (transformer_list->children.size() > 1 && fuzz_rand() % 10 == 0)
            std::shuffle(transformer_list->children.begin(), transformer_list->children.end(), fuzz_rand);
        fuzz(transformer_list->children);
    }
    else if (auto * asterisk = typeid_cast<ASTAsterisk *>(mutableNode(ast)))
    {
        /// Occasionally attach `APPLY` / `EXCEPT` / `REPLACE` transformers to a bare `*` so an
        /// existing `SELECT *` becomes e.g. `SELECT * EXCEPT (...) REPLACE (...)`.
        if (!asterisk->transformers && fuzz_rand() % 10 == 0)
        {
            asterisk->transformers = makeFuzzedColumnTransformers();
            asterisk->children.push_back(asterisk->transformers);
        }
        fuzz(asterisk->children);
    }
    else if (auto * qualified_asterisk = typeid_cast<ASTQualifiedAsterisk *>(mutableNode(ast)))
    {
        /// Same for a qualified `t.*`.
        if (!qualified_asterisk->transformers && fuzz_rand() % 10 == 0)
        {
            qualified_asterisk->transformers = makeFuzzedColumnTransformers();
            qualified_asterisk->children.push_back(qualified_asterisk->transformers);
        }
        fuzz(qualified_asterisk->children);
    }
    else if (auto * columns_list_matcher = typeid_cast<ASTColumnsListMatcher *>(mutableNode(ast)))
    {
        /// Same for a `COLUMNS(c1, c2)` list matcher.
        if (!columns_list_matcher->transformers && fuzz_rand() % 10 == 0)
        {
            columns_list_matcher->transformers = makeFuzzedColumnTransformers();
            columns_list_matcher->children.push_back(columns_list_matcher->transformers);
        }
        fuzz(columns_list_matcher->children);
    }
    else if (auto * qualified_columns_list_matcher = typeid_cast<ASTQualifiedColumnsListMatcher *>(mutableNode(ast)))
    {
        /// Same for a qualified `t.COLUMNS(c1, c2)` list matcher.
        if (!qualified_columns_list_matcher->transformers && fuzz_rand() % 10 == 0)
        {
            qualified_columns_list_matcher->transformers = makeFuzzedColumnTransformers();
            qualified_columns_list_matcher->children.push_back(qualified_columns_list_matcher->transformers);
        }
        fuzz(qualified_columns_list_matcher->children);
    }
    else if (auto * create_function = typeid_cast<ASTCreateSQLFunctionQuery *>(mutableNode(ast)))
    {
        /// Toggle OR REPLACE / IF NOT EXISTS flags to exercise all creation paths
        if (fuzz_rand() % 50 == 0)
            create_function->or_replace = !create_function->or_replace;
        if (fuzz_rand() % 50 == 0)
            create_function->if_not_exists = !create_function->if_not_exists;
        /// Fuzz the lambda expression body
        fuzz(create_function->children);
    }
    else if (auto * system_query = typeid_cast<ASTSystemQuery *>(mutableNode(ast)))
    {
        fuzzTableName(*system_query);
        using Type = ASTSystemQuery::Type;
        /// Toggle paired commands to exercise both code paths with the same operand.
        /// Includes START/STOP pairs, individual/bulk reload pairs, and ENABLE/DISABLE pairs.
        /// The view and background control verbs are absent, `cmd_rotation_sets` below covers them.
        if (fuzz_rand() % 20 == 0)
        {
            static const std::pair<Type, Type> toggleable_pairs[] = {
                {Type::STOP_MERGES, Type::START_MERGES},
                {Type::STOP_TTL_MERGES, Type::START_TTL_MERGES},
                {Type::STOP_FETCHES, Type::START_FETCHES},
                {Type::STOP_MOVES, Type::START_MOVES},
                {Type::STOP_REPLICATED_SENDS, Type::START_REPLICATED_SENDS},
                {Type::STOP_REPLICATION_QUEUES, Type::START_REPLICATION_QUEUES},
                {Type::STOP_REPLICATED_DDL_QUERIES, Type::START_REPLICATED_DDL_QUERIES},
                {Type::STOP_DISTRIBUTED_SENDS, Type::START_DISTRIBUTED_SENDS},
                {Type::STOP_THREAD_FUZZER, Type::START_THREAD_FUZZER},
                {Type::STOP_PULLING_REPLICATION_LOG, Type::START_PULLING_REPLICATION_LOG},
                {Type::STOP_CLEANUP, Type::START_CLEANUP},
                {Type::STOP_VIRTUAL_PARTS_UPDATE, Type::START_VIRTUAL_PARTS_UPDATE},
                {Type::STOP_REDUCE_BLOCKING_PARTS, Type::START_REDUCE_BLOCKING_PARTS},
                {Type::STOP_LISTEN, Type::START_LISTEN},
                {Type::REPLICA_UNREADY, Type::REPLICA_READY},
                {Type::LOAD_PRIMARY_KEY, Type::UNLOAD_PRIMARY_KEY},
                /* These are too slow
                {Type::RELOAD_FUNCTION, Type::RELOAD_FUNCTIONS},
                {Type::RELOAD_DICTIONARY, Type::RELOAD_DICTIONARIES},*/
                {Type::JEMALLOC_ENABLE_PROFILE, Type::JEMALLOC_DISABLE_PROFILE},
                {Type::JEMALLOC_PURGE, Type::JEMALLOC_FLUSH_PROFILE},
                {Type::FLUSH_LOGS, Type::FLUSH_ASYNC_INSERT_QUEUE},
                {Type::ALLOCATE_MEMORY, Type::FREE_MEMORY},
                {Type::RESTART_REPLICA, Type::RESTORE_REPLICA},
                {Type::RESTART_DISK, Type::CLEAR_DISK_METADATA_CACHE},
            };
            for (const auto & [a_type, b_type] : toggleable_pairs)
            {
                if (system_query->type == a_type)
                {
                    system_query->type = b_type;
                    break;
                }
                else if (system_query->type == b_type)
                {
                    system_query->type = a_type;
                    break;
                }
            }
        }
        /// Toggle IF EXISTS
        if (fuzz_rand() % 20 == 0)
            system_query->if_exists = !system_query->if_exists;
        /// Cycle through SYNC REPLICA / SYNC DATABASE REPLICA modes
        if ((system_query->type == Type::SYNC_REPLICA || system_query->type == Type::SYNC_DATABASE_REPLICA) && fuzz_rand() % 5 == 0)
        {
            static const SyncReplicaMode sync_modes[] = {
                SyncReplicaMode::DEFAULT,
                SyncReplicaMode::STRICT,
                SyncReplicaMode::LIGHTWEIGHT,
                SyncReplicaMode::PULL,
            };
            system_query->sync_replica_mode = sync_modes[fuzz_rand() % std::size(sync_modes)];
        }
        /// Fuzz SUSPEND duration — try zero, boundary, and large values
        if (system_query->type == Type::SUSPEND && fuzz_rand() % 5 == 0)
        {
            static const UInt64 suspend_seconds[] = {0, 1, 2, 5, 10, 3600};
            system_query->seconds = suspend_seconds[fuzz_rand() % std::size(suspend_seconds)];
        }
        /// Rotate among the view and background control verbs. Keep the sets apart: mixing arities
        /// breaks the `chassert(table)` the per-table forms format through.
        if (fuzz_rand() % 10 == 0)
        {
            static const std::unordered_set<Type> cmd_rotation_sets[] = {
                /// Views, per table
                {Type::REFRESH_VIEW,
                 Type::START_VIEW,
                 Type::START_REPLICATED_VIEW,
                 Type::STOP_VIEW,
                 Type::STOP_REPLICATED_VIEW,
                 Type::PAUSE_VIEW,
                 Type::CANCEL_VIEW,
                 Type::WAIT_VIEW},
                /// Views, server-wide. Only these three verbs have a plural spelling
                {Type::START_VIEWS, Type::STOP_VIEWS, Type::PAUSE_VIEWS},
                /// Background controls, per table
                {Type::STOP, Type::START, Type::PAUSE, Type::CANCEL, Type::REFRESH},
                /// Background controls, server-wide
                {Type::STOP_ALL_BACKGROUND,
                 Type::START_ALL_BACKGROUND,
                 Type::PAUSE_ALL_BACKGROUND,
                 Type::CANCEL_ALL_BACKGROUND,
                 Type::REFRESH_ALL_BACKGROUND},
            };
            for (const auto & cmds : cmd_rotation_sets)
            {
                if (cmds.contains(system_query->type))
                {
                    auto it = cmds.begin();
                    std::advance(it, fuzz_rand() % cmds.size());
                    system_query->type = *it;
                    break;
                }
            }
        }
        /// Rotate among no-argument SYNC commands
        if (fuzz_rand() % 10 == 0)
        {
            static const std::unordered_set<Type> sync_types = {
                Type::SYNC_TRANSACTION_LOG,
                Type::SYNC_FILE_CACHE,
                Type::SYNC_FILESYSTEM_CACHE,
                Type::SYNC_MERGES,
                /// `SYNC_REPLICA` and `SYNC_DATABASE_REPLICA` take an operand, so they stay out.
            };
            if (sync_types.contains(system_query->type))
            {
                auto it = sync_types.begin();
                std::advance(it, fuzz_rand() % sync_types.size());
                system_query->type = *it;
            }
        }
        /// Cycle WAIT FAILPOINT action between PAUSE / RESUME / UNSPECIFIED
        if (system_query->type == Type::WAIT_FAILPOINT && fuzz_rand() % 5 == 0)
        {
            static const ASTSystemQuery::FailPointAction fp_actions[] = {
                ASTSystemQuery::FailPointAction::UNSPECIFIED,
                ASTSystemQuery::FailPointAction::PAUSE,
                ASTSystemQuery::FailPointAction::RESUME,
            };
            system_query->fail_point_action = fp_actions[fuzz_rand() % std::size(fp_actions)];
        }
        /// Rotate among failpoint commands that all take a fail_point_name argument
        if (fuzz_rand() % 10 == 0)
        {
            static const std::unordered_set<Type> failpoint_types = {
                Type::ENABLE_FAILPOINT,
                Type::DISABLE_FAILPOINT,
                Type::NOTIFY_FAILPOINT,
                Type::WAIT_FAILPOINT,
            };
            if (failpoint_types.contains(system_query->type))
            {
                auto it = failpoint_types.begin();
                std::advance(it, fuzz_rand() % failpoint_types.size());
                system_query->type = *it;
            }
        }
        /// Toggle TEST VIEW between SET FAKE TIME and UNSET FAKE TIME
        if (system_query->type == Type::TEST_VIEW && fuzz_rand() % 5 == 0)
        {
            if (system_query->fake_time_for_view.has_value())
                system_query->fake_time_for_view.reset();
            else
                system_query->fake_time_for_view = DateLUT::instance().timeToString(static_cast<time_t>(fuzz_rand() % 2000000000LL));
        }
        /// Toggle CLEAR FILESYSTEM CACHE between clearing all, by name, and by name+key+offset
        if (system_query->type == Type::CLEAR_FILESYSTEM_CACHE && fuzz_rand() % 5 == 0)
        {
            if (system_query->filesystem_cache_name.empty())
            {
                system_query->filesystem_cache_name = "default";
            }
            else if (system_query->key_to_drop.empty())
            {
                system_query->key_to_drop = std::to_string(fuzz_rand());
            }
            else if (!system_query->offset_to_drop.has_value())
            {
                system_query->offset_to_drop = fuzz_rand() % 1024;
            }
            else
            {
                /// Reset back to clearing all
                system_query->filesystem_cache_name.clear();
                system_query->key_to_drop.clear();
                system_query->offset_to_drop.reset();
            }
        }
        /// Toggle CLEAR DISTRIBUTED CACHE between drop-connections mode and server-id mode
        if (system_query->type == Type::CLEAR_DISTRIBUTED_CACHE && fuzz_rand() % 5 == 0)
        {
            system_query->distributed_cache_drop_connections = !system_query->distributed_cache_drop_connections;
            if (!system_query->distributed_cache_drop_connections && system_query->distributed_cache_server_id.empty())
                system_query->distributed_cache_server_id = "server_" + std::to_string(fuzz_rand() % 4);
        }
        /// Toggle CLEAR SCHEMA CACHE optional storage specifier
        if (system_query->type == Type::CLEAR_SCHEMA_CACHE && fuzz_rand() % 5 == 0)
        {
            if (system_query->schema_cache_storage.empty())
            {
                static const String storages[] = {"S3", "HDFS", "URL", "File", "AzureBlobStorage"};
                system_query->schema_cache_storage = storages[fuzz_rand() % std::size(storages)];
            }
            else
                system_query->schema_cache_storage.clear();
        }
        /// Toggle CLEAR FORMAT SCHEMA CACHE optional format specifier
        if (system_query->type == Type::CLEAR_FORMAT_SCHEMA_CACHE && fuzz_rand() % 5 == 0)
        {
            if (system_query->schema_cache_format.empty())
            {
                static const String formats[] = {"Protobuf", "CapnProto", "FlatBuffers", "MsgPack"};
                system_query->schema_cache_format = formats[fuzz_rand() % std::size(formats)];
            }
            else
                system_query->schema_cache_format.clear();
        }
        /// Fuzz ALLOCATE MEMORY size with boundary and large values
        if (system_query->type == Type::ALLOCATE_MEMORY && fuzz_rand() % 5 == 0)
        {
            static const UInt64 mem_sizes[] = {0, 1, 4096, 1ULL << 20, 1ULL << 30};
            system_query->untracked_memory_size = mem_sizes[fuzz_rand() % std::size(mem_sizes)];
        }
        /// Fuzz the position of SYSTEM RESET FILELOG: the whole table, or one file from an offset or its end
        if (system_query->type == Type::RESET_FILELOG && fuzz_rand() % 5 == 0)
        {
            static const UInt64 offsets[] = {0, 1, 100, 1ULL << 20, std::numeric_limits<UInt64>::max()};
            const String file = system_query->filelog_file.value_or("t" + std::to_string(fuzz_rand() % 20));
            const UInt64 kind = fuzz_rand() % 4;

            system_query->filelog_file.reset();
            system_query->filelog_offset.reset();
            system_query->filelog_to_end = false;
            if (kind > 0)
                system_query->filelog_file = file;
            if (kind == 2)
                system_query->filelog_offset = offsets[fuzz_rand() % std::size(offsets)];
            else if (kind == 3)
                system_query->filelog_to_end = true;
        }
        /// Toggle CLEAR QUERY CACHE between clearing all and clearing by tag
        if (system_query->type == Type::CLEAR_QUERY_CACHE && fuzz_rand() % 5 == 0)
        {
            if (system_query->query_result_cache_tag.has_value())
                system_query->query_result_cache_tag.reset();
            else
                system_query->query_result_cache_tag = "fuzz_tag_" + std::to_string(fuzz_rand() % 4);
        }
        /// Rotate among no-argument cache-clear types to exercise different cache subsystems
        /// with the same surrounding query context
        if (fuzz_rand() % 10 == 0)
        {
            static const std::unordered_set<Type> plain_cache_types = {
                Type::CLEAR_DNS_CACHE,
                Type::CLEAR_CONNECTIONS_CACHE,
                Type::CLEAR_MARK_CACHE,
                Type::CLEAR_PRIMARY_INDEX_CACHE,
                Type::CLEAR_STATISTICS_CACHE,
                Type::CLEAR_COLUMNS_CACHE,
                Type::CLEAR_UNCOMPRESSED_CACHE,
                Type::CLEAR_INDEX_MARK_CACHE,
                Type::CLEAR_INDEX_UNCOMPRESSED_CACHE,
                Type::CLEAR_TEXT_INDEX_TOKENS_CACHE,
                Type::CLEAR_TEXT_INDEX_HEADER_CACHE,
                Type::CLEAR_TEXT_INDEX_POSTINGS_CACHE,
                Type::CLEAR_TEXT_INDEX_CACHES,
                Type::CLEAR_MMAP_CACHE,
                Type::CLEAR_QUERY_CONDITION_CACHE,
                Type::CLEAR_AUTOMATIC_PARALLEL_REPLICAS_CACHES,
                Type::CLEAR_AI_CALL_RESULT_CACHE,
                Type::CLEAR_COMPILED_EXPRESSION_CACHE,
                Type::CLEAR_ICEBERG_METADATA_CACHE,
                Type::CLEAR_PAGE_CACHE,
                Type::CLEAR_S3_CLIENT_CACHE,
                Type::CLEAR_AVRO_SCHEMA_CACHE,
                Type::CLEAR_ENCRYPTION_HEADERS_CACHE,
                Type::CLEAR_PAIMON_METADATA_CACHE,
                Type::CLEAR_PARQUET_METADATA_CACHE,
                Type::CLEAR_VORTEX_METADATA_CACHE,
                Type::CLEAR_POINT_IN_POLYGON_CACHE,
                /// `CLEAR_{DISK_METADATA,DISTRIBUTED,FILESYSTEM,FORMAT_SCHEMA,QUERY,SCHEMA,VECTOR_SIMILARITY_INDEX}_CACHE`
                /// are deliberately absent: they carry an operand this rotation would not preserve.
            };
            if (plain_cache_types.contains(system_query->type))
            {
                auto it = plain_cache_types.begin();
                std::advance(it, fuzz_rand() % plain_cache_types.size());
                system_query->type = *it;
            }
        }
        /// Rotate among the prewarm cache types, they all take a table
        if (fuzz_rand() % 5 == 0)
        {
            static const std::unordered_set<Type> prewarm_types
                = {Type::PREWARM_MARK_CACHE, Type::PREWARM_PRIMARY_INDEX_CACHE, Type::PREWARM_VECTOR_SIMILARITY_INDEX_CACHE};

            if (prewarm_types.contains(system_query->type))
                system_query->type = pickRandomly(fuzz_rand, prewarm_types);
        }
        /// Rotate among no-argument reload commands
        if (fuzz_rand() % 10 == 0)
        {
            static const std::unordered_set<Type> reload_types = {
                Type::RELOAD_CONFIG,
                Type::RELOAD_USERS,
                Type::RELOAD_ASYNCHRONOUS_METRICS,
                Type::RELOAD_EMBEDDED_DICTIONARIES,
            };
            if (reload_types.contains(system_query->type))
            {
                auto it = reload_types.begin();
                std::advance(it, fuzz_rand() % reload_types.size());
                system_query->type = *it;
            }
        }
        /// Fuzz RELOAD DELTA KERNEL TRACING level string
        if (system_query->type == Type::RELOAD_DELTA_KERNEL_TRACING && fuzz_rand() % 5 == 0)
        {
            static const String tracing_levels[] = {"none", "error", "warning", "information", "debug", "trace"};
            system_query->delta_kernel_tracing_level = tracing_levels[fuzz_rand() % std::size(tracing_levels)];
        }
        /// Fuzz DROP REPLICA optional fields
        if ((system_query->type == Type::DROP_REPLICA || system_query->type == Type::DROP_DATABASE_REPLICA
             || system_query->type == Type::DROP_CATALOG_REPLICA)
            && fuzz_rand() % 5 == 0)
        {
            const uint32_t choice = fuzz_rand() % 2;
            if (choice == 0)
                system_query->is_drop_whole_replica = !system_query->is_drop_whole_replica;
            else
                system_query->with_tables = !system_query->with_tables;
        }
        fuzz(system_query->children);
    }
    else if (auto * ttl_elem = typeid_cast<ASTTTLElement *>(mutableNode(ast)))
    {
        /// Cycle through TTL action modes (DELETE / MOVE / GROUP_BY / RECOMPRESS).
        if (fuzz_rand() % 10 == 0)
        {
            static const TTLMode all_modes[] = {TTLMode::DELETE, TTLMode::MOVE, TTLMode::GROUP_BY, TTLMode::RECOMPRESS};
            ttl_elem->mode = all_modes[fuzz_rand() % std::size(all_modes)];

            /// Clear all mode-specific fields so no stale data from the old mode remains.
            ttl_elem->if_exists = false;
            ttl_elem->setGroupBy({}, {});
            ttl_elem->setRecompressionCodec(nullptr);

            if (ttl_elem->mode == TTLMode::MOVE)
            {
                ttl_elem->destination_type = (fuzz_rand() % 2 == 0) ? DataDestinationType::DISK : DataDestinationType::VOLUME;
            }
            else if (ttl_elem->mode == TTLMode::RECOMPRESS)
            {
                ttl_elem->setRecompressionCodec(makeASTFunction("CODEC", makeASTFunction("LZ4")));
            }
        }
        if (ttl_elem->mode == TTLMode::MOVE)
        {
            if (fuzz_rand() % 10 == 0)
                ttl_elem->destination_type = (fuzz_rand() % 2 == 0) ? DataDestinationType::DISK : DataDestinationType::VOLUME;
            /// Toggle IF EXISTS on MOVE rules.
            if (fuzz_rand() % 10 == 0)
                ttl_elem->if_exists = !ttl_elem->if_exists;
        }
        else if (ttl_elem->mode == TTLMode::GROUP_BY)
        {
            ASTs keys = ttl_elem->group_by_key;
            ASTs assignments = ttl_elem->group_by_assignments;
            if (keys.empty())
            {
                /// GROUP_BY requires at least one key; seed with the TTL expression.
                keys.push_back(ttl_elem->ttl()->clone());
            }
            /// The key has to be a prefix of the sorting key, so permuting it reaches that check
            if (keys.size() > 1 && fuzz_rand() % 20 == 0)
                std::shuffle(keys.begin(), keys.end(), fuzz_rand);
            if (assignments.size() > 1 && fuzz_rand() % 20 == 0)
                std::shuffle(assignments.begin(), assignments.end(), fuzz_rand);
            ttl_elem->setGroupBy(std::move(keys), std::move(assignments));
        }
        else if (ttl_elem->mode == TTLMode::RECOMPRESS && fuzz_rand() % 10 == 0)
        {
            /// RECOMPRESS requires a codec; synthesize CODEC(LZ4) and immediately randomize it.
            auto codec = makeASTFunction("CODEC", makeASTFunction("LZ4"));
            fuzzCodecFunction(*codec);
            ttl_elem->setRecompressionCodec(codec);
        }
        /// The keys and the assignments of `GROUP BY` are among the children, as well as the codec of
        /// `RECOMPRESS`, which is not an expression and is fuzzed only by `fuzzCodecFunction`.
        for (auto & child : ttl_elem->children)
        {
            if (child == ttl_elem->recompression_codec)
                continue;
            const IAST * old_ptr = child.get();
            fuzz(child);
            if (child.get() != old_ptr)
                ttl_elem->updatePointerToChild(old_ptr, child);
        }
    }
    else if (auto * stats_decl = typeid_cast<ASTStatisticsDeclaration *>(mutableNode(ast)))
    {
        /// Mutate statistic type names with low probability.
        if (stats_decl->types)
            for (const auto & type_ast : stats_decl->types->children)
                if (auto * afn = type_ast->assumeMutableRef().as<ASTFunction>(); afn && fuzz_rand() % 5 == 0)
                    afn->name = pickRandomly(fuzz_rand, statTypes());
        fuzz(stats_decl->children);
    }
    else if (auto * constraint = typeid_cast<ASTConstraintDeclaration *>(mutableNode(ast)))
    {
        /// Toggle between CHECK (enforced at insert time) and ASSUME (optimizer hint only).
        if (fuzz_rand() % 20 == 0)
            constraint->type = (constraint->type == ASTConstraintDeclaration::Type::CHECK) ? ASTConstraintDeclaration::Type::ASSUME
                                                                                           : ASTConstraintDeclaration::Type::CHECK;
        fuzzChildrenAndUpdatePointers(*constraint);
    }
    else if (auto * hypo_object = typeid_cast<ASTHypotheticalObjectQuery *>(mutableNode(ast)))
    {
        fuzzTableName(*hypo_object);
        /// CREATE/DROP HYPOTHETICAL INDEX and CREATE/DROP HYPOTHETICAL PROJECTION: mutate the
        /// embedded declaration exactly like the table-level one it mirrors, and toggle the
        /// IF [NOT] EXISTS flags.
        if (hypo_object->index_decl)
            if (auto * idx = hypo_object->index_decl->assumeMutableRef().as<ASTIndexDeclaration>())
                fuzzIndexDeclaration(*idx);
        if (hypo_object->projection_decl)
            if (auto * proj = hypo_object->projection_decl->assumeMutableRef().as<ASTProjectionDeclaration>())
                fuzzProjectionDeclaration(*proj);
        /// `object_kind` only selects the keyword for a DROP, so it is always free to flip there.
        /// A CREATE also prints the matching declaration, and only one of the two is ever set,
        /// so flipping it would make the formatter assert on the missing one.
        if (hypo_object->kind != ASTHypotheticalObjectQuery::Create && fuzz_rand() % 20 == 0)
            hypo_object->object_kind = hypo_object->object_kind == ASTHypotheticalObjectQuery::Index
                ? ASTHypotheticalObjectQuery::Projection
                : ASTHypotheticalObjectQuery::Index;
        /// Swap a CREATE for the DROP of the same object and back. `DropAll` is left alone: it
        /// keeps neither a name nor a declaration, so nothing could turn it back into the others.
        if (fuzz_rand() % 20 == 0)
        {
            const bool has_decl = hypo_object->object_kind == ASTHypotheticalObjectQuery::Projection
                ? hypo_object->projection_decl != nullptr
                : hypo_object->index_decl != nullptr;

            if (hypo_object->kind == ASTHypotheticalObjectQuery::Create)
                hypo_object->kind = ASTHypotheticalObjectQuery::Drop;
            else if (hypo_object->kind == ASTHypotheticalObjectQuery::Drop && has_decl)
                hypo_object->kind = ASTHypotheticalObjectQuery::Create;
        }
        if (fuzz_rand() % 20 == 0)
            hypo_object->if_not_exists = !hypo_object->if_not_exists;
        if (fuzz_rand() % 20 == 0)
            hypo_object->if_exists = !hypo_object->if_exists;
        fuzz(hypo_object->children);
    }
    else if (dynamic_cast<const ASTDataType *>(ast.get()))
    {
        /// Fuzz a data type only through the DataType layer: ParserDataType does not accept an expression, so
        /// one injected into the argument list cannot be parsed back (#109706). dynamic_cast, not typeid_cast:
        /// this has to own every ASTDataType subclass, otherwise one falls through to the generic fuzzer.
        if (fuzz_rand() % 10 == 0)
        {
            if (const auto old_type = DataTypeFactory::instance().tryGet(ast))
            {
                const auto new_type = fuzzDataType(old_type);
                ParserDataType parser;
                debug_visited_nodes.erase(ast.get());
                ast = parseQuery(
                    parser,
                    new_type->getName(),
                    DBMS_DEFAULT_MAX_QUERY_SIZE,
                    DBMS_DEFAULT_MAX_PARSER_DEPTH,
                    DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
            }
        }
    }
    else if (auto * show_tables = typeid_cast<ASTShowTablesQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            show_tables->databases = !show_tables->databases;
        if (fuzz_rand() % 10 == 0)
            show_tables->clusters = !show_tables->clusters;
        if (fuzz_rand() % 10 == 0)
            show_tables->dictionaries = !show_tables->dictionaries;
        if (fuzz_rand() % 10 == 0)
            show_tables->views = !show_tables->views;
        if (fuzz_rand() % 10 == 0)
            show_tables->materialized = !show_tables->materialized;
        if (fuzz_rand() % 10 == 0)
            show_tables->temporary = !show_tables->temporary;
        if (fuzz_rand() % 10 == 0)
            show_tables->caches = !show_tables->caches;
        if (fuzz_rand() % 10 == 0)
            show_tables->merges = !show_tables->merges;
        if (fuzz_rand() % 10 == 0)
            show_tables->m_settings = !show_tables->m_settings;
        if (fuzz_rand() % 10 == 0)
            show_tables->changed = !show_tables->changed;
        if (fuzz_rand() % 10 == 0)
            show_tables->full = !show_tables->full;
        if (fuzz_rand() % 10 == 0)
            show_tables->not_like = !show_tables->not_like;
        if (fuzz_rand() % 10 == 0)
            show_tables->case_insensitive_like = !show_tables->case_insensitive_like;
        if (fuzz_rand() % 20 == 0 && !show_tables->like.empty())
            show_tables->like.clear();
        else if (fuzz_rand() % 20 == 0)
            show_tables->like = makeFuzzedLikePattern();
        /// The `WHERE` and `LIMIT` expressions are among the children.
        fuzzChildrenAndUpdatePointers(*show_tables);
    }
    else if (auto * show_columns = typeid_cast<ASTShowColumnsQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            show_columns->extended = !show_columns->extended;
        if (fuzz_rand() % 10 == 0)
            show_columns->full = !show_columns->full;
        if (fuzz_rand() % 10 == 0)
            show_columns->not_like = !show_columns->not_like;
        if (fuzz_rand() % 10 == 0)
            show_columns->case_insensitive_like = !show_columns->case_insensitive_like;
        if (fuzz_rand() % 20 == 0 && !show_columns->like.empty())
            show_columns->like.clear();
        else if (fuzz_rand() % 20 == 0)
            show_columns->like = makeFuzzedLikePattern();
        /// The `WHERE` and `LIMIT` expressions are among the children.
        fuzzChildrenAndUpdatePointers(*show_columns);
    }
    else if (auto * show_indexes = typeid_cast<ASTShowIndexesQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            show_indexes->extended = !show_indexes->extended;
        /// The `WHERE` expression is among the children.
        fuzzChildrenAndUpdatePointers(*show_indexes);
    }
    else if (auto * show_functions = typeid_cast<ASTShowFunctionsQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            show_functions->case_insensitive_like = !show_functions->case_insensitive_like;
        if (fuzz_rand() % 20 == 0 && !show_functions->like.empty())
            show_functions->like.clear();
        else if (fuzz_rand() % 20 == 0)
            show_functions->like = makeFuzzedLikePattern();
    }
    else if (auto * partition = typeid_cast<ASTPartition *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
        {
            if (partition->all)
            {
                if (partition->value || partition->id)
                    partition->all = false;
            }
            else
            {
                partition->all = true;
            }
        }
        fuzzChildrenAndUpdatePointers(*partition);
    }
    else if (auto * dict = typeid_cast<ASTDictionary *>(mutableNode(ast)))
    {
        static const Strings simple_layout_types
            = {"flat",
               "hashed",
               "sparse_hashed",
               "cache",
               "direct",
               "hashed_array",
               "complex_key_hashed",
               "complex_key_sparse_hashed",
               "complex_key_cache",
               "complex_key_direct",
               "complex_key_hashed_array",
               "ip_trie",
               "ssd_cache",
               "complex_key_ssd_cache"};

        if (dict->layout && fuzz_rand() % 10 == 0)
            mutableNode(dict->layout)->layout_type = pickRandomly(fuzz_rand, simple_layout_types);

        if (dict->lifetime)
        {
            if (fuzz_rand() % 10 == 0)
                mutableNode(dict->lifetime)->min_sec = fuzz_rand() % 3600;
            if (fuzz_rand() % 10 == 0)
                mutableNode(dict->lifetime)->max_sec = dict->lifetime->min_sec + fuzz_rand() % 7200;
        }

        fuzz(dict->children);
    }
    else if (auto * dict_attr = typeid_cast<ASTDictionaryAttributeDeclaration *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            dict_attr->injective = !dict_attr->injective;
        if (fuzz_rand() % 20 == 0)
            dict_attr->hierarchical = !dict_attr->hierarchical;
        if (dict_attr->hierarchical && fuzz_rand() % 10 == 0)
            dict_attr->bidirectional = !dict_attr->bidirectional;
        if (fuzz_rand() % 50 == 0)
            dict_attr->is_object_id = !dict_attr->is_object_id;
        if (dict_attr->expression)
            fuzz(dict_attr->expression);
        if (dict_attr->type)
            fuzz(dict_attr->type);
    }
    else if (auto * create_nc = typeid_cast<ASTCreateNamedCollectionQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            create_nc->if_not_exists = !create_nc->if_not_exists;
    }
    else if (auto * alter_nc = typeid_cast<ASTAlterNamedCollectionQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            alter_nc->if_exists = !alter_nc->if_exists;
    }
    else if (auto * drop_nc = typeid_cast<ASTDropNamedCollectionQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            drop_nc->if_exists = !drop_nc->if_exists;
    }
    else if (auto * create_workload = typeid_cast<ASTCreateWorkloadQuery *>(mutableNode(ast)))
    {
        /// or_replace and if_not_exists are mutually exclusive in the formatter, so keep one clear.
        if (fuzz_rand() % 10 == 0)
        {
            create_workload->or_replace = !create_workload->or_replace;
            if (create_workload->or_replace)
                create_workload->if_not_exists = false;
        }
        if (!create_workload->or_replace && fuzz_rand() % 10 == 0)
            create_workload->if_not_exists = !create_workload->if_not_exists;
        /// Drop a setting, or duplicate one (a repeated setting exercises the last-wins/validation path)
        if (create_workload->changes.size() > 1 && fuzz_rand() % 20 == 0)
            create_workload->changes.erase(create_workload->changes.begin() + fuzz_rand() % create_workload->changes.size());
        else if (!create_workload->changes.empty() && fuzz_rand() % 20 == 0)
            create_workload->changes.push_back(create_workload->changes[fuzz_rand() % create_workload->changes.size()]);
    }
    else if (auto * create_resource = typeid_cast<ASTCreateResourceQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
        {
            create_resource->or_replace = !create_resource->or_replace;
            if (create_resource->or_replace)
                create_resource->if_not_exists = false;
        }
        if (!create_resource->or_replace && fuzz_rand() % 10 == 0)
            create_resource->if_not_exists = !create_resource->if_not_exists;
    }
    else if (auto * drop_workload = typeid_cast<ASTDropWorkloadQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            drop_workload->if_exists = !drop_workload->if_exists;
    }
    else if (auto * drop_resource = typeid_cast<ASTDropResourceQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            drop_resource->if_exists = !drop_resource->if_exists;
    }
    else if (auto * txn = typeid_cast<ASTTransactionControl *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
        {
            static const ASTTransactionControl::QueryType txn_types[]
                = {ASTTransactionControl::BEGIN,
                   ASTTransactionControl::COMMIT,
                   ASTTransactionControl::ROLLBACK,
                   ASTTransactionControl::SET_SNAPSHOT};
            txn->action = txn_types[fuzz_rand() % std::size(txn_types)];
        }
        if (txn->action == ASTTransactionControl::SET_SNAPSHOT && fuzz_rand() % 5 == 0)
            txn->snapshot = fuzz_rand();
    }
    else if (auto * grant = typeid_cast<ASTGrantQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            grant->is_revoke = !grant->is_revoke;
        if (fuzz_rand() % 10 == 0)
            grant->admin_option = !grant->admin_option;
        if (fuzz_rand() % 20 == 0)
            grant->replace_access = !grant->replace_access;
        if (fuzz_rand() % 20 == 0)
            grant->replace_granted_roles = !grant->replace_granted_roles;
        if (fuzz_rand() % 10 == 0)
            grant->current_grants = !grant->current_grants;
        fuzz(grant->children);
    }
    else if (auto * create_user = typeid_cast<ASTCreateUserQuery *>(mutableNode(ast)))
    {
        if (!create_user->attach)
        {
            /// A bare ALTER USER u with no changes is rejected by the parser. Flipping to CREATE is
            /// always fine, but only flip to ALTER when some alter-valid clause survives (create-only
            /// ROLE / bare SETTINGS are dropped below, which could leave the ALTER empty).
            const bool has_alter_valid_clause = !create_user->authentication_methods.empty() || create_user->hosts.has_value()
                || create_user->default_roles || create_user->default_database || create_user->grantees || create_user->global_valid_until;
            if ((create_user->alter || has_alter_valid_clause) && fuzz_rand() % 10 == 0)
                create_user->alter = !create_user->alter;
            if (fuzz_rand() % 10 == 0)
                create_user->if_exists = !create_user->if_exists;
            if (fuzz_rand() % 10 == 0)
                create_user->if_not_exists = !create_user->if_not_exists;
            if (fuzz_rand() % 10 == 0)
                create_user->or_replace = !create_user->or_replace;
            /// ADD IDENTIFIED and RESET AUTHENTICATION METHODS TO NEW are ALTER USER-only. RESET
            /// cannot coexist with an IDENTIFIED payload (the parser accepts it only with no auth
            /// methods), so only toggle it when there are none.
            if (create_user->alter && create_user->authentication_methods.empty() && fuzz_rand() % 20 == 0)
                create_user->reset_authentication_methods_to_new = !create_user->reset_authentication_methods_to_new;
            if (create_user->alter && fuzz_rand() % 20 == 0)
                create_user->add_identified_with = !create_user->add_identified_with;
            normalizeAccessEntityMode(create_user->alter, create_user->if_exists, create_user->if_not_exists, create_user->or_replace);
            /// Payloads are verb-specific: ROLE and bare SETTINGS are CREATE-only, while RENAME TO,
            /// ADD/DROP HOST, ADD/MODIFY/DROP SETTINGS and the auth modifiers are ALTER-only. Drop the
            /// ones that do not match the final verb so the statement stays reparseable both ways.
            if (create_user->alter)
            {
                create_user->roles.reset();
                create_user->settings.reset();
            }
            else
            {
                create_user->new_name.reset();
                create_user->add_hosts.reset();
                create_user->remove_hosts.reset();
                create_user->alter_settings.reset();
                create_user->reset_authentication_methods_to_new = false;
                create_user->add_identified_with = false;
            }
        }
        /// The authentication methods and the user-level `VALID UNTIL`/`VALID FOR` deadline are
        /// registered as children, so fuzzing `children` covers them. `global_valid_until` must not
        /// be fuzzed separately here: it is already in `children`, and visiting the same node twice
        /// trips the fuzzer's loop detector.
        fuzz(create_user->children);
    }
    else if (auto * create_role = typeid_cast<ASTCreateRoleQuery *>(mutableNode(ast)))
    {
        if (!create_role->attach)
        {
            if (fuzz_rand() % 10 == 0)
                create_role->alter = !create_role->alter;
            if (fuzz_rand() % 10 == 0)
                create_role->if_exists = !create_role->if_exists;
            if (fuzz_rand() % 10 == 0)
                create_role->if_not_exists = !create_role->if_not_exists;
            if (fuzz_rand() % 10 == 0)
                create_role->or_replace = !create_role->or_replace;
            normalizeAccessEntityMode(create_role->alter, create_role->if_exists, create_role->if_not_exists, create_role->or_replace);
            /// RENAME TO and ADD/MODIFY/DROP SETTINGS are ALTER-only; bare SETTINGS is CREATE-only.
            if (create_role->alter)
                create_role->settings.reset();
            else
            {
                create_role->new_name.reset();
                create_role->alter_settings.reset();
            }
        }
    }
    else if (auto * create_profile = typeid_cast<ASTCreateSettingsProfileQuery *>(mutableNode(ast)))
    {
        if (!create_profile->attach)
        {
            if (fuzz_rand() % 10 == 0)
                create_profile->alter = !create_profile->alter;
            if (fuzz_rand() % 10 == 0)
                create_profile->if_exists = !create_profile->if_exists;
            if (fuzz_rand() % 10 == 0)
                create_profile->if_not_exists = !create_profile->if_not_exists;
            if (fuzz_rand() % 10 == 0)
                create_profile->or_replace = !create_profile->or_replace;
            normalizeAccessEntityMode(
                create_profile->alter, create_profile->if_exists, create_profile->if_not_exists, create_profile->or_replace);
            /// RENAME TO and ADD/MODIFY/DROP SETTINGS are ALTER-only; bare SETTINGS is CREATE-only.
            if (create_profile->alter)
                create_profile->settings.reset();
            else
            {
                create_profile->new_name.clear();
                create_profile->alter_settings.reset();
            }
        }
    }
    else if (auto * create_policy = typeid_cast<ASTCreateRowPolicyQuery *>(mutableNode(ast)))
    {
        if (!create_policy->attach)
        {
            if (fuzz_rand() % 10 == 0)
                create_policy->alter = !create_policy->alter;
            if (fuzz_rand() % 10 == 0)
                create_policy->if_exists = !create_policy->if_exists;
            if (fuzz_rand() % 10 == 0)
                create_policy->if_not_exists = !create_policy->if_not_exists;
            if (fuzz_rand() % 10 == 0)
                create_policy->or_replace = !create_policy->or_replace;
            normalizeAccessEntityMode(
                create_policy->alter, create_policy->if_exists, create_policy->if_not_exists, create_policy->or_replace);
            /// RENAME TO is ALTER-only.
            if (!create_policy->alter)
                create_policy->new_short_name.clear();
        }
        if (create_policy->is_restrictive.has_value() && fuzz_rand() % 10 == 0)
            create_policy->is_restrictive = !*create_policy->is_restrictive;
        /// The filters are the children.
        fuzzChildrenAndUpdatePointers(*create_policy);
    }
    else if (auto * create_quota = typeid_cast<ASTCreateQuotaQuery *>(mutableNode(ast)))
    {
        if (!create_quota->attach)
        {
            if (fuzz_rand() % 10 == 0)
                create_quota->alter = !create_quota->alter;
            if (fuzz_rand() % 10 == 0)
                create_quota->if_exists = !create_quota->if_exists;
            if (fuzz_rand() % 10 == 0)
                create_quota->if_not_exists = !create_quota->if_not_exists;
            if (fuzz_rand() % 10 == 0)
                create_quota->or_replace = !create_quota->or_replace;
            normalizeAccessEntityMode(create_quota->alter, create_quota->if_exists, create_quota->if_not_exists, create_quota->or_replace);
            /// RENAME TO is ALTER-only.
            if (!create_quota->alter)
                create_quota->new_name.clear();
        }
        for (auto & limits : create_quota->all_limits)
        {
            if (fuzz_rand() % 10 == 0)
                limits.drop = !limits.drop;
            if (fuzz_rand() % 10 == 0)
                limits.randomize_interval = !limits.randomize_interval;
            /// Fuzz the interval duration — zero, boundary, and large values.
            if (fuzz_rand() % 10 == 0)
            {
                static const UInt64 interval_seconds[] = {0, 1, 60, 3600, 86400, 604800};
                limits.duration = std::chrono::seconds(interval_seconds[fuzz_rand() % std::size(interval_seconds)]);
            }
            /// Fuzz the per-resource maximums (queries, errors, read rows, execution time, ...).
            for (auto & max_value : limits.max)
            {
                if (max_value.has_value() && fuzz_rand() % 10 == 0)
                {
                    static const UInt64 quota_maxes[] = {0, 1, 1000, std::numeric_limits<UInt64>::max()};
                    *max_value = quota_maxes[fuzz_rand() % std::size(quota_maxes)];
                }
            }
            /// Fuzz the maximums of the limits defined over profile events the same way.
            for (auto & [_, max_value] : limits.profile_events_max)
            {
                if (fuzz_rand() % 10 == 0)
                {
                    static const UInt64 quota_maxes[] = {0, 1, 1000, std::numeric_limits<UInt64>::max()};
                    max_value = quota_maxes[fuzz_rand() % std::size(quota_maxes)];
                }
            }
        }
    }
    else if (auto * drop_access = typeid_cast<ASTDropAccessEntityQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            drop_access->if_exists = !drop_access->if_exists;
    }
    else if (auto * set_role = typeid_cast<ASTSetRoleQuery *>(mutableNode(ast)))
    {
        /// Only switch to a kind whose required fields exist: formatImpl dereferences `roles`
        /// (SET ROLE / SET DEFAULT ROLE) and `to_users` (SET DEFAULT ROLE).
        if (fuzz_rand() % 10 == 0)
        {
            std::vector<ASTSetRoleQuery::Kind> kinds = {ASTSetRoleQuery::Kind::SET_ROLE_DEFAULT};
            if (set_role->roles)
                kinds.push_back(ASTSetRoleQuery::Kind::SET_ROLE);
            if (set_role->roles && set_role->to_users)
                kinds.push_back(ASTSetRoleQuery::Kind::SET_DEFAULT_ROLE);
            set_role->kind = kinds[fuzz_rand() % kinds.size()];
        }
    }
    else if (auto * backup = typeid_cast<ASTBackupQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            backup->kind = (backup->kind == ASTBackupQuery::BACKUP) ? ASTBackupQuery::RESTORE : ASTBackupQuery::BACKUP;
        /// The settings and the partitions of the elements are among the children. `fuzz` can swap
        /// a child outright, and the members that point to the names of the backups are typed,
        /// so a swapped name is not taken.
        for (auto & child : backup->children)
        {
            const IAST * old_ptr = child.get();
            ASTPtr fuzzed = child;
            fuzz(fuzzed);
            if (fuzzed.get() == old_ptr)
                continue;
            if (old_ptr == backup->backup_name || old_ptr == backup->base_backup_name || old_ptr == backup->base_snapshot_name)
                continue;
            child = std::move(fuzzed);
            backup->updatePointerToChild(old_ptr, child);
        }
    }
    else if (auto * check_table = typeid_cast<ASTCheckTableQuery *>(mutableNode(ast)))
    {
        fuzzTableName(*check_table);
        /// Occasionally rewrite CHECK TABLE db.t into CHECK DATABASE db.
        if (check_table->database && fuzz_rand() % 20 == 0)
        {
            auto check_db = make_intrusive<ASTCheckDatabaseQuery>();
            check_db->database = check_table->database->clone();
            check_db->children.push_back(check_db->database);
            fuzz(check_db->children);
            ast = check_db;
        }
        else
        {
            if (!check_table->part_name.empty() && fuzz_rand() % 10 == 0)
                check_table->part_name.clear();
            /// The partition is one of the children.
            fuzzChildrenAndUpdatePointers(*check_table);
        }
    }
    else if (auto * describe = typeid_cast<ASTDescribeQuery *>(mutableNode(ast)))
    {
        /// `table_expression` is dereferenced unconditionally by the formatter, so never drop it.
        /// TEMPORARY only reparses in front of a plain table name: a table function or a subquery
        /// after `DESCRIBE TEMPORARY TABLE` is a syntax error. Turning it off is always safe.
        if (fuzz_rand() % 10 == 0)
        {
            const auto * table_exp = typeid_cast<const ASTTableExpression *>(describe->table_expression.get());
            if (describe->temporary || (table_exp && table_exp->database_and_table_name))
                describe->temporary = !describe->temporary;
        }
        fuzzChildrenWithAlias(*describe, describe->table_expression);
    }
    else if (auto * copy_query = typeid_cast<ASTCopyQuery *>(mutableNode(ast)))
    {
        fuzzChildrenWithAlias(*copy_query, copy_query->subquery_ast);
    }
    else if (auto * execute_as = typeid_cast<ASTExecuteAsQuery *>(mutableNode(ast)))
    {
        /// The subquery can be replaced, e.g. EXPLAIN by its SELECT, or ALTER by a lightweight DELETE
        fuzzChildrenWithAlias(*execute_as, execute_as->subquery);
    }
    else if (auto * create_handler = typeid_cast<ASTCreateHandlerQuery *>(mutableNode(ast)))
    {
        /// CREATE / ALTER HANDLER: the handler's query can be replaced the same way
        fuzzChildrenWithAlias(*create_handler, create_handler->query);
    }
    /// The ASTDataType branch replaces the type node, keep the type members on it
    else if (auto * name_type = typeid_cast<ASTNameTypePair *>(mutableNode(ast)))
    {
        fuzzChildrenWithAlias(*name_type, name_type->type);
    }
    else if (auto * create_driver_function = typeid_cast<ASTCreateFunctionWithDriverQuery *>(mutableNode(ast)))
    {
        fuzzChildrenWithAlias(*create_driver_function, create_driver_function->return_type_ast);
    }
    else if (auto * create_wasm_function = typeid_cast<ASTCreateWasmFunctionQuery *>(mutableNode(ast)))
    {
        /// `result_type_ast` is private, but the return type is the only data type among the children:
        /// set a replaced one through `setReturnType`, then rebuild the children from the members
        ASTPtr new_return_type;
        for (auto & child : create_wasm_function->children)
        {
            const IAST * old_ptr = child.get();
            fuzz(child);
            if (child.get() != old_ptr && dynamic_cast<const ASTDataType *>(child.get()))
                new_return_type = child;
        }
        if (new_return_type)
        {
            create_wasm_function->setReturnType(new_return_type);
            create_wasm_function->normalizeChildrenOrder();
        }
    }
    else if (auto * drop_function = typeid_cast<ASTDropFunctionQuery *>(mutableNode(ast)))
    {
        if (fuzz_rand() % 10 == 0)
            drop_function->if_exists = !drop_function->if_exists;
        fuzz(drop_function->children);
    }
    else if (auto * snapshot = typeid_cast<ASTSnapshotQuery *>(mutableNode(ast)))
    {
        /// ALL is always formattable; TABLE prints the bare table name, so it needs one to exist.
        if (fuzz_rand() % 10 == 0)
        {
            if (snapshot->element.type == ASTSnapshotQuery::TABLE)
                snapshot->element.type = ASTSnapshotQuery::ALL;
            else if (!snapshot->element.table_name.empty())
                snapshot->element.type = ASTSnapshotQuery::TABLE;
        }
    }
    else if (auto * create_masking_policy = typeid_cast<ASTCreateMaskingPolicyQuery *>(mutableNode(ast)))
    {
        /// The expressions are the children.
        fuzzChildrenAndUpdatePointers(*create_masking_policy);
    }
    else
    {
        fuzzChildrenAndUpdatePointers(ast->assumeMutableRef());
    }

    /// `dynamic_cast`: `ASTQueryWithOutput` is a base class. `INTO OUTFILE` is valid only on the outermost
    /// query, and the oracle compares the formatted output.
    auto * query_with_output = dynamic_cast<ASTQueryWithOutput *>(mutableNode(ast));
    if (query_with_output && !oracle_mode && current_ast_depth <= 1)
    {
        if (query_with_output->out_file)
        {
            if (fuzz_rand() % 20 == 0)
            {
                query_with_output->reset(query_with_output->out_file);
                query_with_output->reset(query_with_output->compression);
                query_with_output->reset(query_with_output->compression_level);
                query_with_output->setIsOutfileAppend(false);
                query_with_output->setIsOutfileTruncate(false);
                query_with_output->setIsIntoOutfileWithStdout(false);
            }
            else
            {
                if (fuzz_rand() % 10 == 0)
                    query_with_output->setIsOutfileAppend(!query_with_output->isOutfileAppend());
                if (fuzz_rand() % 10 == 0)
                    query_with_output->setIsOutfileTruncate(!query_with_output->isOutfileTruncate());
                if (fuzz_rand() % 10 == 0)
                    query_with_output->setIsIntoOutfileWithStdout(!query_with_output->isIntoOutfileWithStdout());
                if (fuzz_rand() % 20 == 0)
                {
                    query_with_output->set(
                        query_with_output->compression, make_intrusive<ASTLiteral>(pickRandomly(fuzz_rand, compressionMethods())));
                }
                if (fuzz_rand() % 20 == 0)
                {
                    query_with_output->set(
                        query_with_output->compression_level, make_intrusive<ASTLiteral>(static_cast<UInt64>(fuzz_rand() % 23)));
                }
                if (fuzz_rand() % 10 == 0)
                {
                    auto fmt = make_intrusive<ASTIdentifier>(dataFormats()[fuzz_rand() % dataFormats().size()]);
                    query_with_output->set(query_with_output->format_ast, fmt);
                }
            }
        }
        else if (query_with_output->format_ast && fuzz_rand() % 30 == 0)
        {
            /// Swap the output format of a query that prints its result
            query_with_output->set(query_with_output->format_ast, make_intrusive<ASTIdentifier>(pickRandomly(fuzz_rand, dataFormats())));
        }
        else if (fuzz_rand() % 50 == 0)
        {
            query_with_output->set(query_with_output->out_file, make_intrusive<ASTLiteral>("/dev/null"));
            if (fuzz_rand() % 2 == 0)
                query_with_output->setIsOutfileTruncate(true);
        }
    }
}

/// Generate a fuzzed string-serialized value for a query parameter.
/// We don't try to match the declared type — passing a mismatched value just causes a query
/// failure, which is a valid fuzzing outcome.
String QueryFuzzer::generateParamValue()
{
    if (fuzz_rand() % 20 == 0)
        return "\\N"; /// Null value for nullable parameters

    const auto collection = [&](char open, char close) -> String
    {
        const size_t n = fuzz_rand() % 4;
        String s(1, open);
        for (size_t i = 0; i < n; ++i)
        {
            if (i > 0)
                s += ",";
            s += fieldToNumericString(getRandomField(fuzz_rand() % 11));
        }
        s += close;
        return s;
    };
    const auto map_literal = [&]() -> String
    {
        const size_t n = fuzz_rand() % 4;
        String s = "{";
        for (size_t i = 0; i < n; ++i)
        {
            if (i > 0)
                s += ",";
            s += fieldToNumericString(getRandomField(fuzz_rand() % 11));
            s += ":";
            s += fieldToNumericString(getRandomField(fuzz_rand() % 11));
        }
        s += "}";
        return s;
    };
    switch (fuzz_rand() % 10)
    {
        case 0: return collection('[', ']'); /// Array(T)
        case 1: return collection('(', ')'); /// Tuple(T1, T2, ...)
        case 2: return map_literal(); /// Map(K, V)
        default: return fieldToNumericString(getRandomField(fuzz_rand() % 11));
    }
}

ASTPtr QueryFuzzer::makeQueryParameter(const String & type, const String & value)
{
    /// A successful query becomes the base of the next iteration, so the AST can already carry
    /// `fuzz_param_N` placeholders while param_counter restarts at 0. Reusing a name would overwrite
    /// the value the existing placeholder needs. Every parameter is also shipped along with the
    /// query, so keep their number bounded.
    String param_name;
    do
    {
        if (param_counter >= max_query_parameters)
            return nullptr;
        const uint32_t param_index = param_counter;
        ++param_counter;
        param_name = "fuzz_param_" + std::to_string(param_index);
    } while (last_query_parameters.contains(param_name));

    last_query_parameters[param_name] = value;
    return make_intrusive<ASTQueryParameter>(param_name, type);
}

/// A LIMIT/OFFSET value: usually the given literal, occasionally a query parameter. A limit accepts
/// any numeric type, so the parameter is mostly declared as one of those, keeping the limit
/// reachable, and rarely as a random type the server has to reject.
ASTPtr QueryFuzzer::makeLimitExpression(const Field & value)
{
    if (fuzz_rand() % 10 == 0)
    {
        static const Strings numeric_param_types
            = {"UInt8", "UInt16", "UInt32", "UInt64", "Int8", "Int16", "Int32", "Int64", "Float32", "Float64", "Nullable(UInt64)"};
        auto param = fuzz_rand() % 10 == 0
            ? makeQueryParameter(getRandomType()->getName(), generateParamValue())
            : makeQueryParameter(pickRandomly(fuzz_rand, numeric_param_types), std::to_string(fuzz_rand() % 1001));
        if (param)
            return param;
    }
    if (fuzz_rand() % 20 == 0 && current_ast_depth < 80)
        return makeScalarSubquery(make_intrusive<ASTLiteral>(value));
    return make_intrusive<ASTLiteral>(value);
}

MutableASTPtr QueryFuzzer::makeParameterizedIdentifier(const ASTIdentifier & ident)
{
    /// `{name:Identifier}` is an ASTIdentifier whose parameterized name parts are empty strings,
    /// carrying one ASTQueryParameter child per empty part, in order. Substituting each part with
    /// its current name keeps the identifier resolvable, so the query still runs.
    /// Every part needs its own parameter, so bail out before spending any of the budget on a
    /// rewrite that cannot be finished
    if (ident.isParam() || ident.name_parts.empty() || param_counter + ident.name_parts.size() > max_query_parameters)
        return nullptr;

    /// A half-converted identifier is dropped whole, so on bail-out the params already made for
    /// its parts must not stay behind in last_query_parameters or keep their share of the budget.
    const uint32_t saved_param_counter = param_counter;
    auto name_parts = ident.name_parts;
    ASTs name_params;
    auto rollback = [&]() -> MutableASTPtr
    {
        for (const auto & p : name_params)
            last_query_parameters.erase(typeid_cast<const ASTQueryParameter &>(*p).name);
        param_counter = saved_param_counter;
        return nullptr;
    };
    for (auto & part : name_parts)
    {
        if (part.empty())
            return rollback();
        auto param = makeQueryParameter("Identifier", part);
        if (!param)
            return rollback();
        name_params.emplace_back(std::move(param));
        part.clear();
    }

    MutableASTPtr res;
    /// A table name goes through ASTTableIdentifier, which the parser only builds with one or two
    /// parts; anything longer is a column reference and stays a plain identifier.
    const auto * table_ident = typeid_cast<const ASTTableIdentifier *>(&ident);
    if (table_ident && name_parts.size() <= 2)
    {
        auto table_res = name_parts.size() == 1
            ? make_intrusive<ASTTableIdentifier>(name_parts[0], std::move(name_params))
            : make_intrusive<ASTTableIdentifier>(name_parts[0], name_parts[1], std::move(name_params));
        table_res->uuid = table_ident->uuid;
        table_res->has_uuid = table_ident->has_uuid;
        res = std::move(table_res);
    }
    else
        res = make_intrusive<ASTIdentifier>(std::move(name_parts), false, std::move(name_params));

    res->setAlias(ident.tryGetAlias());
    return res;
}

/*
 * This functions collects various parts of query that we can then substitute
 * to a query being fuzzed.
 */
void QueryFuzzer::collectFuzzInfoMain(ASTPtr ast)
{
    collectFuzzInfoRecurse(ast);
}

void QueryFuzzer::addTableLike(ASTPtr ast)
{
    if (table_like_map.size() > AST_FUZZER_PART_TYPE_CAP)
    {
        const auto iter = std::next(table_like.begin(), fuzz_rand() % table_like.size());
        const auto & ast_del = *iter;
        table_like_map.erase(ast_del.first);
        table_like.erase(iter);
    }

    const auto & alias = ast->tryGetAlias();
    const auto & name = alias.empty() ? ast->formatForErrorMessage() : alias;
    if (name.size() < 200)
    {
        const auto res = table_like_map.insert({name, nullptr});
        if (res.second)
        {
            /// Store a copy: the caller mutates `ast` in place, while other threads clone the stored nodes.
            res.first->second = ast->clone();
            table_like.push_back({name, res.first->second});
        }
    }
}

void QueryFuzzer::addColumnLike(ASTPtr ast)
{
    if (column_like_map.size() > AST_FUZZER_PART_TYPE_CAP)
    {
        const auto iter = std::next(column_like.begin(), fuzz_rand() % column_like.size());
        const auto & ast_del = *iter;
        column_like_map.erase(ast_del.first);
        column_like.erase(iter);
    }

    const auto & alias = ast->tryGetAlias();
    const auto & name = alias.empty() ? ast->formatForErrorMessage() : alias;
    if (name == "Null")
    {
        // The `Null` identifier from FORMAT Null clause. We don't quote it
        // properly when formatting the AST, and while the resulting query
        // technically works, it has non-standard case for Null (the standard
        // is NULL), so it breaks the query formatting idempotence check.
        // Just plug this particular case for now.
        return;
    }
    if (name.size() < 200)
    {
        const auto res = column_like_map.insert({name, nullptr});
        if (res.second)
        {
            /// Store a copy: the caller mutates `ast` in place, while other threads clone the stored nodes.
            res.first->second = ast->clone();
            column_like.push_back({name, res.first->second});
        }
    }
}

void QueryFuzzer::collectFuzzInfoRecurse(ASTPtr ast)
{
    if (typeid_cast<const ASTLiteral *>(ast.get()))
    {
        addColumnLike(ast);
    }
    else if (const auto * identifier = typeid_cast<const ASTIdentifier *>(ast.get()); identifier && !identifier->isParam())
    {
        addColumnLike(ast);
    }
    else if (const auto * fn = typeid_cast<const ASTFunction *>(ast.get()))
    {
        addColumnLike(ast);
        if (TableFunctionFactory::instance().isTableFunctionName(fn->name))
        {
            addTableLike(ast);
        }
    }
    else if (typeid_cast<const ASTTableExpression *>(ast.get()))
    {
        addTableLike(ast);
    }
    else if (typeid_cast<const ASTSubquery *>(ast.get()))
    {
        addTableLike(ast);
    }
    else if (const auto * param = typeid_cast<const ASTQueryParameter *>(ast.get()))
    {
        /// Add {name:type} params to the column pool so they can be substituted into predicates,
        /// and seed last_query_parameters so the query can actually execute.
        addColumnLike(ast);
        if (!last_query_parameters.contains(param->name))
            last_query_parameters[param->name] = generateParamValue();
    }

    for (const auto & child : ast->children)
    {
        collectFuzzInfoRecurse(child);
    }
}

/// Add, replace or remove the `ON CLUSTER` clause of a DDL query, which then goes through the distributed DDL
/// queue, and in the private build through the shared catalog of the `default` cluster.
void QueryFuzzer::fuzzOnCluster(IAST & ast)
{
    const bool is_ddl = typeid_cast<ASTCreateQuery *>(&ast) || typeid_cast<ASTDropQuery *>(&ast) || typeid_cast<ASTAlterQuery *>(&ast)
        || typeid_cast<ASTRenameQuery *>(&ast) || typeid_cast<ASTOptimizeQuery *>(&ast) || typeid_cast<ASTUndropQuery *>(&ast)
        || typeid_cast<ASTCreateIndexQuery *>(&ast) || typeid_cast<ASTDropIndexQuery *>(&ast) || typeid_cast<ASTDeleteQuery *>(&ast)
        || typeid_cast<ASTUpdateQuery *>(&ast);
    auto * query = dynamic_cast<ASTQueryWithOnCluster *>(&ast);
    if (!is_ddl || !query || fuzz_rand() % 30 != 0)
        return;

    if (!query->cluster.empty() && fuzz_rand() % 2 == 0)
    {
        query->cluster.clear();
        return;
    }
    query->cluster = pickRandomly(fuzz_rand, distributedClusterNames());
}

void QueryFuzzer::fuzzMain(ASTPtr & ast)
{
    current_ast_depth = 0;
    current_select_nesting = 0;
    iteration_count = 0;
    debug_visited_nodes.clear();
    debug_top_ast = &ast;
    last_query_parameters.clear();
    param_counter = 0;

    collectFuzzInfoMain(ast);
    fuzz(ast);
    fuzzOnCluster(ast->assumeMutableRef());

    /// Pick up any {name:type} params introduced during fuzzing (e.g. substituted from the
    /// column_like pool). Use try_emplace so values seeded above are not overwritten.
    std::function<void(const ASTPtr &)> seed_new_params = [&](const ASTPtr & node)
    {
        if (const auto * p = typeid_cast<const ASTQueryParameter *>(node.get()))
            last_query_parameters.try_emplace(p->name, generateParamValue());
        for (const auto & child : node->children)
            seed_new_params(child);
    };
    seed_new_params(ast);

    CurrentMetrics::set(CurrentMetrics::ASTFuzzerAccumulatedFragments, getAccumulatedStateSize());

    if (out_stream)
    {
        *out_stream << std::endl;
        *out_stream << ast->formatWithSecretsOneLine() << std::endl << std::endl;
    }
}

}

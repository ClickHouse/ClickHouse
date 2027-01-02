#include "config.h"

#if USE_MONGODB

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <Common/maskURIPassword.h>
#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <Common/parseAddress.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/FieldVisitorToString.h>
#include <Core/Joins.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/TypeTree.h>
#include <Formats/BSONTypes.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTIdentifier.h>
#include <Processors/Sources/MongoDBSource.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMongoDB.h>
#include <Storages/checkAndGetLiteralArgument.h>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>

#include <base/arithmeticOverflow.h>
#include <base/unaligned.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <memory>
#include <type_traits>
#include <variant>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int TYPE_MISMATCH;
}

namespace Setting
{
    extern const SettingsBool mongodb_throw_on_unsupported_query;
}

static constexpr const char * MONGODB_RESERVED_CHARS = "!?#/'\",;:$&()[]*+=@";

void MongoDBConfiguration::checkHosts(const ContextPtr & context) const
{
    /// The members of a replica set that are discovered later are checked by the client before it connects to them.
    for (const auto & host : uri->hosts)
    {
        /// A host name with '@' is the rest of a password with unescaped characters. The client refuses
        /// to use such a connection string before it resolves or contacts anything (see `MongoDB::Client::connect`),
        /// so there is nothing to allow here, and the filter must not get the name: it puts it into its message.
        if (host.host.contains('@'))
            continue;

        context->getRemoteHostFilter().checkHostAndPort(host.host, toString(host.port));
    }
}

void MongoDBConfiguration::checkCollection() const
{
    /// The name is sent to the server as a zero-terminated string.
    if (collection.empty() || collection.contains('\0'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "MongoDB collection name must be non-empty and must not contain NUL characters");
}

namespace
{

void throwIfServerCredentials(const MongoDB::URI & uri, std::string_view remedy)
{
    /// Only these take the credentials from the connection string; `MONGODB-OIDC`, `MONGODB-AWS`, `GSSAPI` and
    /// `MONGODB-X509` use the server's. Without a mechanism the client uses SCRAM or no authentication.
    /// The connection string keeps the name of the mechanism in its canonical form.
    static constexpr std::string_view allowed_mechanisms[] = {"SCRAM-SHA-1", "SCRAM-SHA-256", "PLAIN"};

    const String & mechanism = uri.auth_mechanism;
    const bool is_allowed_mechanism = mechanism.empty()
        || std::ranges::any_of(allowed_mechanisms, [&](std::string_view allowed) { return mechanism == allowed; });

    if (!is_allowed_mechanism)
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "MongoDB authentication mechanism '{}' is not allowed, because it authenticates with "
            "credentials of the server process. Use SCRAM-SHA-1, SCRAM-SHA-256 or PLAIN with a username and a password "
            "in the connection string{}.",
            mechanism, remedy);

    /// The deprecated `sslClientCertificateKeyFile` is kept under the canonical name, so this covers both.
    if (!uri.tls_certificate_key_file.empty())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "MongoDB connection option `tlsCertificateKeyFile` is not allowed, because it makes the server present a "
            "client certificate from its own filesystem. Use SCRAM-SHA-1, SCRAM-SHA-256 or PLAIN with a username and a "
            "password in the connection string{}.",
            remedy);
}

}

void MongoDBConfiguration::checkServerCredentialsForTable(const ContextPtr & context) const
{
    if (!context->shouldRestrictUserQueryS3Credentials())
        return;

    throwIfServerCredentials(*uri,
#if CLICKHOUSE_CLOUD
        ""
#else
        ", or enable the setting `s3_allow_server_credentials_in_user_queries`"
#endif
    );
}

void MongoDBConfiguration::checkServerCredentialsForDictionary() const
{
    throwIfServerCredentials(*uri, ", or define the dictionary in the server configuration files");
}

StorageMongoDB::StorageMongoDB(
    const StorageID & table_id_,
    MongoDBConfiguration configuration_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment)
    : StorageWithCommonVirtualColumns{table_id_}
    , configuration{std::move(configuration_)}
    , log(getLogger("StorageMongoDB (" + table_id_.getFullTableName() + ")"))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageMongoDB::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

Pipe StorageMongoDB::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t /*num_streams*/)
{
    /// Checked per read, with the query's settings: a table created with `mongodb(...)` is built with the global context.
    configuration.checkServerCredentialsForTable(context);

    storage_snapshot->check(column_names);

    Block sample_block;
    for (const String & column_name : column_names)
    {
        auto column_data = storage_snapshot->metadata->getColumns().getPhysical(column_name);
        sample_block.insert({ column_data.type, column_data.name });
    }

    MongoDB::FindOptions options;
    BSON::Document mongo_query = buildMongoDBQuery(context, options, query_info, sample_block);

    /// The remote host filter lives as long as the server, so the source can keep a pointer to it.
    return Pipe(std::make_shared<MongoDBSource>(
        configuration.uri, configuration.collection, std::move(mongo_query), std::move(options),
        std::make_shared<const Block>(std::move(sample_block)), max_block_size, &context->getRemoteHostFilter(), getFormatSettings(context)));
}

static String encodeString(const String & str)
{
    String encoded;
    Poco::URI::encode(str, MONGODB_RESERVED_CHARS, encoded);
    return encoded;
}

MongoDBConfiguration StorageMongoDB::getConfigurationFromCollection(MutableNamedCollectionPtr named_collection, ContextPtr context)
{
    MongoDBConfiguration configuration;
    if (named_collection->has("uri"))
    {
        validateNamedCollection(*named_collection, {"uri", "collection"}, {"oid_columns"});
        configuration.uri = std::make_shared<MongoDB::URI>(named_collection->get<String>("uri"));
    }
    else
    {
        validateNamedCollection(*named_collection, {
            "host", "port", "user", "password", "database", "collection"}, {"options", "oid_columns"});
        String user = named_collection->get<String>("user");
        String auth_string;
        if (!user.empty())
        {
            String escaped_user = encodeString(user);
            String escaped_password = encodeString(named_collection->get<String>("password"));
            auth_string = fmt::format("{}:{}@", escaped_user, escaped_password);
        }
        configuration.uri = std::make_shared<MongoDB::URI>(fmt::format("mongodb://{}{}:{}/{}?{}",
                                                      auth_string,
                                                      named_collection->get<String>("host"),
                                                      named_collection->get<UInt64>("port"),
                                                      named_collection->get<String>("database"),
                                                      named_collection->getOrDefault<String>("options", "")));
    }
    configuration.collection = named_collection->get<String>("collection");
    if (named_collection->has("oid_columns"))
        boost::split(configuration.oid_fields, named_collection->get<String>("oid_columns"), boost::is_any_of(","));

    configuration.checkHosts(context);
    configuration.checkCollection();
    return configuration;
}

static MongoDBConfiguration getConfigurationImpl(const StorageID * table_id, ASTs engine_args, ContextPtr context, bool allow_excessive_path_in_host)
{
    if (auto named_collection = tryGetNamedCollectionWithOverrides(engine_args, context, mongoDBSecretArguments(), /* throw_unknown_collection */ true, /* complex_args */ nullptr, table_id))
        return StorageMongoDB::getConfigurationFromCollection(named_collection, context);

    MongoDBConfiguration configuration;

    for (auto & engine_arg : engine_args)
        engine_arg = evaluateConstantExpressionOrIdentifierAsLiteral(engine_arg, context);

    if (engine_args.size() >= 5 && engine_args.size() <= 7)
    {
        configuration.collection = checkAndGetLiteralArgument<String>(engine_args[2], "collection");

        String options;
        if (engine_args.size() >= 6)
            options = checkAndGetLiteralArgument<String>(engine_args[5], "options");

        String user = checkAndGetLiteralArgument<String>(engine_args[3], "user");
        String auth_string;
        if (!user.empty())
        {
            String escaped_user = encodeString(user);
            String escaped_password = encodeString(checkAndGetLiteralArgument<String>(engine_args[4], "password"));
            auth_string = fmt::format("{}:{}@", escaped_user, escaped_password);
        }

        auto host_port = checkAndGetLiteralArgument<String>(engine_args[0], "host:port");
        auto database_name = checkAndGetLiteralArgument<String>(engine_args[1], "database");
        auto parsed_host_port = parseAddress(host_port, 27017);
        try
        {
            configuration.uri = std::make_shared<MongoDB::URI>(
                fmt::format("mongodb://{}{}:{}/{}?{}", auth_string, parsed_host_port.first, parsed_host_port.second, database_name, options));
        }
        catch (const Exception & e)
        {
            auto pos = host_port.find('/');
            if (e.code() != ErrorCodes::BAD_ARGUMENTS || !allow_excessive_path_in_host || pos == String::npos)
                throw;

            LOG_WARNING(getLogger("StorageMongoDB"), "Failed to parse MongoDB connection string: '{}', trying to remove everything after slash from the hostname", e.message());

            host_port = host_port.substr(0, pos);
            parsed_host_port = parseAddress(host_port, 27017);

            configuration.uri = std::make_shared<MongoDB::URI>(
                fmt::format("mongodb://{}{}:{}/{}?{}", auth_string, parsed_host_port.first, parsed_host_port.second, database_name, options));

            context->addOrUpdateWarningMessage(
                Context::WarningType::OBSOLETE_MONGO_TABLE_DEFINITION,
                PreformattedMessage::create(
                    "The first argument in '{}' table definition with MongoDB engine contains a path which was ignored. "
                    "To fix this, either use a complete MongoDB connection string with schema and database name as the first argument, "
                    "or use only host:port format and specify database name and other parameters separately in the table engine definition. "
                    "In future versions, this will be an error when loading the table.",
                    table_id ? table_id->getNameForLogs() : ""));
        }

        if (engine_args.size() == 7)
            boost::split(configuration.oid_fields,
                checkAndGetLiteralArgument<String>(engine_args[6], "oid_columns"), boost::is_any_of(","));
    }
    else if (engine_args.size() == 2 || engine_args.size() == 3)
    {
        configuration.collection = checkAndGetLiteralArgument<String>(engine_args[1], "database");
        configuration.uri = std::make_shared<MongoDB::URI>(checkAndGetLiteralArgument<String>(engine_args[0], "host"));
        if (engine_args.size() == 3)
            boost::split(configuration.oid_fields,
                checkAndGetLiteralArgument<String>(engine_args[2], "oid_columns"), boost::is_any_of(","));
    }
    else
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Incorrect number of arguments. Example usage: "
                            "MongoDB('host:port', 'database', 'collection', 'user', 'password'[, options[, oid_columns]]) or MongoDB('uri', 'collection'[, oid columns]).");

    configuration.checkHosts(context);
    configuration.checkCollection();

    return configuration;
}

MongoDBConfiguration StorageMongoDB::getConfiguration(ASTs engine_args, ContextPtr context)
{
    return getConfigurationImpl(nullptr, std::move(engine_args), context, false);
}

static std::string mongoFuncName(const std::string & func)
{
    if (func == "equals")
        return "$eq";
    if (func == "notEquals")
        return "$ne";
    if (func == "greaterThan" || func == "greater")
        return "$gt";
    if (func == "lessThan" || func == "less")
        return "$lt";
    if (func == "greaterOrEquals")
        return "$gte";
    if (func == "lessOrEquals")
        return "$lte";
    if (func == "in")
        return "$in";
    if (func == "notIn")
        return "$nin";
    if (func == "lessThan")
        return "$lt";
    if (func == "and")
        return "$and";
    if (func == "or")
        return "$or";

    return "";
}

static std::string invertMongoComparison(const std::string & func)
{
    if (func == "$gt")
        return "$lt";
    if (func == "$gte")
        return "$lte";
    if (func == "$lt")
        return "$gt";
    if (func == "$lte")
        return "$gte";

    return func;
}

/// `Bool` is a `UInt8` that `IDataType::equals` does not tell apart, but its values are written as BSON bools.
static bool boolDiffers(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    return isBool(removeNullable(lhs)) != isBool(removeNullable(rhs));
}

/// The source-type hint for converting a constant of type `from` to `to`. A `Bool` hint for `UInt8` (or the reverse)
/// compares equal to the target, so it would let even strict conversion keep a value outside the target's domain.
static const IDataType * conversionHint(const DataTypePtr & from, const DataTypePtr & to)
{
    if (from && boolDiffers(from, to) && removeNullable(from)->equals(*removeNullable(to)))
        return nullptr;
    return from.get();
}

static bool isWideInteger(const DataTypePtr & type)
{
    WhichDataType which(removeNullable(type));
    return which.isInteger() && !which.isNativeInteger();
}

/// The members of an `IN` list. A list of one member arrives as a plain constant.
static Array listMembers(const Field & value)
{
    Array members;
    if (value.getType() == Field::Types::Tuple)
    {
        const auto & value_tuple = value.safeGet<Tuple>();
        members.assign(value_tuple.begin(), value_tuple.end());
    }
    else if (value.getType() == Field::Types::Array)
        members = value.safeGet<Array>();
    else
        members.push_back(value);
    return members;
}

/// The type of the member `index` of an `IN` list of type `list_type`, or nothing if the list type does not tell it.
static DataTypePtr listMemberType(const DataTypePtr & list_type, size_t index)
{
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(list_type.get()))
        return index < tuple_type->getElements().size() ? tuple_type->getElements()[index] : nullptr;
    if (const auto * array_type = typeid_cast<const DataTypeArray *>(list_type.get()))
        return array_type->getNestedType();
    return list_type;
}

static bool isNonCanonicalBool(const Field & value, const DataTypePtr & type)
{
    return type && isBool(removeLowCardinalityAndNullable(type))
        && (value.getType() == Field::Types::UInt64 || value.getType() == Field::Types::Bool)
        && value.safeGet<UInt64>() > 1;
}

/// A `Bool` set probes truth values. Other column types may instead batch-cast a `Bool` member and keep its byte.
static Field setMemberValue(const Field & member, const DataTypePtr & member_type)
{
    if (member_type && isBool(removeLowCardinalityAndNullable(member_type))
        && (member.getType() == Field::Types::UInt64 || member.getType() == Field::Types::Bool))
        return Field(member.safeGet<UInt64>() != 0);
    return member;
}

/// Whether `value`, read from a BSON bool, satisfies the comparison with a constant, or nothing if that is not known.
static std::optional<bool> boolSatisfies(bool value, const std::string & func_name, const Field & bound)
{
    switch (bound.getType())
    {
        case Field::Types::Bool:
        case Field::Types::UInt64:
        case Field::Types::Int64:
        case Field::Types::UInt128:
        case Field::Types::Int128:
        case Field::Types::UInt256:
        case Field::Types::Int256:
        case Field::Types::Float64:
            break;
        default:
            return {};
    }

    const Field read_value = static_cast<UInt64>(value);
    if (func_name == "$eq")
        return accurateEquals(read_value, bound);
    if (func_name == "$ne")
        return !accurateEquals(read_value, bound);
    if (func_name == "$lt")
        return accurateLess(read_value, bound);
    if (func_name == "$lte")
        return accurateLessOrEqual(read_value, bound);
    if (func_name == "$gt")
        return accurateLess(bound, read_value);
    if (func_name == "$gte")
        return accurateLessOrEqual(bound, read_value);
    return {};
}

/// Whether `value`, read from a BSON bool, satisfies a comparison or a membership, or nothing if that is not known.
static std::optional<bool> boolMatches(bool value, const std::string & func_name, const Field & const_value, const DataTypePtr & const_type)
{
    if (func_name != "$in" && func_name != "$nin")
        return boolSatisfies(value, func_name, const_value);

    /// A member equal to the value decides the membership; a member that is not known to differ keeps the value.
    bool has_unknown_member = false;
    const Array members = listMembers(const_value);
    for (size_t i = 0; i < members.size(); ++i)
    {
        auto is_equal = boolSatisfies(value, "$eq", setMemberValue(members[i], listMemberType(const_type, i)));
        if (!is_equal.has_value())
            has_unknown_member = true;
        else if (*is_equal)
            return func_name == "$in";
    }
    if (has_unknown_member)
        return {};
    return func_name == "$nin";
}

/// The BSON bools that cannot satisfy a comparison of a `Bool` column. The reader takes any other BSON value too, and
/// converts it in ways that a MongoDB comparison cannot express, so the filter keeps every other document.
static BSON::Document unsatisfiableBools(const std::string & func_name, const Field & const_value, const DataTypePtr & const_type)
{
    BSON::ArrayBuilder bools;
    for (bool value : {false, true})
    {
        auto matches = boolMatches(value, func_name, const_value, const_type);
        if (matches.has_value() && !*matches)
            bools.addBool(value);
    }
    return bools.build();
}

static bool isNumberColumn(const DataTypePtr & type)
{
    const auto nested_type = removeNullable(type);
    WhichDataType which(nested_type);
    return (which.isInteger() || which.isFloat32() || which.isFloat64()) && !isBool(nested_type);
}

using BSONNumber = std::variant<Int64, Float64>;

template <typename Builder, typename... Name>
static void appendNumberAsBSON(Builder & builder, const BSONNumber & number, Name &&... name)
{
    std::visit([&](auto value)
    {
        if constexpr (std::is_same_v<decltype(value), Int64>)
            builder.addInt64(name..., value);
        else
            builder.addDouble(name..., value);
    }, number);
}

/// `2^exponent` or `-2^exponent` as a BSON number. A power of two is an exact `Double`.
static BSONNumber powerOfTwo(int exponent, bool negative)
{
    if (exponent < 63)
    {
        Int64 value = Int64{1} << exponent;
        return negative ? -value : value;
    }
    return std::ldexp(negative ? -1.0 : 1.0, exponent);
}

/// An integer as a BSON bound: an `Int64` if it holds it, otherwise a `Double` moved away from the bounded values.
static BSONNumber integerBound(Int128 value, bool is_upper)
{
    if (value >= std::numeric_limits<Int64>::min() && value <= std::numeric_limits<Int64>::max())
        return static_cast<Int64>(value);
    const auto rounded = static_cast<Float64>(value);
    return std::nextafter(rounded, is_upper ? std::numeric_limits<Float64>::infinity() : -std::numeric_limits<Float64>::infinity());
}

/// A number as an exact BSON number, or nothing if neither `Int64` nor `Double` holds it.
static std::optional<BSONNumber> exactNumber(const Field & value)
{
    switch (value.getType())
    {
        case Field::Types::Int64:
            return value.safeGet<Int64>();
        case Field::Types::UInt64:
        {
            const auto number = value.safeGet<UInt64>();
            if (number <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                return static_cast<Int64>(number);
            const auto rounded = static_cast<Float64>(number);
            if (rounded < 0x1p64 && static_cast<UInt64>(rounded) == number)
                return rounded;
            return {};
        }
        case Field::Types::Float64:
            return value.safeGet<Float64>();
        default:
            return {};
    }
}

/// The reader casts a BSON number to the column's type (`BSONElementAsNumber`). Within the type's range the cast is
/// monotonic and keeps the type's own values, so the numbers read as satisfying a comparison with `c` lie strictly
/// between two values of the type around `c`. For each, nothing means that there is no such bound.
struct NumberNeighbours
{
    /// The greatest value of the type that is at most `c`, and the greatest one below `c`.
    std::optional<BSONNumber> at_most;
    std::optional<BSONNumber> below;
    /// The least value of the type that is at least `c`, and the least one above `c`.
    std::optional<BSONNumber> at_least;
    std::optional<BSONNumber> above;
};

template <typename FloatType>
static NumberNeighbours floatNeighbours(const Field & bound)
{
    Float64 value = 0;
    if (bound.getType() == Field::Types::UInt64)
        value = static_cast<Float64>(bound.safeGet<UInt64>());
    else if (bound.getType() == Field::Types::Int64)
        value = static_cast<Float64>(bound.safeGet<Int64>());
    else
        value = bound.safeGet<Float64>();

    constexpr auto infinity = std::numeric_limits<FloatType>::infinity();
    /// A value beyond the type's range is read as an infinity.
    const auto max = static_cast<Float64>(std::numeric_limits<FloatType>::max());
    FloatType nearest = infinity;
    if (value < -max)
        nearest = -infinity;
    else if (value <= max)
        nearest = static_cast<FloatType>(value);
    auto is_below = [&](FloatType number) { return accurateLess(Field(static_cast<Float64>(number)), bound); };
    auto is_above = [&](FloatType number) { return accurateLess(bound, Field(static_cast<Float64>(number))); };
    auto as_bound = [](FloatType number) -> std::optional<BSONNumber>
    {
        return static_cast<Float64>(number);
    };

    NumberNeighbours neighbours;
    const FloatType at_least = is_below(nearest) ? std::nextafter(nearest, infinity) : nearest;
    const FloatType above = is_above(at_least) ? at_least : std::nextafter(at_least, infinity);
    const FloatType at_most = is_above(nearest) ? std::nextafter(nearest, -infinity) : nearest;
    const FloatType below = is_below(at_most) ? at_most : std::nextafter(at_most, -infinity);
    neighbours.at_least = as_bound(at_least);
    if (is_above(above))
        neighbours.above = as_bound(above);
    neighbours.at_most = as_bound(at_most);
    if (is_below(below))
        neighbours.below = as_bound(below);
    return neighbours;
}

static std::optional<NumberNeighbours> numberNeighbours(const Field & bound, const DataTypePtr & type)
{
    if (bound.getType() != Field::Types::UInt64 && bound.getType() != Field::Types::Int64 && bound.getType() != Field::Types::Float64)
        return {};

    WhichDataType which(type);
    if (which.isFloat32())
        return floatNeighbours<Float32>(bound);
    if (which.isFloat64())
        return floatNeighbours<Float64>(bound);

    /// An integer column truncates a `Double` towards zero.
    NumberNeighbours neighbours;
    if (bound.getType() == Field::Types::Float64)
    {
        const Float64 value = bound.safeGet<Float64>();
        const Float64 floor = std::floor(value);
        const Float64 ceil = std::ceil(value);
        constexpr auto infinity = std::numeric_limits<Float64>::infinity();
        const bool is_exact = std::abs(value) < 0x1p53;
        neighbours.at_most = floor;
        neighbours.below = is_exact ? ceil - 1 : std::nextafter(ceil, -infinity);
        neighbours.at_least = ceil;
        neighbours.above = is_exact ? floor + 1 : std::nextafter(floor, infinity);
        return neighbours;
    }

    const Int128 value = bound.getType() == Field::Types::UInt64 ? Int128(bound.safeGet<UInt64>()) : Int128(bound.safeGet<Int64>());
    neighbours.at_most = integerBound(value, /*is_upper=*/ false);
    neighbours.below = integerBound(value - 1, /*is_upper=*/ false);
    neighbours.at_least = integerBound(value, /*is_upper=*/ true);
    neighbours.above = integerBound(value + 1, /*is_upper=*/ true);
    return neighbours;
}

static BSON::Document numberRange(
    const std::string & column_name,
    const std::optional<BSONNumber> & greater_than,
    const std::optional<BSONNumber> & less_than)
{
    BSON::DocumentBuilder condition;
    if (greater_than)
        appendNumberAsBSON(condition, *greater_than, "$gt");
    if (less_than)
        appendNumberAsBSON(condition, *less_than, "$lt");
    if (!greater_than && !less_than)
        condition.addString("$type", "number");
    return BSON::DocumentBuilder().addDocument(column_name, condition.build()).build();
}

/// A filter on a numeric column. The reader casts a BSON number to the column's type, wrapping a number out of its range
/// and truncating a `Double` for an integer type, reads a bool as 0 or 1, parses a string, and reads a missing field or a
/// `null` as the default (`BSONElementAsNumber`). A MongoDB comparison sees the stored value, so the filter takes every
/// document that the reader may convert to a matching value, and the `WHERE` decides them.
static std::optional<BSON::Document> numberColumnFilter(
    const std::string & column_name, const std::string & func_name, const Field & const_value, const DataTypePtr & column_type)
{
    const auto type = removeNullable(column_type);
    BSON::ArrayBuilder filters;

    if (func_name == "$ne" || func_name == "$nin")
    {
        /// A number equal to an excluded value of the type is read as that value, and `$nin` keeps every other document.
        BSON::ArrayBuilder excluded;
        for (const auto & member : listMembers(const_value))
        {
            /// `NaN` differs from itself.
            if (member.getType() == Field::Types::Float64 && std::isnan(member.safeGet<Float64>()))
                continue;
            if (tryConvertFieldToTypeExact(member, *type, nullptr).isNull())
                continue;
            if (auto value = exactNumber(member))
                appendNumberAsBSON(excluded, *value);
        }
        return BSON::DocumentBuilder()
            .addDocument(column_name, BSON::DocumentBuilder().addArray("$nin", excluded.build()).build())
            .build();
    }

    for (const auto & member : (func_name == "$in" ? listMembers(const_value) : Array{const_value}))
    {
        if (member.isNull())
        {
            filters.addDocument(BSON::DocumentBuilder().addNull(column_name).build());
            continue;
        }
        /// `NaN` has no ordered neighbours. Comparisons with it are false, but `IN` can match it.
        if (member.getType() == Field::Types::Float64 && std::isnan(member.safeGet<Float64>()))
        {
            if (func_name == "$in")
                filters.addDocument(BSON::DocumentBuilder().addDouble(column_name, member.safeGet<Float64>()).build());
            continue;
        }
        auto neighbours = numberNeighbours(member, type);
        if (!neighbours)
            return {};
        if (func_name == "$eq" || func_name == "$in")
            filters.addDocument(numberRange(column_name, neighbours->below, neighbours->above));
        else if (func_name == "$lt")
            filters.addDocument(numberRange(column_name, {}, neighbours->at_least));
        else if (func_name == "$lte")
            filters.addDocument(numberRange(column_name, {}, neighbours->above));
        else if (func_name == "$gt")
            filters.addDocument(numberRange(column_name, neighbours->at_most, {}));
        else if (func_name == "$gte")
            filters.addDocument(numberRange(column_name, neighbours->below, {}));
        else
            return {};
    }

    if (WhichDataType(type).isInteger())
    {
        /// A number out of the type's range, or `NaN`, is not cast to a value that the comparison bounds.
        const int bits = static_cast<int>(type->getSizeOfValueInMemory() * 8);
        const bool is_signed = WhichDataType(type).isInt();
        const auto min = is_signed ? powerOfTwo(bits - 1, /*negative=*/ true) : BSONNumber{Int64{0}};
        const auto max_after = powerOfTwo(is_signed ? bits - 1 : bits, /*negative=*/ false);
        BSON::DocumentBuilder below_min;
        appendNumberAsBSON(below_min, min, "$lt");
        filters.addDocument(BSON::DocumentBuilder().addDocument(column_name, below_min.build()).build());
        BSON::DocumentBuilder above_max;
        appendNumberAsBSON(above_max, max_after, "$gte");
        filters.addDocument(BSON::DocumentBuilder().addDocument(column_name, above_max.build()).build());
        filters.addDocument(BSON::DocumentBuilder().addDouble(column_name, std::numeric_limits<Float64>::quiet_NaN()).build());
    }

    BSON::ArrayBuilder bools;
    bool default_matches = false;
    for (bool value : {false, true})
    {
        /// The members are already converted to the column's type.
        auto matches = boolMatches(value, func_name, const_value, nullptr);
        if (matches.has_value() && !*matches)
            continue;
        bools.addBool(value);
        /// A missing field or a `null` is read as 0, like `false`, unless the column is `Nullable`.
        default_matches |= !value && !column_type->isNullable();
    }
    if (!bools.empty())
        filters.addDocument(BSON::DocumentBuilder()
            .addDocument(column_name, BSON::DocumentBuilder().addArray("$in", bools.build()).build()).build());
    /// A string may be parsed to any value.
    filters.addDocument(BSON::DocumentBuilder()
        .addDocument(column_name, BSON::DocumentBuilder().addString("$type", "string").build()).build());
    if (default_matches)
    {
        filters.addDocument(BSON::DocumentBuilder()
            .addDocument(column_name, BSON::DocumentBuilder().addBool("$exists", false).build()).build());
        filters.addDocument(BSON::DocumentBuilder()
            .addDocument(column_name, BSON::DocumentBuilder().addString("$type", "null").build()).build());
    }

    return BSON::DocumentBuilder().addArray("$or", filters.build()).build();
}

/// A filter on a `String` column. The reader writes every BSON value as text: a number, a bool, an `ObjectId`, a binary,
/// a date, an array or a document, and reads a missing field or a `null` as the default (`BSONElementAsString`). A MongoDB
/// comparison with a string takes only strings and the arrays with a matching element, so the filter takes every document
/// that the reader may write as a text matching all `comparisons`, and the `WHERE` decides them.
/// Several comparisons are only the two bounds of a range, which stay in one member, so that MongoDB bounds an index scan by both.
static BSON::Document stringColumnFilter(
    const std::string & column_name,
    const BSON::DocumentView & comparisons,
    const DataTypePtr & column_type)
{
    BSON::ArrayBuilder filters;
    filters.addDocument(BSON::DocumentBuilder().addDocument(column_name, comparisons).build());
    /// Arrays and symbols are written as JSON starting with `[` and `"`. Avoid an unbounded index scan when that text cannot match.
    auto json_may_match = [](std::string_view func_name, const BSON::Element & value, char first_byte)
    {
        if (value.type() != BSONType::STRING)
            return false;
        const auto bound = value.getString();
        if (func_name == "$lt" || func_name == "$lte")
            return !bound.empty() && static_cast<unsigned char>(bound.front()) >= first_byte;
        if (func_name == "$gt" || func_name == "$gte")
            return bound.empty() || static_cast<unsigned char>(bound.front()) <= first_byte;
        return !bound.empty() && bound.front() == first_byte;
    };
    bool include_arrays = true;
    bool include_symbols = true;
    bool is_negative = false;
    for (const auto & func_value : comparisons)
    {
        const auto func_name = func_value.name();
        if (func_name == "$ne" || func_name == "$nin")
        {
            is_negative = true;
            continue;
        }
        bool array_may_match = false;
        bool symbol_may_match = false;
        if (func_name == "$in")
        {
            for (const auto & element : func_value.getArray())
            {
                array_may_match |= json_may_match(func_name, element, '[');
                symbol_may_match |= json_may_match(func_name, element, '"');
            }
        }
        else
        {
            array_may_match = json_may_match(func_name, func_value, '[');
            symbol_may_match = json_may_match(func_name, func_value, '"');
        }
        include_arrays &= array_may_match;
        include_symbols &= symbol_may_match;
    }
    if (include_arrays)
        filters.addDocument(BSON::DocumentBuilder()
            .addDocument(column_name, BSON::DocumentBuilder().addString("$type", "array").build()).build());
    if (include_symbols)
        filters.addDocument(BSON::DocumentBuilder()
            .addDocument(column_name, BSON::DocumentBuilder().addString("$type", "symbol").build()).build());
    if (!is_negative)
    {
        BSON::ArrayBuilder other_types;
        for (const auto * type : {"objectId", "binData", "bool", "int", "long", "double", "decimal", "date", "timestamp",
            "object", "regex", "dbPointer", "undefined", "javascript", "javascriptWithScope", "minKey", "maxKey"})
            other_types.addString(type);
        filters.addDocument(BSON::DocumentBuilder()
            .addDocument(column_name, BSON::DocumentBuilder().addArray("$type", other_types.build()).build()).build());
        /// `null` also matches a missing field.
        if (!column_type->isNullable())
            filters.addDocument(BSON::DocumentBuilder().addNull(column_name).build());
    }
    return BSON::DocumentBuilder().addArray("$or", filters.build()).build();
}

/// MongoDB compares the stored value, and the column holds it without the digits below the scale, so the filter matches a superset.
/// A MongoDB comparison with a number does not match the values of other types, so `$not` keeps them.
static BSON::Document decimalColumnFilter(
    const String & column_name, const DataTypePtr & column_type, const std::string & func_name, const Field & constant)
{
    const bool is_equality = func_name == "$eq" || func_name == "$in";
    const bool has_lower_bound = is_equality || func_name == "$gt" || func_name == "$gte";
    const bool has_upper_bound = is_equality || func_name == "$lt" || func_name == "$lte";
    if (!has_lower_bound && !has_upper_bound)
        return {};

    const auto decimal_type = removeNullable(column_type);
    /// The dropped digits are less than one unit of the last digit. The conversions to `Float64` are off by a few units of 2^-53.
    const Float64 absolute_margin = 2 * std::pow(10.0, -static_cast<Float64>(getDecimalScale(*decimal_type)));
    constexpr Float64 relative_margin = 1e-14;

    Float64 lower_bound = std::numeric_limits<Float64>::infinity();
    Float64 upper_bound = -std::numeric_limits<Float64>::infinity();
    for (auto & member : listMembers(constant))
    {
        /// A string is compared as a value of the column's type.
        if (member.getType() == Field::Types::String)
            member = tryConvertFieldToType(member, *decimal_type);
        if (member.isNull())
            return {};

        const Float64 number = applyVisitor(FieldVisitorConvertToNumber<Float64>(), member);
        if (!std::isfinite(number))
            return {};

        const Float64 margin = absolute_margin + std::abs(number) * relative_margin;
        lower_bound = std::min(lower_bound, number - margin);
        upper_bound = std::max(upper_bound, number + margin);
    }

    BSON::ArrayBuilder conditions;
    auto exclude = [&](std::string_view comparison, Float64 bound)
    {
        const auto excluded = BSON::DocumentBuilder().addDouble(comparison, bound).build();
        conditions.addDocument(BSON::DocumentBuilder()
            .addDocument(column_name, BSON::DocumentBuilder().addDocument("$not", excluded).build()).build());
    };
    if (has_lower_bound)
        exclude("$lt", lower_bound);
    if (has_upper_bound)
        exclude("$gt", upper_bound);
    return BSON::DocumentBuilder().addArray("$and", conditions.build()).build();
}

/// Appends a constant of the query as an element of a document (with the name) or of an array (without it).
template <typename Builder, typename... Name>
static void appendFieldAsBSON(Builder & builder, const Field & field, const DataTypePtr & nullable_type, bool is_oid, Name &&... name)
{
    if (field.isNull())
    {
        builder.addNull(name...);
        return;
    }

    const auto type = removeNullable(nullable_type);
    switch (type->getTypeId())
    {
        case TypeIndex::Nothing:
            builder.addNull(name...);
            break;
        case TypeIndex::String:
            if (is_oid)
                builder.addObjectId(name..., BSON::ObjectId::parse(field.safeGet<String>()));
            else
                builder.addString(name..., field.safeGet<String>());
            break;
        case TypeIndex::UInt8:
            if (isBool(type))
                builder.addBool(name..., field.safeGet<UInt8>() != 0);
            else
                builder.addInt32(name..., static_cast<Int32>(field.safeGet<UInt8>()));
            break;
        case TypeIndex::UInt16:
            builder.addInt32(name..., static_cast<Int32>(field.safeGet<UInt16>()));
            break;
        case TypeIndex::UInt32:
            builder.addInt64(name..., static_cast<Int64>(field.safeGet<UInt32>()));
            break;
        case TypeIndex::UInt64:
            builder.addDouble(name..., static_cast<Float64>(field.safeGet<UInt64>()));
            break;
        case TypeIndex::Int8:
            builder.addInt32(name..., static_cast<Int32>(field.safeGet<Int8>()));
            break;
        case TypeIndex::Int16:
            builder.addInt32(name..., static_cast<Int32>(field.safeGet<Int16>()));
            break;
        case TypeIndex::Int32:
            builder.addInt32(name..., static_cast<Int32>(field.safeGet<Int32>()));
            break;
        case TypeIndex::Int64:
            builder.addInt64(name..., field.safeGet<Int64>());
            break;
        case TypeIndex::Float32:
            builder.addDouble(name..., field.safeGet<Float32>());
            break;
        case TypeIndex::Float64:
            builder.addDouble(name..., field.safeGet<Float64>());
            break;
        /// MongoDB keeps dates as milliseconds since the epoch.
        case TypeIndex::Date:
            builder.addDateTime(name..., static_cast<Int64>(field.safeGet<UInt16>()) * 86400 * 1000);
            break;
        case TypeIndex::Date32:
            builder.addDateTime(name..., static_cast<Int64>(field.safeGet<Int32>()) * 86400 * 1000);
            break;
        case TypeIndex::DateTime:
            builder.addDateTime(name..., static_cast<Int64>(field.safeGet<UInt32>()) * 1000);
            break;
        case TypeIndex::UUID:
        {
            /// The bytes in the order of the text representation.
            const auto & uuid = field.safeGet<UUID>().toUnderType();
            char bytes[16];
            unalignedStoreBigEndian<UInt64>(bytes, uuid.items[0]);
            unalignedStoreBigEndian<UInt64>(bytes + 8, uuid.items[1]);
            builder.addBinary(name..., std::string_view(bytes, sizeof(bytes)), static_cast<UInt8>(BSONBinarySubtype::UUID));
            break;
        }
        case TypeIndex::Tuple:
        {
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get());
            if (!tuple_type)
                throw Exception(ErrorCodes::TYPE_MISMATCH, "Expected Tuple type, got {}.", type->getPrettyName());

            const auto & elem_types = tuple_type->getElements();
            const auto & tuple_value = field.safeGet<Tuple>();
            if (elem_types.size() != tuple_value.size())
                throw Exception(ErrorCodes::TYPE_MISMATCH, "Tuple size mismatch, expected {} elements, got {} in field.", elem_types.size(), tuple_value.size());

            BSON::ArrayBuilder array;
            for (size_t i = 0; i < elem_types.size(); ++i)
                appendFieldAsBSON(array, tuple_value[i], elem_types[i], is_oid);
            builder.addArray(name..., array.build());
            break;
        }
        case TypeIndex::Array:
        {
            const auto * array_type = typeid_cast<const DataTypeArray *>(type.get());
            if (!array_type)
                throw Exception(ErrorCodes::TYPE_MISMATCH, "Expected Array type, got {}.", type->getPrettyName());

            const auto & elem_type = array_type->getNestedType();
            BSON::ArrayBuilder array;
            for (const auto & elem : field.safeGet<Array>())
                appendFieldAsBSON(array, elem, elem_type, is_oid);
            builder.addArray(name..., array.build());
            break;
        }
        default:
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Fields with type '{}' is not supported.", type->getPrettyName());
    }
}

static const ColumnNode * getColumnNode(const QueryTreeNodePtr & node, const JoinNode * join_node, const StorageID & storage_id)
{
    const auto * column = node->as<ColumnNode>();
    if (!column)
        return {};

    // Skip unknown columns, which don't belong to the table.
    const auto & table = column->getColumnSource()->as<TableNode>();
    const auto & table_function = column->getColumnSource()->as<TableFunctionNode>();
    if (!table && !table_function)
        return {};

    // Skip columns from other tables in JOIN queries.
    if (table && table->getStorage()->getStorageID() != storage_id)
        return {};
    if (table_function && table_function->getStorage()->getStorageID() != storage_id)
        return {};
    if (join_node && column->getColumnSource().get() != join_node->getLeftTableExpressionNode().get())
        return {};

    return column;
}

bool StorageMongoDB::isComparedByMongoDB(const ContextPtr & context, const ColumnNode & column) const
{
    /// The documents do not have the virtual and the `ALIAS` columns.
    const auto metadata = getInMemoryMetadataPtr(context, false);
    if (getLocalOnlyColumnNames(metadata).contains(column.getColumnName()))
        return false;

    /// The value that is read from a document or converted from text is not the value that MongoDB compares.
    return !anyInTypeTree(*column.getResultType(), [](const IDataType & type)
    {
        const WhichDataType which(type);
        return which.isTuple() || which.isMap() || which.isObject() || which.isFixedString() || which.isIPv4() || which.isIPv6()
            || which.isEnum() || which.isLowCardinality();
    });
}

std::optional<BSON::Document> StorageMongoDB::visitWhereConstant(
    const ContextPtr & context,
    const ConstantNode * const_node,
    const JoinNode * join_node,
    bool & is_superset)
{
    if (const_node->hasSourceExpression())
    {
        if (const auto * func_node = const_node->getSourceExpression()->as<FunctionNode>())
            return visitWhereFunction(context, func_node, join_node, is_superset);
    }
    return {};
}

std::optional<BSON::Document> StorageMongoDB::visitWhereFunctionArguments(
    const ColumnNode * column_node,
    const ConstantNode * const_node,
    const FunctionNode * func,
    bool invert_comparison,
    bool & is_superset)
{
    auto func_name = mongoFuncName(func->getFunctionName());

    if (func_name.empty())
    {
        LOG_DEBUG(log, "MongoDB function name not found for '{}'", func->getFunctionName());
        return {};
    }

    if (invert_comparison)
    {
        func_name = invertMongoComparison(func_name);
    }

    if (isDecimal(removeNullable(column_node->getResultType())))
    {
        is_superset = true;
        return decimalColumnFilter(column_node->getColumnName(), column_node->getResultType(), func_name, const_node->getValue());
    }

    auto const_type = const_node->getResultType();
    auto column_type = column_node->getResultType();
    auto const_value = const_node->getValue();

    if (!isBool(removeNullable(column_type)))
    {
        if (func_name == "$in" || func_name == "$nin")
        {
            const Array members = listMembers(const_value);
            for (size_t i = 0; i < members.size(); ++i)
            {
                if (isNonCanonicalBool(members[i], listMemberType(const_type, i)))
                {
                    LOG_DEBUG(log, "Cannot push down a non-canonical `Bool` set member for column type {}", column_type->getName());
                    return {};
                }
            }
        }
        else if (isNonCanonicalBool(const_value, const_type))
        {
            LOG_DEBUG(log, "Cannot push down a non-canonical `Bool` bound for column type {}", column_type->getName());
            return {};
        }
    }

    /// `$ne` and `$nin` also match a missing field, a `null` and a value of another BSON type, which the reader may convert
    /// to an excluded value (`NULL`, the default, or a number read as a string), so the local `WHERE` drops them.
    if (func_name == "$ne" || func_name == "$nin")
        is_superset = true;

    /// The reader wraps BSON numbers to `UInt8`, and set membership probes their truth value.
    /// Comparing the original BSON value cannot express either conversion, even for an ordinary bound.
    /// A BSON bool is read as 0 or 1, so the filter drops the bools that cannot match and the `WHERE` decides the rest.
    if (isBool(removeNullable(column_type)))
    {
        is_superset = true;
        return BSON::DocumentBuilder()
            .addDocument(column_node->getColumnName(), BSON::DocumentBuilder()
                .addArray("$nin", unsatisfiableBools(func_name, const_value, const_type)).build())
            .build();
    }

    bool is_const_number = WhichDataType(const_type).isNumber() && !isBool(const_type);
    bool is_column_number = WhichDataType(removeNullable(column_type)).isNumber() && !isBool(removeNullable(column_type));
    const bool is_number_column = isNumberColumn(column_type);
    const DataTypePtr number_column_type = column_type;

    if (func_name == "$in" || func_name == "$nin")
    {
        Array elements = listMembers(const_value);

        /// The list is a `Tuple` type over an `Array` value, so the elements are converted one by one.
        /// A member converts as `IN` converts it, strictly but to the column's type; a member the type cannot
        /// hold matches nothing. A member whose conversion loses part of the value is refused like a lossy
        /// bound; `$nin` only returns more rows, which the `WHERE` drops, so it keeps the member.
        /// `fieldAsBSONValue` writes no wide integer, so the members of a wide integer column are written as `Int64`s.
        const DataTypePtr member_type = isWideInteger(column_type) ? make_intrusive<DataTypeInt64>() : column_type;
        Array converted_elements;
        converted_elements.reserve(elements.size());
        for (size_t i = 0; i < elements.size(); ++i)
        {
            /// Before MongoDB 8.0, `null` in `$nin` also excludes BSON `undefined`, which the reader
            /// converts to the string 'undefined'. Leave `NULL` handling to the local `NOT IN`.
            if (func_name == "$nin" && elements[i].isNull() && isString(removeNullable(column_type)))
                continue;

            const DataTypePtr element_type = listMemberType(const_type, i);
            elements[i] = setMemberValue(elements[i], element_type);

            /// Every element is converted: the list is written with the column's type, so a `Float64`
            /// element under an integer column would be read back as an integer.
            Field converted;
            if (element_type && element_type->equals(*column_type) && !boolDiffers(element_type, column_type))
                converted = elements[i];
            else
            {
                const auto * element_hint = conversionHint(element_type, column_type);
                converted = tryConvertFieldToType(elements[i], *column_type, element_hint, {}, /*strict=*/ true);
                if (converted.isNull())
                {
                    auto value_string = applyVisitor(FieldVisitorToString(), elements[i]);
                    LOG_DEBUG(log, "Constant value {} matches no value of column type {}", value_string, column_type->getName());
                    continue;
                }
                if (func_name == "$in" && tryConvertFieldToTypeExact(elements[i], *column_type, element_hint).isNull())
                {
                    auto value_string = applyVisitor(FieldVisitorToString(), elements[i]);
                    LOG_DEBUG(log, "Constant value {} is not stored as a value of column type {}", value_string, column_type->getName());
                    return {};
                }
            }

            if (member_type != column_type)
            {
                converted = tryConvertFieldToTypeExact(converted, *member_type, nullptr);
                if (converted.isNull())
                {
                    auto value_string = applyVisitor(FieldVisitorToString(), elements[i]);
                    LOG_DEBUG(log, "Cannot write constant value {} as a BSON value of column type {}", value_string, column_type->getName());
                    return {};
                }
            }

            converted_elements.push_back(std::move(converted));
        }

        const_value = std::move(converted_elements);
        column_type = make_intrusive<DataTypeArray>(member_type);
        const_type = column_type;
    }

    /// Conversion is required because MongoDB cannot perform implicit cast and the result of WHERE clause may be incorrect.
    /// But implicit conversion between numbers works well and doesn't affect the result of WHERE clause.
    /// `fieldAsBSONValue` writes no wide integer, so a bound of a wide integer column is written as an `Int64`.
    const DataTypePtr bound_type = isWideInteger(column_type) ? make_intrusive<DataTypeInt64>() : column_type;
    if ((!const_type->equals(*column_type) || boolDiffers(const_type, column_type)) && (!is_const_number || !is_column_number))
    {
        /// The constant becomes an exact filter bound; a lossy one is refused like any other predicate MongoDB cannot take.
        auto converted_value = tryConvertFieldToTypeExact(const_value, *column_type, conversionHint(const_type, column_type));
        if (!converted_value.isNull() && bound_type != column_type)
            converted_value = tryConvertFieldToTypeExact(converted_value, *bound_type, nullptr);
        if (converted_value.isNull())
        {
            auto value_string = applyVisitor(FieldVisitorToString(), const_value);
            LOG_DEBUG(log, "Cannot convert constant value {} to column type {}", value_string, column_type->getName());
            return {};
        }

        const_type = bound_type;
        const_value = std::move(converted_value);
    }
    else if (isWideInteger(const_type))
    {
        /// A number compares with any numeric column as it is, but a wide integer is written as an `Int64` too.
        const DataTypePtr int64_type = make_intrusive<DataTypeInt64>();
        auto converted_value = tryConvertFieldToTypeExact(const_value, *int64_type, nullptr);
        if (converted_value.isNull())
        {
            auto value_string = applyVisitor(FieldVisitorToString(), const_value);
            LOG_DEBUG(log, "Cannot write constant value {} as a BSON value of column type {}", value_string, column_type->getName());
            return {};
        }
        const_type = int64_type;
        const_value = std::move(converted_value);
    }

    if (is_number_column)
    {
        is_superset = true;
        auto filter = numberColumnFilter(column_node->getColumnName(), func_name, const_value, number_column_type);
        if (!filter)
            LOG_DEBUG(log, "Cannot bound the values read from column type {}", number_column_type->getName());
        return filter;
    }

    /// A list that turned into a single value is compared with it.
    const auto value_type_id = removeNullable(const_type)->getTypeId();
    const bool is_array_value = !const_value.isNull() && (value_type_id == TypeIndex::Array || value_type_id == TypeIndex::Tuple);
    if (func_name == "$in" && !is_array_value)
        func_name = "$eq";
    if (func_name == "$nin" && !is_array_value)
        func_name = "$ne";

    BSON::DocumentBuilder condition;
    appendFieldAsBSON(condition, const_value, const_type, configuration.isOidColumn(column_node->getColumnName()), func_name);
    auto comparison = condition.build();
    /// An `ObjectId` column is compared as an `ObjectId`.
    if (isString(removeNullable(column_node->getResultType())) && !configuration.isOidColumn(column_node->getColumnName()))
    {
        is_superset = true;
        return stringColumnFilter(column_node->getColumnName(), comparison, column_node->getResultType());
    }

    return BSON::DocumentBuilder().addDocument(column_node->getColumnName(), comparison).build();
}

std::optional<BSON::Document> StorageMongoDB::visitWhereFunction(
    const ContextPtr & context,
    const FunctionNode * func,
    const JoinNode * join_node,
    bool & is_superset)
{
    const auto & argumnet_nodes = func->getArguments().getNodes();
    if (func->getArguments().getNodes().empty())
        return {};

    if (argumnet_nodes.size() == 1)
    {
        const auto * column = getColumnNode(func->getArguments().getNodes().at(0), join_node, this->getStorageID());
        if (!column || !isComparedByMongoDB(context, *column))
            return {};

        // Only these function can have exactly one argument and be passed to MongoDB.
        const auto & function_name = func->getFunctionName();
        if (function_name != "isNull" && function_name != "isNotNull" && function_name != "empty" && function_name != "notEmpty")
            return {};
        /// `{column: {operator: operand}}`
        auto make_condition = [&](const BSON::Document & condition)
        {
            return BSON::DocumentBuilder().addDocument(column->getColumnName(), condition).build();
        };
        const auto column_type = removeNullable(column->getResultType());
        if (function_name == "empty" || function_name == "notEmpty")
        {
            if (isArray(column_type))
            {
                if (function_name == "empty")
                {
                    /// A missing field and a `null` are read as `[]`. `$eq: null` alone would also match `[null]`, which is
                    /// not empty.
                    return BSON::DocumentBuilder().addArray("$or", BSON::ArrayBuilder()
                        .addDocument(make_condition(BSON::DocumentBuilder()
                            .addNull("$eq")
                            .addDocument("$not", BSON::DocumentBuilder().addString("$type", "array").build()).build()))
                        .addDocument(make_condition(BSON::DocumentBuilder().addInt32("$size", 0).build()))
                        .build()).build();
                }
                return make_condition(BSON::DocumentBuilder().addString("$type", "array")
                    .addDocument("$not", BSON::DocumentBuilder().addInt32("$size", 0).build()).build());
            }
            if (!isString(column_type))
                return {};
        }

        if (!isString(column_type))
            return make_condition(BSON::DocumentBuilder().addNull(function_name == "isNull" ? "$eq" : "$ne").build());

        /// The reader reads any BSON value into a `String`: `null`, a missing field, `""`, an empty binary and an empty JavaScript
        /// code as an empty string
        /// (or `NULL`), the others as non-empty strings.
        /// A `null` also matches an array with a `null` element and an `undefined`, which the reader takes as non-`NULL`, non-empty
        /// strings, so the filters below keep them, and the `WHERE` decides the documents they match.
        is_superset = true;
        if (function_name == "isNull")
            return make_condition(BSON::DocumentBuilder().addNull("$eq").build());
        if (function_name == "empty")
            return BSON::DocumentBuilder().addArray("$or", BSON::ArrayBuilder()
                .addDocument(make_condition(BSON::DocumentBuilder()
                    .addArray("$in", BSON::ArrayBuilder().addNull().addString("").build()).build()))
                .addDocument(make_condition(BSON::DocumentBuilder()
                    .addArray("$type", BSON::ArrayBuilder().addString("binData").addString("javascript").build()).build()))
                .build()).build();

        BSON::ArrayBuilder excluded;
        excluded.addNull();
        if (function_name != "isNotNull")
            excluded.addString("");
        return BSON::DocumentBuilder().addArray("$or", BSON::ArrayBuilder()
            .addDocument(make_condition(BSON::DocumentBuilder().addArray("$nin", excluded.build()).build()))
            .addDocument(make_condition(BSON::DocumentBuilder()
                .addArray("$type", BSON::ArrayBuilder().addString("array").addString("undefined").addString("symbol").build()).build()))
            .build()).build();
    }

    if (argumnet_nodes.size() == 2)
    {
        const auto * left_column = getColumnNode(func->getArguments().getNodes().at(0), join_node, getStorageID());
        const auto * right_const = func->getArguments().getNodes().at(1)->as<ConstantNode>();

        if (left_column && right_const)
        {
            if (!isComparedByMongoDB(context, *left_column))
                return {};
            return visitWhereFunctionArguments(left_column, right_const, func, false, is_superset);
        }

        /// We cannot invert "in" and "notIn" functions.
        if (func->getFunctionName() == "in" || func->getFunctionName() == "notIn")
            return {};

        const auto * left_const = func->getArguments().getNodes().at(0)->as<ConstantNode>();
        const auto * right_column = getColumnNode(func->getArguments().getNodes().at(1), join_node, getStorageID());

        if (left_const && right_column)
        {
            if (!isComparedByMongoDB(context, *right_column))
                return {};
            return visitWhereFunctionArguments(right_column, left_const, func, true, is_superset);
        }
    }

    auto func_name = mongoFuncName(func->getFunctionName());
    if (func_name.empty())
        return {};

    BSON::ArrayBuilder arr;

    /// The two bounds of a `String` range stay in one member, so that MongoDB bounds an index scan by both.
    std::vector<bool> is_merged(argumnet_nodes.size());
    if (func->getFunctionName() == "and")
    {
        struct StringBound
        {
            size_t argument;
            std::string func_name;
            String value;
            DataTypePtr column_type;
        };
        std::map<std::string, std::vector<StringBound>> column_bounds;
        for (size_t i = 0; i < argumnet_nodes.size(); ++i)
        {
            const auto * bound = argumnet_nodes[i]->as<FunctionNode>();
            if (!bound || bound->getArguments().getNodes().size() != 2)
                continue;
            const auto & bound_name = bound->getFunctionName();
            if (bound_name != "less" && bound_name != "lessOrEquals" && bound_name != "greater" && bound_name != "greaterOrEquals")
                continue;

            const auto & bound_arguments = bound->getArguments().getNodes();
            auto bound_func_name = mongoFuncName(bound_name);
            const auto * column = getColumnNode(bound_arguments[0], join_node, getStorageID());
            const auto * constant = bound_arguments[1]->as<ConstantNode>();
            if (!column || !constant)
            {
                column = getColumnNode(bound_arguments[1], join_node, getStorageID());
                constant = bound_arguments[0]->as<ConstantNode>();
                bound_func_name = invertMongoComparison(bound_func_name);
            }
            if (!column || !constant || !isString(removeNullable(column->getResultType())) || configuration.isOidColumn(column->getColumnName()))
                continue;
            /// Like the ordinary comparison handlers, only columns that MongoDB compares itself may be pushed down.
            if (!isComparedByMongoDB(context, *column))
                continue;
            if (!isString(constant->getResultType()) || constant->getValue().getType() != Field::Types::String)
                continue;

            column_bounds[column->getColumnName()].push_back(
                {i, bound_func_name, constant->getValue().safeGet<String>(), column->getResultType()});
        }

        auto is_lower = [](const StringBound & bound) { return bound.func_name == "$gt" || bound.func_name == "$gte"; };
        for (const auto & [column_name, bounds] : column_bounds)
        {
            if (bounds.size() != 2 || is_lower(bounds[0]) == is_lower(bounds[1]))
                continue;

            BSON::DocumentBuilder comparisons;
            for (const auto & bound : bounds)
            {
                comparisons.addString(bound.func_name, bound.value);
                is_merged[bound.argument] = true;
            }
            is_superset = true;
            arr.addDocument(stringColumnFilter(column_name, comparisons.build(), bounds.front().column_type));
        }
    }

    for (size_t i = 0; i < argumnet_nodes.size(); ++i)
    {
        if (is_merged[i])
            continue;

        auto res_value = visitWhereNode(context, argumnet_nodes[i], join_node, is_superset);
        if (!res_value)
            return {};

        arr.addDocument(*res_value);
    }

    return BSON::DocumentBuilder().addArray(func_name, arr.build()).build();
}

std::optional<BSON::Document> StorageMongoDB::visitWhereNode(
    const ContextPtr & context,
    const QueryTreeNodePtr & where_node,
    const JoinNode * join_node,
    bool & is_superset)
{
    checkStackSize();

    if (const auto * func = where_node->as<FunctionNode>())
        return visitWhereFunction(context, func, join_node, is_superset);

    if (const auto * const_expr = where_node->as<ConstantNode>())
        return visitWhereConstant(context, const_expr, join_node, is_superset);

    return {};
}

BSON::Document StorageMongoDB::buildMongoDBQuery(const ContextPtr & context, MongoDB::FindOptions & options, const SelectQueryInfo & query, const Block & sample_block)
{
    BSON::DocumentBuilder projection;
    for (const auto & column : sample_block)
        projection.addInt32(column.name, 1);

    options.projection = projection.build();
    LOG_DEBUG(log, "MongoDB projection has built: '{}'", options.projection.toJSON());

    bool throw_on_error = context->getSettingsRef()[Setting::mongodb_throw_on_unsupported_query];

    if (!query.query_tree)
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "MongoDB storage requires the query tree, which is not available for this query. You can disable this error with 'SET mongodb_throw_on_unsupported_query=0', but this may cause poor performance, and is highly not recommended");
        return {};
    }

    const auto & query_tree = query.query_tree->as<QueryNode &>();

    if (throw_on_error)
    {
        if (query_tree.hasHaving())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "HAVING section is not supported. You can disable this error with 'SET mongodb_throw_on_unsupported_query=0', but this may cause poor performance, and is highly not recommended");
        if (query_tree.hasGroupBy())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "GROUP BY section is not supported. You can disable this error with 'SET mongodb_throw_on_unsupported_query=0', but this may cause poor performance, and is highly not recommended");
        if (query_tree.hasWindow())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "WINDOW section is not supported. You can disable this error with 'SET mongodb_throw_on_unsupported_query=0', but this may cause poor performance, and is highly not recommended");
        if (query_tree.hasPrewhere())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "PREWHERE section is not supported. You can disable this error with 'SET mongodb_throw_on_unsupported_query=0', but this may cause poor performance, and is highly not recommended");
        if (query_tree.hasLimitBy())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "LIMIT BY section is not supported. You can disable this error with 'SET mongodb_throw_on_unsupported_query=0', but this may cause poor performance, and is highly not recommended");
    }

    auto on_error = [&] (const auto * node)
    {
        /// Reset limit, because if we omit ORDER BY, it should not be applied
        options.limit = 0;

        if (throw_on_error)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Only simple queries are supported, failed to convert expression '{}' to MongoDB query. "
                "You can disable this restriction with 'SET mongodb_throw_on_unsupported_query=0', to read the full table and process on ClickHouse side (this may cause poor performance)", node->formatASTForErrorMessage());
        LOG_WARNING(log, "Failed to build MongoDB query for '{}'", node ? node->formatASTForErrorMessage() : "<unknown>");
    };

    const ConstantNode * limit = nullptr;
    const ConstantNode * offset = nullptr;

    if (query_tree.hasLimit() && !query_tree.hasLimitAfter() && !query_tree.hasLimitUntil())
    {
        limit = query_tree.getLimit()->as<ConstantNode>();
        if (!limit)
        {
            on_error(query_tree.getLimit().get());
        }
    }

    if (query_tree.hasOffset())
    {
        offset = query_tree.getOffset()->as<ConstantNode>();
        if (!offset)
        {
            on_error(query_tree.getOffset().get());
            limit = nullptr;
        }
    }

    if (limit || offset)
    {
        /// Otherwise it was already checked above.
        /// With `SHUFFLE`, the limit must be applied after shuffling all rows.
        if (!query_tree.hasGroupBy() && !query_tree.hasLimitBy() && !query_tree.isShuffle())
        {
            auto limit_value = limit ? limit->getValue().safeGet<UInt64>() : 0;
            auto offset_value = offset ? offset->getValue().safeGet<UInt64>() : 0;

            /// A sum that does not fit means no limit.
            UInt64 limit_with_offset = 0;
            if (!common::addOverflow(limit_value, offset_value, limit_with_offset)
                && limit_with_offset <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                options.limit = static_cast<Int64>(limit_with_offset);
        }
    }

    if (query_tree.hasOrderBy())
    {
        /// BSON order can change after the reader converts the values. ClickHouse must sort all rows,
        /// so a second, unbounded sort in MongoDB would only risk exceeding its sort memory limit.
        options.limit = 0;
        for (const auto & child : query_tree.getOrderByNode()->getChildren())
        {
            const auto * sort_node = child->as<SortNode>();
            if (!sort_node || sort_node->withFill() || sort_node->hasFillTo() || sort_node->hasFillFrom()
                || sort_node->hasFillStep() || !sort_node->getExpression()->as<ColumnNode>())
                on_error(child.get());
        }
    }

    if (query_tree.hasWhere())
    {
        const auto & join_tree = query_tree.getJoinTreeNode();
        const auto * join_node = join_tree->as<JoinNode>();
        bool allow_where = true;

        if (join_node)
        {
            if (join_node->getKind() == JoinKind::Left)
                allow_where = join_node->getLeftTableExpressionNode()->isEqual(*query.table_expression);
            else if (join_node->getKind() == JoinKind::Right)
                allow_where = join_node->getRightTableExpressionNode()->isEqual(*query.table_expression);
            else
                allow_where = (join_node->getKind() == JoinKind::Inner);
        }

        if (!allow_where)
        {
            on_error(join_node);
            return {};
        }

        const auto & where_node = query_tree.getWhere();
        bool is_superset = false;
        auto filter = visitWhereNode(context, query_tree.getWhere(), join_node, is_superset);

        if (!filter)
        {
            on_error(where_node.get());
            return {};
        }

        /// The limit must not discard rows before the `WHERE` drops the extra ones.
        if (is_superset)
            options.limit = 0;

        LOG_DEBUG(log, "MongoDB query has built: '{}'.", filter->toJSON());
        return std::move(*filter);
    }

    return {};
}


/// The secret options of a MongoDB connection string or option list, after the password and the uri are hidden.
static void findMongoDBConnectionStringSecretArguments(FunctionSecretArgumentsFinder & finder)
{
    auto & result = finder.result;
    const auto & function = finder.function;

    auto is_masked = [&](size_t index)
    {
        return result.replaced_arguments.contains(index) || result.masked_arguments.contains(index)
            || (result.start <= index && index < result.start + result.count);
    };

    auto mask_argument = [&](size_t index, bool hide_unreadable)
    {
        const auto argument = function->arguments->at(index);
        String value;
        if (!FunctionSecretArgumentsFinder::tryGetStringFromArgument(*argument, &value))
        {
            if (hide_unreadable)
                result.replaced_arguments[index] = HIDDEN_SECRET_LITERAL;
        }
        else if (maskMongoDBConnectionString(value))
        {
            result.replaced_arguments[index] = argument->isIdentifier() ? backQuoteIfNeed(value) : quoteString(value);
        }
    };

    const bool is_engine = function->name() == "MongoDB";
    const bool is_named_collection = finder.isNamedCollectionName(0);
    const size_t size = function->arguments->size();

    /// The table function appends `options` and `oid_columns` to the positionals before index 5, so a named argument
    /// there can move them into the user or password slot.
    bool shifted = false;
    if (!is_engine && size > 4 && !is_named_collection)
    {
        for (size_t i = 0; i < 5; ++i)
        {
            const auto equals = function->arguments->at(i)->getFunction();
            if (equals && equals->name() == "equals" && equals->hasArguments() && equals->arguments->size() == 2)
                shifted = true;
        }
    }

    bool seen_named = false;
    for (size_t i = 0; i < size; ++i)
    {
        const auto equals = function->arguments->at(i)->getFunction();
        if (equals && equals->name() == "equals" && equals->hasArguments() && equals->arguments->size() == 2)
        {
            seen_named = true;
            if (is_masked(i))
                continue;

            String key;
            if (!FunctionSecretArgumentsFinder::tryGetStringFromArgument(*equals->arguments->at(0), &key))
            {
                /// The key is evaluated as a constant expression, so it can name `options`.
                result.replaced_arguments[i] = HIDDEN_SECRET_LITERAL;
                continue;
            }
            if (shifted && (equalsCaseInsensitive(key, "options") || equalsCaseInsensitive(key, "oid_columns")))
            {
                result.replaced_arguments[i] = key + " = " + String(HIDDEN_SECRET_LITERAL);
                continue;
            }
            if (!equalsCaseInsensitive(key, "uri") && !equalsCaseInsensitive(key, "options"))
                continue;

            String value;
            if (!FunctionSecretArgumentsFinder::tryGetStringFromArgument(*equals->arguments->at(1), &value))
                result.replaced_arguments[i] = key + " = " + String(HIDDEN_SECRET_LITERAL);
            else if (maskMongoDBConnectionString(value))
                result.replaced_arguments[i] = key + " = " + quoteString(value);
            continue;
        }

        if (is_masked(i))
            continue;

        /// A positional after a collection name is rejected or ignored, but only after the statement is logged.
        if ((shifted && i > 5) || (is_named_collection && i > 0))
        {
            result.replaced_arguments[i] = HIDDEN_SECRET_LITERAL;
            continue;
        }

        if (seen_named)
        {
            /// A positional argument after a named one shifts the others, so its role is unknown.
            mask_argument(i, /* hide_unreadable= */ true);
        }
        else if (i == 0)
        {
            /// The URI.
            mask_argument(i, /* hide_unreadable= */ true);
        }
        else if (is_engine ? i == 5 : i >= 6)
        {
            /// The positional `options` of the `host:port` forms.
            mask_argument(i, /* hide_unreadable= */ true);
        }
    }
}

SecretArgumentsSpec mongoDBSecretArguments()
{
    /// MongoDB('host:port', 'database', 'collection', 'user', 'password', ...)
    /// MongoDB(named_collection, ..., password = 'password', ...)
    return {.positional_secret_slots = {4}, .secret_keys = {"password"}, .custom = [](FunctionSecretArgumentsFinder & finder)
    {
        /// Hides the secrets of a uri, or the whole value when it is not a plain string literal.
        auto mask_uri = [&finder](size_t index, const AbstractFunction::Argument & value, std::string_view prefix, bool argument_is_named)
        {
            String uri;
            if (!value.tryGetString(&uri, /* allow_identifier= */ false))
                finder.markSecretArgument(index, argument_is_named);
            else if (maskMongoDBConnectionString(uri))
                finder.result.replaced_arguments[index] = String(prefix) + quoteString(uri);
        };

        /// MongoDB('mongodb://username:password@127.0.0.1:27017/database', 'collection'[, ...]). Not gated
        /// on the argument count, which a rejected named argument changes; a `host:port` has no password.
        if (finder.function->arguments->size() != 0)
        {
            const auto first = finder.function->arguments->at(0);
            const auto first_function = first->getFunction();
            if (first->isIdentifier())
            {
                String name;
                /// A collection name has no password; a backquoted uri, rejected as an unknown collection, can.
                if (first->tryGetString(&name, /* allow_identifier= */ true) && maskMongoDBConnectionString(name))
                    finder.result.replaced_arguments[0] = backQuoteIfNeed(name);
            }
            else if (!first_function || first_function->name() != "equals")
            {
                mask_uri(0, *first, "", /* argument_is_named= */ false);
            }
        }

        /// MongoDB(named_collection, ..., uri = 'mongodb://username:password@127.0.0.1:27017', ...)
        /// Every occurrence: a duplicated or conflicting override is logged before validation rejects it.
        for (ssize_t i = finder.findNamedArgument(nullptr, "uri"); i >= 0;
             i = finder.findNamedArgument(nullptr, "uri", static_cast<size_t>(i) + 1))
        {
            const auto index = static_cast<size_t>(i);
            mask_uri(index, *finder.function->arguments->at(index)->getFunction()->arguments->at(1), "uri = ", /* argument_is_named= */ true);
        }

        findMongoDBConnectionStringSecretArguments(finder);
    }, .destination_keys = {"uri", "host", "port"}};
}

void registerStorageMongoDB(StorageFactory & factory);
void registerStorageMongoDB(StorageFactory & factory)
{
    factory.registerStorage("MongoDB", [](const StorageFactory::Arguments & args)
    {
        /// Allow loading tables with excessive path in host parameter created on older ClickHouse versions
        /// (that used the previous Poco-based MongoDB implementation which allowed it).
        /// TODO: we can remove it after ClickHouse 27.5, it should be enough time for users to migrate.
        bool allow_excessive_path_in_host = !isFreshDefinition(args.mode);
        return std::make_shared<StorageMongoDB>(
            args.table_id,
            getConfigurationImpl(&args.table_id, args.engine_args, args.getLocalContext(), allow_excessive_path_in_host),
            args.columns,
            args.constraints,
            args.comment);
    },
    mongoDBSecretArguments(),
    {
        .source_access_type = AccessTypeObjects::Source::MONGO,
        .named_collection_argument = true,
    },
    Documentation{
        .description = R"DOCS_MD(
MongoDB engine is read-only table engine which allows to read data from a remote [MongoDB](https://www.mongodb.com/) collection.

Only MongoDB >=7 is supported.
[Seed list(`mongodb+srv`)](https://www.mongodb.com/docs/manual/reference/glossary/#std-term-seed-list) is not yet supported.

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name
(
    name1 [type1],
    name2 [type2],
    ...
) ENGINE = MongoDB(host:port, database, collection, user, password[, options[, oid_columns]]);
```

**Engine Parameters**

| Parameter     | Description                                                                                                                                                                                              |
|---------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `host:port`   | MongoDB server address.                                                                                                                                                                                  |
| `database`    | Remote database name.                                                                                                                                                                                    |
| `collection`  | Remote collection name.                                                                                                                                                                                  |
| `user`        | MongoDB user.                                                                                                                                                                                            |
| `password`    | User password.                                                                                                                                                                                           |
| `options`     | Optional. MongoDB connection string [options](https://www.mongodb.com/docs/manual/reference/connection-string-options/#connection-options) as a URL formatted string. e.g. `'authSource=admin&ssl=true'` |
| `oid_columns` | Comma-separated list of columns that should be treated as `oid` in the WHERE clause. `_id` by default.                                                                                                   |

<Tip>
If you are using the MongoDB Atlas cloud offering connection url can be obtained from 'Atlas SQL' option.
Seed list(`mongodb**+srv**`) is not yet supported, but will be added in future releases.
</Tip>

Alternatively, you can pass a URI:

```sql
ENGINE = MongoDB(uri, collection[, oid_columns]);
```

**Engine Parameters**

| Parameter     | Description                                                                                            |
|---------------|--------------------------------------------------------------------------------------------------------|
| `uri`         | MongoDB server's connection URI.                                                                       |
| `collection`  | Remote collection name.                                                                                |
| `oid_columns` | Comma-separated list of columns that should be treated as `oid` in the WHERE clause. `_id` by default. |

## Types mappings {#types-mappings}

| MongoDB                 | ClickHouse                                                            |
|-------------------------|-----------------------------------------------------------------------|
| bool, int32, int64      | *any numeric type*, Boolean, String                                   |
| double                  | Float64, Decimal, String                                              |
| Decimal128              | Decimal, Float32, Float64, String                                     |
| date                    | Date, Date32, DateTime, DateTime64, String                            |
| string                  | String, FixedString, IPv4, IPv6, Enum, *any numeric type if formatted correctly* |
| document                | Tuple, Map, JSON, String(as JSON)                                     |
| array                   | Array, Tuple without element names, String(as JSON)                   |
| oid                     | String                                                                |
| binary                  | String if in column, base64 encoded string if in an array or document |
| uuid (binary subtype 4) | UUID                                                                  |
| *any other*             | String                                                                |

If key is not found in MongoDB document (for example, column name doesn't match), default value or `NULL` (if the column is nullable) will be inserted.

`Decimal` columns, and `Decimal128` values in `Float` columns and inside documents, are supported since version 27.1.
Digits below the scale of a `Decimal` column are dropped.
For a `Decimal` column, a value that does not fit, `NaN` and `Infinity` are errors.

### Documents {#documents}

Since version 27.1, a document can be read into these columns:

- `Tuple` with element names. Fields are matched by name. A missing or null field gets the default value. Other fields are ignored.
- `Map`. The field names are the keys.
- `JSON`.

Use `Array(Tuple(...))`, `Array(Map(...))` or `Array(JSON)` for an array of documents.

The types in a `JSON` column are inferred as for JSON text:

- A string with a date also becomes a date. If `date_time_input_format` is `basic`, `best_effort` is used instead.
- Doubles without a fraction become `Int64`.
- MongoDB dates become `DateTime64(9)`, or `String` outside the range of this type. For a typed path use `DateTime` or `DateTime64`, not `Date`.
- `Decimal128` values are read as JSON numbers and can lose digits. To keep them, use a `Tuple` or a `Map` with a `Decimal` type.

`FixedString`, `IPv4`, `IPv6`, `Enum` and `LowCardinality` columns are also supported since version 27.1.

For example, this is a document of the collection `restaurants`:

```javascript
db.restaurants.insertOne({
    "name": "Riviera Caterer",
    "address": {"building": "2780", "coord": [-73.98241999999999, 40.579505], "street": "Stillwell Avenue", "zipcode": "11224"},
    "grades": [{"date": new Date("2014-06-10"), "grade": "A", "score": 5}]
});
```

```sql
CREATE TABLE restaurants
(
    name String,
    address Tuple(building String, coord Array(Float64), street String, zipcode String),
    grades Array(Tuple(date DateTime, grade String, score Int32))
) ENGINE = MongoDB('mongodb://user:pass@host/db', 'restaurants');

SELECT name, address.street, grades.score FROM restaurants;
```

### OID {#oid}

If you want a `String` to be treated as `oid` in the WHERE clause, just put the column's name in the last argument of the table engine.
This may be necessary when querying a record by the `_id` column, which by default has `oid` type in MongoDB.
If the `_id` field in the table has other type, for example `uuid`, you need to specify empty `oid_columns`, otherwise the default value for this parameter `_id` is used.

```javascript
db.sample_oid.insertMany([
    {"another_oid_column": ObjectId()},
]);

db.sample_oid.find();
[
    {
        "_id": {"$oid": "67bf6cc44ebc466d33d42fb2"},
        "another_oid_column": {"$oid": "67bf6cc40000000000ea41b1"}
    }
]
```

By default, only `_id` is treated as `oid` column.

```sql
CREATE TABLE sample_oid
(
    _id String,
    another_oid_column String
) ENGINE = MongoDB('mongodb://user:pass@host/db', 'sample_oid');

SELECT count() FROM sample_oid WHERE _id = '67bf6cc44ebc466d33d42fb2'; --will output 1.
SELECT count() FROM sample_oid WHERE another_oid_column = '67bf6cc40000000000ea41b1'; --will output 1.
```

A regular `String` filter retains BSON `ObjectId` values and ClickHouse compares their hexadecimal text locally.
To compare `another_oid_column` directly as an `ObjectId` in MongoDB, include it in `oid_columns`:

```sql
CREATE TABLE sample_oid
(
    _id String,
    another_oid_column String
) ENGINE = MongoDB('mongodb://user:pass@host/db', 'sample_oid', '_id,another_oid_column');

-- or

CREATE TABLE sample_oid
(
    _id String,
    another_oid_column String
) ENGINE = MongoDB('host', 'db', 'sample_oid', 'user', 'pass', '', '_id,another_oid_column');

SELECT count() FROM sample_oid WHERE another_oid_column = '67bf6cc40000000000ea41b1'; --will output 1.
```

## Supported clauses {#supported-clauses}

By default, the engine supports simple expressions such as `WHERE field = <constant> ORDER BY field2 LIMIT <constant>`.
ClickHouse sends a filter to MongoDB and evaluates `WHERE` again after converting BSON values to the declared column types.
For example, `WHERE s = '1'` on a `String` column can match both the BSON string `"1"` and the number `1`.
When the remote filter can return extra rows, ClickHouse applies `LIMIT` locally.
ClickHouse also handles `ORDER BY` and any accompanying `LIMIT` locally because converting BSON values can change their sort order.

To allow unsupported expressions, set [mongodb_throw_on_unsupported_query](/reference/settings/session-settings/other#mongodb_throw_on_unsupported_query) to `0`.
ClickHouse may then need to read the entire collection to evaluate the query.

Filters on these columns are not sent to MongoDB:

- `Tuple`, `Map`, `JSON`, `LowCardinality`, `FixedString`, `IPv4`, `IPv6` and `Enum` columns, and arrays of these types.
- Fields of a nested column, for example `address.building`.
- `ALIAS` and virtual columns.

Such filters need `mongodb_throw_on_unsupported_query = 0`, and ClickHouse reads the whole collection.
`ORDER BY` such a column is done by ClickHouse. `ORDER BY` a field of a nested column needs this setting too.

A filter on a `Decimal` column is sent to MongoDB as a wider range, and ClickHouse checks the rows again.
`LIMIT` is then applied by ClickHouse.

Use a `Decimal` column when you need decimal precision for a `Decimal128` field.
For equality on a `Float` column, the remote filter retains values that can round to the requested float.
For example, ClickHouse converts a BSON `Decimal128` value of `0.1` to `Float64` before checking equality with `0.1`.

<Note>
It's always better to explicitly set type of literal because Mongo requires strict typed filters.\
For example you want to filter by `Date`:

```sql
SELECT * FROM mongo_table WHERE date = '2024-01-01'
```

This will not work because Mongo will not cast string to `Date`, so you need to cast it manually:

```sql
SELECT * FROM mongo_table WHERE date = '2024-01-01'::Date OR date = toDate('2024-01-01')
```

This applied for `Date`, `Date32`, `DateTime`, `Bool`, `UUID`.
</Note>

## Usage example {#usage-example}

Assuming MongoDB has [sample_mflix](https://www.mongodb.com/docs/atlas/sample-data/sample-mflix) dataset loaded

Create a table in ClickHouse which allows to read data from MongoDB collection:

```sql title="Query"
CREATE TABLE sample_mflix_table
(
    _id String,
    title String,
    plot String,
    genres Array(String),
    directors Array(String),
    writers Array(String),
    released Date,
    imdb String,
    year String
) ENGINE = MongoDB('mongodb://<USERNAME>:<PASSWORD>@atlas-sql-6634be87cefd3876070caf96-98lxs.a.query.mongodb.net/sample_mflix?ssl=true&authSource=admin', 'movies');
```

```sql title="Query"
SELECT count() FROM sample_mflix_table
```

```text title="Response"
┌─count()─┐
│   21349 │
└─────────┘
```

```sql title="Query"
-- JSONExtractString cannot be pushed down to MongoDB
SET mongodb_throw_on_unsupported_query = 0;

-- Find all 'Back to the Future' sequels with rating > 7.5
SELECT title, plot, genres, directors, released FROM sample_mflix_table
WHERE title IN ('Back to the Future', 'Back to the Future Part II', 'Back to the Future Part III')
    AND toFloat32(JSONExtractString(imdb, 'rating')) > 7.5
ORDER BY year
FORMAT Vertical;
```

```text title="Response"
Row 1:
──────
title:     Back to the Future
plot:      A young man is accidentally sent 30 years into the past in a time-traveling DeLorean invented by his friend, Dr. Emmett Brown, and must make sure his high-school-age parents unite in order to save his own existence.
genres:    ['Adventure','Comedy','Sci-Fi']
directors: ['Robert Zemeckis']
released:  1985-07-03

Row 2:
──────
title:     Back to the Future Part II
plot:      After visiting 2015, Marty McFly must repeat his visit to 1955 to prevent disastrous changes to 1985... without interfering with his first trip.
genres:    ['Action','Adventure','Comedy']
directors: ['Robert Zemeckis']
released:  1989-11-22
```

```sql title="Query"
-- Find top 3 movies based on Cormac McCarthy's books
SELECT title, toFloat32(JSONExtractString(imdb, 'rating')) AS rating
FROM sample_mflix_table
WHERE arrayExists(x -> x LIKE 'Cormac McCarthy%', writers)
ORDER BY rating DESC
LIMIT 3;
```

```text title="Response"
┌─title──────────────────┬─rating─┐
│ No Country for Old Men │    8.1 │
│ The Sunset Limited     │    7.4 │
│ The Road               │    7.3 │
└────────────────────────┴────────┘
```

## Troubleshooting {#troubleshooting}
You can see the generated MongoDB query in DEBUG level logs.

The connection string options are described in the [MongoDB documentation](https://www.mongodb.com/docs/manual/reference/connection-string-options/).
ClickHouse reads from the server that the connection string and its read preference select: a standalone server, a member of a replica set, or a router of a sharded cluster.
Options that are meaningful only for connection pools, monitoring or writes are accepted and ignored.
)DOCS_MD",
        .syntax = "ENGINE = MongoDB('host:port', 'database', 'collection', 'user', 'password'[, 'options'])",
        .related = {"MySQL", "PostgreSQL"}});
}

}
#endif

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
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/FieldVisitorToString.h>
#include <Core/Joins.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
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
#include <memory>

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

/// An `IN` list of one member arrives as a plain constant.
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
        case TypeIndex::UUID2:
        {
            /// `UUID2` stores the two 64-bit halves swapped relative to `UUID`; convert to the `UUID` layout
            /// so the emitted 16 canonical big-endian bytes match `UUID` for the same textual value.
            const UUID value = UUIDHelpers::swapHalves(field.safeGet<UUID>());
            const auto & uuid = value.toUnderType();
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

    bool is_const_number = WhichDataType(const_type).isNumber();
    bool is_column_number = WhichDataType(column_type).isNumber();

    if (func_name == "$in" || func_name == "$nin")
    {
        Array elements = listMembers(const_value);

        /// The list is a `Tuple` type over an `Array` value, so the elements are converted one by one.
        /// A member converts as `IN` converts it, strictly but to the column's type; a member the type cannot
        /// hold matches nothing. A member whose conversion loses part of the value is refused like a lossy
        /// bound; `$nin` only returns more rows, which the `WHERE` drops, so it keeps the member.
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(const_type.get());
        const auto * array_type = typeid_cast<const DataTypeArray *>(const_type.get());
        Array converted_elements;
        converted_elements.reserve(elements.size());
        for (size_t i = 0; i < elements.size(); ++i)
        {
            DataTypePtr element_type;
            if (tuple_type && i < tuple_type->getElements().size())
                element_type = tuple_type->getElements()[i];
            else if (array_type)
                element_type = array_type->getNestedType();
            else if (!tuple_type)
                element_type = const_type;

            /// Every element is converted: the list is written with the column's type, so a `Float64`
            /// element under an integer column would be read back as an integer.
            if (element_type && element_type->equals(*column_type))
            {
                converted_elements.push_back(elements[i]);
                continue;
            }

            auto converted = tryConvertFieldToType(elements[i], *column_type, element_type.get(), {}, /*strict=*/ true);
            if (converted.isNull())
            {
                auto value_string = applyVisitor(FieldVisitorToString(), elements[i]);
                LOG_DEBUG(log, "Constant value {} matches no value of column type {}", value_string, column_type->getName());
                continue;
            }
            if (func_name == "$in" && tryConvertFieldToTypeExact(elements[i], *column_type, element_type.get()).isNull())
            {
                auto value_string = applyVisitor(FieldVisitorToString(), elements[i]);
                LOG_DEBUG(log, "Constant value {} is not stored as a value of column type {}", value_string, column_type->getName());
                return {};
            }
            converted_elements.push_back(std::move(converted));
        }

        const_value = std::move(converted_elements);
        column_type = make_intrusive<DataTypeArray>(column_type);
        const_type = column_type;
    }

    /// Conversion is required because MongoDB cannot perform implicit cast and the result of WHERE clause may be incorrect.
    /// But implicit conversion between numbers works well and doesn't affect the result of WHERE clause.
    if (!const_type->equals(*column_type) && (!is_const_number || !is_column_number))
    {
        /// The constant becomes an exact filter bound; a lossy one is refused like any other predicate MongoDB cannot take.
        auto converted_value = tryConvertFieldToTypeExact(const_value, *column_type, const_type.get());

        if (converted_value.isNull())
        {
            auto value_string = applyVisitor(FieldVisitorToString(), const_value);
            LOG_DEBUG(log, "Cannot convert constant value {} to column type {}", value_string, column_type->getName());
            return {};
        }

        const_type = column_type;
        const_value = std::move(converted_value);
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
    return BSON::DocumentBuilder().addDocument(column_node->getColumnName(), condition.build()).build();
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
        /// `{column: {operator: operand}}`
        auto make_condition = [&](const BSON::Document & condition)
        {
            return BSON::DocumentBuilder().addDocument(column->getColumnName(), condition).build();
        };
        auto null_or_empty_string = [] { return BSON::ArrayBuilder().addNull().addString("").build(); };

        if (func->getFunctionName() == "isNull")
            return make_condition(BSON::DocumentBuilder().addNull("$eq").build());
        if (func->getFunctionName() == "isNotNull")
            return make_condition(BSON::DocumentBuilder().addNull("$ne").build());
        if (func->getFunctionName() == "empty")
            return make_condition(BSON::DocumentBuilder().addArray("$in", null_or_empty_string()).build());
        if (func->getFunctionName() == "notEmpty")
            return make_condition(BSON::DocumentBuilder().addArray("$nin", null_or_empty_string()).build());

        return {};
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

    for (const auto & elem : func->getArguments().getNodes())
    {
        auto res_value = visitWhereNode(context, elem, join_node, is_superset);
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
        BSON::DocumentBuilder sort;
        bool sorted_by_mongodb = true;
        for (const auto & child : query_tree.getOrderByNode()->getChildren())
        {
            if (const auto * sort_node = child->as<SortNode>())
            {
                if (sort_node->withFill() || sort_node->hasFillTo() || sort_node->hasFillFrom() || sort_node->hasFillStep())
                    on_error(sort_node);

                if (const auto & column = sort_node->getExpression()->as<ColumnNode>())
                {
                    sorted_by_mongodb &= isComparedByMongoDB(context, *column) && !isDecimal(removeNullable(column->getResultType()));
                    sort.addInt32(column->getColumnName(), sort_node->getSortDirection() == SortDirection::ASCENDING ? 1 : -1);
                }
                else
                    on_error(sort_node);
            }
            else
                on_error(sort_node);
        }

        if (!sorted_by_mongodb)
        {
            /// MongoDB orders the stored values, not the values that are read, so its first rows may be other ones.
            options.limit = 0;
        }
        else if (!sort.empty())
        {
            options.sort = sort.build();
            LOG_DEBUG(log, "MongoDB sort has built: '{}'", options.sort.toJSON());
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

        /// The limit must not discard rows before the `WHERE` drops the extra ones. A sort without a limit is work for nothing.
        if (is_superset)
        {
            options.limit = 0;
            options.sort = {};
        }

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
SELECT count() FROM sample_oid WHERE another_oid_column = '67bf6cc40000000000ea41b1'; --will output 0
```

In this case the output will be `0`, because ClickHouse doesn't know that `another_oid_column` has `oid` type, so let's fix it:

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

SELECT count() FROM sample_oid WHERE another_oid_column = '67bf6cc40000000000ea41b1'; -- will output 1 now
```

## Supported clauses {#supported-clauses}

Only queries with simple expressions are supported (for example, `WHERE field = <constant> ORDER BY field2 LIMIT <constant>`).
Such expressions are translated to MongoDB query language and executed on the server side.
You can disable all these restriction, using [mongodb_throw_on_unsupported_query](/reference/settings/session-settings/other#mongodb_throw_on_unsupported_query).
In that case ClickHouse tries to convert query on best effort basis, but it can lead to full table scan and processing on ClickHouse side.

Filters on these columns are not sent to MongoDB:

- `Tuple`, `Map`, `JSON`, `LowCardinality`, `FixedString`, `IPv4`, `IPv6` and `Enum` columns, and arrays of these types.
- Fields of a nested column, for example `address.building`.
- `ALIAS` and virtual columns.

Such filters need `mongodb_throw_on_unsupported_query = 0`, and ClickHouse reads the whole collection.
`ORDER BY` such a column is done by ClickHouse. `ORDER BY` a field of a nested column needs this setting too.

A filter on a `Decimal` column is sent to MongoDB as a wider range, and ClickHouse checks the rows again.
`LIMIT` is then applied by ClickHouse.

To filter by a `Decimal128` field, use a `Decimal` column.
On a `Float` column MongoDB compares the exact stored value, and the decimal `0.1` is not equal to the `Float64` `0.1`.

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

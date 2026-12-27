#include <Client/SchemaDumper.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Client/IServerConnection.h>
#include <Core/Block.h>
#include <Core/Defines.h>
#include <Core/Protocol.h>
#include <Core/ProtocolDefines.h>
#include <Core/QualifiedTableName.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/TablesDependencyGraph.h>
#include <Databases/removeWhereConditionPlaceholder.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/getNamedCollectionsOfQuery.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTDictionary.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/Access/ASTUserNameWithHost.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Parsers/parseQuery.h>
#include <Storages/Distributed/parseRemoteFunctionArguments.h>
#include <Storages/StorageFactory.h>
#include <Storages/TimeSeries/createTimeSeriesInnerTable.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <base/EnumReflection.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/escapeForFileName.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string_view>
#include <utility>
#include <vector>

#include <fmt/ranges.h>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_query_size;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_WRITE_TO_FILE;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int UNKNOWN_PACKET_FROM_SERVER;
}

namespace
{

using QualifiedName = std::pair<String, String>;
using Row = std::vector<Field>;
using NamesByDatabase = std::map<String, std::set<String>>;
/// Setting values by name.
using SettingValues = std::map<String, String>;
using NameMatcher = std::function<bool(const String &)>;
/// The values of the keys of each named collection that name what it reads, `nullopt` for a value this session cannot see.
using CollectionValues = std::map<String, std::map<String, std::optional<String>>>;

String fullName(const QualifiedName & name)
{
    return backQuoteIfNeed(name.first) + "." + backQuoteIfNeed(name.second);
}

/// Visits `node` and its subtree.
void forEachNode(const IAST & node, const std::function<void(const IAST &)> & visit)
{
    visit(node);
    for (const auto & child : node.children)
        forEachNode(*child, visit);
    /// A TTL's GROUP BY keys and SET assignments are not in its `children`.
    if (const auto * ttl = node.as<ASTTTLElement>())
        for (const auto * parts : {&ttl->group_by_key, &ttl->group_by_assignments})
            for (const auto & part : *parts)
                forEachNode(*part, visit);
}

/// Sends `query`, calling `handle_block` for each received `Data` packet, in order.
void executeQuery(
    IServerConnection & connection,
    const ConnectionTimeouts & timeouts,
    const ClientInfo & client_info,
    const String & query,
    const std::function<void(const Block &)> & handle_block,
    const Settings & base_settings)
{
    connection.sendQuery(
        timeouts, query, {} /* query_parameters */, "" /* query_id */, QueryProcessingStage::Complete,
        &base_settings, &client_info, false, {} /* external_roles*/, {});

    while (true)
    {
        Packet packet = connection.receivePacket();
        switch (packet.type)
        {
            case Protocol::Server::Data:
                handle_block(packet.block);
                continue;

            case Protocol::Server::TimezoneUpdate:
            case Protocol::Server::Progress:
            case Protocol::Server::ProfileInfo:
            case Protocol::Server::Totals:
            case Protocol::Server::Extremes:
            case Protocol::Server::Log:
            case Protocol::Server::ProfileEvents:
                continue;

            case Protocol::Server::Exception:
                packet.exception->rethrow();
                return;

            case Protocol::Server::EndOfStream:
                return;

            default:
                throw Exception(ErrorCodes::UNKNOWN_PACKET_FROM_SERVER, "Unknown packet {} from server {}",
                    packet.type, connection.getDescription());
        }
    }
}

/// Splits a comma-separated list, supporting whitespace and doubled-backquote escaping.
std::vector<String> splitDatabaseList(const String & list)
{
    std::vector<String> result;
    size_t pos = 0;

    while (pos <= list.size())
    {
        while (pos < list.size() && isWhitespaceASCII(list[pos]))
            ++pos;

        if (pos < list.size() && list[pos] == '`')
        {
            String name;
            ++pos;
            while (true)
            {
                if (pos >= list.size())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Unterminated backquoted database name in list: {}", list);
                if (list[pos] == '`')
                {
                    /// A doubled backquote is an escaped one.
                    if (pos + 1 < list.size() && list[pos + 1] == '`')
                    {
                        name += '`';
                        pos += 2;
                        continue;
                    }
                    ++pos;
                    break;
                }
                name += list[pos++];
            }

            while (pos < list.size() && isWhitespaceASCII(list[pos]))
                ++pos;
            if (pos < list.size() && list[pos] != ',')
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Unexpected text after a backquoted database name in list: {}", list);

            if (!name.empty())
                result.push_back(std::move(name));
            if (pos >= list.size())
                break;
            ++pos;
            continue;
        }

        size_t comma = list.find(',', pos);
        size_t end = (comma == String::npos) ? list.size() : comma;

        size_t begin = pos;
        size_t trimmed_end = end;
        while (trimmed_end > begin && isWhitespaceASCII(list[trimmed_end - 1]))
            --trimmed_end;

        if (trimmed_end > begin)
            result.emplace_back(list, begin, trimmed_end - begin);

        if (comma == String::npos)
            break;
        pos = comma + 1;
    }
    return result;
}

/// A result column can arrive wrapped (`Const` over a local connection, `Replicated`, `Sparse`), so it is unwrapped first.
Block unwrapColumns(const Block & block)
{
    Block full = block;
    for (auto & column : full)
        column.column = column.column->convertToFullIfWrapped();
    return full;
}

VectorWithMemoryTracking<Row> fetchRows(
    IServerConnection & connection, const ConnectionTimeouts & timeouts, const ClientInfo & client_info, const String & query,
    const Settings & settings)
{
    VectorWithMemoryTracking<Row> rows;
    executeQuery(connection, timeouts, client_info, query, [&](const Block & block)
    {
        const Block full = unwrapColumns(block);
        for (size_t i = 0; i < full.rows(); ++i)
        {
            Row & row = rows.emplace_back();
            for (const auto & column : full)
                row.push_back((*column.column)[i]);
        }
    }, settings);
    return rows;
}

/// Reads two parallel `Array(String)` fields as (first, second) pairs.
std::vector<QualifiedName> readPairArray(const Field & firsts_field, const Field & seconds_field)
{
    const Array & firsts = firsts_field.safeGet<Array>();
    const Array & seconds = seconds_field.safeGet<Array>();
    if (firsts.size() != seconds.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mismatched dependency array sizes");

    std::vector<QualifiedName> result;
    for (size_t i = 0; i < firsts.size(); ++i)
        result.emplace_back(firsts[i].safeGet<String>(), seconds[i].safeGet<String>());
    return result;
}

/// Parses a stored CREATE. One this client cannot parse cannot be ordered, so the dump stops.
ASTPtr parseCreate(const String & create_query, const String & object)
{
    if (create_query.empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot dump for --dump-schema: the server returned an empty CREATE for {} (missing SHOW grants, or SHOW CREATE fails "
            "for it)", object);
    try
    {
        ParserCreateQuery parser;
        return parseQuery(parser, create_query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    }
    catch (const Exception & e)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot parse the stored CREATE of {} for --dump-schema; use a client at least as new as the server: {}",
            object, e.message());
    }
}

/// One table, view or dictionary as `system.tables` lists it.
struct SchemaObject
{
    String database;
    String name;
    String engine;
    String create_query;
    UUID uuid;
    ASTPtr ast;
    String target_database;
    String target_table;
    std::vector<QualifiedName> loading_dependencies;
    std::vector<QualifiedName> dependents;
    /// The emitted objects this one must be created after.
    std::set<QualifiedName> edges;
    std::optional<String> definer;
    /// The settings that replaying its CREATE needs.
    SettingValues settings;
    bool emit = true;
    bool preserve_uuid = false;

    [[nodiscard]] QualifiedName key() const { return {database, name}; }
    [[nodiscard]] const ASTCreateQuery & create() const { return ast->as<const ASTCreateQuery &>(); }
};

/// A generated helper table, which its owner recreates on replay.
struct InnerOwner
{
    QualifiedName owner;
    /// Its name embeds the owner's UUID, which replay does not keep.
    bool uuid_named = false;
};

/// Finds the listed tables that a materialized view or a `TimeSeries` table generates for itself.
std::map<QualifiedName, InnerOwner> findInnerTables(const VectorWithMemoryTracking<SchemaObject> & objects)
{
    std::set<QualifiedName> listed;
    for (const auto & object : objects)
        listed.insert(object.key());

    std::map<QualifiedName, InnerOwner> owners;
    for (const auto & object : objects)
    {
        const auto & create = object.create();
        const StorageID id{object.database, object.name, object.uuid};
        if (object.engine == "MaterializedView")
        {
            if (!create.hasTargetTableID(ViewTarget::To)
                && (object.target_table.starts_with(".inner_id.") || object.target_table.starts_with(".inner.")))
                owners[{object.target_database, object.target_table}] = {object.key(), object.target_table.starts_with(".inner_id.")};
            /// A leftover of an interrupted refresh is named after the view's UUID, so only that match proves ownership.
            if (id.hasUUID())
                owners[{object.database, ".tmp.inner_id." + toString(object.uuid)}] = {object.key(), true};
        }
        if (object.engine != "TimeSeries")
            continue;

        std::set<ViewTarget::Kind> explicit_kinds;
        std::set<ViewTarget::Kind> mentioned_kinds;
        if (create.targets)
            for (const auto & target : create.targets->targets)
            {
                mentioned_kinds.insert(target.kind);
                if (!target.table_id.table_name.empty())
                    explicit_kinds.insert(target.kind);
            }
        for (auto kind : magic_enum::enum_values<ViewTarget::Kind>())
        {
            if (kind == ViewTarget::To || kind == ViewTarget::Inner || explicit_kinds.contains(kind))
                continue;
            /// `buildTargets` builds the optional kinds only when the CREATE declares them.
            if ((kind == ViewTarget::RecentSamples || kind == ViewTarget::TimeRanges) && !mentioned_kinds.contains(kind))
                continue;
            owners[{object.database, getTimeSeriesInnerTableName(kind, id, TimeSeriesVersion::LATEST)}] = {object.key(), id.hasUUID()};
        }
        /// A legacy helper name belongs to the table only while the modern one is absent.
        for (auto [kind, legacy_name] : {std::pair{ViewTarget::Samples, "data"}, std::pair{ViewTarget::MetricFamilies, "metrics"}})
            if (!explicit_kinds.contains(kind)
                && !listed.contains({object.database, getTimeSeriesInnerTableName(kind, id, TimeSeriesVersion::LATEST)}))
                owners[{object.database, getTimeSeriesInnerTableName(legacy_name, id)}] = {object.key(), id.hasUUID()};
    }
    std::erase_if(owners, [&](const auto & entry) { return !listed.contains(entry.first); });
    return owners;
}

/// The text of a string literal or of a one-part identifier, but never a secret masked as `[HIDDEN]`.
std::optional<String> plainName(const IAST & node)
{
    if (const auto * literal = node.as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
    {
        const auto & text = literal->value.safeGet<String>();
        return text == "[HIDDEN]" ? std::nullopt : std::optional<String>(text);
    }
    if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(&node); identifier && identifier->name_parts.size() == 1)
        return identifier->name();
    return std::nullopt;
}

/// Read only strings we can reconstruct from the syntax. Evaluating an arbitrary constant expression
/// here could run a scalar subquery from the stored definition.
std::optional<String> constantString(const IAST & node)
{
    if (node.as<ASTLiteral>())
        return plainName(node);
    const auto * function = node.as<ASTFunction>();
    if (!function || !equalsCaseInsensitive(function->name, "concat") || !function->arguments)
        return std::nullopt;

    String text;
    for (const auto & argument : function->arguments->children)
    {
        const auto part = constantString(*argument);
        if (!part)
            return std::nullopt;
        text += *part;
    }
    return text;
}

/// Some table functions also accept unquoted identifiers instead of strings.
std::optional<String> tableArgument(const IAST & node)
{
    return node.as<ASTFunction>() ? constantString(node) : plainName(node);
}

/// Splits `db.t` at its first dot, like `registerStorageAlias` does; a name without a dot is in `database`.
QualifiedName splitName(const String & name, const String & database)
{
    if (size_t dot = name.find('.'); dot != String::npos)
        return {name.substr(0, dot), name.substr(dot + 1)};
    return {database, name};
}

/// Split a computed string like a literal. A quoted one-part identifier can itself contain a dot.
std::optional<QualifiedName> qualifiedName(const IAST & node, const String & database)
{
    if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(&node))
    {
        if (identifier->name_parts.size() == 2)
            return QualifiedName{identifier->name_parts[0], identifier->name_parts[1]};
        if (identifier->name_parts.size() == 1)
            return QualifiedName{database, identifier->name()};
    }
    else if (const auto text = constantString(node))
        return splitName(*text, database);
    return std::nullopt;
}

/// Whether the arguments of a table function or an engine can name a ClickHouse table; an external service's never do.
bool readsClickHouseTables(const String & name)
{
    static const std::set<std::string_view> names = {"remote", "remoteSecure", "cluster", "clusterAllReplicas", "loop", "dictionary",
        "mergeTreeIndex", "mergeTreeProjection", "mergeTreeTextIndex", "mergeTreeCodecBlockCounts", "mergeTreeAnalyzeIndexes",
        "Distributed", "Remote", "RemoteSecure", "Buffer", "Dictionary", "Alias"};
    return names.contains(name);
}

/// Whether a table function or an engine reads on other servers, naming the table after an address or a cluster.
bool readsRemotely(const String & name)
{
    static const std::set<std::string_view> names = {"remote", "remoteSecure", "cluster", "clusterAllReplicas", "Remote",
        "RemoteSecure", "Distributed"};
    return names.contains(name);
}

/// Matches the names that a regexp argument of `merge` selects. A computed argument matches every name, so the order
/// over-approximates. Throws `CANNOT_COMPILE_REGEXP` for a regexp that does not compile.
NameMatcher regexpMatcher(const IAST & argument)
{
    const auto pattern = plainName(argument);
    if (!pattern)
        return [](const String &) { return true; };
    auto regexp = std::make_shared<OptimizedRegularExpression>(*pattern);
    return [regexp](const String & name) { return regexp->match(name); };
}

/// Parses `text` with `parser`, or returns nullptr when it does not parse, including when the parser throws.
ASTPtr tryParseAST(IParser & parser, const String & text)
{
    try
    {
        String error;
        const char * begin = text.data();
        return tryParseQuery(parser, begin, text.data() + text.size(), error, false, "", false, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH,
            DBMS_DEFAULT_MAX_PARSER_BACKTRACKS, true);
    }
    catch (const Exception &)
    {
        return nullptr;
    }
}

/// Adds the functions that `node` calls in expressions to `calls`, not the names of engines, codecs, types, index types
/// or table functions, nor the `REGEXP` wrapper of a `merge` database.
void addFunctionCalls(const IAST & node, std::set<String> & calls)
{
    if (node.as<ASTDataType>())
        return;
    if (const auto * index = node.as<ASTIndexDeclaration>())
    {
        if (const auto expression = index->getExpression())
            addFunctionCalls(*expression, calls);
        return;
    }
    const auto * function = node.as<ASTFunction>();
    const auto kind = function ? function->getKind() : ASTFunction::Kind::ORDINARY_FUNCTION;
    if (kind == ASTFunction::Kind::CODEC || kind == ASTFunction::Kind::STATISTICS)
        return;
    if (function && (kind == ASTFunction::Kind::ORDINARY_FUNCTION || kind == ASTFunction::Kind::WINDOW_FUNCTION))
        calls.insert(function->name);

    /// The arguments of a table function or an engine.
    const auto add_arguments = [&](const ASTFunction & call)
    {
        if (!call.arguments)
            return;
        const auto & arguments = call.arguments->children;
        for (const auto & argument : arguments)
        {
            const auto * regexp = arguments.size() == 2 && argument == arguments[0] && equalsCaseInsensitive(call.name, "merge")
                ? argument->as<ASTFunction>()
                : nullptr;
            if (regexp && regexp->arguments && equalsCaseInsensitive(regexp->name, "REGEXP"))
                addFunctionCalls(*regexp->arguments, calls);
            else
                addFunctionCalls(*argument, calls);
        }
    };
    /// An engine, or a `merge` that is an argument of a table function such as `remote`.
    if (function && (kind == ASTFunction::Kind::TABLE_ENGINE || equalsCaseInsensitive(function->name, "merge")))
    {
        add_arguments(*function);
        return;
    }

    const IAST * table_function = nullptr;
    if (const auto * table = node.as<ASTTableExpression>())
        table_function = table->table_function.get();
    else if (const auto * create = node.as<ASTCreateQuery>())
        table_function = create->as_table_function;
    for (const auto & child : node.children)
    {
        if (const auto * call = child.get() == table_function ? child->as<ASTFunction>() : nullptr)
            add_arguments(*call);
        else
            addFunctionCalls(*child, calls);
    }
}

/// A server can have engines or table functions this client was built without. Recognize the
/// `collection[, key = value ...]` form even if the catalog hides that collection.
std::optional<String> unregisteredCollection(const ASTs & arguments, size_t position)
{
    if (position >= arguments.size())
        return std::nullopt;
    const auto * identifier = arguments[position]->as<ASTIdentifier>();
    if (!identifier)
        return std::nullopt;
    for (size_t i = position + 1; i < arguments.size(); ++i)
    {
        const auto * override = arguments[i]->as<ASTFunction>();
        if (!override || override->name != "equals")
            return std::nullopt;
    }
    return identifier->name();
}

/// An identifier can name a collection even when `system.named_collections` hides it from this session.
/// Check the argument positions registered by the engine or table function, as in `getNamedCollectionsOfDefinition`.
std::optional<String> collectionOfCall(const ASTFunction & function, bool is_engine, const ASTs & arguments)
{
    if (arguments.empty())
        return std::nullopt;

    size_t position = 0;
    if (is_engine)
    {
        const auto & storages = StorageFactory::instance().getAllStorages();
        const auto it = storages.find(function.name);
        if (it == storages.end())
            return unregisteredCollection(arguments, 0);
        if (!it->second.features.named_collection_argument)
            return std::nullopt;
    }
    else
    {
        const auto properties = TableFunctionFactory::instance().tryGetProperties(function.name);
        if (!properties)
            return unregisteredCollection(arguments, function.name.ends_with("Cluster") ? 1 : 0);
        if (!properties->named_collection_argument)
            return std::nullopt;
        position = *properties->named_collection_argument;
    }

    const auto * identifier = position < arguments.size() ? arguments[position]->as<ASTIdentifier>() : nullptr;
    if (!identifier)
        return std::nullopt;

    /// In `remote(cluster, db, table)` the first identifier names a cluster. A collection takes only overrides.
    if (readsRemotely(function.name) && arguments.size() > 1)
    {
        const auto * second = arguments[1]->as<ASTFunction>();
        if (!second || second->name != "equals")
            return std::nullopt;
    }
    return identifier->name();
}

/// The values of `collection` with the `key = value` overrides among `arguments`, where a computed one is unknown.
std::map<String, std::optional<String>> collectionValuesWithOverrides(
    const CollectionValues & collection_values, const String & collection, const ASTs & arguments)
{
    std::map<String, std::optional<String>> values;
    if (auto it = collection_values.find(collection); it != collection_values.end())
        values = it->second;
    for (const auto & argument : arguments)
    {
        const auto * equals = argument->as<ASTFunction>();
        if (equals && equals->name == "equals" && equals->arguments && equals->arguments->children.size() == 2)
            if (const auto key = tableArgument(*equals->arguments->children[0]))
                values[*key] = tableArgument(*equals->arguments->children[1]);
    }
    return values;
}

struct NamedObjects
{
    /// The objects it may read when it is created.
    std::set<QualifiedName> names;
    /// Sources that `mergeTreeAnalyzeIndexesUUID` binds by UUID even after replay.
    VectorWithMemoryTracking<UUID> table_uuids;
    /// Names that may not name a table here: two consecutive plain arguments of a table function or an engine, and what
    /// a string that the server parses later reads.
    std::set<QualifiedName> uncertain;
    /// The objects that its table expressions read on this server.
    std::set<QualifiedName> referenced;
    /// The names without a database that the server binds to a database by a guess.
    std::set<String> guessed;
    /// The functions it calls.
    std::set<String> calls;
    /// The databases that a `merge` with a named database reads, which can be outside the dump.
    std::vector<NameMatcher> merge_databases;
    /// The plain sharding keys of a `Distributed` engine, which the server lists as tables.
    std::set<String> sharding_keys;
    /// Named collections in the definition and in strings the server parses later.
    SetWithMemoryTracking<String> named_collections;
    /// Whether it reads the table of a named collection, whose values this client may not see, so any table.
    bool reads_collection = false;
    /// A function whose source cannot be determined without running an expression.
    String unresolved_function;
};

/// Collects what the stored CREATE of an object in `database` names, where `read_sources` gives the dumped sources of
/// each dumped `Overlay`, `Remote` or `Cluster` database, `inner_owner` the owner of each hidden helper table and
/// `collection_values` the named collections this session can see.
class NameCollector
{
public:
    NameCollector(
        const String & database_, const NamesByDatabase & emitted_, const std::map<String, std::set<String>> & read_sources_,
        const std::map<QualifiedName, InnerOwner> & inner_owner_, const CollectionValues & collection_values_)
        : database(database_), emitted(emitted_), read_sources(read_sources_), inner_owner(inner_owner_)
        , collection_values(collection_values_), binding(database_)
    {
    }

    NamedObjects collect(const ASTCreateQuery & create);

private:
    const String & database;
    const NamesByDatabase & emitted;
    const std::map<String, std::set<String>> & read_sources;
    const std::map<QualifiedName, InnerOwner> & inner_owner;
    const CollectionValues & collection_values;
    NamedObjects result;
    /// Where a name goes and the database of a name without one, which a string the server parses later changes.
    std::set<QualifiedName> * added = &result.names;
    String binding;
    /// The `WITH` names, which a table expression without a database can read instead of a table.
    std::set<String> with_names;
    /// The local reads of the table expressions without a database, which can be `WITH` names.
    std::set<QualifiedName> unqualified_reads;
    /// The arguments of a table function or a table engine that reads on other servers, which are not read on this one.
    std::set<const IAST *> remote_nodes;
    /// The attribute expressions of a `CLICKHOUSE` dictionary source, which are read with the source.
    std::set<const IAST *> source_nodes;
    /// How many strings deep the current one is.
    size_t string_depth = 0;

    std::optional<QualifiedName> add(const IAST & node, const String & default_database)
    {
        auto name = qualifiedName(node, default_database);
        if (!name || name->first.empty() || name->second.empty())
            return std::nullopt;
        added->insert(*name);
        return name;
    }

    [[nodiscard]] std::map<String, std::optional<String>> collectionValues(const String & collection, const ASTs & arguments) const
    {
        return collectionValuesWithOverrides(collection_values, collection, arguments);
    }

    /// A table function or an engine passed a named collection reads the tables that the `DEFAULT` expressions of its
    /// `structure` read, and `remote` its table. A value this session cannot see can name any table.
    void addCollectionCall(const ASTFunction & function, const String & collection, const ASTs & arguments)
    {
        result.named_collections.insert(collection);
        /// In `remote(nc, database = tableFunction(...))` the override supplies the entire source,
        /// even when the collection itself is hidden.
        if (readsRemotely(function.name))
        {
            for (const auto & argument : arguments)
            {
                const auto * equals = argument->as<ASTFunction>();
                if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
                    continue;
                const auto & pair = equals->arguments->children;
                const auto key = tableArgument(*pair[0]);
                const auto * nested = pair[1]->as<ASTFunction>();
                if ((key == "db" || key == "database") && nested && TableFunctionFactory::instance().isTableFunctionName(nested->name))
                {
                    addCall(*nested, false);
                    return;
                }
            }
        }
        if (!collection_values.contains(collection))
        {
            result.reads_collection = true;
            return;
        }
        const auto values = collectionValues(collection, arguments);
        if (auto structure = values.find("structure"); structure != values.end())
        {
            if (structure->second)
                addStructure(*structure->second);
            else
                result.reads_collection = true;
        }
        if (!readsRemotely(function.name))
        {
            if (readsClickHouseTables(function.name))
                result.reads_collection = true;
            return;
        }
        const auto value = [&](const String & key, const String & default_value)
        {
            auto it = values.find(key);
            return it == values.end() ? std::optional<String>(default_value) : it->second;
        };
        const auto database_name = values.contains("db") ? value("db", "") : value("database", "default");
        const auto table_name = value("table", "");
        if (!database_name || !table_name)
            result.reads_collection = true;
        else if (!table_name->empty())
            result.uncertain.emplace(database_name->empty() ? "default" : *database_name, *table_name);
    }

    void addGuess(const IAST & node)
    {
        if (auto name = qualifiedName(node, ""); name && name->first.empty())
            result.guessed.insert(name->second);
    }

    /// A function that reads a table by name.
    void addFunction(const ASTFunction & function, const String & default_database)
    {
        if (!function.arguments || function.arguments->children.empty())
            return;
        const auto & arguments = function.arguments->children;
        /// The server lists no dependency for `predictXGBoost`, which reads its model dictionary like `dictGet`.
        if (functionIsDictGet(function.name) || functionIsJoinGet(function.name) || function.name == "dictionary"
            || function.name == "predictXGBoost")
        {
            if (add(*arguments[0], default_database))
                addGuess(*arguments[0]);
            else
                result.unresolved_function = function.name;
        }
        else if (functionIsInOrGlobalInOperator(function.name) && arguments.size() == 2
                 && dynamic_cast<const ASTIdentifier *>(arguments[1].get()))
        {
            add(*arguments[1], default_database);
            addGuess(*arguments[1]);
        }
    }

    /// A table that a table expression names, unless it is a `WITH` name, and a function that reads a table by name.
    /// `exact` when the table expression is read on this server, under the binding of `default_database`.
    void addReads(const IAST & node, const String & default_database, bool exact)
    {
        if (const auto * table = node.as<ASTTableExpression>(); table && table->database_and_table_name)
        {
            if (auto name = add(*table->database_and_table_name, default_database); name && exact)
            {
                const auto * identifier = dynamic_cast<const ASTIdentifier *>(table->database_and_table_name.get());
                (identifier && identifier->compound() ? result.referenced : unqualified_reads).insert(*name);
            }
        }
        else if (const auto * with = node.as<ASTWithElement>())
            with_names.insert(with->name);
        else if (const auto * function = node.as<ASTFunction>())
            addFunction(*function, default_database);
    }

    /// A `structure` and the names in its `DEFAULT` expressions can both be built with `concat`.
    void addStructure(const IAST & node)
    {
        if (const auto text = constantString(node))
            addStructure(*text);
    }

    void addStructure(const String & text)
    {
        ParserColumnDeclarationList parser;
        if (const ASTPtr columns = tryParseAST(parser, text))
        {
            forEachNode(*columns, [&](const IAST & column_node)
            {
                if (const auto * function = column_node.as<ASTFunction>())
                    addFunction(*function, binding);
            });
            addFunctionCalls(*columns, result.calls);
        }
    }

    /// `merge` reads every table its regexps match, and through an `Overlay` database the tables of its sources.
    void addMerge(const ASTs & arguments)
    {
        const auto * regexp_function = arguments.size() == 2 ? arguments[0]->as<ASTFunction>() : nullptr;
        NameMatcher database_matches;
        NameMatcher table_matches;
        bool named_database = false;
        try
        {
            if (arguments.size() == 1)
                database_matches = [db = binding](const String & other) { return other == db; };
            else if (regexp_function && equalsCaseInsensitive(regexp_function->name, "REGEXP") && regexp_function->arguments
                     && regexp_function->arguments->children.size() == 1)
            {
                database_matches = regexpMatcher(*regexp_function->arguments->children[0]);
                named_database = plainName(*regexp_function->arguments->children[0]).has_value();
            }
            else if (const auto name = plainName(*arguments[0]))
            {
                database_matches = [db = name->empty() ? binding : *name](const String & other) { return other == db; };
                named_database = true;
            }
            else
                database_matches = [](const String &) { return true; };
            table_matches = regexpMatcher(*arguments.back());
        }
        catch (const Exception & e)
        {
            /// A regexp that does not compile reads nothing, since every read of the object then fails.
            if (e.code() != ErrorCodes::CANNOT_COMPILE_REGEXP)
                throw;
            return;
        }

        if (named_database && added == &result.names)
            result.merge_databases.push_back(database_matches);
        addMatches(database_matches, table_matches);
    }

    /// The emitted tables that the matchers select, also through an `Overlay`, `Remote` or `Cluster` database and a hidden helper
    /// table's owner.
    void addMatches(const NameMatcher & database_matches, const NameMatcher & table_matches)
    {
        for (const auto & [db, tables] : emitted)
            if (database_matches(db))
                for (const auto & table : tables)
                    if (table_matches(table))
                        added->emplace(db, table);
        /// The sources of a reader can be readers themselves, e.g. a `Remote` database of a `Remote` database.
        for (const auto & [reader, _] : read_sources)
        {
            if (!database_matches(reader))
                continue;
            std::set<String> through{reader};
            VectorWithMemoryTracking<String> pending;
            pending.push_back(reader);
            while (!pending.empty())
            {
                const auto sources = read_sources.find(pending.back());
                pending.pop_back();
                if (sources == read_sources.end())
                    continue;
                for (const auto & source : sources->second)
                {
                    if (!through.insert(source).second)
                        continue;
                    pending.push_back(source);
                    if (auto tables = emitted.find(source); tables != emitted.end())
                        for (const auto & table : tables->second)
                            if (table_matches(table))
                                added->emplace(reader, table);
                }
            }
        }
        /// A hidden helper table is read through the object that creates it.
        for (const auto & [helper, owner] : inner_owner)
            if (database_matches(helper.first) && table_matches(helper.second))
                added->insert(owner.owner);
    }

    void addPair(const ASTs & arguments, size_t i)
    {
        if (i + 1 < arguments.size())
            if (auto first = plainName(*arguments[i]))
                if (auto second = plainName(*arguments[i + 1]))
                    result.uncertain.emplace(first->empty() ? binding : *first, *second); /// '' is the current database.
    }

    /// Defer unknown sources until the reader's dependents are known. Adding all possible tables
    /// here would make a reader depend on its own downstream views.
    void addTableSource(const String & function, const std::optional<String> & db, const std::optional<String> & table)
    {
        if (db && table)
            result.uncertain.emplace(db->empty() ? binding : *db, *table);
        else
            result.unresolved_function = function;
    }

    /// `TimeSeries` functions take a qualified table or a database and a table before any query arguments.
    void addTimeSeriesSource(const String & function, const ASTs & arguments)
    {
        const IAST * db = nullptr;
        const IAST * table = nullptr;
        size_t positional = arguments.size();
        if (function == "timeSeriesSelector")
        {
            /// The selector also accepts named arguments after the positional ones.
            while (positional)
            {
                const auto * equals = arguments[positional - 1]->as<ASTFunction>();
                if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
                    break;
                const auto & pair = equals->arguments->children;
                const auto * key = pair[0]->as<ASTIdentifier>();
                if (!key)
                    break;
                if (key->name() == "database")
                    db = pair[1].get();
                else if (key->name() == "table")
                    table = pair[1].get();
                --positional;
            }
        }

        if (positional)
        {
            /// Older servers store the five- or six-argument positional form of `timeSeriesSelector`.
            bool separate_database = positional == 2;
            if (function == "prometheusQuery")
                separate_database = positional == 4;
            else if (function == "prometheusQueryRange")
                separate_database = positional == 6;
            else if (function == "timeSeriesSelector")
                separate_database = positional == 3 || positional == 6;
            if (separate_database)
                db = arguments[0].get();
            table = arguments[separate_database ? 1 : 0].get();
        }

        if (!table)
            return;
        if (db)
            addTableSource(function, tableArgument(*db), tableArgument(*table));
        else if (table->as<ASTIdentifier>())
        {
            add(*table, binding);
            addGuess(*table);
        }
        else if (const auto text = constantString(*table))
        {
            const auto name = QualifiedTableName::tryParseFromString(*text);
            if (name && !name->database.empty())
                added->emplace(name->database, name->table);
            else
                added->emplace(binding, *text);
        }
        else
            result.unresolved_function = function;
    }

    /// A table function or a table engine. What it reads on other servers is not read on this one.
    void addCall(const ASTFunction & function, bool is_engine)
    {
        if (function.arguments)
            forEachNode(*function.arguments, [&](const IAST & node) { addStructure(node); });
        ASTs arguments = function.arguments ? function.arguments->children : ASTs{};
        if (equalsCaseInsensitive(function.name, "merge"))
        {
            if (arguments.size() == 1 || arguments.size() == 2)
                addMerge(arguments);
            return;
        }
        if (function.name == "eval")
        {
            const auto text = arguments.size() == 1 ? constantString(*arguments[0]) : std::nullopt;
            if (!text || !addText(ParserSelectWithUnionQuery(), *text))
                result.unresolved_function = function.name;
            return;
        }
        if (function.name == "mergeTreeAnalyzeIndexesUUID")
        {
            const auto uuid = arguments.empty() ? std::nullopt : constantString(*arguments[0]);
            if (!uuid)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot resolve the source UUID of mergeTreeAnalyzeIndexesUUID for --dump-schema");
            result.table_uuids.push_back(parseFromString<UUID>(*uuid));
            return;
        }
        /// A parameterized view call.
        auto own_tables = emitted.find(binding);
        if (!is_engine
            && (function.name.contains('.') || (own_tables != emitted.end() && own_tables->second.contains(function.name))))
            added->insert(splitName(function.name, binding));
        if (!is_engine
            && (function.name.starts_with("timeSeries") || function.name == "prometheusQuery" || function.name == "prometheusQueryRange"))
        {
            addTimeSeriesSource(function.name, arguments);
            return;
        }
        if (readsRemotely(function.name))
            arguments.erase(std::remove_if(arguments.begin(), arguments.end(), [](const ASTPtr & argument)
            {
                return argument->as<ASTSetQuery>() != nullptr;
            }), arguments.end());
        if (const auto collection = collectionOfCall(function, is_engine, arguments))
        {
            addCollectionCall(function, *collection, arguments);
            return;
        }
        if (!readsClickHouseTables(function.name))
            return;
        /// The `mergeTree*` functions take a database and a table before any projection, index or predicate.
        if ((function.name == "loop" || function.name.starts_with("mergeTree")) && arguments.size() >= 2)
        {
            addTableSource(function.name, tableArgument(*arguments[0]), tableArgument(*arguments[1]));
            return;
        }
        if (function.name == "loop" && arguments.size() == 1)
        {
            if (const auto * nested = arguments[0]->as<ASTFunction>())
            {
                addCall(*nested, false);
                return;
            }
        }
        if (readsRemotely(function.name))
        {
            if (function.arguments)
                forEachNode(*function.arguments, [&](const IAST & node) { remote_nodes.insert(&node); });
            /// The table follows the address or the cluster, as a qualified name, a database and a table, or a table
            /// function; the arguments after it are credentials or a sharding key.
            if (function.name == "Distributed" && arguments.size() >= 3)
            {
                if (arguments.size() > 3)
                    if (const auto * key = dynamic_cast<const ASTIdentifier *>(arguments[3].get()); key && key->name_parts.size() == 1)
                        result.sharding_keys.insert(key->name());
                addTableSource(function.name, tableArgument(*arguments[1]), tableArgument(*arguments[2]));
                return;
            }
            if (arguments.size() > 1)
            {
                const auto * nested = arguments[1]->as<ASTFunction>();
                if (nested && TableFunctionFactory::instance().isTableFunctionName(nested->name))
                    addCall(*nested, false);
                else if (const auto * id = arguments[1]->as<ASTIdentifier>(); id && id->compound())
                    add(*id, "");
                else
                {
                    const auto db = tableArgument(*arguments[1]);
                    /// An unknown expression can name the entire `db.table`, in which case the next
                    /// argument can be a user name. It cannot narrow the set of candidate tables.
                    if (!db)
                    {
                        result.unresolved_function = function.name;
                        return;
                    }
                    const auto name = tryParseRemoteDatabaseArgument(*db, arguments[1]->as<ASTLiteral>() != nullptr);
                    if (name && !name->database.empty())
                        added->emplace(name->database, name->table);
                    else if (arguments.size() > 2)
                        addTableSource(function.name, db, tableArgument(*arguments[2]));
                }
            }
            return;
        }
        /// A qualified argument, two consecutive plain ones, or the only one.
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            add(*arguments[i], "");
            addPair(arguments, i);
        }
        if (arguments.size() == 1)
        {
            add(*arguments[0], binding);
            addGuess(*arguments[0]);
        }
    }

    /// The query settings that wrap a query in another one; `sort` names only columns.
    void addSettings(const SettingsChanges & changes)
    {
        for (const auto & change : changes)
        {
            if (change.value.getType() != Field::Types::String)
                continue;
            const auto & text = change.value.safeGet<String>();
            if (change.name == "select")
                addText(ParserNotEmptyExpressionList(true), text);
            else if (change.name == "filter")
                addText(ParserExpression(), text);
            else if (change.name == "order")
                addText(ParserOrderByExpressionList(), text);
        }
    }

    /// `exact` for the CREATE itself, whose local reads are referenced. Elsewhere, what a name reads only orders the dump, a
    /// table without a database is a guess, and query settings are read too.
    void visit(const IAST & root, bool exact)
    {
        auto * outer = std::exchange(added, exact ? &result.names : &result.uncertain);
        forEachNode(root, [&](const IAST & node)
        {
            if (exact && source_nodes.contains(&node))
                return;
            addReads(node, binding, exact && !remote_nodes.contains(&node));
            if (const auto * table = node.as<ASTTableExpression>())
            {
                if (!exact && table->database_and_table_name)
                    addGuess(*table->database_and_table_name);
                if (const auto * function = table->table_function ? table->table_function->as<ASTFunction>() : nullptr)
                    addCall(*function, false);
            }
            else if (const auto * storage = node.as<ASTStorage>())
            {
                if (storage->engine)
                    addCall(*storage->engine, true);
                /// `disk(..., cache_name = ...)` lives in a setting value, outside the AST children.
                /// This walk visits the inner engines of a materialized view or `TimeSeries` table too.
                if (storage->settings)
                {
                    const auto collections = getNamedCollectionsOfQuery(storage->settings->ptr());
                    result.named_collections.insert(collections.used.begin(), collections.used.end());
                }
            }
            else if (const auto * set = node.as<ASTSetQuery>(); set && !exact)
                addSettings(set->changes);
        });
        added = outer;
    }

    /// A string that the server parses later, read 8 strings deep at most: query settings and `eval` nest strings
    /// that the server limits only by its stack size.
    bool addText(IParser && parser, const String & text)
    {
        const ASTPtr ast = string_depth < 8 ? tryParseAST(parser, text) : nullptr;
        if (!ast)
            return false;
        ++string_depth;
        visit(*ast, false);
        --string_depth;
        addFunctionCalls(*ast, result.calls);
        return true;
    }
};

NamedObjects NameCollector::collect(const ASTCreateQuery & create)
{
    const auto collection = InterpreterCreateQuery::getNamedCollectionOfDictionarySource(create);
    if (collection && !collection->empty())
        result.named_collections.insert(*collection);

    const bool clickhouse_source = create.dictionary && create.dictionary->source && create.dictionary->source->elements
        && equalsCaseInsensitive(create.dictionary->source->name, "clickhouse");
    std::vector<const IAST *> source_expressions;
    if (clickhouse_source && create.dictionary_attributes_list)
        for (const auto & child : create.dictionary_attributes_list->children)
            if (const auto * attribute = child->as<ASTDictionaryAttributeDeclaration>(); attribute && attribute->expression)
            {
                source_expressions.push_back(attribute->expression.get());
                forEachNode(*attribute->expression, [&](const IAST & node) { source_nodes.insert(&node); });
            }

    /// A call is visited before its arguments, so `remote_nodes` holds them by then.
    if (const auto * function = create.as_table_function ? create.as_table_function->as<ASTFunction>() : nullptr)
        addCall(*function, false);
    visit(create, true);
    if (!create.as_table.empty())
        result.names.emplace(create.as_database.empty() ? database : create.as_database, create.as_table);
    addFunctionCalls(create, result.calls);

    /// A `CLICKHOUSE` dictionary source reads a table by name or through a named collection, or by its `WHERE` condition, its
    /// query, its attribute expressions and its query settings, which bind a name without a database to `default`, as the
    /// server does.
    if (clickhouse_source)
    {
        binding = "default";
        std::optional<String> source_database;
        std::optional<String> source_table;
        /// The source's own values override those of its named collection.
        std::map<String, std::optional<String>> source;
        for (const auto & element : create.dictionary->source->elements->children)
        {
            const auto * pair = element->as<ASTPair>();
            const auto text = pair && pair->second ? plainName(*pair->second) : std::nullopt;
            if (!text)
                continue;
            source.emplace(pair->first, text);
        }
        if (collection && !collection->empty())
        {
            if (!collection_values.contains(*collection))
                result.reads_collection = true;
            for (const auto & [key, value] : collectionValues(*collection, {}))
                if (key != "database" || !source.contains("db"))
                    source.emplace(key == "database" ? "db" : key, value);
        }
        for (const auto & [key, text] : source)
        {
            if (!text)
                result.reads_collection = true;
            else if (key == "db")
                source_database = text;
            else if (key == "table")
                source_table = text;
            else if (key == "where")
                addText(ParserExpression(), *text);
            else if (key == "query")
                addText(ParserSelectWithUnionQuery(), removeWhereConditionPlaceholder(*text));
        }
        for (const auto * expression : source_expressions)
        {
            if (const auto text = plainName(*expression))
                addText(ParserExpression(), *text);
            else
                visit(*expression, false);
        }
        if (create.dictionary->dict_settings)
            addSettings(create.dictionary->dict_settings->changes);
        binding = database;
        if (source_table)
            result.names.emplace(source_database && !source_database->empty() ? *source_database : database, *source_table);
    }

    std::erase_if(unqualified_reads, [&](const QualifiedName & name) { return with_names.contains(name.second); });
    result.referenced.insert(unqualified_reads.begin(), unqualified_reads.end());
    return std::move(result);
}

/// A state type without a version has its function's default one, but a fresh CREATE pins the current one, so the dump
/// spells the default out. Returns whether a type changed.
bool pinDefaultStateVersions(IAST & node)
{
    bool changed = false;
    for (const auto & child : node.children)
        changed |= pinDefaultStateVersions(*child);
    auto * data_type = node.as<ASTDataType>();
    const ASTPtr arguments = data_type && data_type->name == "AggregateFunction" ? data_type->getArguments() : nullptr;
    if (!arguments || arguments->children.empty() || arguments->children[0]->as<ASTLiteral>())
        return changed;
    try
    {
        const DataTypePtr type = DataTypeFactory::instance().get(node.ptr());
        const auto * state = typeid_cast<const DataTypeAggregateFunction *>(type.get());
        if (!state || !state->isVersioned() || state->hasExplicitVersion())
            return changed;
        const size_t default_version = state->getFunction()->getDefaultVersion();
        if (state->getFunction()->getVersionFromRevision(DBMS_TCP_PROTOCOL_VERSION) <= default_version)
            return changed;
        arguments->children.insert(arguments->children.begin(), make_intrusive<ASTLiteral>(static_cast<UInt64>(default_version)));
        return true;
    }
    catch (const Exception &)
    {
        /// A type this process cannot build is replayed as stored.
        return changed;
    }
}

/// A refreshable materialized view refreshes as soon as CREATE makes it, unless the CREATE says `EMPTY`, which the
/// server does not store, so the dump adds it. Also records the user a view runs as.
void prepareForReplay(SchemaObject & object)
{
    auto & create = object.ast->as<ASTCreateQuery &>();
    bool changed = object.create_query.contains("AggregateFunction(") && pinDefaultStateVersions(create);
    /// `system.tables.create_table_query` omits UUIDs by default. Keep the ones that other objects use.
    if (object.preserve_uuid && create.uuid == UUIDHelpers::Nil)
    {
        create.uuid = object.uuid;
        changed = true;
    }
    if (create.is_materialized_view && create.refresh_strategy)
    {
        create.is_create_empty = true;
        changed = true;
    }
    if (changed)
        object.create_query = create.formatWithSecretsOneLine();

    /// Only a view attached without a user keeps `CURRENT_USER`, which replay resolves to the replaying user.
    if (const auto * security = create.sql_security ? create.sql_security->as<ASTSQLSecurity>() : nullptr; security && security->definer)
        object.definer = security->definer->toString();
}

/// The strongly connected component of each of `nodes`, where `needs` gives the edges of a node: Tarjan's algorithm,
/// without recursion.
std::vector<size_t> stronglyConnectedComponents(const std::vector<size_t> & nodes, const std::vector<std::vector<size_t>> & needs)
{
    const size_t none = std::numeric_limits<size_t>::max();
    std::vector<size_t> component(needs.size(), none);
    std::vector<size_t> visit_order(needs.size(), none);
    std::vector<size_t> low(needs.size());
    std::vector<size_t> stack;
    /// A node being visited, and the position of its next edge.
    std::vector<std::pair<size_t, size_t>> path;
    size_t visited = 0;
    size_t components = 0;
    auto enter = [&](size_t node)
    {
        visit_order[node] = low[node] = visited++;
        stack.push_back(node);
        path.emplace_back(node, 0);
    };
    for (size_t root : nodes)
    {
        if (visit_order[root] != none)
            continue;
        enter(root);
        while (!path.empty())
        {
            const size_t node = path.back().first;
            if (path.back().second < needs[node].size())
            {
                const size_t next = needs[node][path.back().second++];
                if (visit_order[next] == none)
                    enter(next);
                else if (component[next] == none)
                    low[node] = std::min(low[node], visit_order[next]);
                continue;
            }
            path.pop_back();
            if (!path.empty())
                low[path.back().first] = std::min(low[path.back().first], low[node]);
            if (low[node] != visit_order[node])
                continue;
            size_t member = none;
            do
            {
                member = stack.back();
                stack.pop_back();
                component[member] = components;
            } while (member != node);
            ++components;
        }
    }
    return component;
}

/// Orders the emitted objects by dependency level, ties by name. Objects in or after a cycle come last, the way
/// `RESTORE` treats them, ordered by their edges where the cycle allows.
std::vector<size_t> orderObjects(
    const VectorWithMemoryTracking<SchemaObject> & objects, const std::map<QualifiedName, size_t> & index, WriteBuffer & err)
{
    TablesDependencyGraph graph("--dump-schema");
    for (const auto & object : objects)
    {
        if (!object.emit)
            continue;
        std::vector<StorageID> dependencies;
        for (const auto & edge : object.edges)
            dependencies.emplace_back(edge.first, edge.second);
        graph.addDependencies(StorageID(object.database, object.name), dependencies);
    }

    const auto levels = graph.getTablesSplitByDependencyLevel();
    const bool cyclic = graph.hasCyclicDependencies();
    std::vector<size_t> order;
    for (size_t i = 0; i < levels.size(); ++i)
    {
        std::set<QualifiedName> level;
        for (const auto & id : levels[i])
            level.emplace(id.database_name, id.table_name);
        if (!cyclic || i + 1 < levels.size())
        {
            for (const auto & name : level)
                order.push_back(index.at(name));
            continue;
        }

        /// The last level holds the cycles and their dependents, written by their edges where a cycle allows. A stall takes
        /// an object of a cycle that waits on no other, first one whose CREATE the server does not analyse, then by name.
        std::vector<size_t> nodes;
        std::vector<std::vector<size_t>> needs(objects.size());
        std::map<QualifiedName, size_t> pending_edges;
        std::map<QualifiedName, std::vector<QualifiedName>> dependents;
        std::set<QualifiedName> ready;
        for (const auto & name : level)
        {
            const size_t node = index.at(name);
            nodes.push_back(node);
            size_t & count = pending_edges[name];
            for (const auto & edge : objects[node].edges)
                if (level.contains(edge))
                {
                    ++count;
                    dependents[edge].push_back(name);
                    needs[node].push_back(index.at(edge));
                }
            if (count == 0)
                ready.insert(name);
        }

        /// For each strongly connected component: its objects left, and how many edges they have to objects left in
        /// other components. `free_components` holds the components without such edges, by their smallest name.
        const std::vector<size_t> component = stronglyConnectedComponents(nodes, needs);
        std::vector<bool> analysed(objects.size());
        std::vector<std::set<std::pair<bool, QualifiedName>>> members(nodes.size());
        std::vector<size_t> outside(nodes.size());
        std::vector<std::optional<QualifiedName>> smallest(nodes.size());
        for (size_t node : nodes)
        {
            const auto & create = objects[node].create();
            analysed[node] = !create.is_dictionary && !(create.is_ordinary_view && create.columns_list && create.columns_list->columns);
            const size_t id = component[node];
            members[id].emplace(analysed[node], objects[node].key());
            if (!smallest[id])
                smallest[id] = objects[node].key();
            for (size_t need : needs[node])
                outside[id] += component[need] != id;
        }
        std::set<std::pair<QualifiedName, size_t>> free_components;
        for (size_t id = 0; id < nodes.size(); ++id)
            if (smallest[id] && outside[id] == 0)
                free_components.emplace(*smallest[id], id);

        String written;
        while (!level.empty())
        {
            QualifiedName next;
            if (!ready.empty())
                next = *ready.begin();
            else
            {
                /// Every object left waits for another, so a component that waits on no other one has objects left.
                while (members[free_components.begin()->second].empty())
                    free_components.erase(free_components.begin());
                next = members[free_components.begin()->second].begin()->second;
            }
            const size_t node = index.at(next);
            order.push_back(node);
            written += (written.empty() ? "" : ", ") + fullName(next);
            level.erase(next);
            ready.erase(next);
            members[component[node]].erase({analysed[node], next});
            for (const auto & dependent : dependents[next])
            {
                if (level.contains(dependent) && --pending_edges.at(dependent) == 0)
                    ready.insert(dependent);
                if (const size_t id = component[index.at(dependent)]; id != component[node] && --outside[id] == 0)
                    free_components.emplace(*smallest[id], id);
            }
        }
        err << "Warning: cyclic dependencies between dumped objects: " << written
            << "; they are written last and may fail to replay.\n" << flush;
    }
    return order;
}

/// Kahn order of `databases`, where `edges` maps a database to the ones it needs first; ties by name, nothing on a cycle.
std::optional<std::vector<String>> orderDatabases(const std::vector<String> & databases, const std::map<String, std::set<String>> & edges)
{
    std::map<String, size_t> remaining;
    for (const auto & db : databases)
        remaining[db] = 0;
    std::map<String, std::vector<String>> dependents;
    for (const auto & [db, needs] : edges)
        for (const auto & need : needs)
            if (need != db && remaining.contains(db) && remaining.contains(need))
            {
                ++remaining[db];
                dependents[need].push_back(db);
            }

    std::set<String> ready;
    for (const auto & [db, count] : remaining)
        if (count == 0)
            ready.insert(db);
    std::vector<String> order;
    while (!ready.empty())
    {
        const String db = *ready.begin();
        ready.erase(ready.begin());
        order.push_back(db);
        for (const auto & dependent : dependents[db])
            if (--remaining.at(dependent) == 0)
                ready.insert(dependent);
    }
    if (order.size() != databases.size())
        return std::nullopt;
    return order;
}

/// Warns when stored CREATE statements contain masked credentials.
void reportMaskedSecrets(
    const VectorWithMemoryTracking<SchemaObject> & objects, const std::map<String, String> & database_queries, WriteBuffer & err)
{
    /// `SHOW CREATE DATABASE` is masked by the same path, and a credential lives on the database
    /// itself for the engines that carry one (`PostgreSQL`, `MySQL`, a data lake catalog, ...).
    std::vector<String> masked;
    for (const auto & [database, create_query] : database_queries)
        if (create_query.contains("[HIDDEN]"))
            masked.push_back("database " + backQuoteIfNeed(database));
    std::set<QualifiedName> masked_objects;
    for (const auto & object : objects)
        if (object.emit && object.create_query.contains("[HIDDEN]"))
            masked_objects.insert(object.key());
    for (const auto & name : masked_objects)
        masked.push_back(fullName(name));

    for (const auto & name : masked)
        err << "Warning: " << name
            << " has credentials masked as [HIDDEN] in its stored CREATE; replaying this dump would "
               "create it with that literal instead of the real value.\n" << flush;
    if (!masked.empty())
        err << "Warning: re-run with a session allowed to see secrets to dump those objects faithfully.\n" << flush;
}

/// The settings that keep the stored shape of `object` on replay.
SettingValues replaySettings(const SchemaObject & object)
{
    SettingValues needed;
    const auto & create = object.create();
    const ASTs columns = create.columns_list && create.columns_list->columns ? create.columns_list->columns->children : ASTs{};
    for (const auto & child : columns)
    {
        const auto * column = child->as<ASTColumnDeclaration>();
        if (!column)
            continue;
        /// A stored column never spells out its nullability, so the replaying session's default would decide it.
        needed["data_type_default_nullable"] = "0";
        /// The source kept a `Nested` column, which CREATE flattens unless `flatten_nested = 0`.
        if (const auto * declared = column->getType() ? column->getType()->as<ASTDataType>() : nullptr;
            declared && equalsCaseInsensitive(declared->name, "Nested"))
            needed["flatten_nested"] = "0";
    }
    return needed;
}

/// Writes the settings that the statements need, the CREATE of each database, then each object, switching the session
/// database that unqualified names use.
void render(
    auto & out, const std::vector<String> & databases, const std::map<String, String> & database_queries,
    const std::vector<const SchemaObject *> & objects)
{
    SettingValues needed;
    for (const auto * object : objects)
        needed.insert(object->settings.begin(), object->settings.end());
    for (const auto & [name, value] : needed)
        out << "SET " << name << " = " << value << ";\n";
    if (!needed.empty())
        out << '\n';

    for (const auto & db : databases)
        out << database_queries.at(db) << ";\n\n";
    String current_database;
    for (const auto * object : objects)
    {
        if (object->database != current_database)
        {
            current_database = object->database;
            out << "USE " << backQuoteIfNeed(current_database) << ";\n\n";
        }
        out << object->create_query << ";\n\n";
    }
}

}

void dumpDatabaseSchema(
    IServerConnection & connection,
    const ConnectionTimeouts & timeouts,
    const ClientInfo & client_info,
    ContextPtr context,
    const String & databases,
    const String & exclude_databases,
    const String & output_dir,
    WriteBuffer & out,
    WriteBuffer & err)
{
    /// The dump's own queries are ClickHouse SQL and must fail rather than return part of a result.
    /// A value derived from `compatibility` is not sent as the user's change, like an ordinary query.
    Settings internal_settings = context->getSettingsRef();
    if (internal_settings.hasSettingsChangedByCompatibility())
        internal_settings.markSettingsChangedByCompatibilityAsUnchanged();
    internal_settings.set("dialect", String("clickhouse"));
    for (const auto * mode : {"result_overflow_mode", "timeout_overflow_mode", "timeout_overflow_mode_leaf", "read_overflow_mode",
             "read_overflow_mode_leaf", "group_by_overflow_mode", "sort_overflow_mode", "set_overflow_mode", "join_overflow_mode",
             "transfer_overflow_mode", "distinct_overflow_mode"})
        internal_settings.set(mode, String("throw"));
    /// Settings that reshape or cache a SELECT result (`limit`, `filter`, `format`, ...) also apply to the dump's catalog reads,
    /// so they are reset. A result limit stays, since a profile can forbid changing it, and then fails the dump loudly.
    const Settings default_settings;
    for (const auto * name : {"limit", "offset", "page", "select", "filter", "order", "sort", "additional_result_filter",
             "additional_table_filters", "format", "output_format", "default_format", "use_query_cache"})
        internal_settings.set(name, default_settings.get(name));
    auto fetch = [&](const String & query) { return fetchRows(connection, timeouts, client_info, query, internal_settings); };

    std::vector<String> database_list = splitDatabaseList(databases);
    std::vector<String> exclude_list = splitDatabaseList(exclude_databases);

    /// A selector that was given but names nothing must not broaden the dump: this surface decides
    /// which schemas leave the server, so malformed input fails closed instead of meaning "all".
    if (!databases.empty() && database_list.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `--dump-schema` database list {} contains no database names", quoteString(databases));
    if (!exclude_databases.empty() && exclude_list.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `--dump-schema-exclude` database list {} contains no database names", quoteString(exclude_databases));

    /// Materialized-view target columns are required to hide inner storage and order explicit targets.
    /// The filter keeps the probe from listing external databases, which would contact their services.
    try
    {
        fetch("SELECT target_database, target_table FROM system.tables WHERE database = 'system' AND name = 'tables'");
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::UNKNOWN_IDENTIFIER)
            throw;
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "`--dump-schema` requires a server whose `system.tables` has `target_database` and `target_table` "
            "(added in 26.6); this server does not have them, and a dump taken without them would not replay");
    }

    struct DatabaseInfo
    {
        String engine;
        bool is_external = false;
    };
    std::map<String, DatabaseInfo> database_info;
    for (const auto & row : fetch("SELECT name, engine, is_external FROM system.databases"))
        database_info.emplace(row[0].safeGet<String>(), DatabaseInfo{row[1].safeGet<String>(), row[2].safeGet<UInt64>() != 0});

    std::vector<String> target_databases;
    if (!database_list.empty())
    {
        std::vector<String> missing;
        std::vector<String> predefined;
        for (const auto & db : database_list)
        {
            if (!database_info.contains(db))
                missing.push_back(backQuoteIfNeed(db));
            else if (DatabaseCatalog::isPredefinedDatabase(db))
                predefined.push_back(backQuoteIfNeed(db));
            else
                target_databases.push_back(db);
        }
        if (!missing.empty())
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database(s) {} do not exist", fmt::join(missing, ", "));
        /// The all-databases path skips these; naming one explicitly would emit a CREATE DATABASE
        /// that fails to replay, because the database already exists on every server.
        if (!predefined.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Database(s) {} are predefined and cannot be dumped", fmt::join(predefined, ", "));

        std::sort(target_databases.begin(), target_databases.end());
        target_databases.erase(std::unique(target_databases.begin(), target_databases.end()), target_databases.end());
    }
    else
    {
        /// A typo here would silently include the database the user meant to leave out, so an
        /// exclude name is validated the way the explicit include list is: it must exist.
        std::vector<String> missing_excludes;
        for (const auto & db : exclude_list)
            if (!database_info.contains(db))
                missing_excludes.push_back(backQuoteIfNeed(db));
        if (!missing_excludes.empty())
            throw Exception(ErrorCodes::UNKNOWN_DATABASE,
                "Database(s) {} in `--dump-schema-exclude` do not exist", fmt::join(missing_excludes, ", "));

        std::set<String> exclude_set(exclude_list.begin(), exclude_list.end());
        /// `database_info` is sorted, so filtering it keeps `target_databases` sorted too.
        for (const auto & [db, _] : database_info)
            if (!DatabaseCatalog::isPredefinedDatabase(db) && !exclude_set.contains(db))
                target_databases.push_back(db);
    }
    const std::set<String> dumped(target_databases.begin(), target_databases.end());

    std::map<String, String> database_queries;
    std::map<String, ASTPtr> database_asts;
    String listed_databases;
    for (const auto & db : target_databases)
    {
        /// Backup serializes its locator as a quoted string that its CREATE path rejects.
        if (equalsCaseInsensitive(database_info.at(db).engine, "Backup"))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Cannot dump database {} for --dump-schema: SHOW CREATE DATABASE for the Backup engine is not replayable",
                backQuoteIfNeed(db));

        const auto rows = fetch("SHOW CREATE DATABASE " + backQuoteIfNeed(db));
        if (rows.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Expected one row from SHOW CREATE DATABASE {}, got {}", backQuoteIfNeed(db), rows.size());
        String query = rows[0][0].safeGet<String>();

        /// Every server is born with `default`, so its CREATE must tolerate the existing one:
        /// a bare replay would otherwise stop on DATABASE_ALREADY_EXISTS before any user object.
        if (db == "default" && query.starts_with("CREATE DATABASE "))
        {
            query = "CREATE DATABASE IF NOT EXISTS " + query.substr(std::string_view("CREATE DATABASE ").size());
            /// The replay keeps the target's own `default`, so another engine of it is not recreated.
            /// `Overlay` is how clickhouse-local shows its own `default`.
            if (const auto & engine = database_info.at(db).engine; engine != "Atomic" && engine != "Ordinary" && engine != "Overlay")
                err << "Warning: database `default` has engine " << engine << ", but the dump creates it with IF NOT EXISTS, "
                    << "so a replay keeps the existing `default` of the target with its own engine.\n" << flush;
        }
        database_asts.emplace(db, parseCreate(query, "database " + backQuoteIfNeed(db)));
        database_queries.emplace(db, std::move(query));
        /// The tables of an external database live in another service, which the dump does not contact.
        if (!database_info.at(db).is_external)
            listed_databases += (listed_databases.empty() ? "" : ", ") + quoteString(db);
    }

    /// An `Overlay` database needs its sources to exist when it is created.
    std::map<String, std::set<String>> overlay_sources;
    for (const auto & db : target_databases)
    {
        const auto & create = database_asts.at(db)->as<const ASTCreateQuery &>();
        const auto * engine = create.storage ? create.storage->engine : nullptr;
        if (!engine || engine->name != "Overlay" || !engine->arguments)
            continue;
        for (const auto & argument : engine->arguments->children)
        {
            const auto source = plainName(*argument);
            if (!source)
                continue;
            if (dumped.contains(*source))
                overlay_sources[db].insert(*source);
            else if (!DatabaseCatalog::isPredefinedDatabase(*source))
                err << "Warning: database " << backQuoteIfNeed(db) << " is an Overlay of database " << backQuoteIfNeed(*source)
                    << ", which is outside the dumped database(s) and will not be created by this dump; replaying this dump into a "
                    << "fresh instance requires it to already exist.\n" << flush;
        }
    }

    /// The named collections, whose tables can be any, and their values that name a table.
    CollectionValues collection_values;
    try
    {
        const String collections_query = "SELECT name, mapFilter((k, v) -> k IN ('db', 'database', 'table', 'query', 'where', "
            "'structure'), collection) FROM system.named_collections";
        for (const auto & row : fetch(collections_query))
        {
            auto & values = collection_values[row[0].safeGet<String>()];
            for (const auto & entry : row[1].safeGet<Map>())
            {
                const auto & pair = entry.safeGet<Tuple>();
                const auto & value = pair[1].safeGet<String>();
                values[pair[0].safeGet<String>()] = value == "[HIDDEN]" ? std::nullopt : std::optional<String>(value);
            }
        }
    }
    catch (const Exception & e)
    {
        /// Denied only under `select_from_system_db_requires_grant`; otherwise the table lists the collections the user may see.
        if (e.code() != ErrorCodes::ACCESS_DENIED)
            throw;
    }

    /// A table of an `Overlay`, a `Remote` or a `Cluster` database is its sources' table of that name. The dump reads no addresses
    /// or clusters, so a dumped `Remote` or `Cluster` source on any host orders the dump, like the database and table arguments of `remote`.
    auto read_sources = overlay_sources;
    for (const auto & db : target_databases)
    {
        const auto & create = database_asts.at(db)->as<const ASTCreateQuery &>();
        const auto * engine = create.storage ? create.storage->engine : nullptr;
        if (!engine || (engine->name != "Remote" && engine->name != "RemoteSecure" && engine->name != "Cluster") || !engine->arguments
            || engine->arguments->children.empty())
            continue;
        const auto & arguments = engine->arguments->children;
        std::optional<String> source;
        if (const auto * identifier = arguments[0]->as<ASTIdentifier>(); identifier && engine->name != "Cluster")
        {
            /// `Remote(collection[, key = value...])` reads the database the collection names, see `DatabaseRemote`.
            const auto values = collectionValuesWithOverrides(collection_values, identifier->name(), arguments);
            auto it = values.find("database");
            if (it == values.end())
                it = values.find("db");
            if (it != values.end())
                source = it->second;
            else if (collection_values.contains(identifier->name()))
                source = "default";
            /// A hidden value or an entire hidden collection can name any dumped database.
            if (!source)
                for (const auto & other : dumped)
                    if (other != db)
                        read_sources[db].insert(other);
        }
        else if (arguments.size() >= 2)
            source = plainName(*arguments[1]);
        if (source && dumped.contains(*source))
            read_sources[db].insert(*source);
    }

    VectorWithMemoryTracking<SchemaObject> objects;
    if (!listed_databases.empty())
    {
        /// Dumping every database names the ones left out instead when that is shorter, since the server profile's
        /// `max_query_size`, which this client cannot see, limits the query too.
        String filter = "database IN (" + listed_databases + ") AND ";
        if (database_list.empty())
        {
            String unlisted_databases;
            for (const auto & [db, info] : database_info)
                if (!dumped.contains(db) || info.is_external)
                    unlisted_databases += (unlisted_databases.empty() ? "" : ", ") + quoteString(db);
            String unlisted_filter = unlisted_databases.empty() ? "" : "database NOT IN (" + unlisted_databases + ") AND ";
            if (unlisted_filter.size() < filter.size())
                filter = std::move(unlisted_filter);
        }
        const String query = "SELECT database, name, engine, create_table_query, uuid, loading_dependencies_database, "
            "loading_dependencies_table, dependencies_database, dependencies_table, target_database, target_table FROM system.tables "
            "WHERE " + filter + "NOT is_temporary ORDER BY database, name";
        /// An explicit list can be longer than a query the session allows.
        Settings settings = internal_settings;
        if (query.size() >= settings[Setting::max_query_size])
            settings[Setting::max_query_size] = query.size() + 1;
        for (const auto & row : fetchRows(connection, timeouts, client_info, query, settings))
        {
            /// A database created after `system.databases` was read is not dumped.
            const auto & database = row[0].safeGet<String>();
            if (!dumped.contains(database) || database_info.at(database).is_external)
                continue;
            SchemaObject & object = objects.emplace_back();
            object.database = database;
            object.name = row[1].safeGet<String>();
            object.engine = row[2].safeGet<String>();
            object.create_query = row[3].safeGet<String>();
            object.uuid = row[4].safeGet<UUID>();
            object.loading_dependencies = readPairArray(row[5], row[6]);
            object.dependents = readPairArray(row[7], row[8]);
            object.target_database = row[9].safeGet<String>();
            object.target_table = row[10].safeGet<String>();
            object.ast = parseCreate(object.create_query, fullName(object.key()));
        }
    }

    const auto inner_owner = findInnerTables(objects);
    std::map<QualifiedName, size_t> index;
    NamesByDatabase emitted;
    for (size_t i = 0; i < objects.size(); ++i)
    {
        index.emplace(objects[i].key(), i);
        objects[i].emit = !inner_owner.contains(objects[i].key());
        if (objects[i].emit)
            emitted[objects[i].database].insert(objects[i].name);
    }
    auto owner_of = [&](const QualifiedName & name)
    {
        auto it = inner_owner.find(name);
        return it == inner_owner.end() ? name : it->second.owner;
    };

    /// What an object's own CREATE names, including through the server's columns, is an edge of the object that creates
    /// it on replay: a helper's edges move to its owner, and an edge to a helper goes to the helper's owner.
    std::map<QualifiedName, std::set<QualifiedName>> unseen_references;
    std::map<QualifiedName, std::set<String>> outside_merge_databases;
    std::map<QualifiedName, std::set<String>> function_calls;
    UnorderedMapWithMemoryTracking<UUID, SchemaObject *> objects_by_uuid;
    MapWithMemoryTracking<QualifiedName, SetWithMemoryTracking<String>> named_collections;
    std::set<QualifiedName> collection_readers;
    MapWithMemoryTracking<QualifiedName, String> unresolved_functions;
    for (const auto & object : objects)
    {
        NamedObjects named = NameCollector(object.database, emitted, read_sources, inner_owner, collection_values)
            .collect(object.create());
        /// The names that the server computed or a local table expression gives, which are not guesses.
        std::set<QualifiedName> & referenced = named.referenced;
        std::set<QualifiedName> & names = named.names;
        if (!named.table_uuids.empty() && objects_by_uuid.empty())
            for (auto & candidate : objects)
                if (candidate.emit && candidate.uuid != UUIDHelpers::Nil)
                    objects_by_uuid.emplace(candidate.uuid, &candidate);
        for (const auto & uuid : named.table_uuids)
        {
            auto it = objects_by_uuid.find(uuid);
            if (it == objects_by_uuid.end())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot dump {} for --dump-schema: mergeTreeAnalyzeIndexesUUID references UUID {}, "
                    "which has no CREATE statement in the dump", fullName(object.key()), uuid);
            it->second->preserve_uuid = true;
            referenced.insert(it->second->key());
        }
        for (const auto & [db, table] : object.loading_dependencies)
        {
            const QualifiedName name{db.empty() ? object.database : db, table};
            if (named.sharding_keys.contains(table))
                named.uncertain.insert(name);
            else
            {
                names.insert(name);
                if (!named.guessed.contains(table))
                    referenced.insert(name);
            }
        }
        if (const auto * targets = object.create().targets)
            for (const auto & target : targets->targets)
                if (!target.table_id.table_name.empty())
                {
                    const auto & id = target.table_id;
                    referenced.emplace(id.database_name.empty() ? object.database : id.database_name, id.table_name);
                }
        names.insert(referenced.begin(), referenced.end());
        /// An uncertain name orders only within the dump, and no warning names it.
        for (const auto & name : named.uncertain)
            if (dumped.contains(name.first))
                names.insert(name);
        function_calls[object.key()] = std::move(named.calls);
        named_collections[object.key()] = std::move(named.named_collections);

        const QualifiedName self = owner_of(object.key());
        if (named.reads_collection)
            collection_readers.insert(self);
        if (!named.unresolved_function.empty())
            unresolved_functions.emplace(self, std::move(named.unresolved_function));
        for (const auto & matches : named.merge_databases)
            for (const auto & [db, _] : database_info)
                if (!dumped.contains(db) && !DatabaseCatalog::isPredefinedDatabase(db) && matches(db))
                    outside_merge_databases[self].insert(db);
        for (const auto & name : names)
        {
            if (auto it = inner_owner.find(name); it != inner_owner.end() && it->second.uuid_named && it->second.owner != self)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot dump {} for --dump-schema: it references {}, the generated inner storage of {}, "
                    "and that name embeds a UUID which will not match the object recreated on replay. "
                    "Reference the owning object instead",
                    fullName(self), fullName(name), fullName(it->second.owner));
            objects[index.at(self)].edges.insert(owner_of(name));
        }
        for (const auto & name : referenced)
            if (dumped.contains(name.first) && !database_info.at(name.first).is_external && !index.contains(name))
                unseen_references[self].insert(name);
    }
    /// The server lists the views that read a table as its dependents.
    for (const auto & object : objects)
        for (const auto & dependent : object.dependents)
            if (index.contains(dependent))
                objects[index.at(owner_of(dependent))].edges.insert(owner_of(object.key()));

    /// Only edges to emitted objects order the dump; an edge to a database outside the dump is reported.
    std::map<QualifiedName, std::set<QualifiedName>> outside_edges;
    std::map<String, std::set<String>> database_edges = overlay_sources;
    bool has_cross_database_dependency = false;
    for (auto & object : objects)
    {
        if (!object.emit)
            continue;
        std::set<QualifiedName> kept;
        for (const auto & edge : object.edges)
        {
            const auto db = database_info.find(edge.first);
            if (edge == object.key() || db == database_info.end() || DatabaseCatalog::isPredefinedDatabase(edge.first))
                continue;
            if (!dumped.contains(edge.first))
            {
                outside_edges[object.key()].insert(edge);
                continue;
            }
            /// The tables of a dumped external database are not listed, so an edge into it orders only the databases,
            /// except that it reaches the source tables in `read_sources`, through chains that can loop.
            const bool listed = index.contains(edge);
            if (!listed && !db->second.is_external)
                continue;
            std::set<String> through{edge.first};
            VectorWithMemoryTracking<String> pending;
            if (listed)
                kept.insert(edge);
            else
                pending.push_back(edge.first);
            while (!pending.empty())
            {
                const auto sources = read_sources.find(pending.back());
                pending.pop_back();
                if (sources == read_sources.end())
                    continue;
                for (const auto & source : sources->second)
                {
                    const QualifiedName table{source, edge.second};
                    if (!through.insert(source).second)
                        continue;
                    if (!index.contains(table))
                        pending.push_back(source);
                    else if (owner_of(table) != object.key())
                        kept.insert(owner_of(table));
                }
            }
            for (const auto & database : through)
                if (database != object.database)
                {
                    database_edges[object.database].insert(database);
                    has_cross_database_dependency = true;
                }
        }
        object.edges = std::move(kept);
    }

    /// An unknown query or a hidden collection can read any table. Put the reader after every emitted object
    /// that does not depend on it, without creating a cycle.
    auto unknown_readers = collection_readers;
    for (const auto & [reader, _] : unresolved_functions)
        unknown_readers.insert(reader);
    std::map<QualifiedName, std::set<String>> reader_databases;
    for (const auto & reader : unknown_readers)
    {
        std::map<QualifiedName, std::vector<QualifiedName>> dependents;
        for (const auto & object : objects)
            if (object.emit)
                for (const auto & edge : object.edges)
                    dependents[edge].push_back(object.key());
        std::set<QualifiedName> after{reader};
        VectorWithMemoryTracking<QualifiedName> pending;
        pending.push_back(reader);
        while (!pending.empty())
        {
            const QualifiedName name = pending.back();
            pending.pop_back();
            for (const auto & dependent : dependents[name])
                if (after.insert(dependent).second)
                    pending.push_back(dependent);
        }
        for (const auto & object : objects)
            if (object.emit && !after.contains(object.key()))
            {
                objects[index.at(reader)].edges.insert(object.key());
                if (object.database != reader.first)
                    reader_databases[reader].insert(object.database);
            }
    }

    /// Its file goes after those databases' files too, unless one of them already needs its database first: what it reads
    /// is unknown, so the dump warns instead of refusing that cycle.
    std::map<QualifiedName, std::set<String>> reader_files_after;
    auto needs_database = [&](const String & database, const String & needed)
    {
        std::set<String> seen{database};
        VectorWithMemoryTracking<String> pending;
        pending.push_back(database);
        while (!pending.empty())
        {
            const auto edges = database_edges.find(pending.back());
            pending.pop_back();
            if (edges == database_edges.end())
                continue;
            for (const auto & next : edges->second)
            {
                if (next == needed)
                    return true;
                if (seen.insert(next).second)
                    pending.push_back(next);
            }
        }
        return false;
    };
    for (const auto & [reader, read_databases] : reader_databases)
        for (const auto & database : read_databases)
        {
            if (needs_database(database, reader.first))
                reader_files_after[reader].insert(database);
            else
            {
                database_edges[reader.first].insert(database);
                has_cross_database_dependency = true;
            }
        }

    for (auto & object : objects)
    {
        if (!object.emit)
            continue;
        prepareForReplay(object);
        object.settings = replaySettings(object);
        if (object.preserve_uuid && database_info.at(object.database).engine == "Replicated")
            err << "Warning: replaying " << fullName(object.key()) << " in a Replicated database requires "
                << "database_replicated_allow_explicit_uuid = 1 to keep the UUID used by mergeTreeAnalyzeIndexesUUID.\n" << flush;
    }

    for (const auto & [name, edges] : outside_edges)
        for (const auto & edge : edges)
            err << "Warning: " << fullName(name) << " may depend on " << fullName(edge)
                << ", which is outside the dumped database(s).\n" << flush;
    /// The tables of a database outside the dump are not listed, and a broad regexp names only a few databases.
    for (const auto & [name, outside] : outside_merge_databases)
    {
        /// The rest are counted only when there are at least 2 of them.
        const size_t shown = outside.size() > 4 ? 3 : outside.size();
        auto it = outside.begin();
        for (size_t i = 0; i < shown; ++i, ++it)
            err << "Warning: " << fullName(name) << " may read tables of database " << backQuoteIfNeed(*it)
                << ", which is outside the dumped database(s).\n" << flush;
        if (it != outside.end())
            err << "Warning: " << fullName(name) << " may read tables of " << std::distance(it, outside.end())
                << " more databases outside the dumped database(s).\n" << flush;
    }
    for (const auto & [name, references] : unseen_references)
        for (const auto & reference : references)
            err << "Warning: " << fullName(name) << " references " << fullName(reference)
                << ", which this session cannot see or which does not exist.\n" << flush;

    /// A named collection lives on the server, not in a database, and its values can hold credentials, so the dump
    /// reports its uses instead of creating it.
    auto report_collection = [&](const String & object, const String & collection)
    {
        if (collection == "[HIDDEN]")
            err << "Warning: " << object << " uses a named collection whose name is masked. Make sure it exists before replaying.\n" << flush;
        else if (!collection_values.contains(collection))
            err << "Warning: " << object << " may use named collection " << backQuoteIfNeed(collection)
                << ", which this session cannot see. Make sure it exists before replaying.\n" << flush;
        else
            err << "Warning: " << object << " uses named collection " << backQuoteIfNeed(collection)
                << ", which the dump does not create; create it before replaying.\n" << flush;
    };
    for (const auto & db : target_databases)
    {
        const auto & create = database_asts.at(db)->as<const ASTCreateQuery &>();
        auto uses = getNamedCollectionsOfDefinition(create);
        const auto * engine = create.storage ? create.storage->engine : nullptr;
        if (engine && engine->arguments && !DatabaseFactory::instance().tryGetDatabaseEngineFeatures(engine->name))
            if (const auto name = unregisteredCollection(engine->arguments->children, 0))
                uses.used.insert(*name);
        for (const auto & collection : uses.used)
            report_collection("database " + backQuoteIfNeed(db), collection);
    }
    for (const auto & object : objects)
        if (object.emit)
            for (const auto & collection : named_collections.at(object.key()))
                report_collection(fullName(object.key()), collection);
    for (const auto & [reader, function] : unresolved_functions)
        err << "Warning: " << fullName(reader) << " has an argument to " << function
            << " whose dependencies the client could not determine. Check the replay order.\n" << flush;
    if (collection_readers.size() > 1)
    {
        String readers;
        for (const auto & reader : collection_readers)
            readers += (readers.empty() ? "" : ", ") + fullName(reader);
        err << "Warning: " << readers << " read named collections whose values this session cannot see, so their order among "
            << "themselves is a guess; re-run with a session allowed to see secrets to order them.\n" << flush;
    }

    for (const auto & object : objects)
        if (object.emit && object.definer)
            err << "Warning: " << fullName(object.key()) << " runs as definer user " << backQuoteIfNeed(*object.definer)
                << ", which the dump does not create; create it before replaying.\n" << flush;

    /// The server inlines SQL user-defined functions into most stored CREATEs, but not into a dictionary's attributes or
    /// into a string such as a dictionary source's query or a `structure`.
    std::set<String> user_functions;
    for (const auto & row : fetch("SELECT name FROM system.functions WHERE origin = 'SQLUserDefined'"))
        user_functions.insert(row[0].safeGet<String>());
    for (const auto & object : objects)
        if (object.emit)
            for (const auto & function : function_calls.at(object.key()))
                if (user_functions.contains(function))
                    err << "Warning: " << fullName(object.key()) << " calls user-defined function " << backQuoteIfNeed(function)
                        << ", which the dump does not create; create it before replaying.\n" << flush;

    reportMaskedSecrets(objects, database_queries, err);

    const std::vector<size_t> order = orderObjects(objects, index, err);

    if (output_dir.empty())
    {
        std::vector<const SchemaObject *> ordered;
        for (size_t i : order)
            ordered.push_back(&objects[i]);
        render(out, orderDatabases(target_databases, overlay_sources).value_or(target_databases), database_queries, ordered);
        out.next();
        return;
    }

    for (const auto & [reader, later_databases] : reader_files_after)
        for (const auto & database : later_databases)
            err << "Warning: " << fullName(reader)
                << (unresolved_functions.contains(reader) ? " has a computed source" : " reads a named collection")
                << ", so it may read a table of database "
                << backQuoteIfNeed(database) << ", whose file is replayed after its own.\n" << flush;

    /// Each database's tables land in their own file, so the files must be replayed in order too.
    const auto database_order = orderDatabases(target_databases, database_edges);
    if (!database_order)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot dump to `--dump-schema-dir`: these databases have circular cross-database table "
            "dependencies, so no file order would replay correctly; use `--dump-schema` without "
            "`--dump-schema-dir` instead, which orders individual tables directly");

    auto file_path = [&](const String & db)
    {
        return std::filesystem::path(output_dir) / (escapeForFileName(db) + ".sql");
    };
    /// Escaped database names must remain unique on case-insensitive filesystems.
    std::map<String, String> database_by_lowercase_filename;
    for (const auto & db : target_databases)
    {
        String lowercase_filename = file_path(db).filename().string();
        toLowerASCII(lowercase_filename);
        if (auto [it, inserted] = database_by_lowercase_filename.emplace(lowercase_filename, db); !inserted)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot dump to `--dump-schema-dir`: databases {} and {} would be written to the same file "
                "on a case-insensitive filesystem", backQuoteIfNeed(it->second), backQuoteIfNeed(db));
    }

    std::filesystem::create_directories(output_dir);

    for (const auto & db : *database_order)
    {
        const auto path = file_path(db);
        std::ofstream file(path);
        if (!file)
            throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Cannot open {} for writing", path.string());

        std::vector<const SchemaObject *> ordered;
        for (size_t i : order)
            if (objects[i].database == db)
                ordered.push_back(&objects[i]);
        render(file, {db}, database_queries, ordered);
        file.flush();
        if (file.fail())
            throw Exception(ErrorCodes::CANNOT_WRITE_TO_FILE, "Failed writing {}", path.string());
    }

    for (const auto & db : *database_order)
        out << "Dumped database " << backQuoteIfNeed(db) << " schema to " << file_path(db).string() << '\n';
    if (has_cross_database_dependency)
        out << "Note: some tables depend on tables in another dumped database; replay these files in the order printed above.\n";
    out.next();
}

}

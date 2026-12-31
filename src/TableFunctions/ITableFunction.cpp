#include <Access/ContextAccess.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <TableFunctions/ITableFunction.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageTableFunction.h>
#include <Access/Common/AccessFlags.h>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <Core/ConstantValue.h>
#include <Core/Settings.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/IAST_erase.h>
#include <Poco/URI.h>

#include <algorithm>


namespace ProfileEvents
{
    extern const Event TableFunctionExecute;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

const char * ITableFunction::getNonClusteredStorageEngineName() const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented");
}

std::optional<AccessTypeObjects::Source> ITableFunction::getSourceAccessObject() const
{
    if (isClusterFunction())
        return StorageFactory::instance().getSourceAccessObject(getNonClusteredStorageEngineName());
    return StorageFactory::instance().getSourceAccessObject(getStorageEngineName());
}

void ITableFunction::checkSourceAccess(ContextPtr context, bool is_insert_query) const
{
    if (const auto access_object = getSourceAccessObject())
    {
        AccessType type_to_check = AccessType::READ;
        if (is_insert_query)
            type_to_check = AccessType::WRITE;

        checkSourceAccessForURI(context, type_to_check, *access_object, getFunctionURI());
    }
}

void ITableFunction::checkSourceTableAccess(const ContextPtr & context, const StorageID & table_id, AccessType access_type) const
{
    context->checkAccess(access_type, table_id);
}

void ITableFunction::checkCreateTemporaryTableAccess(ContextPtr context, bool is_insert_query) const
{
    auto table_function_properties = TableFunctionFactory::instance().tryGetProperties(getName());
    if (is_insert_query || !(table_function_properties && table_function_properties->allow_readonly))
        context->checkAccess(AccessType::CREATE_TEMPORARY_TABLE);
}

void ITableFunction::checkEngineAccess(ContextPtr context) const
{
    if (!requiresTableEngineGrant())
        return;

    if (const String engine = getEngineNameForAccessCheck(); !engine.empty())
        context->checkAccess(AccessType::TABLE_ENGINE, engine);
}

String ITableFunction::getEngineNameForAccessCheck() const
{
    /// A cluster function is checked as its non-clustered engine. It is empty when the function has no engine.
    const char * engine = isClusterFunction() ? getNonClusteredStorageEngineName() : getStorageEngineName();
    return engine ? engine : "";
}

ColumnsDescription ITableFunction::getActualTableStructureWithAccess(ContextPtr context, bool is_insert_query) const
{
    /// Resolving table structure is always a read operation.
    checkSourceAccess(context, /*is_insert_query*/ false);
    checkEngineAccess(context);
    checkSourceObjectAccess(context, /*for_structure=*/ true);
    /// Resolving the structure may access the source (e.g. schema inference fetches a URL), so it must be
    /// gated in the same way as `execute`: otherwise `DESCRIBE TABLE url(...)` would let a user who cannot
    /// run the table function (e.g. under `readonly = 1`) make the server request an endpoint.
    checkCreateTemporaryTableAccess(context, /*is_insert_query*/ false);
    return getActualTableStructure(context, is_insert_query);
}

StoragePtr ITableFunction::execute(const ASTPtr & ast_function, ContextPtr context, const std::string & table_name,
                                   ColumnsDescription cached_columns, bool use_global_context, bool is_insert_query, bool check_create_temporary_table, bool check_source_access) const
{
    ProfileEvents::increment(ProfileEvents::TableFunctionExecute);

    if (check_source_access)
        checkSourceAccess(context, is_insert_query);

    /// Deliberately not under `check_source_access`: no caller takes over these checks.
    checkEngineAccess(context);
    checkSourceObjectAccess(context, /*for_structure=*/ false);

    if (check_create_temporary_table)
        checkCreateTemporaryTableAccess(context, is_insert_query);

    auto context_to_use = use_global_context ? context->getGlobalContext() : context;

    StoragePtr storage;
    if (!isTableDefinition(cached_columns))
    {
        storage = executeImpl(ast_function, context, table_name, std::move(cached_columns), is_insert_query);
    }
    else if (hasStaticStructure() && cached_columns == getActualTableStructure(context_to_use, is_insert_query))
    {
        storage = executeImpl(ast_function, context_to_use, table_name, std::move(cached_columns), is_insert_query);
    }
    else
    {
        auto this_table_function = shared_from_this();
        auto get_storage = [=]() -> StoragePtr
        {
            return this_table_function->executeImpl(ast_function, context_to_use, table_name, cached_columns, is_insert_query);
        };

        /// It will request actual table structure and create underlying storage lazily
        storage = std::make_shared<StorageTableFunctionProxy>(StorageID(getDatabaseName(), table_name), std::move(get_storage),
                                                              std::move(cached_columns), needStructureConversion(),
                                                              hasUnreplicatedTableDataOnDisk());
    }

    /// The source access check covered only the URI as typed, but a write can go to a destination computed at write time:
    /// each partition of `PARTITION BY`, or a key renamed by `s3_create_new_file_on_insert`. The storage checks those.
    /// Without `check_source_access`, the caller does the checks, e.g. `url('s3://...')` for its delegate.
    /// `INSERT` passes no cached columns, so the check is never set on a lazy `StorageTableFunctionProxy`, which would not pass it on.
    /// Without a URI, only an unfiltered grant passed the source access check, and it allows every destination.
    ///
    /// A table created with `CREATE TABLE ... AS s3(...)` stays after the query and survives restarts (it uses the global context),
    /// and is the same as one created with `ENGINE = S3`: users insert into it with `INSERT` on the table, not with source grants.
    /// Its creator needed `TABLE ENGINE ON S3` instead, so the check is not set on it.
    if (is_insert_query && check_source_access && !use_global_context)
    {
        const auto access_object = getSourceAccessObject();
        if (access_object && !getFunctionURI().empty())
        {
            /// The same check as for the typed URI, so that a destination is refused whenever typing it would be.
            storage->setPartitionedWriteAccessCheck(
                [source = *access_object](const ContextPtr & write_context, const String & uri)
                { checkSourceAccessForURI(write_context, AccessType::WRITE, source, uri); },
                IStorage::PartitionedWriteAccessKey{});
        }
    }

    return storage;
}

bool ITableFunction::mayKeepFormatUnresolved(const ColumnsDescription & cached_columns, const ColumnsDescription & columns) const
{
    return arguments_from_stored_definition && !replays_new_definition
        && (!isTableDefinition(cached_columns) || (hasStaticStructure() && cached_columns == columns));
}

ContextPtr ITableFunction::getContextToEvaluateArguments(const ContextPtr & context) const
{
    if (!creates_table)
        return context;

    const auto & server_settings = context->getGlobalContext()->getSettingsRef();
    auto arguments_context = createContextForStoredDefinition(context);
    if (context->getSettingsRef() != server_settings)
        arguments_context->setSettings(server_settings);
    return arguments_context;
}

String ITableFunction::normalizeURIForAccessCheck(const String & uri)
{
    try
    {
        Poco::URI parsed(uri);
        parsed.normalize();
        return parsed.toString();
    }
    catch (const Poco::Exception &)
    {
        return "";
    }
}

namespace
{

/// Glob alternatives (`{a,..}`, `a|..`) are expanded into separate locations after the check, so they count as segments.
bool hasDotSegment(std::string_view path)
{
    size_t begin = 0;
    for (size_t i = 0; i <= path.size(); ++i)
    {
        if (i == path.size() || std::string_view("/{},|").contains(path[i]))
        {
            const std::string_view segment = path.substr(begin, i - begin);
            if (segment == "." || segment == "..")
                return true;
            begin = i + 1;
        }
    }
    return false;
}

/// Glob characters are expanded after the check, so the filter sees them as written. `toString` encodes a `%` of the
/// path as `%25`, so before the query these escapes can only come from a glob character. `url` also sends `,` as written.
String unescapeGlobCharacters(const String & subject, bool unescape_comma)
{
    const size_t query = std::min(subject.find('?'), subject.size());
    String result;
    result.reserve(subject.size());
    for (size_t i = 0; i < subject.size(); ++i)
    {
        if (subject[i] == '%' && i + 2 < query)
        {
            const std::string_view escape(subject.data() + i + 1, 2);
            char c = 0;
            if (escape == "2A")
                c = '*';
            else if (escape == "3F")
                c = '?';
            else if (escape == "7B")
                c = '{';
            else if (escape == "7D")
                c = '}';
            else if (escape == "7C")
                c = '|';
            else if (unescape_comma && escape == "2C")
                c = ',';
            if (c)
            {
                result += c;
                i += 2;
                continue;
            }
        }
        result += subject[i];
    }
    return result;
}

String escapeGlobCharacters(const String & name)
{
    String result;
    result.reserve(name.size());
    for (const char c : name)
    {
        if (c == '*')
            result += "%2A";
        else if (c == '?')
            result += "%3F";
        else if (c == '{')
            result += "%7B";
        else if (c == '}')
            result += "%7D";
        else if (c == '|')
            result += "%7C";
        else
            result += c;
    }
    return result;
}

/// Filter subjects for `uri`: glob characters as written and escaped. Both empty: only the whole-source grant passes.
std::pair<String, String> getSourceAccessSubjects(AccessTypeObjects::Source source, const String & uri)
{
    /// Composed and checked by `getAzureURIForAccessCheck`.
    if (source == AccessTypeObjects::Source::AZURE)
    {
        if (!uri.contains("://"))
            return {};
        return {uri, escapeGlobCharacters(uri)};
    }

    /// A local path is a name, used as written, but its dot and empty segments may be resolved on access.
    if (source == AccessTypeObjects::Source::FILE)
    {
        if (hasDotSegment(uri) || uri.contains("//"))
            return {};
        return {uri, escapeGlobCharacters(uri)};
    }

    /// An Arrow Flight endpoint is the gRPC target `host:port`, used as written. gRPC decodes `%` escapes and ends the host at
    /// `?`, so only the characters of a host name, an IP address and a port give a subject.
    if (source == AccessTypeObjects::Source::ARROW_FLIGHT)
    {
        if (!std::ranges::all_of(uri, [](char c) { return isAlphaNumericASCII(c) || std::string_view("-._:[]").contains(c); }))
            return {};
        return {uri, uri};
    }

    /// A fragment is never part of the accessed location.
    if (uri.contains('#'))
        return {};

    try
    {
        const Poco::URI decoded(uri);
        const String & path = decoded.getPath();
        if (hasDotSegment(path) || path.contains("//"))
            return {};
        /// `url` expands `{}` and splits `|` failover across the whole URI, but the subject escapes them only in the path.
        if ((decoded.getScheme() + decoded.getAuthority()).find_first_of("{}|") != String::npos
            || decoded.getRawQuery().find_first_of("{}|") != std::string_view::npos)
            return {};
        if (source == AccessTypeObjects::Source::S3)
        {
            /// `S3::URI` decodes the path once, as the subject does, but folds a query into the key, where `?` is a wildcard.
            if (uri.contains('?'))
                return {};
        }
        else if (source == AccessTypeObjects::Source::URL)
        {
            /// `url` sends the path as written, so a character the subject escapes, other than glob syntax, is refused.
            const String raw_path = Poco::URI(uri, /* enable_url_encoding */ false).getPath();
            if (!std::ranges::all_of(
                    raw_path, [](char c) { return isAlphaNumericASCII(c) || std::string_view("-._~/&+;=:@*{}|,").contains(c); }))
                return {};
        }
        else if (Poco::URI(uri, /* enable_url_encoding */ false).getPath().contains('%'))
            return {};
    }
    catch (const Poco::Exception &)
    {
        return {};
    }

    String escaped = ITableFunction::normalizeURIForAccessCheck(uri);
    String as_written = unescapeGlobCharacters(escaped, /* unescape_comma */ source == AccessTypeObjects::Source::URL);
    return {std::move(as_written), std::move(escaped)};
}

bool isSourceAccessGrantedForURI(
    const ContextPtr & context, const AccessFlags & flags, AccessTypeObjects::Source source, const String & uri)
{
    const auto access = context->getAccess();
    const auto source_name = toStringSource(source);
    auto [subject, escaped_subject] = getSourceAccessSubjects(source, uri);
    /// Globs expand after the check, so they must match as written and escaped: `.` in `report.csv` matches `*`, not its expansion.
    if (subject != escaped_subject && !access->isGrantedWithFilter(flags, source_name, escaped_subject))
        subject.clear();
    return access->isGrantedWithFilter(flags, source_name, subject);
}

}

String ITableFunction::getAzureURIForAccessCheck(const String & container_url, const String & blob_path)
{
    /// A container URL is requested as a URL: any other character, a dot or an empty segment can change where it points.
    const String prefix = container_url + "/";
    static constexpr std::string_view scheme_delimiter = "://";
    const size_t scheme_end = prefix.find(scheme_delimiter);
    if (scheme_end == String::npos)
        return {};
    const std::string_view path = std::string_view(prefix).substr(scheme_end + scheme_delimiter.size());
    if (path.empty() || !std::ranges::all_of(path, [](char c) { return isAlphaNumericASCII(c) || std::string_view("-._:/$").contains(c); })
        || hasDotSegment(path) || path.contains("//"))
        return {};
    /// A blob path is a name, used as written, but its dot and empty segments, and `\` as a separator, may be resolved on access.
    if (blob_path.starts_with('/') || hasDotSegment(blob_path) || blob_path.contains("//") || blob_path.contains('\\'))
        return {};
    /// The scheme and the host are case-insensitive, so they are matched in lower case.
    String uri = prefix + blob_path;
    const size_t authority_end = uri.find('/', scheme_end + scheme_delimiter.size());
    std::transform(uri.begin(), uri.begin() + authority_end, uri.begin(), toLowerIfAlphaASCII);
    return uri;
}

void ITableFunction::checkSourceAccessForURI(
    const ContextPtr & context, const AccessFlags & flags, AccessTypeObjects::Source source, const String & uri)
{
    if (!isSourceAccessGrantedForURI(context, flags, source, uri))
        context->getAccess()->checkAccess(flags, toStringSource(source));
}

bool ITableFunction::isSourceAccessGranted(ContextPtr context, bool is_insert_query) const
{
    const auto access_object = getSourceAccessObject();
    return !access_object
        || isSourceAccessGrantedForURI(
            context, is_insert_query ? AccessType::WRITE : AccessType::READ, *access_object, getFunctionURI());
}

void ITableFunction::appendNamedArgumentIndexes(
    const QueryTreeNodePtr & query_node_table_function, VectorWithMemoryTracking<size_t> & result, const Strings & wrapper_names)
{
    const auto & arguments = query_node_table_function->as<TableFunctionNode &>().getArguments().getNodes();
    auto is_wrapper = [&](const FunctionNode * function_node)
    { return function_node && std::ranges::find(wrapper_names, function_node->getFunctionName()) != wrapper_names.end(); };

    for (size_t i = 0; i < arguments.size(); ++i)
        if (is_wrapper(arguments[i]->as<FunctionNode>()))
            result.push_back(i);

    for (size_t i = arguments.size(); i > 0;)
    {
        --i;
        const auto * function_node = arguments[i]->as<FunctionNode>();
        if (!function_node)
            break;
        if (is_wrapper(function_node))
            continue;
        const auto & function_arguments = function_node->getArguments().getNodes();
        if (function_node->getFunctionName() != "equals" || function_arguments.size() != 2 || !function_arguments[0]->as<IdentifierNode>())
            break;
        result.push_back(i);
    }
}

boost::intrusive_ptr<ASTStorage> ITableFunction::makeTableEngineDefinition(const String & engine_name, ASTs arguments)
{
    auto engine = makeASTFunction(engine_name);
    engine->arguments->children = std::move(arguments);
    engine->setNoEmptyArgs(true);
    engine->setKind(ASTFunction::Kind::TABLE_ENGINE);

    auto storage = make_intrusive<ASTStorage>();
    storage->set(storage->engine, engine);
    return storage;
}

boost::intrusive_ptr<ASTStorage> ITableFunction::makeTableEngineDefinition(const String & engine_name, const ASTs & arguments, const ASTPtr & settings_query)
{
    ASTs copies;
    for (const auto & argument : arguments)
        copies.push_back(argument->clone());

    auto storage = makeTableEngineDefinition(engine_name, std::move(copies));
    if (settings_query)
    {
        auto settings = boost::static_pointer_cast<ASTSetQuery>(settings_query->clone());
        settings->is_standalone = false;
        storage->set(storage->settings, settings);
    }
    return storage;
}

namespace
{

void evaluateConstantArgument(ASTPtr & argument, const ContextPtr & context)
{
    /// A name (of a format, of a named collection, a keyword such as `NOSIGN`) means the same whenever it is read.
    if (argument->as<ASTLiteral>() || argument->as<ASTIdentifier>())
        return;

    /// The value is written with a cast where its literal alone would be read back with another type.
    argument = ConstantNode(evaluateConstantExpressionAsColumn(argument, context)).toAST();
}

/// The two sides of `key = value`.
ASTs * tryGetKeyAndValue(const ASTPtr & argument)
{
    auto * function = argument->as<ASTFunction>();
    if (function && function->name == "equals" && function->arguments && function->arguments->children.size() == 2)
        return &function->arguments->children;
    return nullptr;
}

}

void ITableFunction::evaluateConstantArgumentsWithNames(ASTs & arguments, const ContextPtr & context, const Strings & list_names)
{
    for (auto & argument : arguments)
    {
        if (argument->as<ASTSetQuery>())
            continue;

        if (auto * key_and_value = tryGetKeyAndValue(argument))
        {
            evaluateConstantArgument((*key_and_value)[0], context);
            evaluateConstantArgument((*key_and_value)[1], context);
            continue;
        }

        if (const auto * function = argument->as<ASTFunction>();
            function && function->arguments && std::ranges::find(list_names, function->name) != list_names.end())
        {
            /// Anything else than `key = value` in the list is left for the function to refuse.
            for (auto & element : function->arguments->children)
            {
                if (auto * key_and_value_in_list = tryGetKeyAndValue(element))
                {
                    evaluateConstantArgument((*key_and_value_in_list)[0], context);
                    evaluateConstantArgument((*key_and_value_in_list)[1], context);
                }
            }
            continue;
        }

        evaluateConstantArgument(argument, context);
    }
}

void ITableFunction::removeNamedArgument(ASTs & arguments, std::string_view name)
{
    std::erase_if(arguments, [&](const ASTPtr & argument)
    {
        const auto * key_and_value = tryGetKeyAndValue(argument);
        if (!key_and_value)
            return false;

        const auto & key = (*key_and_value)[0];
        if (const auto * literal = key->as<ASTLiteral>())
            return literal->value.getType() == Field::Types::String && literal->value.safeGet<String>() == name;

        const auto identifier = tryGetIdentifierName(key);
        return identifier && *identifier == name;
    });
}

bool ITableFunction::overridesNamedCollectionWithExpression(const ASTs & arguments)
{
    if (arguments.empty() || !arguments.front()->as<ASTIdentifier>())
        return false;

    return std::ranges::any_of(arguments, [](const ASTPtr & argument)
    {
        const auto * key_and_value = tryGetKeyAndValue(argument);
        return key_and_value && !(*key_and_value)[1]->as<ASTLiteral>() && !(*key_and_value)[1]->as<ASTIdentifier>();
    });
}

bool ITableFunction::areWrittenAsValues(const ASTs & arguments, std::optional<size_t> query_argument)
{
    auto is_value = [](const ASTPtr & ast) { return ast->as<ASTLiteral>() || ast->as<ASTIdentifier>(); };

    for (size_t i = 0; i < arguments.size(); ++i)
    {
        if (is_value(arguments[i]))
            continue;

        if (const auto * key_and_value = tryGetKeyAndValue(arguments[i]))
        {
            /// `1 = 1` is an expression, not a named argument.
            if (!(*key_and_value)[0]->as<ASTIdentifier>() || !is_value((*key_and_value)[1]))
                return false;
            continue;
        }

        const auto * function = arguments[i]->as<ASTFunction>();
        if (!function || function->name != "query" || query_argument != i
            || !function->arguments || !std::ranges::all_of(function->arguments->children, is_value))
            return false;
    }
    return true;
}

}

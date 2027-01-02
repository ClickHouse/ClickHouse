#include <Access/ContextAccess.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <TableFunctions/ITableFunction.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageTableFunction.h>
#include <Access/Common/AccessFlags.h>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Interpreters/Context.h>

#include <algorithm>


namespace ProfileEvents
{
    extern const Event TableFunctionExecute;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;;
}

namespace DB
{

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

    const char * engine = isClusterFunction() ? getNonClusteredStorageEngineName() : getStorageEngineName();
    if (engine && *engine)
        context->checkAccess(AccessType::TABLE_ENGINE, engine);
}

ColumnsDescription ITableFunction::getActualTableStructureWithAccess(ContextPtr context, bool is_insert_query) const
{
    /// Resolving table structure is always a read operation.
    checkSourceAccess(context, /*is_insert_query*/ false);
    checkEngineAccess(context);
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

    /// Deliberately not under `check_source_access`: no caller takes over the engine check.
    checkEngineAccess(context);

    if (check_create_temporary_table)
        checkCreateTemporaryTableAccess(context, is_insert_query);

    auto context_to_use = use_global_context ? context->getGlobalContext() : context;

    if (cached_columns.empty())
        return executeImpl(ast_function, context, table_name, std::move(cached_columns), is_insert_query);

    if (hasStaticStructure() && cached_columns == getActualTableStructure(context, is_insert_query))
        return executeImpl(ast_function, context_to_use, table_name, std::move(cached_columns), is_insert_query);

    auto this_table_function = shared_from_this();
    auto get_storage = [=]() -> StoragePtr
    {
        return this_table_function->executeImpl(ast_function, context_to_use, table_name, cached_columns, is_insert_query);
    };

    /// It will request actual table structure and create underlying storage lazily
    return std::make_shared<StorageTableFunctionProxy>(StorageID(getDatabaseName(), table_name), std::move(get_storage),
                                                       std::move(cached_columns), needStructureConversion());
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
        if ((decoded.getScheme() + decoded.getAuthority() + decoded.getRawQuery()).find_first_of("{}|") != String::npos)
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

    for (size_t i = arguments.size(); i-- > 0;)
    {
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

}

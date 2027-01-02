#include <Storages/ObjectStorage/Web/Configuration.h>

#include <Common/NamedCollections/NamedCollections.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/parseRemoteDescription.h>
#include <Core/Settings.h>
#include <IO/Archives/ArchiveUtils.h>
#include <IO/parseURI.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StorageURL.h>
#include <Storages/checkAndGetLiteralArgument.h>

#include <Poco/URI.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool engine_url_skip_empty_files;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsBool schema_inference_use_cache_for_url;
    extern const SettingsUInt64 glob_expansion_max_elements;
    extern const SettingsBool allow_archive_path_syntax;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

using URLFailoverOptions = std::vector<String>;
using URLShardsWithFailover = std::vector<URLFailoverOptions>;

URLShardsWithFailover parseURLShardsWithFailover(const String & uri, size_t max_addresses, const RemoteDescriptionCaller & caller)
{
    /// The limit is on the whole first argument: the failover options of all the comma-separated URLs
    /// are summed up, and the number reported when it is exceeded is the cardinality of the whole
    /// pattern, not of the URLs disclosed so far.
    auto url_shards = parseRemoteDescriptionWithFailover(uri, max_addresses, caller);

    URLShardsWithFailover result;
    result.reserve(url_shards.size());
    for (auto & url_shard : url_shards)
        result.push_back(std::move(url_shard.replicas));

    return result;
}

}

void WebStorageParsedArguments::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    url = collection.get<String>("url");
    format = collection.getOrDefault<String>("format", "auto");
    compression_method = collection.getOrDefault<String>("compression_method", collection.getOrDefault<String>("compression", "auto"));
    structure = collection.getOrDefault<String>("structure", "auto");

    headers_from_ast = getHeadersFromNamedCollection(collection);
    (void)context;
}

void WebStorageParsedArguments::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    /// Collect and strip the optional `headers(...)` argument first, then validate the number of
    /// positional arguments. Checking `args.size()` before this would count `headers(...)` as a
    /// positional argument and wrongly reject valid signatures such as
    /// `url('http://host/*.gz', 'TSV', 'x UInt64', 'gzip', headers('X'='Y'))`, which the plain
    /// `url` path accepts (see `StorageURL::getConfiguration`).
    StorageURL::Body body;
    size_t count = StorageURL::evalArgsAndCollectHeadersAndBody(args, headers_from_ast, body, context);

    /// `body(...)` is supported only by the `url` table function, not by the `web` object storage.
    /// `evalArgsAndCollectHeadersAndBody` extracts it into `body`, so reject it explicitly to avoid
    /// silently dropping the payload (mirroring the S3 / object-storage rejections).
    if (!body.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The 'body' argument is supported only by the 'url' table function, not by the 'web' object storage.");

    if (count == 0 || count > WebStorageParsedArguments::getMaxNumberOfArguments(with_structure))
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Storage URL requires 1 to {} arguments. All supported signatures:\n{}",
            WebStorageParsedArguments::getMaxNumberOfArguments(with_structure),
            WebStorageParsedArguments::getSignatures(with_structure));

    url = checkAndGetLiteralArgument<String>(args[0], "url");

    if (count > 1)
        format = checkAndGetLiteralArgument<String>(args[1], "format");

    if (with_structure)
    {
        if (count > 2)
            structure = checkAndGetLiteralArgument<String>(args[2], "structure");
        if (count > 3)
            compression_method = checkAndGetLiteralArgument<String>(args[3], "compression_method");
    }
    else if (count > 2)
    {
        compression_method = checkAndGetLiteralArgument<String>(args[2], "compression_method");
    }
}

StorageWebConfiguration::StorageWebConfiguration()
    : StorageWebConfiguration(tableFunctionURLCaller())
{
}

StorageWebConfiguration::StorageWebConfiguration(RemoteDescriptionCaller glob_caller_)
    : glob_caller(std::move(glob_caller_))
{
}

SecretArgumentsSpec StorageWebConfiguration::getSecretArgumentsSpec() const
{
    return urlSecretArguments(0);
}

StorageObjectStorageQuerySettings StorageWebConfiguration::getQuerySettings(const ContextPtr & context) const
{
    const auto & settings = context->getSettingsRef();
    return StorageObjectStorageQuerySettings{
        .truncate_on_insert = false,
        .create_new_file_on_insert = false,
        .schema_inference_use_cache = settings[Setting::schema_inference_use_cache_for_url],
        .schema_inference_mode = settings[Setting::schema_inference_mode],
        .skip_empty_files = settings[Setting::engine_url_skip_empty_files],
        .list_object_keys_size = settings[Setting::glob_expansion_max_elements],
        .throw_on_zero_files_match = false,
        .ignore_non_existent_file = false,
        .skip_hidden_files = false};
}

String StorageWebConfiguration::getHivePartitioningPath(const String & object_path) const
{
    /// An archive member's path is `<object path>::<path in archive>` (`ObjectInfoInArchive::getPath`), possibly after the host,
    /// which has `::` itself for an IPv6 address. The path in archive is the member's literal name: it stays as it is.
    size_t object_path_end = object_path.size();
    if (isArchive())
    {
        const String host_prefix = getNamespace() + "/";
        object_path_end = std::min(object_path.find("::", object_path.starts_with(host_prefix) ? host_prefix.size() : 0), object_path.size());
    }

    const std::string_view url_path = std::string_view(object_path).substr(0, object_path_end);
    String decoded;
    try
    {
        Poco::URI::decode(url_path.substr(0, url_path.find_first_of("?#")), decoded);
    }
    catch (const Poco::SyntaxException &)
    {
        /// An invalid escape in a listed link: Hive partition values are read from the path as it is.
        return object_path;
    }
    return decoded + object_path.substr(object_path_end);
}

std::string StorageWebConfiguration::getPathInArchive() const
{
    if (archive_pattern.has_value())
        return archive_pattern.value();

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Path {} is not an archive", getRawPath().path);
}

void StorageWebConfiguration::check(ContextPtr context)
{
    StorageObjectStorageConfiguration::check(context);
    for (const auto & url_shard : url_shards)
    {
        for (const auto & url_option : url_shard)
            context->getGlobalContext()->getRemoteHostFilter().checkURL(parseURI(url_option.base_url + url_option.query_fragment, false));
    }
    /// A stored definition still loads after `http_forbid_headers` bans one of its headers: its reads and writes are refused.
    if (!is_replayed_definition && !arguments_from_stored_definition)
        context->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(headers_from_ast);
}

void StorageWebConfiguration::checkHeaders(ContextPtr context, IObjectStorage &) const
{
    const auto & filter = context->getGlobalContext()->getHTTPHeaderFilter();
    filter.checkHeaders(headers_from_ast);

    /// The userinfo of a URL is sent as `Authorization`, and every request of a shard starts with its first failover option.
    for (const auto & url_shard : url_shards)
    {
        if (url_shard.empty())
            continue;
        const auto & first_option = url_shard.front();
        Poco::Net::HTTPBasicCredentials credentials;
        setCredentialsFromURL(credentials, parseURI(first_option.base_url + first_option.query_fragment, false), filter);
    }
}

ObjectStoragePtr StorageWebConfiguration::createObjectStorage(ContextPtr context, bool, StorageCredentialsProviderPtr) /// NOLINT
{
    assertInitialized();
    return std::make_shared<WebObjectStorage>(
        url_shards,
        context,
        headers_from_ast);
}

void StorageWebConfiguration::addStructureAndFormatToArgsIfNeeded(
    ASTs & args,
    const String & structure_,
    const String & format_,
    ContextPtr context,
    bool with_structure)
{
    if (auto collection = tryGetNamedCollectionWithOverrides(args, context, getSecretArgumentsSpec(), true, nullptr, nullptr, nullptr, is_replayed_definition))
    {
        if (collection->getOrDefault<String>("format", "auto") == "auto")
        {
            ASTs format_equal_func_args;
            format_equal_func_args.emplace_back(make_intrusive<ASTIdentifier>("format"));
            format_equal_func_args.emplace_back(make_intrusive<ASTLiteral>(format_));
            auto format_equal_func = makeASTOperator("equals", std::move(format_equal_func_args));
            args.push_back(format_equal_func);
        }
        if (with_structure && collection->getOrDefault<String>("structure", "auto") == "auto")
        {
            ASTs structure_equal_func_args;
            structure_equal_func_args.emplace_back(make_intrusive<ASTIdentifier>("structure"));
            structure_equal_func_args.emplace_back(make_intrusive<ASTLiteral>(structure_));
            auto structure_equal_func = makeASTOperator("equals", std::move(structure_equal_func_args));
            args.push_back(structure_equal_func);
        }
        return;
    }

    /// `headers(...)` is a URL-specific argument and is not a SQL function, so it must be preserved
    /// instead of being evaluated. Detach it before counting/rewriting positional arguments,
    /// otherwise it inflates the positional count and the branches below would mistake it for
    /// `format` / `structure`. It is always the last argument (see `makeWebObjectStorageEngineArgs`
    /// and `TableFunctionURL::parseArgumentsImpl`).
    ASTPtr headers_ast;
    if (!args.empty())
    {
        const auto * func = args.back()->as<ASTFunction>();
        if (func && func->name == "headers")
        {
            headers_ast = args.back();
            args.pop_back();
        }
    }

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    size_t count = args.size();
    ASTPtr format_literal = make_intrusive<ASTLiteral>(format_);
    ASTPtr structure_literal = make_intrusive<ASTLiteral>(structure_);

    if (count == 1)
    {
        args.push_back(format_literal);
        if (with_structure)
            args.push_back(structure_literal);
    }
    else if (count == 2)
    {
        if (checkAndGetLiteralArgument<String>(args[1], "format") == "auto")
            args.back() = format_literal;
        if (with_structure)
            args.push_back(structure_literal);
    }
    else if (count >= 3)
    {
        if (checkAndGetLiteralArgument<String>(args[1], "format") == "auto")
            args[1] = format_literal;
        if (with_structure && checkAndGetLiteralArgument<String>(args[2], "structure") == "auto")
            args[2] = structure_literal;
    }

    if (headers_ast)
        args.push_back(headers_ast);
}

void StorageWebConfiguration::initializeFromParsedArguments(WebStorageParsedArguments && parsed_arguments, ContextPtr context)
{
    StorageObjectStorageConfiguration::initializeFromParsedArguments(parsed_arguments);
    raw_url = parsed_arguments.url;
    headers_from_ast = std::move(parsed_arguments.headers_from_ast);

    setNamespaceFromURL(context);
    setPaths({path});
    setPathForRead(path);
}

void StorageWebConfiguration::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    WebStorageParsedArguments parsed_arguments;
    parsed_arguments.fromNamedCollection(collection, context);
    initializeFromParsedArguments(std::move(parsed_arguments), context);
}

void StorageWebConfiguration::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    WebStorageParsedArguments parsed_arguments;
    parsed_arguments.fromAST(args, context, with_structure);
    initializeFromParsedArguments(std::move(parsed_arguments), context);
}

void StorageWebConfiguration::fromDisk(const String & disk_name, ASTs & args, ContextPtr context, bool with_structure)
{
    WebStorageParsedArguments parsed_arguments;
    parsed_arguments.fromAST(args, context, with_structure);
    if (parsed_arguments.url.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "URL is required for disk {}", disk_name);
    initializeFromParsedArguments(std::move(parsed_arguments), context);
}

void StorageWebConfiguration::setNamespaceFromURL(ContextPtr context)
{
    const auto max_addresses = context->getSettingsRef()[Setting::glob_expansion_max_elements];
    String url = raw_url;
    archive_pattern.reset();
    if (context->getSettingsRef()[Setting::allow_archive_path_syntax])
        std::tie(url, archive_pattern) = getURIAndArchivePattern(raw_url);

    const auto scheme_pos = url.find("://");
    const auto authority_start = scheme_pos == String::npos ? 0 : scheme_pos + 3;
    const auto path_start = url.find('/', authority_start);
    const auto query_or_fragment_pos = url.find_first_of("?#", authority_start);
    const bool has_path = path_start != String::npos && (query_or_fragment_pos == String::npos || path_start < query_or_fragment_pos);
    const auto path_end = query_or_fragment_pos == String::npos ? url.size() : query_or_fragment_pos;

    const auto url_root_for_expansion = has_path ? url.substr(0, path_start + 1) : url.substr(0, path_end) + "/";
    const auto query_fragment_part = query_or_fragment_pos == String::npos ? String{} : url.substr(query_or_fragment_pos);
    const auto url_shards_with_failover = parseURLShardsWithFailover(
        url_root_for_expansion + query_fragment_part, max_addresses, glob_caller);

    path.path = has_path ? url.substr(path_start, path_end - path_start) : String{};
    while (path.path.starts_with('/'))
        path.path.erase(0, 1);

    /// Only the authority part of the URL is passed to `parseURLShardsWithFailover`, so a `|`
    /// failover template inside the path (e.g. `http://host/data/{bad|good}/**/part*.tsv`) would
    /// be left untouched and treated as a literal by the glob matcher, silently changing the
    /// `url` semantics. Reject it explicitly instead.
    if (path.path.contains('|'))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Failover patterns ('|') in the path are not supported when expanding `url` wildcards "
            "via HTTP index pages; use it only in the host part of the URL");

    url_shards.clear();
    url_shards.reserve(url_shards_with_failover.size());

    for (const auto & failover_url_options : url_shards_with_failover)
    {
        WebObjectStorage::URLOptions url_shard;
        url_shard.reserve(failover_url_options.size());

        for (const auto & url_option : failover_url_options)
        {
            auto uri = parseURI(url_option, false);

            if (url_shards.empty() && url_shard.empty())
            {
                namespace_prefix = uri.getHost();
                if (uri.getPort())
                    namespace_prefix += ":" + std::to_string(uri.getPort());
            }

            String query_fragment;
            if (!uri.getRawQuery().empty())
                query_fragment.append("?").append(uri.getRawQuery());
            if (!uri.getFragment().empty())
                query_fragment += "#" + uri.getFragment();

            url_shard.push_back({.base_url = uri.getScheme() + "://" + uri.getAuthority() + "/", .query_fragment = std::move(query_fragment)});
        }

        url_shards.push_back(std::move(url_shard));
    }
}

}

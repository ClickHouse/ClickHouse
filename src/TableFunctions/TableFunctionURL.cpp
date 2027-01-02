#include <TableFunctions/TableFunctionURL.h>

#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>

#include <TableFunctions/registerTableFunctions.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/Context.h>
#include <Common/parseRemoteDescription.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTExpressionList.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/Web/Configuration.h>
#include <Storages/StorageURLCluster.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/parseURI.h>
#include <Storages/HivePartitioningUtils.h>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsString cluster_for_parallel_replicas;
    extern const SettingsParallelReplicasMode parallel_replicas_mode;
    extern const SettingsString url_base;
    extern const SettingsUInt64 glob_expansion_max_elements;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
}

namespace
{
    /// The web object storage behind the index pages follows redirects without the per-hop check of `StorageURL`,
    /// so a filtered `READ ON URL` cannot bound them: the path needs the grant on the whole source.
    void checkWholeSourceAccessForURLWildcard(const ContextPtr & context)
    {
        context->checkAccess(AccessType::READ, toStringSource(AccessTypeObjects::Source::URL));
    }

    ASTs makeWebObjectStorageEngineArgs(
        const String & source,
        const String & format,
        const String & structure,
        const String & compression_method,
        const HTTPHeaderEntries & headers)
    {
        ASTs engine_args;
        engine_args.emplace_back(make_intrusive<ASTLiteral>(source));
        engine_args.emplace_back(make_intrusive<ASTLiteral>(format));

        if (structure != "auto" || compression_method != "auto")
            engine_args.emplace_back(make_intrusive<ASTLiteral>(structure));
        if (compression_method != "auto")
            engine_args.emplace_back(make_intrusive<ASTLiteral>(compression_method));

        if (!headers.empty())
        {
            ASTs header_equals;
            header_equals.reserve(headers.size());
            for (const auto & [header_name, header_value] : headers)
            {
                ASTs equals_args;
                equals_args.emplace_back(make_intrusive<ASTLiteral>(header_name));
                equals_args.emplace_back(make_intrusive<ASTLiteral>(String(header_value)));
                header_equals.emplace_back(makeASTOperator("equals", std::move(equals_args)));
            }

            auto headers_list = make_intrusive<ASTExpressionList>();
            headers_list->children = std::move(header_equals);

            auto headers_func = make_intrusive<ASTFunction>();
            headers_func->name = "headers";
            headers_func->arguments = headers_list;
            headers_func->children.push_back(headers_func->arguments);
            engine_args.emplace_back(std::move(headers_func));
        }

        return engine_args;
    }

    /// Listable path wildcards (`*` / `**`) are expanded by listing HTTP index pages through the `web`
    /// object storage, which issues plain `GET` requests and has no way to carry a request body. The AST
    /// rebuilt by `makeWebObjectStorageEngineArgs` above does not forward `body(...)`, so without this check
    /// the body would be silently dropped and the read would fall back to a `GET`. Reject it explicitly,
    /// consistently with the other surfaces that cannot send a body.
    void rejectBodyForListableWildcard(const IStorageURLBase::Body & body)
    {
        if (!body.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The 'body' argument is not supported for `url` with listable path wildcards "
                "(expanded from HTTP index pages): the wildcard expansion reads through the `web` "
                "object-storage path, which sends plain GET requests and cannot carry a request body.");
    }
}

VectorWithMemoryTracking<size_t> TableFunctionURL::skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr) const
{
    VectorWithMemoryTracking<size_t> result;
    appendNamedArgumentIndexes(query_node_table_function, result, {"headers", "body"});
    return result;
}

void TableFunctionURL::parseArguments(const ASTPtr & ast, ContextPtr context)
{
    if (!ast->children.empty())
        definition_arguments = ast->children.front()->children;

    /// Clone ast function, because we can modify it's arguments like removing headers.
    ITableFunctionFileLike::parseArguments(ast->clone(), context);
}

void TableFunctionURL::evaluateArgumentsOfTableDefinition(ASTFunction & ast_function, const ContextPtr & context) const
{
    /// `parseArguments` evaluates the arguments in a copy, so it leaves the expressions in the definition.
    /// `body(...)` is not a function to evaluate: it holds the payload or a query, which stay as written, and a table with
    /// a request body is refused later anyway.
    if (ast_function.arguments)
        evaluateConstantArgumentsWithNames(ast_function.arguments->children, context, {"headers", "body"});
}

void TableFunctionURL::setResolvedSubqueryOfWrapper(const String & function_name, const QueryTreeNodePtr & subquery)
{
    if (function_name == "body")
        resolved_body_query_tree = subquery;
}

ASTPtr TableFunctionURL::getTableEngineDefinition(bool columns_inferred_from_this_call) const
{
    /// For another backend the `URL` engine needs its own grant; a relative URL and a `*` path are another table there.
    /// The engine refuses a `Range` header. The function itself refuses to create a table with a `body(...)`.
    if (!columns_inferred_from_this_call || delegate || is_relative_url || !configuration.body.empty()
        || (configuration.http_method.empty() && urlPathHasListableGlobs(filename))
        || std::ranges::any_of(configuration.headers, [](const HTTPHeaderEntry & header) { return header.name == "Range"; }))
        return nullptr;

    ASTs arguments;
    for (const auto & argument : definition_arguments)
        arguments.push_back(argument->clone());

    /// url(url[, format[, structure[, compression_method]]][, headers(...)]): the engine has no `structure`.
    size_t positional = 0;
    for (auto it = arguments.begin(); it != arguments.end(); ++it)
    {
        const auto * function = (*it)->as<ASTFunction>();
        if (function && (function->name == "equals" || function->name == "headers"))
            continue;
        ++positional;
        if (positional == 3)
        {
            arguments.erase(it);
            break;
        }
    }
    removeNamedArgument(arguments, "structure");
    return makeTableEngineDefinition("URL", std::move(arguments));
}

void TableFunctionURL::parseArgumentsImpl(ASTs & args, const ContextPtr & context)
{
    if (auto named_collection = tryGetNamedCollectionWithOverrides(args, context, urlSecretArguments(0)))
    {
        StorageURL::processNamedCollectionResult(configuration, *named_collection);

        filename = configuration.url;
        structure = configuration.structure;
        is_structure_not_overridable = structure == "auto" && !named_collection->isOverridable("structure", /* default_value= */ true);
        compression_method = configuration.compression_method;

        format = configuration.format;

        StorageURL::evalArgsAndCollectHeadersAndBody(args, configuration.headers, configuration.body, context);

        /// Resolving the stored `url` against `url_base` replaces it, which could send the stored credentials to another host.
        if (StorageURL::resolveURLBase(filename, context->getSettingsRef()[Setting::url_base].value) != filename)
            checkNamedCollectionOverride(*named_collection, "url", context, urlSecretArguments(0));
    }
    else
    {
        size_t count = StorageURL::evalArgsAndCollectHeadersAndBody(args, configuration.headers, configuration.body, context);
        /// ITableFunctionFileLike cannot parse `headers(...)` or `body(...)`, so set them aside.
        const size_t extra = args.size() - count;
        chassert(extra <= 2);
        ASTs extras;
        extras.reserve(extra);
        for (size_t i = 0; i < extra; ++i)
        {
            extras.push_back(std::move(args.back()));
            args.pop_back();
        }

        ITableFunctionFileLike::parseArgumentsImpl(args, context);

        for (auto it = extras.rbegin(); it != extras.rend(); ++it)
            args.push_back(std::move(*it));
    }

    /// `url_base` is not persisted in `CREATE TABLE ... AS url(...)`, so a relative URL may resolve to a different
    /// backend on another replica or after a restart, see `hasUnreplicatedTableDataOnDisk`.
    is_relative_url = !StorageURL::isAbsoluteURL(filename);

    /// Resolve relative URLs against the url_base setting.
    const auto & url_base = context->getSettingsRef()[Setting::url_base].value;
    filename = StorageURL::resolveURLBase(filename, url_base);
    configuration.url = filename;

    /// Dispatch to another backend based on the URL scheme (file://, s3://, az://, hdfs://, sftp://, ...).
    /// http(s) and unrecognized schemes keep the plain StorageURL behavior below.
    if (const auto target = classifyURLScheme(filename); target != URLSchemeTarget::URL)
    {
        /// `urlCluster` reaches this code path too (it strips the cluster name and delegates to
        /// `TableFunctionURL::parseArgumentsImpl`). Scheme dispatch builds a non-clustered delegate,
        /// so the read would silently run on the initiator and ignore the requested cluster. Reject
        /// such calls until the clustered delegates (`s3Cluster`, `fileCluster`, ...) are wired up.
        if (isClusterFunction())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The urlCluster table function does not support the '{}' scheme (URL '{}'); "
                "use the {}Cluster table function for this backend instead",
                storageEngineNameForURLScheme(target), filename, tableFunctionNameForURLScheme(target));

        if (!configuration.headers.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The url table function does not support headers(...) when dispatching to the {} engine (URL '{}')",
                storageEngineNameForURLScheme(target), filename);

        /// The delegate argument list rebuilt in `buildDelegate` carries only the source, format,
        /// structure and compression method, and the delegate backends read without an HTTP request
        /// body anyway, so a `body(...)` argument would be silently dropped. Reject it explicitly,
        /// consistently with the `headers(...)` rejection above.
        if (!configuration.body.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The url table function does not support body(...) when dispatching to the {} engine (URL '{}')",
                storageEngineNameForURLScheme(target), filename);

        buildDelegate(target, context);
        return;
    }

    if (configuration.body.query)
    {
        configuration.body.query_tree = resolved_body_query_tree;

        /// A pattern such as `{1..3}` or a list such as `a,b` generates several URLs, each of them is sent its own
        /// request, and the subquery would be executed again for every one. Alternatives separated by `|`, such as
        /// `{1|2}`, are failover options of one request. Count the requests with the same expansion the read uses.
        bool generates_multiple_urls = false;
        if (urlWithGlobs(filename))
        {
            RemoteDescriptionGenerator generator(
                filename, 0, filename.size(), ',', context->getSettingsRef()[Setting::glob_expansion_max_elements], globCaller(), '|');
            auto total_count = generator.totalCount();
            generates_multiple_urls = !total_count || *total_count > 1;
        }
        if (generates_multiple_urls)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The url table function does not support a subquery in the 'body' argument for a URL with a pattern "
                "generating multiple URLs, because the subquery would be executed for every URL. "
                "Use a constant string in 'body' instead");

        configuration.body.addContentTypeHeaderIfNeeded(configuration.headers, context);
    }

    /// Re-derive format from the resolved URL if still auto, because the original
    /// filename may have been a relative reference (e.g. "?x=1") with no extension.
    /// `resolveURLBase` tolerates malformed inputs via string manipulation, so the resolved URL
    /// may contain characters that `Poco::URI` rejects. Fall back to "auto" instead of throwing.
    if (format == "auto")
    {
        try
        {
            format = FormatFactory::instance().tryGetFormatFromFileName(Poco::URI(filename).getPath()).value_or("auto");
        }
        catch (const Poco::Exception &) // NOLINT(bugprone-empty-catch)
        {
        }
    }
}

void TableFunctionURL::buildDelegate(URLSchemeTarget target, const ContextPtr & context)
{
    delegate_engine_name = storageEngineNameForURLScheme(target);

    auto args_list = make_intrusive<ASTExpressionList>();

    if (target == URLSchemeTarget::Azure)
    {
        auto parts = parseAzureURL(filename);
        args_list->children.push_back(make_intrusive<ASTLiteral>(parts.account_url));
        args_list->children.push_back(make_intrusive<ASTLiteral>(parts.container));
        args_list->children.push_back(make_intrusive<ASTLiteral>(parts.blob_path));

        /// `azureBlobStorage` positional order after the source triple is (format, compression, structure).
        const bool need_structure = structure != "auto";
        const bool need_compression = compression_method != "auto";
        const bool need_format = format != "auto" || need_compression || need_structure;
        if (need_format)
            args_list->children.push_back(make_intrusive<ASTLiteral>(format));
        if (need_compression || need_structure)
            args_list->children.push_back(make_intrusive<ASTLiteral>(need_compression ? compression_method : String("auto")));
        if (need_structure)
            args_list->children.push_back(make_intrusive<ASTLiteral>(structure));
    }
    else
    {
        const String source = (target == URLSchemeTarget::File) ? getLocalPathFromFileURL(filename) : filename;
        args_list->children.push_back(make_intrusive<ASTLiteral>(source));

        /// `file`, `s3`, `hdfs` and `sftp` share the (source, format, structure, compression) positional order.
        const bool need_compression = compression_method != "auto";
        const bool need_structure = structure != "auto" || need_compression;
        const bool need_format = format != "auto" || need_structure;
        if (need_format)
            args_list->children.push_back(make_intrusive<ASTLiteral>(format));
        if (need_structure)
            args_list->children.push_back(make_intrusive<ASTLiteral>(structure));
        if (need_compression)
            args_list->children.push_back(make_intrusive<ASTLiteral>(compression_method));
    }

    auto delegate_ast = make_intrusive<ASTFunction>();
    delegate_ast->name = tableFunctionNameForURLScheme(target);
    delegate_ast->arguments = args_list;
    delegate_ast->children.push_back(args_list);

    /// The arguments of the delegate come from the same definition. A stored one must load as with the delegate itself:
    /// e.g. an S3 URL with user information from an older version is ignored, not rejected.
    delegate = TableFunctionFactory::instance().get(delegate_ast, context, arguments_from_stored_definition, creates_table);

    /// Use the delegate's own access URI for source-access filtering instead of approximating it
    /// from `filename`. This keeps filtered source grants consistent with calling the delegate
    /// directly: e.g. `azureBlobStorage` filters on the URL of the blob (not the `az://...` URL as typed),
    /// `file` reports an empty URI, while `s3`/`hdfs` report the full URL as before.
    delegate_function_uri = delegate->getFunctionURI();

    if (!structure_hint.empty())
        delegate->setStructureHint(structure_hint);
}

StoragePtr TableFunctionURL::executeImpl(
    const ASTPtr & ast_function, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const
{
    /// The outer `execute` has already run the `CREATE TEMPORARY TABLE` privilege check when it
    /// applies (it does not when a database engine resolves its table through this function), so
    /// the delegate must not repeat it. The same holds for the source access check: this function
    /// reports the delegate's engine name and access URI, so the outer check (or the caller that
    /// explicitly disabled it and took over) has already covered exactly the delegate's source.
    if (delegate)
    {
        /// The query text still names `url`, while the delegate is a different backend. If the delegate
        /// created its `*Cluster` storage for `parallel_replicas_for_cluster_engines`, the forwarded query
        /// would be rewritten from the surface AST name into `urlCluster(...)` - a function that rejects
        /// every non-HTTP scheme - and with the argument grammar of the delegate rather than of `url`.
        /// Scheme dispatch is therefore resolved on this node: the delegate builds its plain storage.
        ContextMutablePtr delegate_context = Context::createCopy(context);
        delegate_context->setSetting("parallel_replicas_for_cluster_engines", false);

        /// The delegate creates the storage, so it needs the `PARTITION BY` expression to write partitions.
        delegate->setPartitionBy(partition_by);
        delegate->setReplaysNewDefinition(replays_new_definition);
        return delegate->execute(
            ast_function,
            delegate_context,
            table_name,
            std::move(cached_columns),
            /*use_global_context=*/false,
            is_insert_query,
            /*check_create_temporary_table=*/false,
            /*check_source_access=*/false);
    }

    /// Stored columns accompany a table definition rather than an ad-hoc query, so creation and
    /// replay must resolve to the same storage.
    const bool keep_creation_storage_choice = is_insert_query || !cached_columns.empty();

    return ITableFunctionFileLike::executeImpl(
        ast_function, context, table_name, std::move(cached_columns), keep_creation_storage_choice);
}

bool TableFunctionURL::needStructureHint() const
{
    return delegate ? delegate->needStructureHint() : ITableFunctionFileLike::needStructureHint();
}

void TableFunctionURL::setStructureHint(const ColumnsDescription & structure_hint_)
{
    ITableFunctionFileLike::setStructureHint(structure_hint_);
    if (delegate)
        delegate->setStructureHint(structure_hint_);
}

bool TableFunctionURL::supportsReadingSubsetOfColumns(const ContextPtr & context)
{
    return delegate ? delegate->supportsReadingSubsetOfColumns(context) : ITableFunctionFileLike::supportsReadingSubsetOfColumns(context);
}

NameSet TableFunctionURL::getVirtualsToCheckBeforeUsingStructureHint() const
{
    return delegate ? delegate->getVirtualsToCheckBeforeUsingStructureHint() : ITableFunctionFileLike::getVirtualsToCheckBeforeUsingStructureHint();
}

bool TableFunctionURL::hasStaticStructure() const
{
    /// ITableFunctionFileLike::hasStaticStructure() is private; replicate its logic for the URL path.
    return delegate ? delegate->hasStaticStructure() : (structure != "auto");
}

bool TableFunctionURL::hasUnreplicatedTableDataOnDisk() const
{
    /// A relative URL is rejected conservatively: the backend it dispatches to depends on the `url_base` setting
    /// of the replica executing the query, which can differ across replicas of a `Replicated` database.
    if (is_relative_url)
        return true;
    return delegate ? delegate->hasUnreplicatedTableDataOnDisk() : ITableFunctionFileLike::hasUnreplicatedTableDataOnDisk();
}

bool TableFunctionURL::callerGrantAppliesOnWorkers(const ContextPtr & context, const String & cluster_name)
{
    return context->getAccess()->isGranted(AccessType::READ, toStringSource(AccessTypeObjects::Source::URL))
        || !context->getCluster(cluster_name)->getSecret().empty();
}

void TableFunctionURL::checkCallerGrantAppliesOnWorkers(const ContextPtr & context, const String & cluster_name)
{
    if (!callerGrantAppliesOnWorkers(context, cluster_name))
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Not enough privileges. To execute this query, it's necessary to have the grant READ ON URL without a filter: "
            "the cluster workers follow redirects as the cluster user");
}

StoragePtr TableFunctionURL::getStorage(
    const String & source, const String & format_, const ColumnsDescription & columns, ContextPtr context,
    const std::string & table_name, const String & compression_method_, bool is_insert_query, const ColumnsDescription & cached_columns) const
{
    /// The `body(...)` argument only makes sense for reading, where it forms the HTTP request body.
    /// For `INSERT INTO FUNCTION url(...)` the inserted rows themselves are sent as the request body
    /// (see `IStorageURLBase::write`), so a user-provided `body` would be silently ignored. Reject it
    /// explicitly instead of dropping it.
    if (is_insert_query && !configuration.body.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The 'body' argument is not supported for INSERT INTO FUNCTION url(...): "
            "the inserted data is sent as the request body.");

    const auto & settings = context->getSettingsRef();
    const auto is_secondary_query = context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY;
    const auto parallel_replicas_cluster_name = settings[Setting::cluster_for_parallel_replicas].toString();

    /// Listable `*` / `**` path wildcards are expanded by listing HTTP index pages through
    /// `StorageObjectStorage` (the branch below). `StorageURLCluster` still uses
    /// `DisclosedGlobIterator` / `parseRemoteDescription` and cannot list index pages, so it must not
    /// take over such queries via the parallel-replicas path — that would silently fall back to the
    /// old literal/template expansion and read different (or no) files than the non-cluster path.
    const bool use_web_wildcard = !is_insert_query && configuration.http_method.empty() && urlPathHasListableGlobs(source);

    /// A subquery `body(...)` is executed at request time, so on a clustered read every replica
    /// would re-execute the subquery locally and could send a different payload (and receive a
    /// response of a different schema) than the one the initiator inferred from. Parallel replicas
    /// is an opportunistic optimization, so fall back to a plain single-server read instead of
    /// failing; a constant string body is identical everywhere and stays eligible.
    const bool has_subquery_body = configuration.body.query != nullptr;

    const bool can_use_parallel_replicas = context->canReplaceClusterEngineWithClusterVariant()
        && !is_secondary_query
        && !is_insert_query
        && !use_web_wildcard
        && !has_subquery_body
        && callerGrantAppliesOnWorkers(context, parallel_replicas_cluster_name);

    if (can_use_parallel_replicas && !context->isSQLSecurityOverriddenBody())
    {
        return std::make_shared<StorageURLCluster>(
            context,
            parallel_replicas_cluster_name,
            source,
            format_,
            compression_method_,
            StorageID(getDatabaseName(), table_name),
            is_structure_not_overridable ? ColumnsDescription{} : columns,
            ConstraintsDescription{},
            configuration);
    }

    if (use_web_wildcard)
    {
        rejectBodyForListableWildcard(configuration.body);
        checkURLWildcardFromIndexPagesAllowed(context);
        checkWholeSourceAccessForURLWildcard(context);
        auto object_storage_configuration = std::make_shared<StorageWebConfiguration>();

        auto engine_args = makeWebObjectStorageEngineArgs(source, format_, structure, compression_method_, configuration.headers);
        StorageObjectStorageConfiguration::initialize(*object_storage_configuration, engine_args, context, /* with_table_structure */ true);

        ObjectStoragePtr object_storage = object_storage_configuration->createObjectStorage(context, /* is_readonly */ true, /* credentials_provider */ nullptr);

        return std::make_shared<StorageObjectStorage>(
            object_storage_configuration,
            object_storage,
            context,
            StorageID(getDatabaseName(), table_name),
            columns,
            ConstraintsDescription{},
            String{},
            std::nullopt,
            LoadingStrictnessLevel::CREATE,
            /* catalog */ nullptr,
            /* if_not_exists */ false,
            /* is_datalake_query */ false,
            /* distributed_processing */ false,
            /* partition_by */ nullptr,
            /* order_by */ nullptr,
            /* is_table_function */ true,
            /* lazy_init */ false);
    }

    /// Note: distributed_processing is always false for the plain url() table function.
    /// Cluster table functions (urlCluster) handle distributed processing in their own getStorage() method.
    return std::make_shared<StorageURL>(
        source,
        StorageID(getDatabaseName(), table_name),
        format_,
        std::nullopt /*format settings*/,
        columns,
        ConstraintsDescription{},
        String{},
        context,
        compression_method_,
        configuration.headers,
        configuration.body,
        configuration.http_method,
        nullptr,
        /*distributed_processing=*/ false,
        globCaller(),
        /*is_replayed_definition=*/ arguments_from_stored_definition,
        /*check_redirect_access=*/ !isTableDefinition(cached_columns),
        mayKeepFormatUnresolved(cached_columns, columns));
}

ColumnsDescription TableFunctionURL::getActualTableStructure(ContextPtr context, bool is_insert_query) const
{
    if (delegate)
        return delegate->getActualTableStructure(context, is_insert_query);

    if (structure == "auto")
    {
        /// An insert-style structure resolution (`INSERT INTO FUNCTION url(...)`,
        /// `CREATE TABLE ... AS url(...)`) must not send the body-carrying schema-inference
        /// request: the insert-style execution itself rejects `body(...)` later (see `getStorage`),
        /// so the endpoint would receive the payload from a query that is doomed to fail.
        /// Fail before any request is made instead.
        if (is_insert_query && !configuration.body.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Schema inference is not supported for the url table function with the 'body' argument when "
                "the structure is resolved for an insert-style query (e.g. INSERT INTO FUNCTION url(...) or "
                "CREATE TABLE ... AS url(...)): it would send the body-carrying HTTP request even though such "
                "a query rejects the 'body' argument. Specify the 'structure' argument explicitly instead.");

        ColumnsDescription columns;
        String sample_path = filename;

        if (configuration.http_method.empty() && urlPathHasListableGlobs(filename))
        {
            rejectBodyForListableWildcard(configuration.body);
            checkURLWildcardFromIndexPagesAllowed(context);
            checkWholeSourceAccessForURLWildcard(context);

            auto object_storage_configuration = std::make_shared<StorageWebConfiguration>();
            auto engine_args = makeWebObjectStorageEngineArgs(filename, format, structure, compression_method, configuration.headers);
            StorageObjectStorageConfiguration::initialize(*object_storage_configuration, engine_args, context, /* with_table_structure */ true);
            object_storage_configuration->check(context);

            auto object_storage = object_storage_configuration->createObjectStorage(context, /* is_readonly */ true, /* credentials_provider */ nullptr);
            if (format == "auto")
            {
                auto schema_and_format = StorageObjectStorage::resolveSchemaAndFormatFromData(
                    object_storage, object_storage_configuration, std::nullopt, sample_path, context);
                columns = std::move(schema_and_format.first);
            }
            else
            {
                columns = StorageObjectStorage::resolveSchemaFromData(
                    object_storage, object_storage_configuration, std::nullopt, sample_path, context);
            }
        }
        else if (format == "auto")
        {
            columns = StorageURL::getTableStructureAndFormatFromData(
                filename,
                chooseCompressionMethod(parseURI(filename).getPath(), compression_method),
                configuration.headers,
                configuration.body,
                std::nullopt,
                context,
                globCaller(),
                /*check_redirect_access=*/ true).first;
        }
        else
        {
            columns = StorageURL::getTableStructureFromData(format,
                filename,
                chooseCompressionMethod(parseURI(filename).getPath(), compression_method),
                configuration.headers,
                configuration.body,
                std::nullopt,
                context,
                globCaller(),
                /*check_redirect_access=*/ true);
        }

        HivePartitioningUtils::setupHivePartitioningForFileURLLikeStorage(
            columns,
            sample_path,
            /* inferred_schema */ true,
            /* format_settings */ std::nullopt,
            context);

        return columns;
    }

    return parseColumnsListFromString(structure, context);
}

std::optional<String> TableFunctionURL::tryGetFormatFromFirstArgument()
{
    /// The URL may arrive already resolved against a base URL (e.g. from a `URL` database), and
    /// `resolveURLBase` tolerates inputs that `Poco::URI` rejects — e.g. `file://report:2026.csv`,
    /// whose authority parses as a host with an invalid port. Failing to detect the format from
    /// the file name is not an error.
    try
    {
        return FormatFactory::instance().tryGetFormatFromFileName(Poco::URI(filename).getPath());
    }
    catch (const Poco::Exception &)
    {
        return std::nullopt;
    }
}

void registerTableFunctionURL(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionURL>({.description = R"DOCS_MD(
`url` function creates a table from the `URL` with given `format` and `structure`.

`url` function may be used in `SELECT` and `INSERT` queries on data in [URL](/reference/engines/table-engines/special/url) tables.

## Syntax {#syntax}

```sql
url(URL [,format] [,structure] [,compression_method] [,headers] [,body])
```

## Parameters {#parameters}

| Parameter   | Description                                                                                                                                            |
|-------------|--------------------------------------------------------------------------------------------------------------------------------------------------------|
| `URL`       | A single-quoted URL whose scheme selects the backend. An `http`/`https` (or unrecognized) URL is a server address accepting `GET` or `POST` requests (for `SELECT` or `INSERT` queries correspondingly); a recognized non-HTTP scheme (`file://`, `s3://`, `az://`, `hdfs://`, `sftp://`, …) is delegated to the matching table function — see [Dispatching by URL scheme](#scheme-dispatch). Type: [String](/reference/data-types/string). |
| `format`    | [Format](/reference/formats/index) of the data. Type: [String](/reference/data-types/string).                                                  |
| `structure` | Table structure in `'UserID UInt64, Name String'` format. Determines column names and types. Type: [String](/reference/data-types/string).     |
| `compression_method` | Optional. Compression method of the data, e.g. `gzip`, `zstd`, `xz`. By default (`auto`), it is detected from the file extension. Type: [String](/reference/data-types/string). |
| `headers`   | Headers in `'headers('key1'='value1', 'key2'='value2')'` format. You can set headers for HTTP call.                                                  |
| `body`      | Request body in `body(content)` form. `content` is either a constant string or a `SELECT` query with an optional `FORMAT` clause, whose output rows are streamed into the request body in that format (`JSONLines` by default). Specifying a body promotes the request from `GET` to `POST`. |

## Returned value {#returned-value}

A table with the specified format and structure and with data from the defined `URL`.

## Examples {#examples}

Getting the first 3 lines of a table that contains columns of `String` and [UInt32](/reference/data-types/int-uint) type from HTTP-server which answers in [CSV](/reference/formats/CSV/CSV) format.

```sql
SELECT * FROM url('http://127.0.0.1:12345/', CSV, 'column1 String, column2 UInt32', headers('Accept'='text/csv; charset=utf-8')) LIMIT 3;
```

Inserting data from a `URL` into a table:

```sql
CREATE TABLE test_table (column1 String, column2 UInt32) ENGINE=Memory;
INSERT INTO FUNCTION url('http://127.0.0.1:8123/?query=INSERT+INTO+test_table+FORMAT+CSV', 'CSV', 'column1 String, column2 UInt32') VALUES ('http interface', 42);
SELECT * FROM test_table;
```

## Sending an HTTP request body {#sending-a-body}

When the remote endpoint expects a `POST` payload, pass the body via the `body(...)` argument. The body can be a constant string or the result of a `SELECT` subquery. Specifying a body promotes the request from `GET` to `POST`; the body is streamed to the server as the subquery produces rows, so no intermediate buffering is required.

Constant string body:

```sql
SELECT * FROM url(
    'https://api.example.com/echo',
    JSONEachRow,
    headers('Content-Type'='application/json'),
    body('{"user":"alice"}')
);
```

Query body (the default output format is `JSONLines`):

```sql
SELECT * FROM url(
    'https://api.example.com/lookup',
    JSONEachRow,
    body(SELECT id, name FROM local_table WHERE active)
);
```

Query body with an output format specified in the `FORMAT` clause:

```sql
SELECT * FROM url(
    'https://api.example.com/lookup',
    JSONEachRow,
    body(SELECT id, name FROM local_table WHERE active FORMAT CSVWithNames)
);
```

The query can also be written in parentheses, as a usual subquery, with or without the `FORMAT` clause: `body((SELECT id, name FROM local_table WHERE active FORMAT CSVWithNames))`. The `SETTINGS` clause of the query can be written before or after `FORMAT`, as in a top-level query. `INTO OUTFILE` is not supported.

For a query body, the `Content-Type` header is set to the content type of the output format (for example, `application/x-ndjson; charset=UTF-8` for `JSONLines`, or `text/csv; charset=UTF-8; header=present` for `CSVWithNames`), unless the `Content-Type` header is specified in `headers(...)`. A constant string body has no format, so no `Content-Type` header is added for it.

<Note>
When the `structure` argument is omitted, `url` first sends a request to infer the response schema and then sends a second request to read the data. This double request is the same behavior as for plain `GET` reads with automatic structure, but with a body it means the `POST` (and any subquery used to build the body) is sent twice. Specifying an explicit `structure` avoids the extra schema-inference request:

```sql
SELECT * FROM url(
    'https://api.example.com/lookup',
    JSONEachRow,
    'id UInt64, name String',
    body(SELECT id, name FROM local_table WHERE active)
);
```

Even with an explicit `structure`, the request is not guaranteed to be delivered exactly once: the HTTP layer re-sends the same method and body when following redirects, and retries the request (re-running the subquery that builds the body) on retriable network failures. Endpoints that receive a body should be prepared to handle repeated delivery, for example by being idempotent.
</Note>

The body is resolved in the scope of the enclosing query, so it can use `WITH` aliases and common table expressions. It cannot reference columns of the enclosing query:

```sql
WITH '{"user":"alice"}' AS payload
SELECT * FROM url('https://api.example.com/echo', JSONEachRow, body(payload));
```

`MATERIALIZED` common table expressions cannot be used in a query body.

A URL with a pattern that generates multiple URLs, such as `{1..3}` or `{a,b}`, or a list of URLs separated by `,` (when the URL also contains `|`), sends a separate request to each of the URLs. A constant string body is sent with every request, while a query body is rejected for such URLs, because the query would be executed for every URL. Alternatives separated by `|` are failover options of a single request: when the request falls over to the next alternative, the body is sent again, and the query is executed again, as for a retry.

A query body is not supported for clustered reads: [`urlCluster`](/reference/functions/table-functions/urlCluster) rejects it, and `url` does not use parallel replicas when the body is a query. Every participating server would re-execute the query locally, so the request body could differ between the servers. A constant string body is identical everywhere and works with both.

## Dispatching by URL scheme {#scheme-dispatch}

The `url` function acts as a unified wrapper on top of the other file- and object-storage table functions: it dispatches to the right backend based on the URL scheme. This lets you read from any supported location with a single uniform syntax.

| Scheme                                              | Dispatches to                                              |
|-----------------------------------------------------|------------------------------------------------------------|
| `http`, `https` (and any unrecognized scheme)       | the `URL` engine itself (HTTP `GET`/`POST`)                |
| `file`                                              | the [`file`](/reference/functions/table-functions/file) function                             |
| `s3`, `gs`, `gcs`, `oss`                            | the [`s3`](/reference/functions/table-functions/s3) function                                 |
| `az`, `azure`, `abfss`, `abfs`                      | the [`azureBlobStorage`](/reference/functions/table-functions/azureBlobStorage) function     |
| `hdfs`                                              | the [`hdfs`](/reference/functions/table-functions/hdfs) function                             |
| `sftp`                                              | the [`sftp`](/reference/functions/table-functions/sftp) function                             |

Only the S3 schemes that the S3 URI mapper resolves to a concrete endpoint without extra configuration (`s3`, plus `gs`/`gcs`/`oss`) are dispatched. Other S3-compatible vendor schemes (`cos`, `obs`, `eos`, …) are region-specific and have no default endpoint mapping, so a `cos://…` URL is treated as an unrecognized scheme and reported as an error; use the [`s3`](/reference/functions/table-functions/s3) function directly (with `url_scheme_mappers` configured) for those backends.

For `file://`, a relative path (`file://data.csv`) is resolved inside the [user_files](/reference/settings/server-settings/settings/user#user_files_path) directory, and an absolute path (`file:///home/user/data.csv`) must point inside it as usual.

The `format`, `structure` and `compression_method` arguments and the [url_base](#resolving-relative-urls) setting work the same regardless of the dispatch target.

```sql
SELECT * FROM url('file://data.csv', CSV, 'a UInt32, b String');
SELECT * FROM url('s3://clickhouse-public-datasets/hits_compatible/hits.csv');
```

Scheme dispatch is not yet wired through [`urlCluster`](/reference/functions/table-functions/urlCluster): a non-`http(s)` scheme passed to `urlCluster` is rejected with an error. Use the corresponding cluster function (`s3Cluster`, `azureBlobStorageCluster`, `hdfsCluster`, …) for those backends instead.

For the same reason, a dispatched `url` call is read on the node that received the query: the [parallel_replicas_for_cluster_engines](/reference/settings/session-settings/parallel-replicas#parallel_replicas_for_cluster_engines) fan-out is not applied to it. Use the corresponding cluster function directly when you want the read distributed across replicas.

## Globs in URL {#globs-in-url}

Patterns in `{ }` are used to generate a set of shards or to specify failover addresses. Supported pattern types and examples see in the description of the [remote](/reference/functions/table-functions/remote#globs-in-addresses) function.
Character `|` inside patterns is used to specify failover addresses. They are iterated in the same order as listed in the pattern. The number of generated addresses is limited by [glob_expansion_max_elements](/reference/settings/session-settings/other#glob_expansion_max_elements) setting.
For path glob syntax in the URL path (such as `*`, `{a,b}`, `{N..M}`, and `**`), see [Globs in path](/reference/functions/table-functions/file#globs-in-path). Note that `?` starts the query string in a URL and cannot be used as a wildcard in the path component.

The addresses are generated one by one as the query reads them, so `glob_expansion_max_elements` limits how many of them a single query may read rather than how large the pattern is. A query that stops early can use a pattern that describes many more addresses than the limit:

```sql
-- Reads a single address, even though the pattern describes 100020001 of them.
SELECT * FROM url('https://example.com/data-{0..10000}-{0..10000}.tsv', TSV, 'x UInt64') LIMIT 1 SETTINGS max_threads = 1;

-- Reading all of them is still rejected.
SELECT count() FROM url('https://example.com/data-{0..10000}-{0..10000}.tsv', TSV, 'x UInt64');
```

The example above pins the query to a single stream. A query reading in parallel starts several sources up front, and each of them takes an address from the generator before the `LIMIT` cancels the reading, so a few addresses can be read instead of one; the number of them is bounded by the number of streams, not by the size of the pattern.

A `_path` or `_file` predicate is applied to each address as it is generated, so the addresses it rejects are generated and counted against the limit as well; only the reading of the matching ones is skipped.

### Generating addresses with braces {#patterns-generate-addresses}

If the URL path contains no `*`, `url` expands brace patterns such as `{1..10}` directly into addresses without reading a directory listing. Every address the query reads has to be generated and requested, and their number is limited by [glob_expansion_max_elements](/reference/settings/session-settings/other#glob_expansion_max_elements). Addresses that turn out not to exist are skipped while reading, as long as [http_skip_not_found_url_for_globs](/reference/settings/session-settings/http#http_skip_not_found_url_for_globs) is enabled.

Object storage table functions such as [s3](/reference/functions/table-functions/s3) work the other way round: the pattern is compiled into a regular expression and matched against the listing of the bucket, so a pattern that describes an enormous key space costs nothing extra. The same pattern is therefore read in full by `s3` and rejected by `url`:

```sql
-- Matched against the bucket listing, so only the objects that exist are read.
SELECT count() FROM s3('https://clickhouse-public-datasets.s3.amazonaws.com/wikistat/original/pageviews-20200101-{0..10000}{0..10000}00.gz', LineAsString);

-- The same pattern would have to generate 100020001 addresses for `url`, and is rejected.
SELECT count() FROM url('https://clickhouse-public-datasets.s3.amazonaws.com/wikistat/original/pageviews-20200101-{0..10000}{0..10000}00.gz', LineAsString);
-- Code: 36. DB::Exception: Table function 'url': first argument generates too many result addresses: 100020001,
-- while at most 1000 are allowed (see the 'glob_expansion_max_elements' setting). ...
```

Use `s3` (or another object storage table function) when the pattern is meant to be matched against a listing, and raise `glob_expansion_max_elements` only when every generated address really has to be requested.

## Wildcards with HTTP index pages {#wildcards-with-http-index-pages}

By default, the `url` table function and the `URL` table engine expand `*` and `**` in URL paths by extracting links from HTTP index pages (HTML or plain text). The server must expose directory listings. For example, `/data/**/part*.tsv` matches files in `/data/` and its subdirectories.

Set [allow_url_wildcard_from_index_pages](/reference/settings/session-settings/allow#allow_url_wildcard_from_index_pages) to `0` to disable this feature.

Notes:
- Relative URLs are resolved against the index page URL.
- `URL` templates are expanded before fetching index pages, including comma and numeric range shard expansion and `|` failover options outside the path component.
- `|` failover patterns inside the path component are not supported for HTTP index-page expansion.
- Wildcard matching is applied to the URL path component.
- If a listed URL already contains a query string or fragment, it takes precedence over the ones from the source URL. Otherwise, the query string and fragment from the source URL are used.
- An empty listing is allowed; HTTP errors (e.g. 404) for index pages raise exceptions.
- The maximum index page size is limited by [max_http_index_page_size](/reference/settings/server-settings/settings/max#max_http_index_page_size).
- The maximum number of directories read during recursive expansion is limited by [url_wildcard_max_directories_to_read](/reference/settings/session-settings/url#url_wildcard_max_directories_to_read).

Example:

```sql
SELECT count()
FROM url('https://ftp.gnu.org/gnu/wget/wget-1.21*.tar.gz', 'RawBLOB')
SETTINGS max_threads = 1;
```

## Virtual Columns {#virtual-columns}

- `_path` — Path to the `URL`. Type: `LowCardinality(String)`.
- `_file` — Resource name of the `URL`. Type: `LowCardinality(String)`.
- `_size` — Size of the resource in bytes. Type: `Nullable(UInt64)`. If the size is unknown, the value is `NULL`.
- `_time` — Last modified time of the file. Type: `Nullable(DateTime)`. If the time is unknown, the value is `NULL`.
- `_headers` - HTTP response headers. Type: `Map(LowCardinality(String), LowCardinality(String))`.

## use_hive_partitioning setting {#hive-style-partitioning}

When setting `use_hive_partitioning` is set to 1, ClickHouse will detect Hive-style partitioning in the path (`/name=value/`) and will allow to use partition columns as virtual columns in the query. These virtual columns will have the same names as in the partitioned path.

**Example**

Use virtual column, created with Hive-style partitioning

```sql
SELECT * FROM url('http://data/path/date=*/country=*/code=*/*.parquet') WHERE date > '2020-01-01' AND country = 'Netherlands' AND code = 42;
```

## Resolving relative URLs {#resolving-relative-urls}

The [url_base](/reference/settings/session-settings/url#url_base) setting allows passing a relative URL to the `url` function. When `url_base` is set and the function argument is a relative reference, it is resolved against the base URL per [RFC 3986](https://datatracker.ietf.org/doc/html/rfc3986).

The resolution rules are:

- **Path-relative** (e.g. `data.csv`): merged with the base URL path — everything after the last `/` of the base path is replaced. The trailing slash matters: `https://example.com/dir/` + `data.csv` gives `https://example.com/dir/data.csv`, but `https://example.com/dir` + `data.csv` gives `https://example.com/data.csv`. Dot segments (`./` and `../`) are normalized.
- **Host-relative** (e.g. `/test/data.csv`): resolved using the scheme and host of the base URL.
- **Scheme-relative** (e.g. `//other.com/test/data.csv`): resolved using the scheme of the base URL.
- **Query-only** (e.g. `?x=1`): appended to the full base path, replacing any existing query or fragment.
- **Fragment-only** (e.g. `#frag`): appended to the base URL, preserving the query, replacing any existing fragment.
- **Empty**: returns the base URL without fragment.
- **Absolute URL**: passed through unchanged; `url_base` is ignored. A URL is considered absolute only when it starts with `scheme://`: a name whose first path segment contains a colon (e.g. `report:2026.csv`), which RFC 3986 would parse as an absolute URI with the scheme `report`, is resolved as a path-relative reference instead, because such a name is not a usable URL.
- **Scheme-only base** (e.g. `file://`): a path-relative URL is appended to the base directly: `file://` + `data.csv` = `file://data.csv`, which for the `file://` scheme means a path relative to the [user_files](/reference/settings/server-settings/settings/user#user_files_path) directory (the current directory for clickhouse-local). Dot segments are kept as-is in this case.

**Example**

```sql
SET url_base = 'https://raw.githubusercontent.com/ClickHouse/ClickHouse/master/';
SELECT * FROM url('tests/queries/0_stateless/data_csv/data.csv', CSV) LIMIT 3;
```

## Storage Settings {#storage-settings}

- [engine_url_skip_empty_files](/reference/settings/session-settings/other#engine_url_skip_empty_files) - allows to skip empty files while reading. Disabled by default.
- [enable_url_encoding](/reference/settings/session-settings/enable#enable_url_encoding) - allows to enable/disable decoding/encoding path in uri. Enabled by default.
- [url_base](/reference/settings/session-settings/url#url_base) - base URL for resolving relative URLs passed to the `url` function.

## Permissions {#permissions}

`url` function requires `CREATE TEMPORARY TABLE` permission. As such - it'll not work for users with [readonly](/concepts/features/configuration/settings/permissions-for-queries#readonly) = 1 setting. At least readonly = 2 is required.

## Related {#related}

- [Virtual columns](/reference/engines/table-engines/index#table_engines-virtual_columns)
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, urlSecretArguments(0), {.named_collection_argument = 0});
}
}

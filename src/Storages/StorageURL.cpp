#include <Storages/StorageURL.h>
#include <Storages/ObjectStorage/S3/S3SecretArguments.h>
#include <Common/HiddenSecret.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/createUniqueAliasesIfNecessary.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageFile.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Columns/ColumnConst.h>
#include <Storages/PartitionedSink.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/HivePartitioningUtils.h>
#include <Storages/ObjectStorage/Web/Configuration.h>
#include <Storages/prepareReadingFromFormat.h>

#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterpreterSelectWithUnionQuery.h>
#include <Access/Common/AccessType.h>
#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>

#include <IO/ConnectionTimeouts.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/WriteBufferFromHTTP.h>
#include <IO/NullWriteBuffer.h>

#include <Formats/FormatFactory.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Formats/ReadSchemaUtils.h>
#include <Formats/FormatParserSharedResources.h>
#include <Processors/Formats/Framing/EventStreamInputFormat.h>
#include <Processors/Formats/Framing/EventStreamPayloadReadBuffer.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>
#include <Processors/Transforms/ExtractColumnsTransform.h>
#include <Processors/Sources/ConstChunkGenerator.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>

#include <Interpreters/ExpressionActions.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Interpreters/ClusterFunctionReadTask.h>
#include <Interpreters/ProcessList.h>

#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/HTTPHeaderFilter.h>
#include <IO/BufferWithOwnMemory.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/parseRemoteDescription.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/thread_local_rng.h>
#include <Common/logger_useful.h>
#include <Common/maskURIPassword.h>
#include <Common/quoteString.h>

#include <base/EnumReflection.h>

#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionURL.h>

#include <Formats/SchemaInferenceUtils.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/HTTPHeaderEntries.h>
#include <IO/parseURI.h>

#include <algorithm>
#include <mutex>
#include <optional>
#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Timestamp.h>

namespace ProfileEvents
{
    extern const Event EngineFileLikeReadFiles;
}

namespace DB
{
namespace FailPoints
{
    extern const char url_glob_defer_path_filter[];
    extern const char storage_url_pause_before_empty_file_probe[];
    extern const char storage_url_pause_between_metadata_probes[];
    extern const char storage_url_pause_before_read_buffer_creation[];
    extern const char storage_url_pause_before_input_format_initialization[];
    extern const char storage_url_pause_after_pull[];
    extern const char storage_url_pause_before_handling_interrupted_read_error[];
    extern const char storage_url_pause_before_handling_option_error[];
}

namespace Setting
{
    extern const SettingsBool allow_url_wildcard_from_index_pages;
    extern const SettingsBool use_query_condition_cache_for_top_k;
    extern const SettingsBool enable_url_encoding;
    extern const SettingsBool engine_url_skip_empty_files;
    extern const SettingsFramingInputFormat framing_input_format;
    extern const SettingsUInt64 glob_expansion_max_elements;
    extern const SettingsUInt64 input_format_max_block_wait_ms;
    extern const SettingsMaxThreads max_generic_compression_threads;
    extern const SettingsUInt64 max_http_get_redirects;
    extern const SettingsMaxThreads max_parsing_threads;
    extern const SettingsNonZeroUInt64 max_read_buffer_size;
    extern const SettingsBool optimize_count_from_files;
    extern const SettingsBool schema_inference_cache_require_modification_time_for_url;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsBool schema_inference_use_cache_for_url;
    extern const SettingsBool parallelize_output_from_storages;
    extern const SettingsUInt64 output_format_compression_level;
    extern const SettingsUInt64 output_format_compression_zstd_window_log;
    extern const SettingsSnappyMode snappy_mode;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsBool use_cache_for_count_from_files;
    extern const SettingsInt64 zstd_window_log_max;
    extern const SettingsBool use_hive_partitioning;
    extern const SettingsUInt64 max_streams_for_files_processing_in_cluster_functions;
    extern const SettingsBool allow_experimental_analyzer;
    extern const SettingsString url_base;
    extern const SettingsDouble limit;
    extern const SettingsDouble offset;
    extern const SettingsUInt64 max_result_rows;
    extern const SettingsUInt64 max_result_bytes;
    extern const SettingsBool extremes;
    extern const SettingsString implicit_table_at_top_level;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int NETWORK_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_EXTRACT_TABLE_STRUCTURE;
    extern const int FORMAT_IS_NOT_SUITABLE_FOR_OUTPUT;
    extern const int CANNOT_DETECT_FORMAT;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

static constexpr auto bad_arguments_error_message = "Storage URL requires 1-4 arguments: "
                                                    "url, name of used format (taken from file extension by default), "
                                                    "optional compression method, optional headers (specified as `headers('name'='value', 'name2'='value2')`)";

[[clang::no_destroy]] static const std::unordered_set<std::string_view> required_configuration_keys = {
    "url",
};

[[clang::no_destroy]] static const std::unordered_set<std::string_view> optional_configuration_keys = {
    "format",
    "compression",
    "compression_method",
    "structure",
    "filename",
    "method",
    "http_method",
    "description",
    "headers.header.name",
    "headers.header.value",
};

namespace
{
    /// The request body of `url` may contain secrets (e.g. a token in the payload). The masking of secret arguments
    /// applies to the formatted `url` call, but errors that happen while the expression or the query in `body` is
    /// analyzed, planned, serialized or executed print it on their own (e.g. the scope of an unknown identifier, a value
    /// that cannot be converted, a type that the output format does not support, or the host of a nested `url` that
    /// cannot be resolved), and the message reaches the client, `system.query_log.exception` and the server log.
    /// Replace the message of such errors with a generic one, keeping the error code. Must be called in a `catch` block.
    Exception makeHiddenBodyError(std::string_view action)
    {
        return Exception(getCurrentExceptionCode(),
            "Cannot {} the `body` argument of table function `url`. The error message is hidden, because the argument "
            "may contain secrets. Run the expression separately to see the error",
            action);
    }

    template <typename F>
    decltype(auto) hideSecretsInBodyErrors(std::string_view action, F && f)
    {
        try
        {
            return std::forward<F>(f)();
        }
        catch (...)
        {
            throw makeHiddenBodyError(action);
        }
    }

    /// Forwards the serialized body to the request and remembers an error of writing to it. Such an error (e.g. a
    /// network error) does not include the body, and its type decides whether the request is retried, so it is passed
    /// as is, unlike the errors of the body query itself, which may come from its own sources (e.g. a nested `url`).
    class BodyRequestWriteBuffer : public BufferWithOwnMemory<WriteBuffer>
    {
    public:
        explicit BodyRequestWriteBuffer(WriteBuffer & out_) : out(out_) {}

        std::exception_ptr getWriteException() const { return write_exception; }

    private:
        void nextImpl() override
        {
            if (!offset())
                return;

            try
            {
                out.write(working_buffer.begin(), offset());
                out.next();
            }
            catch (...)
            {
                write_exception = std::current_exception();
                throw;
            }
        }

        WriteBuffer & out;
        std::exception_ptr write_exception;
    };

    ContextMutablePtr getBodyFormatContext(const IStorageURLBase::Body & body, const ContextPtr & context)
    {
        /// Use the query's effective settings for both the serializer and Content-Type. A resolved
        /// UNION can print nested AST nodes that no longer expose its settings as a top-level clause.
        /// For an original AST, building the tree applies settings without resolving or executing it.
        auto query_tree = body.query_tree ? body.query_tree : buildQueryTree(body.query, context);
        ContextMutablePtr body_context;
        if (const auto * query_node = query_tree->as<QueryNode>())
            body_context = Context::createCopy(query_node->getContext());
        else
            body_context = Context::createCopy(query_tree->as<UnionNode &>().getContext());

        /// The resolved body tree keeps the context of the analysis that produced it. In a materialized view, the
        /// storage of the table function (and with it the body tree) is cached and reused for every inserted block,
        /// so that context holds the view source of the first block. Bind the body to the view source of the
        /// current read instead, so that each block's request body is computed from that block.
        body_context->clearViewSource();
        if (auto view_source = context->getViewSource())
            body_context->addViewSource(view_source);
        return body_context;
    }

    /// The query and union nodes of a resolved body tree keep the contexts of the analysis that produced them, and
    /// the planner plans each node (and reads the table functions in it, such as a nested `url` with its own body) with
    /// the context of that node. In a materialized view, the body tree is cached with the storage, so these contexts
    /// hold the view source of the first inserted block. Give every node that holds a view source a copy of its context
    /// bound to `view_source`. The contexts are replaced rather than modified, because a cloned tree shares them with
    /// the cached one. Everything else in them, such as the user of an inlined `SQL SECURITY DEFINER` view, is kept.
    void rebindViewSourceInQueryTree(const QueryTreeNodePtr & root, const StoragePtr & view_source)
    {
        std::vector<IQueryTreeNode *> nodes_to_process{root.get()};
        while (!nodes_to_process.empty())
        {
            auto * node = nodes_to_process.back();
            nodes_to_process.pop_back();

            ContextMutablePtr * node_context = nullptr;
            if (auto * query_node = node->as<QueryNode>())
                node_context = &query_node->getMutableContext();
            else if (auto * union_node = node->as<UnionNode>())
                node_context = &union_node->getMutableContext();

            if (node_context && *node_context)
            {
                auto old_view_source = (*node_context)->getViewSource();
                if (old_view_source && old_view_source != view_source)
                {
                    auto rebound_context = Context::createCopy(*node_context);
                    rebound_context->clearViewSource();
                    rebound_context->addViewSource(view_source);
                    *node_context = std::move(rebound_context);
                }
            }

            for (const auto & child : node->getChildren())
                if (child)
                    nodes_to_process.push_back(child.get());
        }
    }

    /// Interpret the `body(...)` subquery. Executes it as a subquery (as `interpretSubquery` does),
    /// in a context sanitized the same way `interpretSubquery` and `getSubqueryContext` do it:
    /// the settings that apply to the top-level query only (`max_result_rows`, `max_result_bytes`,
    /// `extremes`, `implicit_table_at_top_level`) are cleared, so that the request body cannot be
    /// truncated, gain an `extremes` trailer, or have a FROM-less body query rewritten against the
    /// implicit table. The old planner still receives this context directly, and the analyzer treats
    /// the unwrapped body `SELECT` as top-level when building the query tree, so both branches need
    /// the sanitized context rather than only the `.subquery()` option.
    /// The session `limit`/`offset` are cleared for the same reason, and additionally because with
    /// top-level semantics the payload would depend on which send interprets the query: the old
    /// planner folds these settings into the stored AST in place (so the schema-inference request,
    /// the actual read, and any retries each mutate the AST again and the body drifts), and the
    /// analyzer folds them into the query tree only when they are still set in the interpreting
    /// context (so schema inference would truncate the body while the read would not).
    /// When the analyzer has resolved the body in the scope of the enclosing query, the resolved query tree is planned
    /// directly: the AST printed from it has positional arguments already substituted (so they would be resolved again)
    /// and lost the context of inlined `SQL SECURITY DEFINER` views.
    QueryPipelineBuilder buildBodyQueryPipelineImpl(const IStorageURLBase::Body & body, const ContextPtr & context)
    {
        auto body_context = Context::createCopy(context);
        Settings body_settings = context->getSettingsCopy();
        body_settings[Setting::limit] = 0.0;
        body_settings[Setting::offset] = 0.0;
        body_settings[Setting::max_result_rows] = 0;
        body_settings[Setting::max_result_bytes] = 0;
        body_settings[Setting::extremes] = false;
        body_settings[Setting::implicit_table_at_top_level] = "";
        body_context->setSettings(body_settings);
        auto subquery_options = SelectQueryOptions{}.subquery();
        /// Interpreters and the planner rewrite the query they are given in place, and the stored body is shared
        /// between all the requests a single read sends (schema inference, the read itself, retries, redirects).
        /// Interpret a private copy.
        if (body.query_tree)
        {
            auto query_tree = body.query_tree->clone();
            /// Rebind the node contexts first: the substitution below only replaces the source table in this tree,
            /// while a nested `url` inside it reads (and computes its own body) with the context of its query node.
            if (auto view_source = body_context->getViewSource())
                rebindViewSourceInQueryTree(query_tree, view_source);
            /// The analysis pass of the enclosing query gives unique aliases to its table expressions, but query tree
            /// visitors skip unresolved table function arguments, so the subquery inside the `body(...)` wrapper is left
            /// without them. The planner needs them: the branches of a `UNION` share the column identifiers, and two
            /// unaliased subqueries producing a column with the same name would clash. Do it here, as the analysis pass would.
            createUniqueAliasesIfNecessary(query_tree, body_context);
            QueryTreePassManager pass_manager(body_context);
            addQueryTreePasses(pass_manager);
            /// Only name resolution has run on this subtree. Complete the remaining semantic and
            /// optimization passes without resolving positions or inlined view contexts again.
            pass_manager.runFrom(query_tree, 1);
            /// In a materialized view triggered by an insert, the body must read the inserted block instead of the
            /// source table, as other subqueries of the view do. The enclosing query substitutes the view source
            /// only outside table function arguments, so it has not reached the body. The substitution skips the
            /// inner queries of views, so their security contexts are preserved.
            if (auto view_source = body_context->getViewSource(); view_source && !body_context->isViewInnerQuery())
                replaceStorageInQueryTree(query_tree, body_context, view_source);
            return InterpreterSelectQueryAnalyzer(query_tree, body_context, subquery_options).buildQueryPipeline();
        }

        ASTPtr query = body.query->clone();
        if (context->getSettingsRef()[Setting::allow_experimental_analyzer])
        {
            /// The analyzer accepts the `ASTSubquery` wrapper directly (it unwraps it internally).
            /// Pass the view source of a materialized view, so that the body reads the inserted block (see above).
            if (auto view_source = body_context->getViewSource(); view_source && !body_context->isViewInnerQuery())
                return InterpreterSelectQueryAnalyzer(query, body_context, subquery_options, view_source).buildQueryPipeline();
            return InterpreterSelectQueryAnalyzer(query, body_context, subquery_options).buildQueryPipeline();
        }

        /// The old planner's `InterpreterSelectWithUnionQuery` expects an `ASTSelectWithUnionQuery`,
        /// not the `ASTSubquery` wrapper that is stored for the body. Unwrap it here.
        if (const auto * subquery = query->as<ASTSubquery>())
            query = subquery->children.at(0);
        return InterpreterSelectWithUnionQuery(query, body_context, subquery_options).buildQueryPipeline();
    }

    QueryPipelineBuilder buildBodyQueryPipeline(const IStorageURLBase::Body & body, const ContextPtr & context)
    {
        return hideSecretsInBodyErrors("analyze", [&] { return buildBodyQueryPipelineImpl(body, context); });
    }

    /// Holds the pipeline built for the output-format preflight, so that the first request the read
    /// sends can reuse it instead of planning the body query a second time. The callback is shared
    /// by every `StorageURLSource` of a read, and sources of a glob URL run in parallel, so the
    /// hand-over has to be atomic: exactly one invocation takes the pipeline, all the others build
    /// their own.
    struct PreflightedBodyPipeline
    {
        std::mutex mutex;
        std::optional<QueryPipelineBuilder> pipeline TSA_GUARDED_BY(mutex);

        explicit PreflightedBodyPipeline(QueryPipelineBuilder pipeline_) : pipeline(std::move(pipeline_)) {}

        std::optional<QueryPipelineBuilder> take()
        {
            std::lock_guard lock(mutex);
            auto taken = std::move(pipeline);
            pipeline.reset();
            return taken;
        }

        Block getHeader()
        {
            std::lock_guard lock(mutex);
            return pipeline->getHeader();
        }
    };
}

void IStorageURLBase::Body::addContentTypeHeaderIfNeeded(HTTPHeaderEntries & request_headers, const ContextPtr & context) const
{
    /// A constant string has no format, so its content type is unknown.
    if (!query)
        return;

    for (const auto & header : request_headers)
        if (boost::iequals(header.name, "Content-Type"))
            return;

    request_headers.emplace_back(
        "Content-Type", FormatFactory::instance().getContentType(getFormatName(), getFormatSettings(getBodyFormatContext(*this, context))));
}

std::function<void(WriteBuffer &)> IStorageURLBase::Body::makeCallback(const ContextPtr & context) const
{
    if (empty())
        return nullptr;

    if (!query)
    {
        return [s = *literal](WriteBuffer & out)
        {
            out.write(s.data(), s.size());
        };
    }

    const String body_format = getFormatName();
    auto body_context = getBodyFormatContext(*this, context);

    /// Preflight the output-format construction before returning the callback. The callback itself
    /// runs only after `ReadWriteBufferFromHTTP` has already sent the request to the remote server,
    /// and some formats pass the name-level checks done while parsing `body(...)` but throw in their
    /// constructor (for example, `AvroConfluent` without `output_format_avro_confluent_subject`).
    /// The preflight needs the real body header, because other formats reject an empty one (for
    /// example, `Npy` requires exactly one column). Plan the body subquery once here and hand the
    /// prepared pipeline over to the callback, so that planning a subquery reading from a table
    /// function contacts its source no more often than evaluating the body alone would.
    /// Redirects and retries invoke the callback again, and a read of a glob URL shares the callback
    /// between sources that may run in parallel; a pipeline can be executed only once, so exactly one
    /// invocation takes the prepared one and every other invocation builds its own.
    auto prepared_pipeline = std::make_shared<PreflightedBodyPipeline>(buildBodyQueryPipeline(*this, body_context));
    hideSecretsInBodyErrors("serialize", [&]
    {
        NullWriteBuffer null_buf;
        auto preflight_format = body_context->getOutputFormat(body_format, null_buf, materializeBlock(prepared_pipeline->getHeader()));
    });

    return [body_copy = *this, body_format, body_context, prepared_pipeline](WriteBuffer & out)
    {
        auto prepared = prepared_pipeline->take();
        QueryPipelineBuilder builder = prepared.has_value() ? std::move(*prepared) : buildBodyQueryPipeline(body_copy, body_context);

        /// The caller finalizes `out` after the callback returns.
        BodyRequestWriteBuffer body_out(out);
        try
        {
            auto out_format = body_context->getOutputFormat(body_format, body_out, materializeBlock(builder.getHeader()));
            out_format->setAutoFlush();

            auto pipeline = QueryPipelineBuilder::getPipeline(std::move(builder));
            pipeline.complete(std::move(out_format));
            /// The callback runs synchronously in a thread of the enclosing query that already holds a CPU slot
            /// and keeps it while waiting for the body to be written. Acquiring another slot here could deadlock
            /// under a CPU workload limit (the body subquery may itself read from `url` and need one more slot),
            /// so execute the body in the calling thread, reusing its allocation.
            pipeline.setNumThreads(1);
            pipeline.setConcurrencyControl(false);
            CompletedPipelineExecutor executor(pipeline);
            executor.execute();
            body_out.finalize();
        }
        catch (...)
        {
            body_out.cancel();
            if (auto write_exception = body_out.getWriteException())
                std::rethrow_exception(write_exception);
            throw makeHiddenBodyError("execute");
        }
    };
}

namespace
{
    /// `READ ON URL` is checked for the requested URL, and a redirect must not lead outside of the grant. The target
    /// is checked as the request sends it, so an escaped or dot segment that the server may resolve is refused.
    ReadWriteBufferFromHTTP::RedirectCallback makeRedirectAccessCheck(const ContextPtr & context)
    {
        return [context](const Poco::URI &, const Poco::URI & redirect_uri)
        {
            ITableFunction::checkSourceAccessForURI(context, AccessType::READ, AccessTypeObjects::Source::URL, redirect_uri.toString());
        };
    }

    bool hasUnfilteredURLReadAccess(const ContextPtr & context)
    {
        return context->getAccess()->isGranted(AccessType::READ, toStringSource(AccessTypeObjects::Source::URL));
    }

    void checkURLReadAccessForOptions(const ContextPtr & context, const Strings & options)
    {
        for (const auto & option : options)
        {
            CurrentThread::checkIfNotCancelled();
            ITableFunction::checkSourceAccessForURI(context, AccessType::READ, AccessTypeObjects::Source::URL, option);
        }
    }
}


bool urlWithGlobs(const String & uri)
{
    return (uri.contains('{') && uri.contains('}')) || uri.contains('|');
}

void checkReadAccessForURLGlob(const String & uri, const ContextPtr & context, const RemoteDescriptionCaller & caller)
{
    if (!urlWithGlobs(uri) || hasUnfilteredURLReadAccess(context))
        return;

    /// Check the options before a reader can stop at the first file or the initiator can hand out a task.
    /// The reader never opens a shard whose replicas would exceed the remaining address budget. Leave
    /// reporting that limit to the reader so that a query can still stop at an earlier shard.
    const size_t max_addresses = context->getSettingsRef()[Setting::glob_expansion_max_elements];
    RemoteDescriptionGenerator shards(uri, 0, uri.size(), ',', max_addresses, caller, '|');
    size_t remaining = max_addresses;
    String shard;
    for (size_t i = 0; i < max_addresses && remaining && shards.next(shard); ++i)
    {
        const auto count = countReplicasOfShard(shard, uri, remaining, caller);
        if (!count)
            break;

        checkURLReadAccessForOptions(context, parseReplicasOfShard(shard, uri, max_addresses, caller));
        remaining -= *count;
    }
}

bool urlPathHasListableGlobs(std::string_view uri)
{
    const size_t scheme_pos = uri.find("://");
    const size_t authority_start = (scheme_pos == std::string_view::npos) ? 0 : scheme_pos + 3;
    const size_t path_start = uri.find('/', authority_start);
    if (path_start == std::string_view::npos)
        return false;

    const size_t path_end = uri.find_first_of("?#", path_start);
    const auto path = uri.substr(path_start, path_end == std::string_view::npos ? std::string_view::npos : path_end - path_start);
    return path.contains('*');
}

void checkURLWildcardFromIndexPagesAllowed(const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::allow_url_wildcard_from_index_pages])
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Wildcard expansion from HTTP index pages is disabled. "
            "Set `allow_url_wildcard_from_index_pages = 1` to enable it");
}

String getSampleURI(String uri, ContextPtr context, const RemoteDescriptionCaller & caller)
{
    if (urlWithGlobs(uri))
    {
        /// Only the first address is needed, to read the hive partitioning and the virtual columns off
        /// its path, so the rest of the pattern is never generated and never counted against the limit.
        RemoteDescriptionGenerator generator(
            uri, 0, uri.size(), ',', context->getSettingsRef()[Setting::glob_expansion_max_elements], caller, '|');
        String first_uri;
        if (generator.next(first_uri))
            return first_uri;
    }
    return uri;
}

static ConnectionTimeouts getHTTPTimeouts(ContextPtr context)
{
    return ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings());
}

IStorageURLBase::IStorageURLBase(
    const String & uri_,
    const ContextPtr & context_,
    const StorageID & table_id_,
    const String & format_name_,
    const std::optional<FormatSettings> & format_settings_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    const String & compression_method_,
    HTTPHeaderEntries headers_,
    Body body_,
    const String & http_method_,
    ASTPtr partition_by_,
    bool distributed_processing_,
    const RemoteDescriptionCaller & glob_caller_,
    bool check_redirect_access_,
    bool may_keep_format_unresolved_)
    : IStorage(table_id_)
    , uri(uri_)
    , compression_method(chooseCompressionMethod(parseURI(uri_).getPath(), compression_method_))
    , format_name(format_name_)
    , format_settings(format_settings_)
    , headers(std::move(headers_))
    , body(std::move(body_))
    , http_method(http_method_)
    , partition_by(partition_by_)
    , distributed_processing(distributed_processing_)
    , check_redirect_access(check_redirect_access_)
    , glob_caller(glob_caller_)
{
    if (format_name != "auto")
        FormatFactory::instance().checkFormatName(format_name);

    StorageInMemoryMetadata storage_metadata;

    if (columns_.empty())
    {
        ColumnsDescription columns;
        if (format_name == "auto")
            std::tie(columns, format_name)
                = getTableStructureAndFormatFromData(uri, compression_method, headers, body, format_settings, context_, glob_caller, check_redirect_access);
        else
            columns = getTableStructureFromData(format_name, uri, compression_method, headers, body, format_settings, context_, glob_caller, check_redirect_access);

        storage_metadata.setColumns(columns);
    }
    else
    {
        if (format_name == "auto")
        {
            try
            {
                format_name = getTableStructureAndFormatFromData(
                    uri, compression_method, headers, body, format_settings, context_, glob_caller, check_redirect_access,
                    /*structure_is_required=*/false).second;
            }
            catch (...)
            {
                /// Reads and writes detect it again (`checkFormatResolved`). See `StorageObjectStorageConfiguration::may_keep_format_unresolved`.
                if (!may_keep_format_unresolved_)
                    throw;
                tryLogCurrentException(
                    getLogger("StorageURL"),
                    fmt::format("Cannot detect the format of table {}, it stays unresolved", table_id_.getNameForLogs()),
                    LogsLevel::warning);
            }
        }

        /// We don't allow special columns in URL storage.
        if (!columns_.hasOnlyOrdinary())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table engine URL doesn't support special columns like MATERIALIZED, ALIAS or EPHEMERAL");
        storage_metadata.setColumns(columns_);
    }

    const bool is_event_stream = isEventStreamExpected(format_settings, context_);

    if (format_name != "auto" && !is_event_stream)
        supports_prewhere = FormatFactory::instance().checkIfFormatSupportsPrewhere(format_name, context_, format_settings);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);

    auto & storage_columns = storage_metadata.columns;

    const auto sample_path = getSampleURI(uri, context_, glob_caller);
    std::tie(hive_partition_columns_to_read_from_file_path, file_columns) = HivePartitioningUtils::setupHivePartitioningForFileURLLikeStorage(
        storage_columns,
        sample_path,
        columns_.empty(),
        format_settings,
        context_);

    auto virtual_columns_desc = VirtualColumnUtils::getVirtualsForFileLikeStorage(
        storage_metadata.columns,
        context_,
        format_settings,
        PartitionStrategyFactory::StrategyType::NONE,
        sample_path);

    if (!storage_metadata.getColumns().has("_headers"))
    {
        virtual_columns_desc.addEphemeral(
            "_headers",
            make_intrusive<DataTypeMap>(
                make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()),
                make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>())),
            "",
            VirtualsMaterializationPlace::Reader);
    }

    if (is_event_stream)
        event_stream_columns = VirtualColumnUtils::addEventStreamVirtuals(virtual_columns_desc, storage_metadata.columns);

    storage_metadata.setVirtuals(virtual_columns_desc);
    setInMemoryMetadata(storage_metadata);
}

bool isEventStreamExpected(const std::optional<FormatSettings> & format_settings, const ContextPtr & context)
{
    const FramingInputFormat framing
        = format_settings ? format_settings->framing_input_format : context->getSettingsRef()[Setting::framing_input_format];
    return framing == FramingInputFormat::EventStream;
}


namespace
{
    HTTPHeaderEntries getHeaders(const HTTPHeaderEntries & headers_, const ContextPtr & context)
    {
        HTTPHeaderEntries headers(headers_.begin(), headers_.end());

        // Propagate OpenTelemetry trace context, if any, downstream.
        const auto & current_trace_context = OpenTelemetry::CurrentContext();
        if (current_trace_context.isTraceEnabled())
        {
            /// The user headers are checked per request in `getFirstAvailableURIAndReadBuffer`; `tracestate` comes from the client as is.
            HTTPHeaderEntries trace_headers{{"traceparent", current_trace_context.composeTraceparentHeader()}};
            if (!current_trace_context.tracestate.empty())
                trace_headers.emplace_back("tracestate", current_trace_context.tracestate);
            context->getHTTPHeaderFilter().checkHeaders(trace_headers);
            headers.insert(headers.end(), trace_headers.begin(), trace_headers.end());
        }

        return headers;
    }

    UInt128 hashRequestHeaders(const HTTPHeaderEntries & headers)
    {
        SipHash hash;
        hash.update(headers.size());
        for (const auto & [header_name, header_value] : headers)
        {
            hash.update(header_name.size());
            hash.update(header_name);
            hash.update(header_value.size());
            hash.update(header_value);
        }
        return hash.get128();
    }

    bool areBlocksEndedByTime(const std::optional<FormatSettings> & format_settings, const ContextPtr & context)
    {
        const UInt64 max_block_wait_ms
            = format_settings ? format_settings->max_block_wait_ms : context->getSettingsRef()[Setting::input_format_max_block_wait_ms];
        return max_block_wait_ms > 0;
    }

    bool shouldReadAsArrives(const std::optional<FormatSettings> & format_settings, const ContextPtr & context)
    {
        return areBlocksEndedByTime(format_settings, context) || isEventStreamExpected(format_settings, context);
    }

    /// Every event has a first row, so a row that looks like a header would be lost.
    void disableHeaderDetection(FormatSettings & settings)
    {
        settings.csv.try_detect_header = false;
        settings.tsv.try_detect_header = false;
        settings.custom.try_detect_header = false;
    }

    /// `description` is the pattern `uri` was generated from: when the failover options of `uri` alone
    /// exceed the limit, the message reports the addresses of the whole pattern.
    StorageURLSource::FailoverOptions
    getFailoverOptions(const String & uri, const String & description, size_t max_addresses, const RemoteDescriptionCaller & caller)
    {
        return parseReplicasOfShard(uri, description, max_addresses, caller);
    }
}

/// How many addresses are generated at a time. A pattern that fits into one batch behaves exactly as
/// it did when the whole direct product was materialized up front - in particular `size` is exact -
/// and the default `glob_expansion_max_elements` is this same value, so only a raised limit is ever
/// served in more than one batch.
static constexpr size_t URL_GLOB_BATCH_SIZE = 1000;

class StorageURLSource::DisclosedGlobIterator::Impl
{
public:
    Impl(const String & uri_, bool split_uris, size_t max_addresses, const ActionsDAG::Node * predicate, const NamesAndTypesList & virtual_columns, const NamesAndTypesList & hive_columns, const ContextPtr & context, const RemoteDescriptionCaller & caller_, const std::optional<FormatSettings> & format_settings_)
        : description(uri_)
        , caller(caller_)
        , max_addresses_upper_bound(max_addresses)
        , filter_virtual_columns(virtual_columns)
        , filter_hive_columns(hive_columns)
        , filter_format_settings(format_settings_)
        , filter_context(context)
    {
        /// A URI without globs is taken as is: it can hold commas of its own, and splitting it on them
        /// would break it. It still goes through this iterator, for the `_path` / `_file` filter.
        if (split_uris)
            generator.emplace(uri_, 0, uri_.size(), ',', max_addresses, caller_, '|');
        else
            single_uri = uri_;

        filter_dag = VirtualColumnUtils::createPathAndFileFilterDAG(predicate, virtual_columns, context, hive_columns);
        has_filter = filter_dag.has_value();

        std::lock_guard lock(mutex);
        fillBatch();

        /// When the whole pattern fitted into the first batch its addresses are all known, so the
        /// caller gets the exact number that survived the filter, as it did before.
        exact_size = exhausted ? std::optional<size_t>(batch.size()) : std::nullopt;
    }

    String next()
    {
        std::lock_guard lock(mutex);

        while (true)
        {
            while (batch_index == batch.size())
            {
                if (exhausted)
                    return {};
                fillBatch();
            }

            /// The filter could not be applied when these addresses were generated, because its sets are
            /// only created while the pipeline runs - see `fillBatch`. Now the pipeline runs, so the sets
            /// are ready: prune the buffered addresses in one go and go back to pruning every batch as it
            /// is generated, so that the consumers only ever see servable addresses.
            if (filter_deferred)
            {
                batch.erase(batch.begin(), batch.begin() + batch_index);
                batch_index = 0;
                applyFilter(batch);
                filter_deferred = false;
                continue;
            }

            const size_t index = batch_index;
            ++batch_index;
            return batch[index];
        }
    }

    /// The exact number of addresses when the pattern fitted into the first batch, if the filter has pruned them.
    std::optional<size_t> exactSize()
    {
        std::lock_guard lock(mutex);
        if (filter_deferred)
            return std::nullopt;
        return exact_size;
    }

    /// The exact number of addresses when the pattern fitted into the first batch, an upper bound
    /// otherwise. It is only used to detect an empty glob.
    size_t size()
    {
        std::lock_guard lock(mutex);
        if (exact_size)
            return *exact_size;

        return upperBound();
    }

    /// How many streams are worth starting when the caller wants up to `requested` of them. Every
    /// stream asks for an address as soon as it starts, so starting more of them than there are
    /// servable addresses forces another batch at once - and generating one past the limit throws,
    /// failing a query whose surviving addresses were all within it. Unless the whole pattern is known
    /// to fit into the limit, batches are prefetched until `requested` survivors are buffered, the
    /// pattern is exhausted, or the limit is reached - so a pattern whose first survivors appear
    /// after the first batch still gets its parallelism. Rejected addresses count as generated:
    /// prefetching stops at the limit rather than walking an unbounded pattern, and it never asks
    /// past the limit itself - that is left to a stream.
    size_t sizeForStreams(size_t requested)
    {
        std::lock_guard lock(mutex);
        if (exact_size)
            return *exact_size;

        /// When the whole pattern fits into the limit, a stream that finds nothing left simply finishes,
        /// so the streams are sized from the pattern. The limit is on the addresses of both stages, but
        /// `totalCount` only counts the URLs, so it tells that the whole pattern fits only when no URL
        /// has failover options (`|`): with `first,b{1|2},c` and a limit of three the URLs are three,
        /// but the addresses are four.
        /// Not exhausted, so there is a generator: a single URI is exhausted at once.
        const auto total = generator->totalCount();
        const bool whole_pattern_fits = !limit_exceeded && !description.contains('|') && total && *total <= max_addresses_upper_bound;

        /// Otherwise, with no filter, the streams are sized below from the buffered URLs, all of which fit
        /// into the limit: a stream started for a URL beyond them would ask the generator past the limit
        /// while another stream already reads the URLs that fit - this happens with a predicate on a
        /// physical column, which keeps the query from being reduced to one stream by its `LIMIT`.
        if (!has_filter && whole_pattern_fits)
            return upperBound();

        /// The buffered addresses are not pruned yet, and how many of them survive is unknown until the
        /// pipeline runs. Unless the whole pattern fits into the limit, every stream asks for an address
        /// as soon as it starts, and a stream started for an address the filter then rejects would ask
        /// the generator past the limit while another stream already reads the one survivor. One stream
        /// reads exactly what a ready filter would have selected; it prunes the batch on its first `next`.
        if (filter_deferred)
            return whole_pattern_fits ? upperBound() : 1;

        while (batch.size() - batch_index < requested && !exhausted && !limit_exceeded && generated < max_addresses_upper_bound)
            fillBatch();

        /// Never zero: when everything buffered was pruned and the limit is reached, the one stream
        /// left is the one that asks past the limit and turns that into the error it always was.
        return std::max<size_t>(1, batch.size() - batch_index);
    }

private:
    /// Not exhausted, so at least one more address exists beyond the batch; the query can never
    /// consume more than the limit anyway.
    [[nodiscard]] size_t upperBound() const TSA_REQUIRES(mutex)
    {
        /// A non-exhausted iterator always has a generator: a single URI is exhausted at once.
        const auto total = generator->totalCount();
        return total ? std::min<UInt64>(*total, max_addresses_upper_bound) : max_addresses_upper_bound;
    }

    /// Generates the next portion of addresses, applies the `_path` / `_file` filter to it and
    /// appends the survivors to `batch`, keeping the buffered unconsumed ones. Appends nothing only
    /// when the pattern is exhausted, the whole portion was filtered out, or the limit is reached while
    /// unconsumed addresses are still buffered.
    void fillBatch() TSA_REQUIRES(mutex)
    {
        /// Everything within the limit has been generated, and there is more.
        if (limit_exceeded)
            throwTooManyAddressesForDescription(description, ',', '|', caller, max_addresses_upper_bound);

        batch.erase(batch.begin(), batch.begin() + batch_index);
        batch_index = 0;

        Strings fresh;

        if (!generator)
        {
            if (!exhausted)
            {
                fresh.push_back(single_uri);
                ++generated;
            }
            exhausted = true;
        }
        else
        {
            /// Never generate more addresses than the limit allows. Asking for one past it is what makes
            /// the pattern reported as too large - and only a query that reads that far ever asks.
            /// The generator yields the URLs, and the limit is on the addresses of both stages together,
            /// as for `remote`, so the failover options (`|`) of every URL are counted here, before the
            /// `_path` / `_file` filter: a URL the filter rejects is still generated, and
            /// `example-{1,2}-{1|2}` is four addresses, not two.
            const size_t generated_before = generated;
            size_t target = std::min<size_t>(URL_GLOB_BATCH_SIZE, max_addresses_upper_bound - std::min(max_addresses_upper_bound, generated));
            if (target == 0)
                target = 1;

            String uri;
            while (generated - generated_before < target)
            {
                if (!generator->next(uri))
                    break;
                /// The URL that crosses the limit is not buffered: the query may still stop at one of
                /// the addresses before it, and only if it does not, the next batch reports the limit.
                /// This holds for a URL whose failover options alone exceed the limit as well, so they
                /// are counted without throwing.
                const auto options = countReplicasOfShard(uri, description, max_addresses_upper_bound, caller);
                if (!options || generated + *options > max_addresses_upper_bound)
                {
                    limit_exceeded = true;
                    break;
                }
                generated += *options;
                fresh.push_back(std::move(uri));
            }

            /// `sizeForStreams` prefetches while earlier survivors are still buffered: those can be read,
            /// and the query may stop at one of them, so the limit is reported only when nothing is left.
            if (fresh.empty() && batch.empty() && limit_exceeded)
                throwTooManyAddressesForDescription(description, ',', '|', caller, max_addresses_upper_bound);

            exhausted = !limit_exceeded && generator->isExhausted();
        }

        if (has_filter && !fresh.empty())
        {
            /// The sets of the filter are built on first use: an empty glob must not run the subqueries
            /// of a `_path IN (...)` predicate, which it did not do when the addresses were materialized
            /// up front and the filter was skipped for an empty list. A set can stay unbuilt, because it
            /// is only created while the pipeline runs; then this batch is buffered unpruned and `next`
            /// prunes it when the first consumer asks, once the pipeline runs.
            if (!filter_actions)
            {
                filter_deferred = !VirtualColumnUtils::buildSetsForDAG(*filter_dag, filter_context);
                /// A local read builds its sets in `applyFilters`, before plan optimization moves their
                /// subquery plans away, so tests need this to reach the deferred path deterministically.
                fiu_do_on(FailPoints::url_glob_defer_path_filter, { filter_deferred = true; });
                filter_actions = std::make_shared<ExpressionActions>(std::move(*filter_dag), ExpressionActionsSettings(filter_context));
            }

            if (!filter_deferred)
                applyFilter(fresh);
        }

        batch.insert(batch.end(), std::make_move_iterator(fresh.begin()), std::make_move_iterator(fresh.end()));
    }

    /// Keeps the addresses the `_path` / `_file` filter accepts.
    void applyFilter(Strings & uris) const TSA_REQUIRES(mutex)
    {
        if (uris.empty())
            return;

        std::vector<String> paths;
        paths.reserve(uris.size());
        for (const auto & uri : uris)
            paths.push_back(parseURI(uri).getPath());

        VirtualColumnUtils::filterSourcesByIndexes(
            uris,
            VirtualColumnUtils::getFilterByPathAndFileIndexes(
                paths, filter_actions, filter_virtual_columns, filter_hive_columns, filter_context, filter_format_settings));
    }

    std::mutex mutex;

    std::optional<RemoteDescriptionGenerator> generator TSA_GUARDED_BY(mutex);
    String single_uri;
    /// The pattern and the surface that expands it, for the error message.
    const String description;
    const RemoteDescriptionCaller caller;
    const size_t max_addresses_upper_bound;

    bool has_filter = false;
    std::optional<ActionsDAG> filter_dag TSA_GUARDED_BY(mutex);
    ExpressionActionsPtr filter_actions TSA_GUARDED_BY(mutex);
    bool filter_deferred TSA_GUARDED_BY(mutex) = false;
    const NamesAndTypesList filter_virtual_columns;
    const NamesAndTypesList filter_hive_columns;
    const std::optional<FormatSettings> filter_format_settings;
    const ContextPtr filter_context;

    Strings batch TSA_GUARDED_BY(mutex);
    size_t batch_index TSA_GUARDED_BY(mutex) = 0;
    /// The addresses generated so far, counting the failover options of every URL.
    size_t generated TSA_GUARDED_BY(mutex) = 0;
    bool exhausted TSA_GUARDED_BY(mutex) = false;
    /// The next URL would cross the limit; the next batch reports it.
    bool limit_exceeded TSA_GUARDED_BY(mutex) = false;
    std::optional<size_t> exact_size;
};

StorageURLSource::DisclosedGlobIterator::DisclosedGlobIterator(const String & uri, bool split_uris, size_t max_addresses, const ActionsDAG::Node * predicate, const NamesAndTypesList & virtual_columns, const NamesAndTypesList & hive_columns, const ContextPtr & context, const RemoteDescriptionCaller & caller, const std::optional<FormatSettings> & format_settings_)
    : pimpl(std::make_shared<StorageURLSource::DisclosedGlobIterator::Impl>(uri, split_uris, max_addresses, predicate, virtual_columns, hive_columns, context, caller, format_settings_)) {}

String StorageURLSource::DisclosedGlobIterator::next()
{
    return pimpl->next();
}

size_t StorageURLSource::DisclosedGlobIterator::size()
{
    return pimpl->size();
}

size_t StorageURLSource::DisclosedGlobIterator::sizeForStreams(size_t requested)
{
    return pimpl->sizeForStreams(requested);
}

std::optional<size_t> StorageURLSource::DisclosedGlobIterator::exactSize()
{
    return pimpl->exactSize();
}

StorageURLSource::StorageURLSource(
    const ReadFromFormatInfo & info,
    std::shared_ptr<IteratorWrapper> uri_iterator_,
    const std::string & http_method,
    std::function<void(WriteBuffer &)> callback,
    const String & format_,
    const std::optional<FormatSettings> & format_settings_,
    String name_,
    const ContextPtr & context_,
    UInt64 max_block_size,
    const ConnectionTimeouts & timeouts,
    CompressionMethod compression_method,
    FormatParserSharedResourcesPtr parser_shared_resources_,
    FormatFilterInfoPtr format_filter_info_,
    const HTTPHeaderEntries & headers_,
    const URIParams & params,
    bool glob_url,
    bool need_only_count_,
    bool count_in_one_chunk_,
    StorageID storage_id_,
    ReadWriteBufferFromHTTP::RedirectCallback redirect_callback_,
    RowsToReadTotalPtr rows_to_read_total_,
    const std::optional<NameSet> & event_stream_columns_)
    : ISource(std::make_shared<const Block>(info.source_header), false)
    , WithContext(context_)
    , name(std::move(name_))
    , columns_description(info.columns_description)
    , requested_columns(info.requested_columns)
    , need_headers_virtual_column(info.requested_virtual_columns.contains("_headers"))
    , requested_virtual_columns(info.requested_virtual_columns)
    , block_for_format(info.format_header)
    , uri_iterator(uri_iterator_)
    , format(format_)
    , format_settings(format_settings_)
    , parser_shared_resources(std::move(parser_shared_resources_))
    , format_filter_info(std::move(format_filter_info_))
    , headers(getHeaders(headers_, context_))
    , request_headers_hash(hashRequestHeaders(headers_))
    , need_only_count(need_only_count_)
    , has_request_body(static_cast<bool>(callback))
    , count_in_one_chunk(count_in_one_chunk_)
    , check_redirect_access(redirect_callback_ != nullptr)
    , storage_id(std::move(storage_id_))
    , hive_partition_columns_to_read_from_file_path(info.hive_partition_columns_to_read_from_file_path)
    , hive_partition_columns_read_by_defaults(info.hive_partition_columns_read_by_defaults)
    , allow_query_condition_cache((http_method.empty() || http_method == Poco::Net::HTTPRequest::HTTP_GET) && !callback && params.empty())
    , event_stream_columns(event_stream_columns_)
    , rows_to_read_counter(*this, std::move(rows_to_read_total_))
{
    if (!event_stream_columns && getContext()->getSettingsRef()[Setting::use_cache_for_count_from_files] && canUseNumRowsFromSchemaCache(format_settings, getContext()))
        num_rows_cache_header_hash = getColumnNamesHashForNumRowsCache(format, format_settings, block_for_format, getContext());

    /// Lazy initialization. We should not perform requests in constructor, because we need to do it in query pipeline.
    initialize = [=, this]()
    {
        std::vector<String> current_uri_options;
        std::pair<Poco::URI, std::unique_ptr<ReadWriteBufferFromHTTP>> uri_and_buf;
        auto stop_if_query_cancelled = [&]
        {
            /// QueryStatus is marked before its cancellation is delivered to the processors, so
            /// check it as well as the source-local cancellation before starting new I/O.
            CurrentThread::checkIfNotCancelled();

            /// `checkTimeLimit` returns false for a soft timeout with the `break` overflow mode.
            /// Record it in the source-local token immediately instead of waiting for a processor
            /// to observe it, so no new `eof`, metadata, or input-format I/O can start meanwhile.
            if (auto query_status = getContext()->getProcessListElementSafe(); query_status && !query_status->checkTimeLimit())
            {
                cancellation->cancel(true);
                return true;
            }

            return cancellation->isCancelled();
        };
        /// Files which the query condition cache excludes entirely are skipped.
        FileBucketInfoPtr buckets_to_read;
        while (true)
        {
            do
            {
                current_uri_options = (*uri_iterator)();
                rows_to_read_counter.nextFile(!current_uri_options.empty());
                if (current_uri_options.empty())
                    return false;

                auto first_option = current_uri_options.cbegin();
                uri_and_buf = getFirstAvailableURIAndReadBuffer(
                    first_option,
                    current_uri_options.end(),
                    getContext(),
                    params,
                    http_method,
                    callback,
                    timeouts,
                    credentials,
                    headers,
                    glob_url,
                    current_uri_options.size() == 1,
                    format_settings,
                    redirect_callback_,
                    cancellation);

                /// A hard teardown of the pipeline noticed between the failover options returns no
                /// buffer instead of an error, see getFirstAvailableURIAndReadBuffer. No one needs the
                /// data anymore: end the stream.
                if (!uri_and_buf.second)
                    return false;

                /// `ReadBuffer::eof` may start the first HTTP GET. Do not let a cancellation that
                /// arrived after choosing the buffer start that request.
                FailPointInjection::pauseFailPoint(FailPoints::storage_url_pause_before_empty_file_probe);
                if (stop_if_query_cancelled())
                    return false;

                /// If file is empty and engine_url_skip_empty_files=1, skip it and go to the next file.
            }
            while (getContext()->getSettingsRef()[Setting::engine_url_skip_empty_files] && uri_and_buf.second->eof());

            /// A cancellation which has arrived while the URI was being chosen - after the loop above
            /// passed its checks, see getFirstAvailableURIAndReadBuffer - must not start the requests
            /// below for the metadata of a file no one is left to read: end the stream. Both kinds of
            /// the cancellation converge here: after a soft one the query succeeds with what it has
            /// already read, and after a hard teardown the failure or the kill is reported elsewhere.
            if (stop_if_query_cancelled())
                return false;

            curr_uri = uri_and_buf.first;
            current_file_last_modified = uri_and_buf.second->tryGetLastModificationTime();
            current_file_response_date = uri_and_buf.second->tryGetResponseDateOfFileInfo();
            const ReadWriteBufferFromHTTP & http_buf = *uri_and_buf.second;
            read_buf = std::move(uri_and_buf.second);

            FailPointInjection::pauseFailPoint(FailPoints::storage_url_pause_between_metadata_probes);

            /// The two probes above and below share the metadata of one HEAD request, but when that
            /// request has failed with a network error, the probe of the modification time has nothing
            /// to remember, and the probe of the file size would send a fresh HEAD - which a cancellation
            /// that has arrived in between must prevent the same way the check above prevents the first one.
            if (stop_if_query_cancelled())
                return false;

            current_file_size = tryGetFileSizeFromReadBuffer(*read_buf);

            /// With `max_http_get_redirects` the metadata above, and the data later, come from the target of the
            /// redirects, which can change between queries while `curr_uri` stays the same.
            current_file_resolved_uri = http_buf.getCurrentURI();

            current_query_condition_cache_file_key = makeQueryConditionCacheFileKey();

            /// A TopN read consults the cache only while `use_query_condition_cache_for_top_k` is on: the
            /// setting is documented to make TopK reads neither consult nor populate the cache. Entries are
            /// only written by reads without TopN dynamic filtering (see `generate`), so they apply to a
            /// TopN read as well.
            if (!current_query_condition_cache_file_key
                || (format_filter_info->top_k_filter && !getContext()->getSettingsRef()[Setting::use_query_condition_cache_for_top_k]))
                break;

            auto query_condition_cache = getContext()->getQueryConditionCache();
            auto matching_marks = query_condition_cache
                ? query_condition_cache->read(storage_id.uuid, *current_query_condition_cache_file_key, *format_filter_info->condition_hash)
                : std::nullopt;
            if (!matching_marks)
                break;

            RowGroupIndices matching_row_groups;
            for (size_t i = 0; i < matching_marks->size(); ++i)
                if ((*matching_marks)[i])
                    matching_row_groups.push_back(i);

            /// The URL can carry credentials or a signature, which must not reach the log.
            String masked_uri = curr_uri.toString();
            maskURICredentials(masked_uri);
            LOG_DEBUG(getLogger("StorageURLSource"),
                "Query condition cache has dropped {}/{} row groups for condition {} in file {}.",
                matching_marks->size() - matching_row_groups.size(),
                matching_marks->size(),
                format_filter_info->filter_actions_dag->dumpNames(),
                masked_uri);

            if (!matching_row_groups.empty())
            {
                /// Without buckets for the format, the file is read whole.
                if (auto file_bucket_info = FormatFactory::instance().getFileBucketInfo(format))
                    buckets_to_read = file_bucket_info->filterByMatchingRowGroups(matching_row_groups);
                break;
            }

            /// No row group of the file matches: go to the next one.
            read_buf.reset();
        }

        if (auto file_progress_callback = getContext()->getFileProgressCallback())
            file_progress_callback(FileProgress(0, current_file_size.value_or(0)));

        QueryPipelineBuilder builder;
        std::optional<size_t> num_rows_from_cache = std::nullopt;
        /// The number of rows from the cache is returned without a request for the data, while the `_headers`
        /// virtual column is the headers of the response to that request. Do the request when `_headers` is requested.
        if (need_only_count && !has_request_body && !need_headers_virtual_column && getContext()->getSettingsRef()[Setting::use_cache_for_count_from_files])
            num_rows_from_cache = tryGetNumRowsFromCache(curr_uri.toString(), current_file_last_modified);

        if (num_rows_from_cache)
        {
            rows_to_read_counter.countFile(*num_rows_from_cache);

            /// We should not return single chunk with all number of rows,
            /// because there is a chance that this chunk will be materialized later
            /// (it can cause memory problems even with default values in columns or when virtual columns are requested).
            /// Instead, we use special ConstChunkGenerator that will generate chunks
            /// with max_block_size rows until total number of rows is reached.
            /// One chunk is fine when nothing reads the columns, see `readsOnlyRowCount`.
            auto source = std::make_shared<ConstChunkGenerator>(
                std::make_shared<const Block>(block_for_format), *num_rows_from_cache, count_in_one_chunk ? *num_rows_from_cache : max_block_size);
            builder.init(Pipe(source));
        }
        else if (event_stream_columns)
        {
            FailPointInjection::pauseFailPoint(FailPoints::storage_url_pause_before_input_format_initialization);
            if (stop_if_query_cancelled())
                return false;

            input_format = createEventStreamFormat(compression_method, max_block_size);
            builder.init(Pipe(input_format));
        }
        else
        {
            /// `getInput` may construct a `ParallelReadBuffer`, whose workers start range GETs
            /// immediately. Do not construct it after a cancellation.
            FailPointInjection::pauseFailPoint(FailPoints::storage_url_pause_before_input_format_initialization);
            if (stop_if_query_cancelled())
                return false;

            // TODO: Pass max_parsing_threads and max_download_threads adjusted for num_streams.
            input_format = FormatFactory::instance().getInput(
                format,
                *read_buf,
                block_for_format,
                getContext(),
                max_block_size,
                format_settings,
                parser_shared_resources,
                format_filter_info,
                /* is_remote_ fs */ true,
                compression_method,
                need_only_count);

            input_format->setSerializationHints(info.serialization_hints);
            input_format->setMapColumnsReadByOneSide(info.map_columns_read_by_keys, info.map_columns_read_by_values);
            input_format->setBucketsToRead(buckets_to_read);

            if (need_only_count)
                input_format->needOnlyCount();

            builder.init(Pipe(input_format));

            if (columns_description.hasDefaults())
            {
                auto hive_columns = HivePartitioningUtils::makePartitionColumnsForDefaults(
                    hive_partition_columns_read_by_defaults, curr_uri.getPath(), format_settings, getContext());
                builder.addSimpleTransform([&](const SharedHeader & cur_header)
                {
                    return std::make_shared<AddingDefaultsTransform>(
                        cur_header, columns_description, *input_format, getContext(), hive_partition_columns_read_by_defaults, hive_columns);
                });
            }
        }

        /// Add ExtractColumnsTransform to extract requested columns/subcolumns
        /// from chunk read by IInputFormat.
        builder.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<ExtractColumnsTransform>(header, requested_columns);
        });

        pipeline = std::make_unique<QueryPipeline>(QueryPipelineBuilder::getPipeline(std::move(builder)));
        pipeline->disableProfileEventUpdate();
        reader = std::make_unique<PullingPipelineExecutor>(*pipeline);

        ProfileEvents::increment(ProfileEvents::EngineFileLikeReadFiles);
        return true;
    };
}

StorageURLSource::~StorageURLSource() = default;

InputFormatPtr StorageURLSource::createEventStreamFormat(CompressionMethod compression_method, size_t max_block_size)
{
    const FormatSettings outer_settings = format_settings ? *format_settings : getFormatSettings(getContext());
    if (outer_settings.max_block_wait_ms > 0 && !outer_settings.connection_handling)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Setting 'input_format_max_block_wait_ms' requires 'input_format_connection_handling' to be enabled");

    /// The content type is known after the response has started.
    auto & http_buf = dynamic_cast<ReadWriteBufferFromHTTP &>(*read_buf);
    http_buf.eof();
    const String content_type = http_buf.hasNotFoundURL() ? "text/event-stream" : http_buf.getContentType();

    if (compression_method != CompressionMethod::None)
        event_stream_decompressor = wrapReadBufferWithCompressionMethod(
            wrapReadBufferReference(*read_buf),
            compression_method,
            static_cast<int>(getContext()->getSettingsRef()[Setting::zstd_window_log_max]),
            getContext()->getSettingsRef()[Setting::snappy_mode]);
    ReadBuffer & in = event_stream_decompressor ? *event_stream_decompressor : *read_buf;

    /// The blocks are formed by `EventStreamInputFormat`.
    FormatSettings event_settings = outer_settings;
    event_settings.framing_input_format = FramingInputFormat::None;
    event_settings.max_block_wait_ms = 0;
    event_settings.connection_handling = false;
    disableHeaderDetection(event_settings);

    auto create_format = [this,
                          max_block_size,
                          event_settings,
                          empty_buf = std::make_shared<EmptyReadBuffer>(),
                          shared_resources = FormatParserSharedResources::singleThreaded(getContext()->getSettingsRef())]
    {
        return FormatFactory::instance().getInput(
            format, *empty_buf, block_for_format, getContext(), max_block_size, event_settings, shared_resources);
    };

    StreamingFormatExecutor::TransformCreator create_adding_defaults_transform;
    if (columns_description.hasDefaults())
    {
        auto hive_columns = HivePartitioningUtils::makePartitionColumnsForDefaults(
            hive_partition_columns_read_by_defaults, curr_uri.getPath(), format_settings, getContext());
        create_adding_defaults_transform = [this, hive_columns](IInputFormat & event_format)
        {
            return std::make_shared<AddingDefaultsTransform>(
                event_format.getPort().getSharedHeader(),
                columns_description,
                event_format,
                getContext(),
                hive_partition_columns_read_by_defaults,
                hive_columns);
        };
    }

    Names field_columns;
    for (const auto & column : requested_virtual_columns)
        if (event_stream_columns->contains(column.name))
            field_columns.push_back(column.name);

    return std::make_shared<EventStreamInputFormat>(
        std::make_shared<const Block>(block_for_format),
        in,
        createEventStreamReader(in, content_type, format),
        create_format,
        create_adding_defaults_transform,
        EventStreamInputFormat::Params{
            .max_block_size_rows = max_block_size,
            .max_block_size_bytes = outer_settings.max_block_size_bytes,
            .max_block_wait_ms = outer_settings.max_block_wait_ms,
            .connection_handling = outer_settings.connection_handling},
        field_columns);
}

/// Release the reader, the format and the HTTP buffer on every exit from the reading loop, not only
/// at the end of a file: `ISource::work` merely marks the source finished, the processor itself is
/// destroyed only when the whole query is, and a query cancelled softly - a `max_execution_time`
/// with the `break` overflow mode, or a consumer which has enough data - keeps running afterwards.
/// Until these are released the background work of the format, the HTTP session and its buffers
/// stay pinned for the rest of the query, which is exactly what a cancellation is asking to stop.
///
/// Idempotent: the source is finished from more than one place, see prepare.
void StorageURLSource::releaseReader()
{
    if (pipeline)
        pipeline->reset();
    reader.reset();
    input_format.reset();
    event_stream_decompressor.reset();
    read_buf.reset();
    http_response_headers_initialized = false;
    total_rows_in_file = 0;
}

/// A cancellation does not have to come back through `generate` for the source to end: `ISource::work`
/// stores the chunk it pulled in `current_chunk`, and when a cancellation lands before the next
/// `prepare`, that one pushes the buffered chunk and finishes the source on `isCancelled` without
/// calling `work` again. A downstream which has finished its input - a satisfied `LIMIT` - ends the
/// source there as well. So do the teardown wherever the source ends, not only where it reads.
///
/// This runs in the executor thread, exclusively with `work`: a processor is never prepared and
/// executed at the same time, so the reader is not released from under an ongoing read.
StorageURLSource::Status StorageURLSource::prepare()
{
    auto status = ISource::prepare();

    /// All three ways for `ISource::prepare` to report `Finished` are terminal - a finished source, a
    /// finished output port and a cancelled source all stay that way - so nothing is going to read again.
    if (status == Status::Finished)
        releaseReader();

    return status;
}

Chunk StorageURLSource::generate()
{
    while (true)
    {
        if (isCancelled())
        {
            if (reader)
                reader->cancel();
            break;
        }

        Chunk chunk;
        bool pulled = false;
        try
        {
            if (!reader && !initialize())
                break;

            /// Re-check after initialize: some of its helpers swallow the errors of the requests they
            /// make - a failover probe, or the HEAD request for the file metadata whose absence is not
            /// an error - so a cancellation which interrupted one of them can come out of initialize
            /// as a normal completion. Do not pull a chunk no one needs.
            CurrentThread::checkIfNotCancelled();
            if (isCancelled())
            {
                reader->cancel();
                break;
            }

            pulled = reader->pull(chunk);
            /// The format knows the rows of the file once it has read the file's metadata, so after the first pull.
            if (input_format)
                rows_to_read_counter.countFile(input_format->getApproxTotalRowsToRead());

            /// `pull` may complete after the source was cancelled. Do not return this chunk:
            /// `ISource::prepare` pushes the result before it notices cancellation.
            FailPointInjection::pauseFailPoint(FailPoints::storage_url_pause_after_pull);
            CurrentThread::checkIfNotCancelled();

            /// `checkIfNotCancelled` observes a hard `max_execution_time` only once CancellationChecker
            /// has turned it into a kill, and the executor polls the time limit only before a step,
            /// so a deadline which passed while `pull` was running is not seen by either yet. Ask the
            /// query status directly, the same way as initialize does: `checkTimeLimit` throws for
            /// the `throw` overflow mode and returns false for `break`, after which the query returns
            /// what it has already read and no one needs this chunk either.
            if (auto query_status = getContext()->getProcessListElementSafe(); query_status && !query_status->checkTimeLimit())
            {
                cancellation->cancel(true);
                reader->cancel();
                break;
            }

            if (isCancelled())
            {
                reader->cancel();
                break;
            }
        }
        catch (const ReadInterruptedException &)
        {
            /// A window for the tests which arrange a cancellation upgrade - see below - to land
            /// between the throw and the checks here.
            FailPointInjection::pauseFailPoint(FailPoints::storage_url_pause_before_handling_interrupted_read_error);

            /// The reason delivered to the source may understate a kill: the executor polls
            /// QueryStatus::checkTimeLimitSoft, which returns false for a killed query, and cancels
            /// the pipeline with CancelledByTimeout. When that poll wins the race against the
            /// processor broadcast of the kill itself, ExecutingGraph::cancel keeps the poll's
            /// reason - only PartialResult is upgraded - and the source never sees a hard reason.
            /// The process list knows better: a killed (or hard timed out) query fails with the
            /// proper cancellation error here instead of discarding the error of its interrupted
            /// read as if its result were partial.
            CurrentThread::checkIfNotCancelled();

            /// The check is against the effective cancellation: a soft cancellation which a later
            /// hard one has overridden - ExecutingGraph::cancel upgrades PartialResult to the later
            /// reason and cancel here runs once more - does not allow discarding the error.
            if (!cancellation->isCancelledSoftly())
            {
                /// The exception at hand is only the interruption of the cancelled read - the last
                /// HTTP error rethrown by ReadWriteBufferFromHTTP::doWithRetries when the
                /// cancellation woke up its retry backoff, or the cancellation error synthesized
                /// between the failover options - possibly constructed under a soft state which the
                /// hard cancellation has overridden only afterwards. Under a hard cancellation the
                /// query fails for a reason of its own - the error of the peer whose failure tore
                /// the pipeline down, the kill reported by the check above, or a disconnected
                /// client with no one left to report to - and rethrowing the error of the
                /// interrupted read could mask that reason, so end the stream with nothing to say.
                tryLogCurrentException(
                    getLogger("StorageURLSource"),
                    "The read was interrupted by a hard cancellation; the stream ends and the query fails with the error which caused the cancellation",
                    LogsLevel::information);

                if (reader)
                    reader->cancel();
                break;
            }

            /// The query does not need any more data and must succeed with what it has already read:
            /// a soft `max_execution_time` with the `break` overflow mode, or a consumer that has
            /// enough data - see cancel. A failure of the interrupted read must not fail the query,
            /// so end the stream instead.
            tryLogCurrentException(
                getLogger("StorageURLSource"),
                "The read was interrupted by a cancellation after which the query returns its partial result, discarding the error",
                LogsLevel::information);

            if (reader)
                reader->cancel();
            break;
        }

        if (pulled)
        {
            UInt64 num_rows = chunk.getNumRows();
            total_rows_in_file += num_rows;
            size_t chunk_size = 0;
            size_t rows_read = 0;
            if (input_format)
            {
                chunk_size = input_format->getApproxBytesReadForChunk();
                rows_read = input_format->getApproxRowsReadForChunk();
            }

            progress(rows_read ? rows_read : num_rows, chunk_size ? chunk_size : chunk.bytes());

            /// The order is important, hive partition columns must be added before virtual columns
            /// because they are part of the schema
            if (!hive_partition_columns_to_read_from_file_path.empty())
            {
                const auto path = curr_uri.getPath();
                HivePartitioningUtils::addPartitionColumnsToChunk(
                    chunk,
                    hive_partition_columns_to_read_from_file_path,
                    path,
                    format_settings,
                    getContext());
            }

            chassert(dynamic_cast<ReadWriteBufferFromHTTP *>(read_buf.get()));
            if (need_headers_virtual_column && !http_response_headers_initialized)
            {
                http_response_headers = dynamic_cast<ReadWriteBufferFromHTTP *>(read_buf.get())->getResponseHeaders();
                http_response_headers_initialized = true;
            }

            /// `_headers` is added along with the other virtual columns, in the order they are requested in,
            /// which is the order of the columns in the header of the source.
            VirtualColumnUtils::addRequestedFileLikeStorageVirtualsToChunk(
                chunk,
                requested_virtual_columns,
                {
                    .path = curr_uri.getPath(),
                    .storage_id = storage_id,
                    .size = current_file_size,
                    .last_modified = current_file_last_modified
                        ? std::optional<Poco::Timestamp>(Poco::Timestamp::fromEpochTime(*current_file_last_modified))
                        : std::nullopt,
                    .http_response_headers = need_headers_virtual_column ? &http_response_headers : nullptr,
                },
                getContext(),
                format_settings);

            return chunk;
        }

        /// The rows that the format read after its last chunk, but returned in no chunk, e.g. the last row groups of
        /// a Parquet file, if `PREWHERE` filtered out all their rows.
        if (input_format)
        {
            auto [rows_read, bytes_read] = input_format->getApproxRowsAndBytesReadAfterLastChunk();
            if (rows_read || bytes_read)
                progress(rows_read, bytes_read);
        }

        /// `pull` returns `false` both at the real end of the file and when the read was cancelled -
        /// for example, by the soft `max_execution_time` with the `break` overflow mode, with which
        /// the query succeeds with its partial result - see cancel. The rows read by an interrupted
        /// read are not the row count of the file and must not poison the count cache. The inner
        /// pipeline has no process list element of its own, so every cancellation which can reach
        /// it is recorded either on this source or in its cancellation flag.
        const bool read_whole_file = !isCancelled() && !cancellation->isCancelled();

        if (read_whole_file && input_format && !has_request_body && !event_stream_columns
            && getContext()->getSettingsRef()[Setting::use_cache_for_count_from_files]
            && (!format_filter_info || !format_filter_info->hasFilter()) && !input_format->isMinMaxFromStatisticsApplied())
            addNumRowsToCache(curr_uri.toString(), total_rows_in_file);

        /// With TopN dynamic filtering a row group can end up without a returned row only because the
        /// running threshold had excluded it, so such a read must not record it as having no match for
        /// the predicate. A cancelled read may stop before it has seen every row group, and the ones it
        /// has not read report no matching rows either.
        if (read_whole_file && input_format && current_query_condition_cache_file_key && !input_format->isTopKFilterApplied())
            writeQueryConditionCacheEntry();

        releaseReader();
    }

    releaseReader();
    return {};
}

std::optional<String> StorageURLSource::makeQueryConditionCacheFileKey() const
{
    /// Only a table with a UUID has cache entries. A row policy pushed into the read is not part of
    /// `condition_hash`, so with it a row group could be recorded as not matching only because the
    /// policy rejected its rows, and a later query of another user with the same filter would skip them.
    if (event_stream_columns || !allow_query_condition_cache || !format_filter_info || !format_filter_info->condition_hash
        || format_filter_info->row_level_filter || storage_id.uuid == UUIDHelpers::Nil)
        return {};

    /// A web server reports no `ETag` here, so the version of a file is its modification time and size.
    /// `Last-Modified` has a precision of a second, so a rewrite that keeps the size and lands in the same
    /// second as the previous write produces the same version. Once the last modification is comfortably
    /// in the past, any further write is guaranteed to change it. `Last-Modified` comes from the clock of the
    /// web server, which can be behind the clock of this server, so the age of the modification is measured
    /// against the `Date` of the same response, as RFC 9110 (section 8.8.2.2) does to decide whether
    /// `Last-Modified` is a strong validator. The window is wider than for local files (see `StorageFileSource`)
    /// to allow for the precision of the timestamps. Without the modification time, the date or the size,
    /// the cache is not used.
    static constexpr Int64 version_settle_seconds = 60;
    if (!current_file_last_modified || !current_file_response_date || !current_file_size
        || static_cast<Int64>(*current_file_last_modified) + version_settle_seconds > static_cast<Int64>(*current_file_response_date))
        return {};

    /// The URL can carry credentials (`user:password@`) or a signature in its query parameters. The cache
    /// exposes the part name of an entry in `system.query_condition_cache` and in its logs, so the entry is
    /// keyed by a hash of the URL instead of the URL itself. Both the URL the file was requested by and the one
    /// it was read from after following the redirects are hashed: the same URL can redirect to different files,
    /// which can have the same modification time and size, and the requests keep the credentials of the original
    /// URL after a redirect, so different credentials redirected to the same URL can get different files.
    /// The credentials the requests were sent with are hashed as well: they persist from a previous URL with
    /// `user:password@` to the next ones without it, see `setCredentialsFromURL`. So are the request headers:
    /// they can authenticate the request too (`Authorization`), and can change while the table keeps its UUID,
    /// for example in a named collection.
    SipHash hash;
    for (const auto & component : {curr_uri.toString(), current_file_resolved_uri.toString(), credentials.getUsername(), credentials.getPassword()})
    {
        hash.update(component.size());
        hash.update(component);
    }
    hash.update(request_headers_hash);
    return QueryConditionCache::makeFilePartName(
        getHexUIntLowercase(hash.get128()), fmt::format("{}_{}", *current_file_last_modified, *current_file_size));
}

void StorageURLSource::writeQueryConditionCacheEntry() const
{
    auto buckets = input_format->getMatchedBuckets();
    if (!buckets)
        return;

    const auto & [matched_row_groups, total_row_groups] = *buckets;
    std::unordered_set<size_t> matched_set(matched_row_groups.begin(), matched_row_groups.end());
    MarkRanges unmatched_ranges;
    for (size_t i = 0; i < total_row_groups; ++i)
    {
        if (!matched_set.contains(i))
        {
            if (!unmatched_ranges.empty() && unmatched_ranges.back().end == i)
                unmatched_ranges.back().end++;
            else
                unmatched_ranges.push_back({UInt64(i), UInt64(i + 1)});
        }
    }

    if (unmatched_ranges.empty())
        return;

    if (auto query_condition_cache = getContext()->getQueryConditionCache())
        query_condition_cache->write(
            storage_id.uuid,
            *current_query_condition_cache_file_key,
            *format_filter_info->condition_hash,
            format_filter_info->filter_actions_dag->dumpNames(),
            unmatched_ranges,
            total_row_groups,
            /*has_final_mark=*/false);
}

void StorageURLSource::onFinish() { parser_shared_resources->finishStream(); }

void StorageURLSource::onUpdatePorts()
{
    /// A satisfied `LIMIT` does not cancel the source, and the server can be silent for a long time.
    if (getPort().isFinished() && shouldReadAsArrives(format_settings, getContext()))
        cancellation->cancel(/*softly=*/ true);
}

void StorageURLSource::cancel(CancelReason reason) noexcept
{
    /// Stop retrying the HTTP requests and wake up the backoff between the attempts, so that the read
    /// stops as soon as it is cancelled instead of when the whole backoff has expired. Whatever the
    /// reason, no one is left to wait for the remaining attempts. The interrupted read then ends with
    /// its last error, see doWithRetries, and the reasons only differ in what that comes out as:
    ///
    /// - A hard teardown propagates an exception: the query is killed or timed out with the `throw`
    ///   overflow mode (CancelledByUser - such a timeout arrives here as this reason, through
    ///   CancellationChecker and QueryStatus::cancelQuery), the pipeline has already failed elsewhere
    ///   (Exception), or is torn down by a caller which does not report a reason, such as
    ///   BlockIO::onCancelOrConnectionLoss on a client disconnect (Unknown).
    ///
    /// - A query whose consumer simply does not need any more data must still succeed with what it has
    ///   already read, so the error of the interrupted read is discarded in generate:
    ///   CancelReason::PartialResult, and CancelReason::CancelledByTimeout when `max_execution_time`
    ///   uses the `break` overflow mode - a query which is not killed and returns what it has read so far.
    ///
    /// The reasons of the repeated calls may differ: ExecutingGraph::cancel upgrades PartialResult
    /// to the reason of a later hard cancellation and cancels the processors once more, after which
    /// the query fails and the error of the interrupted read must not be discarded anymore. The flag
    /// keeps the effective kind - hard overrides soft, see Cancellation::cancel - and generate reads
    /// it from there, so the discarding follows the upgrade.
    const bool soft = reason == CancelReason::PartialResult
        || (reason == CancelReason::CancelledByTimeout
            && getContext()->getSettingsRef()[Setting::timeout_overflow_mode] == OverflowMode::BREAK);
    cancellation->cancel(soft);

    /// The behavior above depends on which of the sometimes repeated cancellations have arrived so
    /// far, so leave a trace of each - also for the tests which arrange a particular order and need
    /// to see the delivery.
    LOG_DEBUG(getLogger("StorageURLSource"), "The read has been cancelled, reason: {}", magic_enum::enum_name(reason));

    ISource::cancel(reason);
}

std::pair<Poco::URI, std::unique_ptr<ReadWriteBufferFromHTTP>> StorageURLSource::getFirstAvailableURIAndReadBuffer(
    std::vector<String>::const_iterator & option,
    const std::vector<String>::const_iterator & end,
    ContextPtr context_,
    const URIParams & params,
    const String & http_method,
    std::function<void(WriteBuffer &)> callback,
    const ConnectionTimeouts & timeouts,
    Poco::Net::HTTPBasicCredentials & credentials,
    const HTTPHeaderEntries & headers,
    bool glob_url,
    bool delay_initialization,
    const std::optional<FormatSettings> & format_settings,
    ReadWriteBufferFromHTTP::RedirectCallback redirect_callback,
    ReadWriteBufferFromHTTP::CancellationPtr cancellation)
{
    String first_exception_message;
    ReadSettings read_settings = context_->getReadSettings();
    /// An event stream has no size, and a server can leave a HEAD request for it without an answer.
    if (isEventStreamExpected(format_settings, context_))
        read_settings.http_settings.make_head_request = false;

    size_t options = std::distance(option, end);
    std::pair<Poco::URI, std::unique_ptr<ReadWriteBufferFromHTTP>> last_skipped_empty_res;

    /// A cancellation which lands where no request is in flight for it to interrupt - between the
    /// options, after an empty file has been skipped or a probe has failed, and after the last option
    /// has failed - stops the choosing of the URI here instead. Returns true when the caller must
    /// return no buffer; throws for a killed query and for a soft cancellation.
    auto stop_if_cancelled = [&]() -> bool
    {
        /// Do not go on probing the failover options if the query has been killed meanwhile.
        CurrentThread::checkIfNotCancelled();

        /// `checkTimeLimit` returns false for a soft timeout with the `break` overflow mode.
        /// Latch it before the last guard preceding `BuilderRWBufferFromHTTP::create`: its
        /// constructor can start the first request of a failover option immediately.
        /// The schema inference reads with no cancellation token of their own, and `checkTimeLimit`
        /// throws for a hard timeout, so check it whether there is a token to latch it in or not.
        if (auto query_status = context_->getProcessListElementSafe();
            query_status && !query_status->checkTimeLimit() && cancellation)
            cancellation->cancel(true);

        /// The check above is a no-op for the cancellations which do not kill the query. So check the
        /// flag itself, in both of its kinds:
        ///
        /// - After a soft cancellation - the `max_execution_time` timeout with the `break` overflow
        ///   mode, or a consumer which has enough data - the query must still succeed with what it
        ///   has already read, so report the interruption with a cancellation error, which the
        ///   source discards, see generate.
        ///
        /// - A hard teardown which does not kill the query - the pipeline has already failed
        ///   elsewhere, or the client has disconnected - must not be reported with a synthesized
        ///   error like that: generate would not discard it, and it could reach the user in place of
        ///   the failure that really happened, and neither may we report the aggregate error of the
        ///   options below, for the same reason. Return no buffer instead: no one is left who needs
        ///   the data, so the caller ends the stream, see initialize.
        if (cancellation && cancellation->isCancelled())
        {
            if (cancellation->isCancelledSoftly())
            {
                throw ReadInterruptedException();
            }

            return true;
        }

        return false;
    };

    for (; option != end; ++option)
    {
        if (stop_if_cancelled())
            return {};

        bool skip_url_not_found_error = glob_url && read_settings.http_settings.skip_not_found_url_for_globs && option == std::prev(end);
        auto request_uri = parseURI(*option, context_->getSettingsRef()[Setting::enable_url_encoding]);

        for (const auto & [param, value] : params)
            request_uri.addQueryParameter(param, value);

        /// Not inside the `try` below: a forbidden header must fail the read, not fall through to the next option.
        setCredentialsFromURL(credentials, request_uri, context_->getHTTPHeaderFilter());
        context_->getHTTPHeaderFilter().checkHeaders(headers);

        const auto & settings = context_->getSettingsRef();

        try
        {
            /// When initialization is not delayed, the buffer constructor starts the first request.
            /// Check once more immediately before construction, so a cancellation that lands after
            /// the loop-top check cannot start a request for this failover option.
            FailPointInjection::pauseFailPoint(FailPoints::storage_url_pause_before_read_buffer_creation);
            if (stop_if_cancelled())
                return {};

            auto res = BuilderRWBufferFromHTTP(request_uri)
                           .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                           .withMethod(http_method)
                           .withSettings(read_settings)
                           .withTimeouts(timeouts)
                           .withHostFilter(&context_->getRemoteHostFilter())
                           .withHeaderFilter(&context_->getHTTPHeaderFilter())
                           .withBufSize(settings[Setting::max_read_buffer_size])
                           .withRedirects(settings[Setting::max_http_get_redirects])
                           .withRedirectCallback(redirect_callback)
                           .withEnableUrlEncoding(settings[Setting::enable_url_encoding])
                           .withOutCallback(callback)
                           .withSkipNotFound(skip_url_not_found_error)
                           .withHeaders(headers)
                           .withDelayInit(delay_initialization)
                           .withReadAsArrives(shouldReadAsArrives(format_settings, context_))
                           .withCancellation(cancellation)
                           .create(credentials);

            if (context_->getSettingsRef()[Setting::engine_url_skip_empty_files] && option != std::prev(end) && res->eof())
            {
                last_skipped_empty_res = {request_uri, std::move(res)};
                continue;
            }

            return std::make_tuple(request_uri, std::move(res));
        }
        catch (...)
        {
            /// Probing the next failover option only makes sense while someone still wants the data.
            /// The error of a request whose read has been cancelled - for example, the last HTTP error
            /// rethrown when the cancellation woke up the retry backoff, see doWithRetries - must
            /// propagate instead: the source discards it or fails with it depending on the reason of
            /// the cancellation, see generate. It is marked as the interruption of the read here too:
            /// the request may have failed just before the cancellation arrived, in which case its
            /// error is unmarked, but not probing the remaining options because of the cancellation
            /// makes it the error the read is interrupted with. The check precedes the single-option
            /// fast path below for the same reason: the rethrown error of the lone option must not
            /// mask a cancellation which landed while it was unwinding.
            FailPointInjection::pauseFailPoint(FailPoints::storage_url_pause_before_handling_option_error);

            if (cancellation && cancellation->isCancelled())
            {
                throw ReadInterruptedException(std::current_exception());
            }

            /// The readers which pass no cancellation flag - among them the schema inference of
            /// `url`, which chooses the URI with this same loop - have only the query status to
            /// tell them the query is gone. The terminal check inside doWithRetries does not cover
            /// a kill or a hard timeout landing while the error of the request unwinds to this
            /// catch, so ask the query status once more before the error is reported.
            CurrentThread::checkIfNotCancelled();

            /// `checkIfNotCancelled` only observes a query which has already been killed, and the
            /// asynchronous CancellationChecker kills a query whose `max_execution_time` has run out
            /// with the `throw` overflow mode only on its own schedule. Ask the query status about the
            /// time limit directly as well, the same way as stop_if_cancelled above: it throws the
            /// timeout error for the `throw` overflow mode, so that a hard timeout expiring while the
            /// error of the request unwinds is reported as itself instead of as the stale HTTP error.
            /// With the `break` overflow mode it returns false instead of throwing, and the timeout is
            /// latched in the flag - for the readers which have one - as a soft cancellation, whose
            /// interrupted read the source discards, see generate.
            if (auto query_status = context_->getProcessListElementSafe();
                query_status && !query_status->checkTimeLimit() && cancellation)
            {
                cancellation->cancel(true);
                throw ReadInterruptedException(std::current_exception());
            }

            if (options == 1)
                throw;

            if (first_exception_message.empty())
                first_exception_message = getCurrentExceptionMessage(false);

            tryLogCurrentException(__PRETTY_FUNCTION__);

            continue;
        }
    }

    /// A cancellation after the last option has failed, with no request left for it to interrupt, must
    /// not be reported with the aggregate error below either - the same window as between the options,
    /// with the same two outcomes.
    if (stop_if_cancelled())
        return {};

    /// If all options are unreachable except empty ones that we skipped,
    /// return last empty result. It will be skipped later.
    if (last_skipped_empty_res.second)
        return last_skipped_empty_res;

    throw Exception(ErrorCodes::NETWORK_ERROR, "All uri ({}) options are unreachable: {}", options, first_exception_message);
}

void StorageURLSource::addNumRowsToCache(const String & uri, size_t num_rows)
{
    if (!canUseNumRowsFromSchemaCache(format_settings, getContext()))
        return;

    auto cache_key = getKeyForSchemaCache(uri, format, format_settings, getContext());
    StorageURL::getSchemaCache(getContext()).addNumRows(cache_key, num_rows, num_rows_cache_header_hash);
}

std::optional<size_t> StorageURLSource::tryGetNumRowsFromCache(const String & uri, std::optional<time_t> last_mod_time)
{
    if (!canUseNumRowsFromSchemaCache(format_settings, getContext()))
        return std::nullopt;

    /// A shared cache entry can describe a redirect target that only the original reader was allowed to access.
    if (check_redirect_access && !hasUnfilteredURLReadAccess(getContext()))
        return std::nullopt;

    auto cache_key = getKeyForSchemaCache(uri, format, format_settings, getContext());
    auto get_last_mod_time = [&]() -> std::optional<time_t>
    {
        /// Some URLs could not have Last-Modified header, in this case we cannot be sure that
        /// data wasn't changed after adding it's schema to cache. Use schema from cache only if
        /// special setting for this case is enabled.
        if (!last_mod_time && !getContext()->getSettingsRef()[Setting::schema_inference_cache_require_modification_time_for_url])
            return 0;
        return last_mod_time;
    };

    return StorageURL::getSchemaCache(getContext()).tryGetNumRows(cache_key, get_last_mod_time, num_rows_cache_header_hash);
}

StorageURLSink::StorageURLSink(
    String uri_,
    String format_,
    const std::optional<FormatSettings> & format_settings_,
    const Block & sample_block,
    const ContextPtr & context_,
    const ConnectionTimeouts & timeouts_,
    const CompressionMethod & compression_method_,
    HTTPHeaderEntries headers_,
    String method)
    : SinkToStorage(std::make_shared<const Block>(sample_block))
    , uri(std::move(uri_))
    , format(std::move(format_))
    , format_settings(format_settings_)
    , context(context_)
    , timeouts(timeouts_)
    , compression_method(compression_method_)
    , headers(std::move(headers_))
    , http_method(std::move(method))
{
}


void StorageURLSink::initBuffers()
{
    if (write_buf)
        return;

    /// Per request: the table keeps its headers, and <http_forbid_headers> can change after it was created.
    context->getHTTPHeaderFilter().checkHeaders(headers);

    std::string content_type = FormatFactory::instance().getContentType(format, format_settings);
    std::string content_encoding = toContentEncodingName(compression_method);

    auto poco_uri = parseURI(uri);

    auto write_buffer = BuilderWriteBufferFromHTTP(poco_uri)
        .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
        .withMethod(http_method)
        .withContentType(content_type)
        .withContentEncoding(content_encoding)
        .withAdditionalHeaders(headers)
        .withTimeouts(timeouts)
        .withBufferSize(DBMS_DEFAULT_BUFFER_SIZE)
        .create();

    const auto & settings = context->getSettingsRef();
    write_buf = wrapWriteBufferWithCompressionMethod(
        std::move(write_buffer),
        compression_method,
        static_cast<int>(settings[Setting::output_format_compression_level]),
        static_cast<int>(settings[Setting::output_format_compression_zstd_window_log]),
        settings[Setting::snappy_mode],
        DBMS_DEFAULT_BUFFER_SIZE, /* existing_memory */ nullptr, /* alignment */ 0, /* compress_empty */ true,
        settings[Setting::max_generic_compression_threads]);
    writer = FormatFactory::instance().getOutputFormat(format, *write_buf, getHeader(), context, format_settings);
}


void StorageURLSink::consume(Chunk & chunk)
{
    if (isCancelled())
        return;

    initBuffers();

    writer->write(getHeader().cloneWithColumns(chunk.getColumns()));
}

void StorageURLSink::onFinish()
{
    finalizeBuffers();
    releaseBuffers();
}

void StorageURLSink::finalizeBuffers()
{
    if (!writer)
        return;

    try
    {
        writer->finalize();
        writer->flush();
    }
    catch (...)
    {
        /// Stop ParallelFormattingOutputFormat correctly.
        cancelBuffers();
        releaseBuffers();
        throw;
    }

    write_buf->finalize();
}

void StorageURLSink::releaseBuffers()
{
    writer.reset();
    write_buf.reset();
}

void StorageURLSink::cancelBuffers()
{
    if (writer)
        writer->cancel();
    if (write_buf)
        write_buf->cancel();
}

namespace
{
class PartitionedStorageURLSink : public PartitionedSink
{
public:
    PartitionedStorageURLSink(
        std::shared_ptr<IPartitionStrategy> partition_strategy_,
        const String & uri_,
        const String & format_,
        const std::optional<FormatSettings> & format_settings_,
        const Block & sample_block_,
        ContextPtr context_,
        const ConnectionTimeouts & timeouts_,
        const CompressionMethod compression_method_,
        const HTTPHeaderEntries & headers_,
        const String & http_method_,
        PartitionedWriteAccessCheck write_access_check_)
        : PartitionedSink(partition_strategy_, context_, std::make_shared<const Block>(sample_block_))
        , uri(uri_)
        , format(format_)
        , format_settings(format_settings_)
        , sample_block(sample_block_)
        , context(context_)
        , timeouts(timeouts_)
        , compression_method(compression_method_)
        , headers(headers_)
        , http_method(http_method_)
        , write_access_check(std::move(write_access_check_))
    {
    }

    SinkPtr createSinkForPartition(const String & partition_id) override
    {
        std::string partition_path = partition_strategy->getPathForWrite(uri, partition_id);

        /// The partition id comes from the data, so its destination is checked before anything is written to it.
        if (write_access_check)
            write_access_check(context, partition_path);

        context->getRemoteHostFilter().checkURL(parseURI(partition_path));
        return std::make_shared<StorageURLSink>(
            partition_path, format, format_settings, sample_block, context, timeouts, compression_method, headers, http_method);
    }

private:
    const String uri;
    const String format;
    const std::optional<FormatSettings> format_settings;
    const Block sample_block;
    ContextPtr context;
    const ConnectionTimeouts timeouts;

    const CompressionMethod compression_method;
    const HTTPHeaderEntries headers;
    const String http_method;
    const PartitionedWriteAccessCheck write_access_check;
};
}

std::string IStorageURLBase::getReadMethod() const
{
    /// Sending a body promotes the request from GET to POST.
    return body.empty() ? Poco::Net::HTTPRequest::HTTP_GET : Poco::Net::HTTPRequest::HTTP_POST;
}

std::vector<std::pair<std::string, std::string>> IStorageURLBase::getReadURIParams(
    const Names & /*column_names*/,
    const StorageSnapshotPtr & /*storage_snapshot*/,
    const SelectQueryInfo & /*query_info*/,
    const ContextPtr & /*context*/,
    QueryProcessingStage::Enum & /*processed_stage*/,
    size_t /*max_block_size*/) const
{
    return {};
}

std::function<void(WriteBuffer &)> IStorageURLBase::getReadPOSTDataCallback(
    const Names & /*column_names*/,
    const ColumnsDescription & /* columns_description */,
    const SelectQueryInfo & /*query_info*/,
    const ContextPtr & context,
    QueryProcessingStage::Enum & /*processed_stage*/,
    size_t /*max_block_size*/) const
{
    return body.makeCallback(context);
}

namespace
{
    /// Writes the next address to try into its argument, returns false when there are none left.
    using URLProducer = std::function<bool(String &)>;

    class URLReadBufferIterator : public IReadBufferIterator, WithContext
    {
    public:
        /// `url_producer_` yields the addresses to try, one at a time, generated from `description_`.
        /// Inference stops at the first address it can read from, so a pattern is only expanded as far
        /// as that.
        URLReadBufferIterator(
            URLProducer url_producer_,
            const String & description_,
            std::optional<String> format_,
            const CompressionMethod & compression_method_,
            const HTTPHeaderEntries & headers_,
            const IStorageURLBase::Body & body_,
            const std::optional<FormatSettings> & format_settings_,
            const ContextPtr & context_,
            const RemoteDescriptionCaller & caller_,
            bool check_redirect_access_)
            : WithContext(context_)
            , url_producer(std::move(url_producer_))
            , description(description_)
            , caller(caller_)
            , format(std::move(format_))
            , compression_method(compression_method_)
            , headers(headers_)
            , body_callback(body_.makeCallback(context_))
            , http_method(body_.empty() ? Poco::Net::HTTPRequest::HTTP_GET : Poco::Net::HTTPRequest::HTTP_POST)
            , format_settings(format_settings_)
            , check_redirect_access(check_redirect_access_)
            , is_event_stream(isEventStreamExpected(format_settings_, context_))
        {
            produceMoreURLs();
        }

        Data next() override
        {
            bool is_first = (current_index == 0);

            /// The addresses of the first batch are examined before anything is read, and the
            /// batches `produceMoreURLs` appends later must get the same pass, as the materializing
            /// iterator gave it to every address at once.
            if (auto cached_columns = scanNewURLOptions())
                return {nullptr, cached_columns, format};

            std::pair<Poco::URI, std::unique_ptr<ReadWriteBufferFromHTTP>> uri_and_buf;
            do
            {
                if (current_index == url_options_to_check.size())
                {
                    if (!produceMoreURLs())
                    {
                        if (is_first)
                        {
                            if (format)
                                throw Exception(
                                    ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                                    "The table structure cannot be extracted from a {} format file, because all files are empty. "
                                    "You can specify table structure manually",
                                    *format);

                            throw Exception(
                                ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                                "The data format cannot be detected by the contents of the files, because there are no files with provided path "
                                "You can specify the format manually");

                        }

                        return {nullptr, std::nullopt, format};
                    }

                    if (auto cached_columns = scanNewURLOptions())
                        return {nullptr, cached_columns, format};
                }

                if (getContext()->getSettingsRef()[Setting::schema_inference_mode] == SchemaInferenceMode::UNION)
                {
                    if (auto cached_schema = tryGetColumnsFromCache(url_options_to_check[current_index]))
                    {
                        ++current_index;
                        return {nullptr, cached_schema, format};
                    }
                }

                auto first_option = url_options_to_check[current_index].cbegin();
                /// Without a `Cancellation`, a soft time limit does not end the wait for a silent stream.
                try
                {
                    uri_and_buf = StorageURLSource::getFirstAvailableURIAndReadBuffer(
                        first_option,
                        url_options_to_check[current_index].cend(),
                        getContext(),
                        {},
                        http_method,
                        body_callback,
                        getHTTPTimeouts(getContext()),
                        credentials,
                        headers,
                        false,
                        false,
                        format_settings,
                        check_redirect_access ? makeRedirectAccessCheck(getContext()) : nullptr,
                        is_event_stream ? std::make_shared<ReadWriteBufferFromHTTP::Cancellation>() : nullptr);
                }
                catch (const ReadInterruptedException &)
                {
                    throw Exception(
                        ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                        "No data of the event stream was received before the query reached its time limit");
                }

                ++current_index;
            } while (getContext()->getSettingsRef()[Setting::engine_url_skip_empty_files] && uri_and_buf.second->eof());

            current_url_option = uri_and_buf.first.toString();
            const String content_type = uri_and_buf.second->getContentType();
            auto buf = wrapReadBufferWithCompressionMethod(
                std::move(uri_and_buf.second),
                compression_method,
                static_cast<int>(getContext()->getSettingsRef()[Setting::zstd_window_log_max]),
                getContext()->getSettingsRef()[Setting::snappy_mode]);

            if (is_event_stream)
            {
                auto event_reader = createEventStreamReader(*buf, content_type, format.value_or(""));
                buf = std::make_unique<EventStreamPayloadReadBuffer>(
                    std::move(buf), std::move(event_reader), formatHasHeader(format.value_or("")));
            }

            return {std::move(buf), std::nullopt, format};
        }

        void setNumRowsToLastFile(size_t num_rows) override
        {
            /// The inferred schema and the row count depend on the request body, but the schema
            /// cache key does not account for it, so caching would cross-contaminate entries for
            /// different bodies. Skip the cache entirely for body-carrying (POST) requests.
            if (body_callback)
                return;

            if (is_event_stream || !getContext()->getSettingsRef()[Setting::schema_inference_use_cache_for_url])
                return;

            auto key = getKeyForSchemaCache(current_url_option, *format, format_settings, getContext());
            StorageURL::getSchemaCache(getContext()).addNumRows(key, num_rows);
        }

        void setSchemaToLastFile(const ColumnsDescription & columns) override
        {
            /// See setNumRowsToLastFile: do not cache schemas that depend on a request body.
            if (body_callback)
                return;

            if (is_event_stream || !getContext()->getSettingsRef()[Setting::schema_inference_use_cache_for_url])
                return;

            auto key = getKeyForSchemaCache(current_url_option, *format, format_settings, getContext());
            StorageURL::getSchemaCache(getContext()).addColumns(key, columns);
        }

        void setFormatName(const String & format_name) override
        {
            format = format_name;
        }

        String getLastFilePath() const override
        {
            /// `current_url_option` is kept raw for requests and schema cache keys, but the diagnostic
            /// path can reach the client, server log and `system.query_log`, so mask credentials here.
            String masked = current_url_option;
            maskURICredentials(masked);
            return masked;
        }

        /// Another request for an event stream gets other events.
        bool supportsLastReadBufferRecreation() const override { return !is_event_stream; }

        std::unique_ptr<ReadBuffer> recreateLastReadBuffer() override
        {
            chassert(current_index > 0 && current_index <= url_options_to_check.size());
            auto first_option = url_options_to_check[current_index - 1].cbegin();
            auto uri_and_buf = StorageURLSource::getFirstAvailableURIAndReadBuffer(
                first_option,
                url_options_to_check[current_index - 1].cend(),
                getContext(),
                {},
                http_method,
                body_callback,
                getHTTPTimeouts(getContext()),
                credentials,
                headers,
                false,
                false,
                format_settings,
                check_redirect_access ? makeRedirectAccessCheck(getContext()) : nullptr);

            return wrapReadBufferWithCompressionMethod(
                std::move(uri_and_buf.second), compression_method, static_cast<int>(getContext()->getSettingsRef()[Setting::zstd_window_log_max]),
                getContext()->getSettingsRef()[Setting::snappy_mode]);
        }

    private:
        /// Appends the next portion of addresses. Returns false once the producer is exhausted, which
        /// is the only way inference learns that there is nothing left to try.
        bool produceMoreURLs()
        {
            const size_t max_addresses = getContext()->getSettingsRef()[Setting::glob_expansion_max_elements];

            /// Everything within the limit has been tried, and there is more.
            if (limit_exceeded)
                throwTooManyAddressesForDescription(description, ',', '|', caller, max_addresses);

            const size_t size_before = url_options_to_check.size();
            const size_t addresses_before = buffered_addresses;

            /// As in the glob iterator: stay within the limit, and ask for one past it only when the
            /// caller has read everything that is allowed, so that it is the reader that hits it. The
            /// limit is on the addresses of both stages together, as for reading, so the failover
            /// options (`|`) of every URL count, not the URLs: `example-{1,2}-{1|2}` is four addresses.
            size_t target = std::min<size_t>(URL_GLOB_BATCH_SIZE, max_addresses - std::min(max_addresses, buffered_addresses));
            if (target == 0)
                target = 1;

            String url;
            while (buffered_addresses - addresses_before < target && url_producer(url))
            {
                /// The URL that crosses the limit is not buffered: inference may still stop at one of
                /// the addresses before it, and only if it does not, the next call reports the limit.
                /// This holds for a URL whose failover options alone exceed the limit as well, so they
                /// are counted without throwing before they are materialized, as in the glob iterator.
                const auto count = countReplicasOfShard(url, description, max_addresses, caller);
                if (!count || buffered_addresses + *count > max_addresses)
                {
                    limit_exceeded = true;
                    break;
                }
                auto options = getFailoverOptions(url, description, max_addresses, caller);
                buffered_addresses += options.size();
                url_options_to_check.push_back(std::move(options));
            }

            if (url_options_to_check.size() == size_before && limit_exceeded)
                throwTooManyAddressesForDescription(description, ',', '|', caller, max_addresses);

            return url_options_to_check.size() != size_before;
        }

        /// Examines the addresses appended since the previous scan: when the format is unknown it is
        /// looked for in the file names, and in `DEFAULT` mode the schema cache is consulted, in
        /// which case the cached columns are returned. Reading only starts once this found neither.
        std::optional<ColumnsDescription> scanNewURLOptions()
        {
            if (!format)
            {
                for (size_t i = scanned_options; i < url_options_to_check.size(); ++i)
                {
                    for (const auto & url : url_options_to_check[i])
                    {
                        auto format_from_file_name = FormatFactory::instance().tryGetFormatFromFileName(url);
                        /// Use this format only if we have a schema reader for it.
                        if (format_from_file_name && FormatFactory::instance().checkIfFormatHasAnySchemaReader(*format_from_file_name))
                        {
                            format = format_from_file_name;
                            break;
                        }
                    }
                }
            }

            std::optional<ColumnsDescription> cached_columns;
            if (getContext()->getSettingsRef()[Setting::schema_inference_mode] == SchemaInferenceMode::DEFAULT)
            {
                for (size_t i = scanned_options; i < url_options_to_check.size() && !cached_columns; ++i)
                    cached_columns = tryGetColumnsFromCache(url_options_to_check[i]);
            }

            scanned_options = url_options_to_check.size();
            return cached_columns;
        }

        std::optional<ColumnsDescription> tryGetColumnsFromCache(const Strings & urls)
        {
            auto context = getContext();
            /// The response (and thus the inferred schema) depends on the request body, but the
            /// schema cache key does not include it, so a cached schema for the same URL with a
            /// different body would be wrong. Never read from the cache for body-carrying requests.
            if (body_callback)
                return std::nullopt;

            if (is_event_stream || !context->getSettingsRef()[Setting::schema_inference_use_cache_for_url])
                return std::nullopt;
            if (check_redirect_access && !hasUnfilteredURLReadAccess(context))
                return std::nullopt;

            auto & schema_cache = StorageURL::getSchemaCache(getContext());
            for (const auto & url : urls)
            {
                auto get_last_mod_time = [&]() -> std::optional<time_t>
                {
                    auto last_mod_time = StorageURL::tryGetLastModificationTime(url, headers, body_callback, credentials, context, check_redirect_access);
                    /// Some URLs could not have Last-Modified header, in this case we cannot be sure that
                    /// data wasn't changed after adding it's schema to cache. Use schema from cache only if
                    /// special setting for this case is enabled.
                    if (!last_mod_time && !getContext()->getSettingsRef()[Setting::schema_inference_cache_require_modification_time_for_url])
                        return 0;
                    return last_mod_time;
                };

                if (format)
                {
                    auto cache_key = getKeyForSchemaCache(url, *format, format_settings, context);
                    if (auto columns = schema_cache.tryGetColumns(cache_key, get_last_mod_time))
                        return columns;
                }
                else
                {
                    /// If format is unknown, we can iterate through all possible input formats
                    /// and check if we have an entry with this format and this file in schema cache.
                    /// If we have such entry for some format, we can use this format to read the file.
                    for (const auto & format_name : FormatFactory::instance().getAllInputFormats())
                    {
                        auto cache_key = getKeyForSchemaCache(url, format_name, format_settings, context);
                        if (auto columns = schema_cache.tryGetColumns(cache_key, get_last_mod_time))
                        {
                            format = format_name;
                            return columns;
                        }
                    }
                }
            }

            return std::nullopt;
        }

        URLProducer url_producer;
        const String description;
        const RemoteDescriptionCaller caller;
        std::vector<std::vector<String>> url_options_to_check;
        /// The failover options of all URLs in `url_options_to_check`.
        size_t buffered_addresses = 0;
        /// The producer generated a URL whose options do not fit into the limit any more.
        bool limit_exceeded = false;
        size_t current_index = 0;
        size_t scanned_options = 0;
        String current_url_option;
        std::optional<String> format;
        const CompressionMethod & compression_method;
        const HTTPHeaderEntries & headers;
        std::function<void(WriteBuffer &)> body_callback;
        std::string http_method;
        Poco::Net::HTTPBasicCredentials credentials;
        const std::optional<FormatSettings> & format_settings;
        const bool check_redirect_access;
        const bool is_event_stream;
    };
}

std::pair<ColumnsDescription, String> IStorageURLBase::getTableStructureAndFormatFromDataImpl(
    std::optional<String> format,
    const String & uri,
    CompressionMethod compression_method,
    const HTTPHeaderEntries & headers,
    const Body & body,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context,
    const RemoteDescriptionCaller & caller,
    bool check_redirect_access,
    bool structure_is_required)
{
    context->getRemoteHostFilter().checkURL(parseURI(uri));
    /// Enforce <http_forbid_headers> before any network access. This is the single funnel for
    /// schema inference (StorageURL ctor, StorageURLCluster, TableFunctionURL analysis), so the
    /// check here also covers the DESCRIBE / INSERT..SELECT / format-detection paths that never
    /// reach the StorageURL ctor body. The check takes a mutable reference, so validate a copy.
    context->getHTTPHeaderFilter().checkHeaders(headers);

    if (check_redirect_access)
        checkReadAccessForURLGlob(uri, context, caller);

    Poco::Net::HTTPBasicCredentials credentials;

    URLProducer url_producer;
    if (urlWithGlobs(uri))
    {
        auto generator = std::make_shared<RemoteDescriptionGenerator>(
            uri, 0, uri.size(), ',', context->getSettingsRef()[Setting::glob_expansion_max_elements], caller, '|');
        url_producer = [generator](String & out) { return generator->next(out); };
    }
    else
    {
        url_producer = [uri, done = false](String & out) mutable
        {
            if (done)
                return false;
            done = true;
            out = uri;
            return true;
        };
    }

    URLReadBufferIterator read_buffer_iterator(url_producer, uri, format, compression_method, headers, body, format_settings, context, caller, check_redirect_access);
    auto schema_settings = format_settings;
    if (isEventStreamExpected(format_settings, context))
    {
        if (!schema_settings)
            schema_settings = getFormatSettings(context);
        disableHeaderDetection(*schema_settings);
    }

    if (format)
        return {readSchemaFromFormat(*format, schema_settings, read_buffer_iterator, context), *format};
    return detectFormatAndReadSchema(schema_settings, read_buffer_iterator, context, structure_is_required);
}

ColumnsDescription IStorageURLBase::getTableStructureFromData(
    const String & format,
    const String & uri,
    CompressionMethod compression_method,
    const HTTPHeaderEntries & headers,
    const Body & body,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context,
    const RemoteDescriptionCaller & caller,
    bool check_redirect_access)
{
    return getTableStructureAndFormatFromDataImpl(format, uri, compression_method, headers, body, format_settings, context, caller, check_redirect_access).first;
}

std::pair<ColumnsDescription, String> IStorageURLBase::getTableStructureAndFormatFromData(
    const String & uri,
    CompressionMethod compression_method,
    const HTTPHeaderEntries & headers,
    const Body & body,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context,
    const RemoteDescriptionCaller & caller,
    bool check_redirect_access,
    bool structure_is_required)
{
    return getTableStructureAndFormatFromDataImpl(
        std::nullopt, uri, compression_method, headers, body, format_settings, context, caller, check_redirect_access, structure_is_required);
}

bool IStorageURLBase::supportsSubsetOfColumns(const ContextPtr & context) const
{
    return FormatFactory::instance().checkIfFormatSupportsSubsetOfColumns(format_name, context, format_settings);
}

bool IStorageURLBase::supportsPrewhere() const
{
    return supports_prewhere;
}

bool IStorageURLBase::canMoveConditionsToPrewhere() const
{
    return supports_prewhere;
}

std::optional<NameSet> IStorageURLBase::supportedPrewhereColumns() const
{
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    return metadata_snapshot->getColumnsWithoutDefaultExpressions(/*exclude=*/ hive_partition_columns_to_read_from_file_path);
}

IStorage::ColumnSizeByName IStorageURLBase::getColumnSizes() const
{
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    return metadata_snapshot->getFakeColumnSizes();
}

bool IStorageURLBase::prefersLargeBlocks() const
{
    /// Asked before `write`, which refuses a table whose format is unresolved.
    return format_name != "auto" && FormatFactory::instance().checkIfOutputFormatPrefersLargeBlocks(format_name);
}

void IStorageURLBase::checkFormatResolved(const ContextPtr & context) const
{
    if (format_name != "auto")
        return;

    /// Throws the reason why the detection failed when the table was loaded.
    getTableStructureAndFormatFromData(
        uri, compression_method, headers, body, format_settings, context, glob_caller, check_redirect_access, /*structure_is_required=*/false);
    throw Exception(
        ErrorCodes::CANNOT_DETECT_FORMAT,
        "The format of table {0} was not detected when the table was loaded. "
        "It can be detected now: run DETACH TABLE {0} and ATTACH TABLE {0}",
        getStorageID().getFullTableName());
}

bool IStorageURLBase::parallelizeOutputAfterReading(ContextPtr context) const
{
    /// `Resize` asks for the next block before the last one is processed. If the query has a single CPU slot,
    /// its only thread would wait for that block first.
    if (areBlocksEndedByTime(format_settings, context))
        return false;

    return FormatFactory::instance().checkParallelizeOutputAfterReading(format_name, context, format_settings);
}

size_t IStorageURLBase::getMaxReadStreams(size_t num_streams, ContextPtr context)
{
    if (distributed_processing)
        return num_streams;

    if (!urlWithGlobs(uri))
        return 1;

    return std::min(num_streams, static_cast<size_t>(context->getSettingsRef()[Setting::glob_expansion_max_elements]));
}

class ReadFromURL : public SourceStepWithFilter
{
public:
    std::string getName() const override { return "ReadFromURL"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;
    void applyFilters(ActionDAGNodes added_filter_nodes) override;
    void updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value) override;
    bool canUpdatePrewhereInfoMultipleTimes() const override { return false; }

    bool supportsMinMaxFromStatistics() const override;
    void setMinMaxFromStatistics() override { read_min_max_from_statistics = true; }

    bool canRemoveUnusedColumns() const override
    {
        return canRemoveUnusedPrewhereInputsFromFormatInfo(info, query_info.row_level_filter);
    }

    RemoveUnusedColumnsResult removeUnusedColumns(
        const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & /*inputs*/) override
    {
        auto dropped_output_positions = removeUnusedPrewhereInputsFromFormatInfo(info, query_info.row_level_filter, unneeded_output_positions);
        if (!dropped_output_positions)
            return {};

        query_info.prewhere_info = info.prewhere_info;
        output_header = std::make_shared<const Block>(info.source_header);
        return {true, std::move(*dropped_output_positions)};
    }

    /// The format reader can apply `FormatFilterInfo::top_k_filter` only to a column it reads from the file.
    bool supportsTopKDynamicFilter(const ColumnWithTypeAndName & sort_column) const override;
    void setTopKFilter(std::shared_ptr<const FormatTopKFilterInfo> info_) override { top_k_filter = std::move(info_); }

    bool canSkipDataByFilterOn(const ColumnWithTypeAndName & column) const override;

    ReadFromURL(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        Block sample_block,
        std::shared_ptr<IStorageURLBase> storage_,
        std::vector<String> * uri_options_,
        ReadFromFormatInfo info_,
        const bool need_only_count_,
        std::vector<std::pair<std::string, std::string>> read_uri_params_,
        std::function<void(WriteBuffer &)> read_post_data_callback_,
        size_t max_block_size_,
        size_t num_streams_)
        : SourceStepWithFilter(std::make_shared<const Block>(std::move(sample_block)), column_names_, query_info_, storage_snapshot_, context_)
        , storage(std::move(storage_))
        , uri_options(uri_options_)
        , info(std::move(info_))
        , need_only_count(need_only_count_ && !storage->event_stream_columns)
        , read_uri_params(std::move(read_uri_params_))
        , read_post_data_callback(std::move(read_post_data_callback_))
        , max_block_size(max_block_size_)
        , num_streams(num_streams_)
        , max_num_streams(num_streams_)
    {
    }

private:
    std::shared_ptr<IStorageURLBase> storage;
    std::vector<String> * uri_options;

    ReadFromFormatInfo info;
    const bool need_only_count;
    std::vector<std::pair<std::string, std::string>> read_uri_params;
    std::function<void(WriteBuffer &)> read_post_data_callback;

    size_t max_block_size;
    size_t num_streams;
    const size_t max_num_streams;

    std::shared_ptr<StorageURLSource::IteratorWrapper> iterator_wrapper;
    bool is_url_with_globs = false;
    bool is_empty_glob = false;
    bool read_min_max_from_statistics = false;
    /// The number of URLs to read, if it is known before reading, for `RowsToReadTotal`.
    std::optional<size_t> num_uris;
    std::shared_ptr<const FormatTopKFilterInfo> top_k_filter;

    void createIterator(const ActionsDAG::Node * predicate);
};

bool ReadFromURL::supportsMinMaxFromStatistics() const
{
    return boost::iequals(storage->format_name, "Parquet") && !need_only_count && !storage->event_stream_columns
        && !filter_actions_dag && !query_info.prewhere_info && !query_info.row_level_filter
        && info.formatReturnsColumnsUnchanged(*getOutputHeader());
}

bool ReadFromURL::supportsTopKDynamicFilter(const ColumnWithTypeAndName & sort_column) const
{
    if (!formatSupportsTopKDynamicFilter(
            storage->format_name, sort_column.type, storage->format_settings ? *storage->format_settings : getFormatSettings(getContext())))
        return false;

    /// With a structure of only Hive partition columns the format reads them from the file, while the
    /// query takes their values from the path, so the reader would compare other values than the
    /// ones the threshold is made from.
    if (info.formatReadsHivePartitionColumns())
        return false;

    /// The output header is broader than what the format reads: Hive partition columns (from the
    /// path) and virtual columns (`_path`, `_file`, ...) are added after the format has produced its
    /// chunk, so the reader could never compare them against the threshold.
    const auto * format_column = info.format_header.findByName(sort_column.name);
    if (!format_column || !format_column->type->equals(*sort_column.type))
        return false;

    /// A column with a `DEFAULT` / `MATERIALIZED` / `ALIAS` expression is recomputed above the format
    /// by `AddingDefaultsTransform` for the values the reader reported as missing, so the threshold
    /// would come from other values than the ones the reader compares against it.
    return !info.columns_description.hasDefault(sort_column.name) && !info.defaultsDependOnTheirBlock(getContext());
}

bool ReadFromURL::canSkipDataByFilterOn(const ColumnWithTypeAndName & column) const
{
    const auto settings = storage->format_settings ? *storage->format_settings : getFormatSettings(getContext());
    return formatSkipsDataByStatistics(storage->format_name, settings) && info.canSkipDataByStatisticsOf(column);
}

void ReadFromURL::applyFilters(ActionDAGNodes added_filter_nodes)
{
    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

    const ActionsDAG::Node * predicate = nullptr;
    if (filter_actions_dag)
        predicate = filter_actions_dag->getOutputs().at(0);

    if (formatNeedsEagerKeyConditionSets(storage->format_name))
        prepareEagerKeyConditionSets(
            filter_actions_dag,
            storage_snapshot, info.source_header,
            query_info.prewhere_info, query_info.row_level_filter, getContext());

    createIterator(predicate);
}

void ReadFromURL::updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value)
{
    info = updateFormatPrewhereInfo(info, prewhere_info_value);
    query_info.prewhere_info = prewhere_info_value;
    output_header = std::make_shared<const Block>(info.source_header);
}

void IStorageURLBase::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    size_t max_block_size,
    size_t num_streams)
{
    checkFormatResolved(local_context);

    if (distributed_processing && local_context->getSettingsRef()[Setting::max_streams_for_files_processing_in_cluster_functions])
        num_streams = clampClusterFunctionNumStreams(
            local_context->getSettingsRef()[Setting::max_streams_for_files_processing_in_cluster_functions]);

    auto params = getReadURIParams(column_names, storage_snapshot, query_info, local_context, processed_stage, max_block_size);
    auto read_from_format_info = prepareReadingFromFormat(
        column_names,
        storage_snapshot,
        local_context,
        supportsSubsetOfColumns(local_context),
        /*supports_tuple_elements=*/ supports_prewhere,
        PrepareReadingFromFormatHiveParams {file_columns, hive_partition_columns_to_read_from_file_path.getNameToTypeMap()});

    if (query_info.prewhere_info)
        read_from_format_info = updateFormatPrewhereInfo(read_from_format_info, query_info.prewhere_info);

    bool need_only_count = (query_info.optimize_trivial_count || (read_from_format_info.requested_columns.empty() && !read_from_format_info.prewhere_info))
        && local_context->getSettingsRef()[Setting::optimize_count_from_files]
        && !query_info.row_level_filter
        && !VirtualColumnUtils::hasRowDependentVirtualColumns(read_from_format_info.requested_virtual_columns);

    auto read_post_data_callback = getReadPOSTDataCallback(
        read_from_format_info.columns_description.getNamesOfPhysical(),
        read_from_format_info.columns_description,
        query_info,
        local_context,
        processed_stage,
        max_block_size);

    auto this_ptr = std::static_pointer_cast<IStorageURLBase>(shared_from_this());

    auto reading = std::make_unique<ReadFromURL>(
        column_names,
        query_info,
        storage_snapshot,
        local_context,
        read_from_format_info.source_header,
        std::move(this_ptr),
        nullptr,
        std::move(read_from_format_info),
        need_only_count,
        std::move(params),
        std::move(read_post_data_callback),
        max_block_size,
        num_streams);

    query_plan.addStep(std::move(reading));
}

void ReadFromURL::createIterator(const ActionsDAG::Node * predicate)
{
    if (iterator_wrapper || is_empty_glob)
        return;

    if (uri_options)
    {
        iterator_wrapper = std::make_shared<StorageURLSource::IteratorWrapper>([&, done = false]() mutable
        {
            if (done)
                return StorageURLSource::FailoverOptions{};
            done = true;
            return *uri_options;
        });
        num_uris = 1;

        return;
    }

    size_t max_addresses = context->getSettingsRef()[Setting::glob_expansion_max_elements];
    const auto & glob_caller = storage->glob_caller;
    is_url_with_globs = urlWithGlobs(storage->uri);

    if (storage->distributed_processing)
    {
        const bool check_task_access = storage->check_redirect_access && !hasUnfilteredURLReadAccess(context);
        iterator_wrapper = std::make_shared<StorageURLSource::IteratorWrapper>(
            [callback = context->getClusterFunctionReadTaskCallback(),
             max_addresses, caller = glob_caller, context = context, check_task_access]()
            {
                auto task = callback();
                if (!task || task->isEmpty())
                    return StorageURLSource::FailoverOptions{};
                /// The worker only knows its task, not the pattern of the initiator, which counts the
                /// failover options of every task against the limit before handing it out.
                auto options = parseRemoteDescription(task->path, 0, task->path.size(), '|', max_addresses, caller);
                if (check_task_access)
                    checkURLReadAccessForOptions(context, options);
                return options;
            });
    }
    else
    {
        if (storage->check_redirect_access)
            checkReadAccessForURLGlob(storage->uri, context, glob_caller);

        /// Iterate through disclosed URLs and make a source for each file. Even a URL
        /// without globs must go through this iterator: it applies a deferred `_path`
        /// / `_file` filter before the source opens the URL.
        auto virtual_columns = storage_snapshot->metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader).getNamesAndTypesList();
        if (storage->event_stream_columns)
            virtual_columns = virtual_columns.eraseNames(*storage->event_stream_columns);
        auto glob_iterator = std::make_shared<StorageURLSource::DisclosedGlobIterator>(storage->uri, is_url_with_globs, max_addresses, predicate, virtual_columns, info.hive_partition_columns_to_read_from_file_path, context, glob_caller, storage->format_settings);

        /// check if we filtered out all the paths
        if (glob_iterator->size() == 0)
        {
            is_empty_glob = true;
            return;
        }

        /// The failover options (`|`) of each URL are expanded here, as the URL is taken. The iterator
        /// has already counted them against the limit when it generated the URL, before the `_path` /
        /// `_file` filter, so the URLs the filter rejected count too.
        iterator_wrapper = std::make_shared<StorageURLSource::IteratorWrapper>(
            [glob_iterator, max_addresses, caller = glob_caller, uri = storage->uri]()
            {
                String next_uri = glob_iterator->next();
                if (next_uri.empty())
                    return StorageURLSource::FailoverOptions{};
                return getFailoverOptions(next_uri, uri, max_addresses, caller);
            });

        num_streams = std::min(num_streams, glob_iterator->sizeForStreams(num_streams));
        num_uris = glob_iterator->exactSize();
    }
}

void ReadFromURL::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & build_settings)
{
    createIterator(nullptr);
    const auto & settings = context->getSettingsRef();

    if (is_empty_glob)
    {
        pipeline.init(Pipe(std::make_shared<NullSource>(std::make_shared<const Block>(info.source_header))));
        return;
    }

    Pipes pipes;
    pipes.reserve(num_streams);

    auto parser_shared_resources = std::make_shared<FormatParserSharedResources>(settings, num_streams);
    auto format_filter_info = std::make_shared<FormatFilterInfo>(
        info.getFormatFilter(filter_actions_dag), context, nullptr, query_info.row_level_filter, query_info.prewhere_info);
    format_filter_info->min_max_from_statistics = read_min_max_from_statistics && supportsMinMaxFromStatistics();
    format_filter_info->need_row_numbers = VirtualColumnUtils::hasRowDependentVirtualColumns(info.requested_virtual_columns);
    format_filter_info->top_k_filter = top_k_filter;

    const bool count_in_one_chunk = need_only_count && readsOnlyRowCount(query_info, info);

    /// Only if the number of URLs is known before reading, see `RowsToReadTotal`.
    RowsToReadTotalPtr rows_to_read_total;
    if (num_uris && *num_uris)
        rows_to_read_total = std::make_shared<RowsToReadTotal>(*num_uris, getQueryInfo().trivial_limit);

    for (size_t i = 0; i < num_streams; ++i)
    {
        auto source = std::make_shared<StorageURLSource>(
            info,
            iterator_wrapper,
            storage->getReadMethod(),
            read_post_data_callback,
            storage->format_name,
            storage->format_settings,
            storage->getName(),
            context,
            max_block_size,
            getHTTPTimeouts(context),
            storage->compression_method,
            parser_shared_resources,
            format_filter_info,
            storage->headers,
            read_uri_params,
            is_url_with_globs,
            need_only_count,
            count_in_one_chunk,
            storage->getStorageID(),
            storage->check_redirect_access ? makeRedirectAccessCheck(context) : nullptr,
            rows_to_read_total,
            storage->event_stream_columns);

        pipes.emplace_back(std::move(source));
    }

    if (uri_options)
        std::shuffle(uri_options->begin(), uri_options->end(), thread_local_rng);

    auto pipe = Pipe::unitePipes(std::move(pipes));
    const bool parallelize_output = settings[Setting::parallelize_output_from_storages];
    /// `max_num_streams` is a read-parallelism request, not a thread budget.
    size_t resize_to = std::min(max_num_streams, build_settings.max_threads);
    /// A read that only counts rows passes on chunks without values (see `readsOnlyRowCount`): more streams would only start threads.
    if (count_in_one_chunk)
        resize_to = std::min(resize_to, pipe.numOutputPorts());
    if (parallelize_output && storage->parallelizeOutputAfterReading(context))
        resizeOutputAfterReading(pipe, resize_to, /* keep_streams = */ need_only_count, build_settings.min_outstreams_per_resize_after_split);

    if (pipe.empty())
        pipe = Pipe(std::make_shared<NullSource>(std::make_shared<const Block>(info.source_header)));

    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}


void StorageURLWithFailover::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    size_t max_block_size,
    size_t num_streams)
{
    auto params = getReadURIParams(column_names, storage_snapshot, query_info, local_context, processed_stage, max_block_size);
    auto read_from_format_info = prepareReadingFromFormat(
        column_names,
        storage_snapshot,
        local_context,
        supportsSubsetOfColumns(local_context),
        /*supports_tuple_elements=*/ supports_prewhere,
        PrepareReadingFromFormatHiveParams {file_columns, hive_partition_columns_to_read_from_file_path.getNameToTypeMap()});

    if (query_info.prewhere_info)
        read_from_format_info = updateFormatPrewhereInfo(read_from_format_info, query_info.prewhere_info);

    bool need_only_count = (query_info.optimize_trivial_count || (read_from_format_info.requested_columns.empty() && !read_from_format_info.prewhere_info))
        && local_context->getSettingsRef()[Setting::optimize_count_from_files]
        && !query_info.row_level_filter
        && !VirtualColumnUtils::hasRowDependentVirtualColumns(read_from_format_info.requested_virtual_columns);

    auto read_post_data_callback = getReadPOSTDataCallback(
        read_from_format_info.columns_description.getNamesOfPhysical(),
        read_from_format_info.columns_description,
        query_info,
        local_context,
        processed_stage,
        max_block_size);

    auto this_ptr = std::static_pointer_cast<StorageURL>(shared_from_this());

    auto reading = std::make_unique<ReadFromURL>(
        column_names,
        query_info,
        storage_snapshot,
        local_context,
        read_from_format_info.source_header,
        std::move(this_ptr),
        &uri_options,
        std::move(read_from_format_info),
        need_only_count,
        std::move(params),
        std::move(read_post_data_callback),
        max_block_size,
        num_streams);

    query_plan.addStep(std::move(reading));
}


SinkToStoragePtr IStorageURLBase::write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool /*async_insert*/)
{
    checkFormatResolved(context);

    const String write_method = http_method.empty() ? Poco::Net::HTTPRequest::HTTP_POST : http_method;

    bool has_wildcards = uri.contains(PartitionedSink::PARTITION_ID_WILDCARD);
    const auto * insert_query = dynamic_cast<const ASTInsertQuery *>(query.get());
    auto partition_by_ast = insert_query ? (insert_query->partition_by ? insert_query->partition_by : partition_by) : nullptr;
    bool is_partitioned_implementation = partition_by_ast && has_wildcards;

    if (is_partitioned_implementation)
    {
        auto partition_strategy = PartitionStrategyFactory::get(
            PartitionStrategyFactory::StrategyType::WILDCARD,
            partition_by_ast,
            metadata_snapshot->getColumns().getAll(),
            context,
            format_name,
            urlWithGlobs(uri),
            has_wildcards,
            /* partition_columns_in_data_file */true);

        return std::make_shared<PartitionedStorageURLSink>(
            partition_strategy,
            uri,
            format_name,
            format_settings,
            metadata_snapshot->getSampleBlock(),
            context,
            getHTTPTimeouts(context),
            compression_method,
            headers,
            write_method,
            getPartitionedWriteAccessCheck());
    }

    return std::make_shared<StorageURLSink>(
        uri,
        format_name,
        format_settings,
        metadata_snapshot->getSampleBlock(),
        context,
        getHTTPTimeouts(context),
        compression_method,
        headers,
        write_method);
}

SchemaCache & IStorageURLBase::getSchemaCache(const ContextPtr & context)
{
    static SchemaCache schema_cache(context->getConfigRefSlow().getUInt("schema_inference_cache_max_elements_for_url", DEFAULT_SCHEMA_CACHE_ELEMENTS));
    return schema_cache;
}

std::optional<time_t> IStorageURLBase::tryGetLastModificationTime(
    const String & url,
    const HTTPHeaderEntries & headers,
    const std::function<void(WriteBuffer &)> & write_body_callback,
    const Poco::Net::HTTPBasicCredentials & credentials,
    const ContextPtr & context,
    bool check_redirect_access)
{
    const auto & settings = context->getSettingsRef();

    auto uri = parseURI(url, settings[Setting::enable_url_encoding]);

    auto buf = BuilderRWBufferFromHTTP(uri)
                   .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                   .withSettings(context->getReadSettings())
                   .withTimeouts(getHTTPTimeouts(context))
                   .withHostFilter(&context->getRemoteHostFilter())
                   .withHeaderFilter(&context->getHTTPHeaderFilter())
                   .withBufSize(settings[Setting::max_read_buffer_size])
                   .withRedirects(settings[Setting::max_http_get_redirects])
                   .withRedirectCallback(check_redirect_access ? makeRedirectAccessCheck(context) : nullptr)
                   .withEnableUrlEncoding(settings[Setting::enable_url_encoding])
                   .withHeaders(headers)
                   .withOutCallback(write_body_callback)
                   .create(credentials);

    return buf->tryGetLastModificationTime();
}

StorageURL::StorageURL(
    const String & uri_,
    const StorageID & table_id_,
    const String & format_name_,
    const std::optional<FormatSettings> & format_settings_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    const ContextPtr & context_,
    const String & compression_method_,
    HTTPHeaderEntries headers_,
    Body body_,
    const String & http_method_,
    ASTPtr partition_by_,
    bool distributed_processing_,
    const RemoteDescriptionCaller & glob_caller_,
    bool is_replayed_definition_,
    bool check_redirect_access_,
    bool may_keep_format_unresolved_)
    : IStorageURLBase(
        uri_,
        context_,
        table_id_,
        format_name_,
        format_settings_,
        columns_,
        constraints_,
        comment,
        compression_method_,
        std::move(headers_),
        std::move(body_),
        http_method_,
        partition_by_,
        distributed_processing_,
        glob_caller_,
        check_redirect_access_,
        may_keep_format_unresolved_)
    , is_replayed_definition(is_replayed_definition_)
{
    context_->getRemoteHostFilter().checkURL(parseURI(uri));
    /// Skipped for a stored definition so that a forbidden header does not stop the table from loading; requests check it.
    if (!is_replayed_definition)
        context_->getHTTPHeaderFilter().checkHeaders(headers);
}


StorageURLWithFailover::StorageURLWithFailover(
    const std::vector<String> & uri_options_,
    const StorageID & table_id_,
    const String & format_name_,
    const std::optional<FormatSettings> & format_settings_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const ContextPtr & context_,
    const String & compression_method_)
    : StorageURL("", table_id_, format_name_, format_settings_, columns_, constraints_, String{}, context_, compression_method_)
{
    for (const auto & uri_option : uri_options_)
    {
        Poco::URI poco_uri(uri_option);
        context_->getRemoteHostFilter().checkURL(poco_uri);
        LOG_DEBUG(getLogger("StorageURLDistributed"), "Adding URL option: {}", uri_option);
        uri_options.emplace_back(uri_option);
    }
}

StorageURLSink::~StorageURLSink()
{
    if (isCancelled())
        cancelBuffers();
}

FormatSettings StorageURL::getFormatSettingsFromArgs(const StorageFactory::Arguments & args)
{
    // Use format settings from global server context + settings from
    // the SETTINGS clause of the create query. Settings from current
    // session and user are ignored.
    FormatSettings format_settings;
    if (args.storage_def->settings)
    {
        Settings settings = args.getContext()->getSettingsCopy();

        // Applying the changes validates the values, not the names.
        settings.applyChanges(args.storage_def->settings->changes);

        format_settings = getFormatSettings(args.getContext(), settings);
    }
    else
    {
        format_settings = getFormatSettings(args.getContext());
    }

    return format_settings;
}

size_t StorageURL::evalArgsAndCollectHeadersAndBody(
    ASTs & url_function_args,
    HTTPHeaderEntries & header_entries,
    Body & body_entry,
    const ContextPtr & context,
    bool evaluate_arguments)
{
    ASTs::iterator headers_it = url_function_args.end();
    ASTs::iterator body_it = url_function_args.end();
    size_t first_key_value_index = url_function_args.size();

    for (auto arg_it = url_function_args.begin(); arg_it != url_function_args.end(); ++arg_it)
    {
        const auto * ast_as_function = (*arg_it)->as<ASTFunction>();
        if (ast_as_function && ast_as_function->name == "headers")
        {
            if (headers_it != url_function_args.end())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "URL table function can have only one key-value argument: headers=(). {}",
                    bad_arguments_error_message);

            const auto * headers_function_args_expr = assert_cast<const ASTExpressionList *>(ast_as_function->arguments.get());
            auto headers_function_args = headers_function_args_expr->children;

            for (auto & header_arg : headers_function_args)
            {
                const auto * header_ast = header_arg->as<ASTFunction>();
                if (!header_ast || header_ast->name != "equals")
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Headers argument is incorrect. {}", bad_arguments_error_message);

                const auto * header_args_expr = assert_cast<const ASTExpressionList *>(header_ast->arguments.get());
                auto header_args = header_args_expr->children;
                if (header_args.size() != 2)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS, "Headers argument is incorrect: expected 2 arguments, got {}", header_args.size());

                auto ast_literal = evaluateConstantExpressionOrIdentifierAsLiteral(header_args[0], context);
                auto arg_name_value = ast_literal->as<ASTLiteral>()->value;
                if (arg_name_value.getType() != Field::Types::Which::String)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected string as header name");
                auto arg_name = arg_name_value.safeGet<String>();

                ast_literal = evaluateConstantExpressionOrIdentifierAsLiteral(header_args[1], context);
                auto arg_value = ast_literal->as<ASTLiteral>()->value;
                if (arg_value.getType() != Field::Types::Which::String)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected string as header value");

                header_entries.emplace_back(arg_name, arg_value.safeGet<String>());
            }

            headers_it = arg_it;

            continue;
        }

        if (ast_as_function && ast_as_function->name == "body")
        {
            if (body_it != url_function_args.end())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "URL table function can have only one body=() argument. {}",
                    bad_arguments_error_message);

            const auto * body_function_args_expr = assert_cast<const ASTExpressionList *>(ast_as_function->arguments.get());
            const auto & body_function_args = body_function_args_expr->children;

            if (body_function_args.empty() || body_function_args.size() > 2)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "URL table function body=() argument expects 1 or 2 arguments: body(content[, format]). {}",
                    bad_arguments_error_message);

            const auto & input_argument = body_function_args[0];
            if (input_argument->as<ASTSubquery>())
            {
                /// Defer execution: keep the parsed query, evaluate it only when a request is being sent.
                body_entry.query = input_argument;
                if (body_function_args.size() == 2)
                {
                    auto ast_literal = evaluateConstantExpressionOrIdentifierAsLiteral(body_function_args[1], context);
                    auto format_value = ast_literal->as<ASTLiteral>()->value;
                    if (format_value.getType() != Field::Types::Which::String)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected string as format argument of body()");
                    body_entry.format = format_value.safeGet<String>();

                    /// Validate the output format of body() eagerly, while parsing the arguments, so that
                    /// an invalid format fails before any HTTP request is created. Otherwise the format is
                    /// first checked inside the request callback (see `Body::makeCallback`), which runs only
                    /// after `ReadWriteBufferFromHTTP` has already sent the `POST` to the remote server, so an
                    /// invalid local argument would produce remote side effects. An empty format means the
                    /// default (`JSONLines`), which is applied in `Body::makeCallback`, so skip it here.
                    if (!body_entry.format.empty())
                    {
                        FormatFactory::instance().checkFormatName(body_entry.format);
                        if (!FormatFactory::instance().isOutputFormat(body_entry.format))
                            throw Exception(
                                ErrorCodes::FORMAT_IS_NOT_SUITABLE_FOR_OUTPUT,
                                "Format '{}' specified in the body() argument of the url table function is not suitable for output",
                                body_entry.format);
                    }
                }
            }
            else
            {
                if (body_function_args.size() != 1)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "URL table function body=() with a constant string accepts a single argument; format applies to subqueries only");

                /// Do not turn a bare identifier into a string, as it is done for the other arguments: it is more likely a
                /// reference to an alias (e.g. from `WITH`) than the intended payload, and sending its name silently would be wrong.
                auto ast_literal = hideSecretsInBodyErrors(
                    "evaluate", [&] { return evaluateConstantExpressionAsLiteral(input_argument, context); });
                auto literal_value = ast_literal->as<ASTLiteral>()->value;
                if (literal_value.getType() != Field::Types::Which::String)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected string as body argument");
                body_entry.literal = literal_value.safeGet<String>();
            }

            body_it = arg_it;
            continue;
        }

        if (ast_as_function && ast_as_function->name == "equals")
        {
            /// The request body is passed as `body(...)`. A `body = ...` argument would be evaluated as an expression
            /// later, and its errors print the payload, which may contain secrets, so reject it here without the value.
            const auto * key_value_args = ast_as_function->arguments ? ast_as_function->arguments->as<ASTExpressionList>() : nullptr;
            if (key_value_args && key_value_args->children.size() == 2)
            {
                const auto * key = key_value_args->children[0]->as<ASTIdentifier>();
                if (key && !key->compound() && key->name() == "body")
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The request body of the URL table function is passed as `body(...)`, not as `body = ...`. "
                        "The value is not shown, because it may contain secrets");
            }

            if (first_key_value_index == url_function_args.size())
                first_key_value_index = arg_it - url_function_args.begin();
            continue;
        }

        if (evaluate_arguments)
            (*arg_it) = evaluateConstantExpressionOrIdentifierAsLiteral((*arg_it), context);
    }

    /// Callers index the positional arguments and require the key-value arguments to stay the tail of the list, so
    /// `body(...)` and `headers(...)` (in this order) belong at the end of the positional block, right before the
    /// first key-value argument. They may sit on either side of it.
    const bool has_body = body_it != url_function_args.end();
    const bool has_headers = headers_it != url_function_args.end();
    if (!has_body && !has_headers)
        return url_function_args.size();

    ASTs extras;
    if (has_body)
        extras.push_back(*body_it);
    if (has_headers)
        extras.push_back(*headers_it);

    ASTs positional;
    ASTs key_values;
    for (size_t i = 0; i < url_function_args.size(); ++i)
    {
        auto it = url_function_args.begin() + i;
        if (it == body_it || it == headers_it)
            continue;
        if (i < first_key_value_index)
            positional.push_back(std::move(*it));
        else
            key_values.push_back(std::move(*it));
    }

    const size_t num_extras = extras.size();
    url_function_args = std::move(positional);
    url_function_args.insert(url_function_args.end(), std::make_move_iterator(extras.begin()), std::make_move_iterator(extras.end()));
    url_function_args.insert(url_function_args.end(), std::make_move_iterator(key_values.begin()), std::make_move_iterator(key_values.end()));
    return url_function_args.size() - num_extras;
}


void StorageURL::processNamedCollectionResult(Configuration & configuration, const NamedCollection & collection)
{
    validateNamedCollection(collection, required_configuration_keys, optional_configuration_keys, isNamedCollectionHeaderKey);

    configuration.url = collection.get<String>("url");
    configuration.headers = getHeadersFromNamedCollection(collection);

    configuration.http_method = collection.getOrDefault<String>("http_method", collection.getOrDefault<String>("method", ""));
    if (!configuration.http_method.empty() && configuration.http_method != Poco::Net::HTTPRequest::HTTP_POST
        && configuration.http_method != Poco::Net::HTTPRequest::HTTP_PUT)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "HTTP method can be POST or PUT (current: {}). For insert default is POST, for select GET",
            configuration.http_method);

    configuration.format = collection.getOrDefault<String>("format", "auto");
    configuration.compression_method = collection.getOrDefault<String>("compression_method", collection.getOrDefault<String>("compression", "auto"));
    configuration.structure = collection.getOrDefault<String>("structure", "auto");
}

/// RFC 3986 Section 5.2.4: Remove dot segments ("." and "..") from an absolute path.
/// E.g. "/dir/../a.csv" → "/a.csv", "/dir/./a.csv" → "/dir/a.csv".
static String removeDotSegments(const String & path)
{
    /// Fast path: no dot segments present.
    if (!path.contains("/."))
        return path;

    /// Split the path into segments and process each one.
    std::vector<String> segments;
    size_t pos = 0;

    while (pos < path.size())
    {
        /// Each segment runs from a '/' to the next '/' (exclusive) or end of string.
        size_t next = path.find('/', pos + 1);
        if (next == String::npos)
            next = path.size();

        String segment = path.substr(pos, next - pos);
        pos = next;

        if (segment == "/.")
        {
            /// Current-directory segment: skip, but preserve trailing slash at end of path.
            if (pos == path.size())
                segments.emplace_back("/");
        }
        else if (segment == "/..")
        {
            /// Parent-directory segment: go up one level.
            if (!segments.empty())
                segments.pop_back();
            /// At end of path, preserve trailing slash.
            if (pos == path.size())
                segments.emplace_back("/");
        }
        else
        {
            segments.push_back(std::move(segment));
        }
    }

    if (segments.empty())
        return "/";

    String result;
    for (const auto & seg : segments)
        result += seg;
    return result;
}

/// Apply dot-segment normalization to the path portion of a full URL.
/// The authority_start parameter is the position right after "://".
static String normalizeDotSegmentsInURL(const String & url, size_t authority_start)
{
    /// Find where the path starts (first '/' after the authority).
    auto path_start = url.find('/', authority_start);
    if (path_start == String::npos)
        return url;

    /// Find where the path ends (before '?' or '#').
    size_t path_end = url.size();
    for (size_t i = path_start; i < url.size(); ++i)
    {
        if (url[i] == '?' || url[i] == '#')
        {
            path_end = i;
            break;
        }
    }

    String path = url.substr(path_start, path_end - path_start);

    /// Fast check: no dot segments.
    if (!path.contains("/."))
        return url;

    String normalized = removeDotSegments(path);
    return url.substr(0, path_start) + normalized + url.substr(path_end);
}

/// Returns true if the URL has a userinfo component (`user[:password]@`) in its authority part.
/// Used to avoid persisting credentials into the CREATE TABLE AST when materializing a URL
/// resolved through `url_base`.
static bool urlHasUserInfo(const String & url)
{
    auto scheme_end = url.find("://");
    if (scheme_end == String::npos)
        return false;
    auto authority_start = scheme_end + 3;
    auto authority_end = url.find_first_of("/?#", authority_start);
    auto at_pos = url.find('@', authority_start);
    if (at_pos == String::npos)
        return false;
    return authority_end == String::npos || at_pos < authority_end;
}

bool StorageURL::isAbsoluteURL(const String & url)
{
    /// A scheme is [A-Za-z][A-Za-z0-9+.-]*: per RFC 3986.
    /// We check that the colon appears before any '/', '?', or '#' to avoid false positives
    /// from embedded URLs in query parameters (e.g. "data.csv?next=https://other/a").
    /// The scheme must be followed by "//": a name whose first path segment contains a colon
    /// (e.g. `report:2026.csv`) technically parses as a URI with the scheme `report`, but every
    /// scheme supported here uses the `scheme://` form, so such a name is not a usable absolute
    /// URL. Per RFC 3986 it would have to be written as `./report:2026.csv` to be a relative
    /// reference; instead of demanding that, it is resolved against the base as a relative path.
    if (url.empty() || !std::isalpha(static_cast<unsigned char>(url[0])))
        return false;

    auto colon_pos = url.find(':');
    auto first_special = url.find_first_of("/?#");
    if (colon_pos == String::npos || (first_special != String::npos && colon_pos > first_special))
        return false;

    /// Verify all characters before the colon are valid scheme characters.
    for (size_t i = 1; i < colon_pos; ++i)
    {
        char c = url[i];
        if (!std::isalnum(static_cast<unsigned char>(c)) && c != '+' && c != '-' && c != '.')
            return false;
    }
    return url.compare(colon_pos + 1, 2, "//") == 0;
}

String StorageURL::resolveURLBase(const String & url, const String & base, const String & base_setting_name)
{
    if (base.empty())
        return url;

    /// Empty relative reference per RFC 3986: return the base URI without the fragment.
    if (url.empty())
    {
        auto fragment_pos = base.find('#');
        return (fragment_pos == String::npos) ? base : base.substr(0, fragment_pos);
    }

    /// If the URL already contains a scheme at the beginning, return as-is.
    if (isAbsoluteURL(url))
        return url;

    auto scheme_end = base.find("://");
    /// Not echoed back: the value can carry a credential, and password masking anchors on the `://` it lacks.
    if (scheme_end == String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `{}` setting must contain a scheme (e.g. https://)", base_setting_name);

    /// Find the boundary of the path component in the base URL (before '?' or '#').
    auto authority_start = scheme_end + 3; /// skip "://"
    auto query_or_fragment = base.find_first_of("?#", authority_start);
    /// The part of the base URL up to (but not including) the query/fragment.
    auto base_before_query = (query_or_fragment == String::npos) ? base : base.substr(0, query_or_fragment);

    /// Scheme-relative URL: //host/path → prepend scheme from base.
    /// Dot segments in the path are normalized per RFC 3986.
    if (url.starts_with("//"))
    {
        /// A `file://` base has no meaningful authority, and a reference like `//tmp/data.csv` is
        /// a POSIX absolute path with redundant leading slashes rather than a scheme-relative
        /// reference. Taking the scheme-relative branch would produce `file://tmp/data.csv` -- a
        /// path relative to the user files directory -- silently reading the wrong file. Collapse
        /// the leading slashes and resolve to an absolute local path, preserving the semantics
        /// that the `Filesystem` database had for absolute paths.
        String scheme = base.substr(0, scheme_end);
        boost::to_lower(scheme);
        if (scheme == "file")
        {
            auto non_slash = url.find_first_not_of('/');
            String path = "/" + (non_slash == String::npos ? String{} : url.substr(non_slash));
            return normalizeDotSegmentsInURL(base.substr(0, scheme_end + 3) + path, scheme_end + 3);
        }

        String merged = base.substr(0, scheme_end + 1) + url;
        return normalizeDotSegmentsInURL(merged, scheme_end + 3);
    }

    /// Host-relative URL: /path → use scheme and authority from base.
    /// Dot segments in the path are normalized per RFC 3986.
    if (url.starts_with("/"))
    {
        auto authority_end = base_before_query.find('/', authority_start);
        String merged = (authority_end == String::npos)
            ? base_before_query + url
            : base_before_query.substr(0, authority_end) + url;
        return normalizeDotSegmentsInURL(merged, authority_start);
    }

    /// Query-only relative reference: ?query → append to full base path (before any existing query/fragment).
    if (url.starts_with("?"))
        return base_before_query + url;

    /// Fragment-only relative reference: #frag → append to base URL preserving the query string.
    /// Only strip any existing fragment from the base, keep everything else.
    if (url.starts_with("#"))
    {
        auto existing_fragment = base.find('#', authority_start);
        auto base_without_fragment = (existing_fragment == String::npos) ? base : base.substr(0, existing_fragment);
        return base_without_fragment + url;
    }

    /// An authority-less base like `file://` resolves a path-relative reference by simple
    /// concatenation: `file://` + `data.csv` = `file://data.csv`, which the `file://` scheme
    /// treats as a path relative to the user_files directory (the current directory in
    /// clickhouse-local). Dot segments are kept as-is (`file://` + `../a.csv` = `file://../a.csv`),
    /// the target engine resolves them against its own base directory. Strict RFC 3986 merging
    /// would produce `file:///data.csv` -- an absolute path -- making relative references
    /// useless with such a base.
    if (authority_start == base_before_query.size())
        return base_before_query + url;

    /// Path-relative URL: merge with the base path per RFC 3986.
    /// Replace everything after the last '/' in the path portion of the base URL,
    /// then normalize dot segments ("." and "..") in the resulting path.
    auto authority_end = base_before_query.find('/', authority_start);
    String merged;
    if (authority_end == String::npos)
        merged = base_before_query + "/" + url;
    else
    {
        auto last_slash = base_before_query.rfind('/');
        merged = base_before_query.substr(0, last_slash + 1) + url;
    }
    return normalizeDotSegmentsInURL(merged, authority_start);
}

namespace
{
String extractSchemeLower(const String & url)
{
    auto pos = url.find("://");
    if (pos == String::npos)
        return {};
    String scheme = url.substr(0, pos);
    boost::to_lower(scheme);
    return scheme;
}
}

URLSchemeTarget classifyURLScheme(const String & url)
{
    const String scheme = extractSchemeLower(url);
    if (scheme.empty())
        return URLSchemeTarget::URL;

    if (scheme == "file")
        return URLSchemeTarget::File;

    /// Only the schemes normalized by the S3 URI mapper without any user configuration are
    /// dispatched to the `S3` engine: the native `s3`, plus `gs`/`gcs`/`oss` which the default
    /// `url_scheme_mappers` (and the built-in fallback in `S3::URI`) rewrite to a concrete endpoint.
    /// Other S3-compatible vendor schemes (`cos`, `cosn`, `obs`, `eos`, `s3express`, ...) are
    /// region-specific virtual-hosted hostnames rather than scheme mappings, so there is no static
    /// endpoint to route `<scheme>://bucket/key` to. Leaving them on the plain `URL` path makes them
    /// fail with a clear "Unsupported scheme" error instead of being silently misparsed by `S3::URI`
    /// as a custom endpoint with the object key taken as the bucket. Use the `s3` engine/function
    /// directly (with `url_scheme_mappers` configured) for those backends.
    if (scheme == "s3" || scheme == "gs" || scheme == "gcs" || scheme == "oss")
        return URLSchemeTarget::S3;

    if (scheme == "az" || scheme == "azure" || scheme == "abfss" || scheme == "abfs")
        return URLSchemeTarget::Azure;

    if (scheme == "hdfs")
        return URLSchemeTarget::HDFS;

    if (scheme == "sftp")
        return URLSchemeTarget::SFTP;

    /// http, https, ftp, ... are read by StorageURL itself.
    return URLSchemeTarget::URL;
}

const char * storageEngineNameForURLScheme(URLSchemeTarget target)
{
    switch (target)
    {
        case URLSchemeTarget::URL:   return "URL";
        case URLSchemeTarget::File:  return "File";
        case URLSchemeTarget::S3:    return "S3";
        case URLSchemeTarget::Azure: return "AzureBlobStorage";
        case URLSchemeTarget::HDFS:  return "HDFS";
        case URLSchemeTarget::SFTP:  return "SFTP";
    }
}

const char * tableFunctionNameForURLScheme(URLSchemeTarget target)
{
    switch (target)
    {
        case URLSchemeTarget::URL:   return "url";
        case URLSchemeTarget::File:  return "file";
        case URLSchemeTarget::S3:    return "s3";
        case URLSchemeTarget::Azure: return "azureBlobStorage";
        case URLSchemeTarget::HDFS:  return "hdfs";
        case URLSchemeTarget::SFTP:  return "sftp";
    }
}

String getLocalPathFromFileURL(const String & url)
{
    /// The scheme is case-insensitive (matching `classifyURLScheme`), so derive the path from the
    /// `://` separator rather than matching a literal lowercase `file://` prefix.
    auto scheme_pos = url.find("://");
    if (scheme_pos != String::npos)
    {
        String scheme = url.substr(0, scheme_pos);
        boost::to_lower(scheme);
        if (scheme == "file")
            /// `file:///abs/path` -> `/abs/path` (absolute), `file://relative.csv` -> `relative.csv` (relative to user_files).
            return url.substr(scheme_pos + std::string_view("://").size());
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a `file://` URL, got: {}", url);
}

AzureURLParts parseAzureURL(const String & url)
{
    auto scheme_pos = url.find("://");
    if (scheme_pos == String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Malformed Azure URL: {}", url);

    String scheme = url.substr(0, scheme_pos);
    boost::to_lower(scheme);
    String rest = url.substr(scheme_pos + 3);

    /// Split off the query string (a SAS token such as `?sp=...&sig=...`) before parsing the host and
    /// path. `AzureBlobStorage::processURL` recovers the SAS only from the connection/account URL — it
    /// splits the `account_url` argument on `?` — so the query must ride on `account_url`, not on the
    /// blob path. Leaving it on the blob path would drop authentication for SAS-protected links (the
    /// delegate would try to read a blob whose name literally contains `?sp=...`). Stripping the query
    /// first is also required for correct parsing: a SAS `sig=` value is base64 and contains `/` and
    /// `+`, so a `?`-bearing URL would otherwise have its container/blob split on a slash inside the
    /// signature.
    String query;
    if (auto query_pos = rest.find('?'); query_pos != String::npos)
    {
        query = rest.substr(query_pos); /// includes the leading `?`
        rest = rest.substr(0, query_pos);
    }

    AzureURLParts parts;

    /// Hadoop-style `abfss://<container>@<account>.dfs.core.windows.net/<blob path>`.
    if (scheme == "abfss" || scheme == "abfs")
    {
        auto at_pos = rest.find('@');
        if (at_pos == String::npos)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Azure `{}` URL must be of the form {}://<container>@<account>.dfs.core.windows.net/<path>, got: {}",
                scheme, scheme, url);

        parts.container = rest.substr(0, at_pos);
        const String host_and_path = rest.substr(at_pos + 1);
        auto slash_pos = host_and_path.find('/');
        const String host = (slash_pos == String::npos) ? host_and_path : host_and_path.substr(0, slash_pos);
        parts.blob_path = (slash_pos == String::npos) ? "" : host_and_path.substr(slash_pos + 1);

        /// The Blob endpoint of an account is its `dfs` host with the service label replaced, in every Azure cloud and in Fabric.
        String blob_host = host;
        boost::to_lower(blob_host);
        if (auto dfs_pos = blob_host.find(".dfs."); dfs_pos != String::npos)
            blob_host.replace(dfs_pos, std::string_view(".dfs.").size(), ".blob.");
        else if (!blob_host.contains('.'))
            blob_host += ".blob.core.windows.net";
        parts.account_url = "https://" + blob_host + query;
        return parts;
    }

    /// `az://<account>.blob.core.windows.net/<container>/<blob>` or `azure://<host>/<container>/<blob>`.
    auto slash_pos = rest.find('/');
    const String host = (slash_pos == String::npos) ? rest : rest.substr(0, slash_pos);
    const String path = (slash_pos == String::npos) ? "" : rest.substr(slash_pos + 1);

    if (!host.contains('.'))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Azure `{}` URL must include the storage account host, e.g. "
            "{}://<account>.blob.core.windows.net/<container>/<path>; got: {}. "
            "Use the `azureBlobStorage` table function for connection-string based access.",
            scheme, scheme, url);

    parts.account_url = "https://" + host + query;
    auto path_slash = path.find('/');
    parts.container = (path_slash == String::npos) ? path : path.substr(0, path_slash);
    parts.blob_path = (path_slash == String::npos) ? "" : path.substr(path_slash + 1);

    if (parts.container.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Azure URL is missing the container name: {}", url);

    return parts;
}

void StorageURL::addInferredEngineArgsToCreateQuery(ASTs & args, const ContextPtr & context) const
{
    TableFunctionURL::updateStructureAndFormatArgumentsIfNeeded(
        args, "", format_name, context, /*with_structure=*/false, is_replayed_definition, /*replace_not_overridable=*/true);

    /// Materialize the resolved URL into engine args so that DETACH/ATTACH and server restart
    /// reproduce the originally-resolved URL even if `url_base` is later changed or unset.
    /// `uri` is the URL after `url_base` resolution (computed by `getConfiguration`).
    /// `skip_userinfo=true` avoids persisting credentials that may originate from `url_base`
    /// into the CREATE TABLE AST.
    overrideURLInEngineArgs(args, uri, context, /*skip_userinfo=*/ true, is_replayed_definition);
}

void StorageURL::overrideURLInEngineArgs(
    ASTs & args, const String & resolved_url, const ContextPtr & context, bool skip_userinfo, bool is_replayed_definition)
{
    if (args.empty())
        return;

    /// Skip rewriting when the resolved URL contains userinfo (`user:pass@host`) and the caller asked
    /// to keep credentials out of the persisted arguments. Credentials may originate from `url_base`
    /// (e.g. `SET url_base = 'http://user:pass@base/dir/'`) rather than from the user-written engine
    /// arguments, and persisting them into the CREATE TABLE AST would expose secrets via
    /// `SHOW CREATE TABLE`. Persistence in this case relies on `url_base` being set with the same value
    /// at attach/restart time.
    if (skip_userinfo && urlHasUserInfo(resolved_url))
        return;

    /// Positional form: `URL('url', ...)` — replace the first literal argument.
    if (const auto * existing_literal = args[0]->as<ASTLiteral>();
        existing_literal && existing_literal->value.getType() == Field::Types::String)
    {
        const auto & current_url = existing_literal->value.safeGet<String>();
        if (current_url != resolved_url)
            args[0] = make_intrusive<ASTLiteral>(resolved_url);
        return;
    }

    /// Named-collection or key-value form: `URL(nc)`, `URL(nc, url='...')`, or `URL(url='...', ...)`.
    /// Read the `url` key directly instead of going through `processNamedCollectionResult`:
    /// this function is also called for collections of other engines (e.g. `S3`), whose keys
    /// would not pass the `URL` engine validation.
    if (auto named_collection = tryGetNamedCollectionWithOverrides(
            args, context, urlSecretArguments(0), /*throw_unknown_collection=*/false, nullptr, nullptr, /* settings= */ nullptr, is_replayed_definition))
    {
        if (named_collection->getOrDefault<String>("url", "") == resolved_url)
            return;
    }

    /// If a `url='...'` key-value override is already present, update its literal in place.
    /// Otherwise, append a `url='<resolved>'` override so that named-collection resolution
    /// picks up the resolved URL.
    for (auto & arg : args)
    {
        auto * func = arg->as<ASTFunction>();
        if (!func || func->name != "equals" || !func->arguments)
            continue;
        auto * func_args = func->arguments->as<ASTExpressionList>();
        if (!func_args || func_args->children.size() != 2)
            continue;
        const auto * key_ast = func_args->children[0]->as<ASTIdentifier>();
        if (!key_ast || key_ast->name() != "url")
            continue;
        func_args->children[1] = make_intrusive<ASTLiteral>(resolved_url);
        return;
    }

    ASTs key_value_args = {make_intrusive<ASTIdentifier>("url"), make_intrusive<ASTLiteral>(resolved_url)};
    args.push_back(makeASTOperator("equals", std::move(key_value_args)));
}

StorageURL::Configuration
StorageURL::getConfiguration(ASTs & args, const ContextPtr & local_context, const StorageID * table_id, bool is_replayed_definition)
{
    StorageURL::Configuration configuration;
    const auto & url_base = local_context->getSettingsRef()[Setting::url_base].value;

    if (auto named_collection = tryGetNamedCollectionWithOverrides(
            args, local_context, urlSecretArguments(0), true, nullptr, table_id, /* settings= */ nullptr, is_replayed_definition))
    {
        StorageURL::processNamedCollectionResult(configuration, *named_collection);
        evalArgsAndCollectHeadersAndBody(args, configuration.headers, configuration.body, local_context, false);

        /// Resolving the stored `url` against `url_base` replaces it, which could send the stored credentials to another host.
        if (resolveURLBase(configuration.url, url_base) != configuration.url)
            checkNamedCollectionOverride(*named_collection, "url", local_context, urlSecretArguments(0));
    }
    else
    {
        size_t count = evalArgsAndCollectHeadersAndBody(args, configuration.headers, configuration.body, local_context);

        if (count == 0 || count > 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, bad_arguments_error_message);

        configuration.url = checkAndGetLiteralArgument<String>(args[0], "url");
        if (count > 1)
            configuration.format = checkAndGetLiteralArgument<String>(args[1], "format");
        if (count == 3)
            configuration.compression_method = checkAndGetLiteralArgument<String>(args[2], "compression_method");
    }

    /// `body(...)` is a `url` table function feature only: it forms the HTTP request body of a `SELECT`.
    /// `getConfiguration` is the parser for the persistent `ENGINE = URL(...)`, which has no place for it
    /// (its `INSERT` already streams the inserted rows as the body, and the engine syntax is documented as
    /// `URL(URL [,Format] [,CompressionMethod])`). Reject the argument here instead of silently accepting
    /// it and later issuing an undocumented `POST` on `SELECT`.
    if (!configuration.body.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The 'body' argument is supported only by the 'url' table function, not by the persistent 'URL' table engine.");

    /// Resolve relative URLs against the url_base setting.
    /// For the URL engine, the resolved URL is later materialized into the engine args
    /// AST by `addInferredEngineArgsToCreateQuery`, so DETACH/ATTACH and server restart
    /// reproduce the originally-resolved URL even if `url_base` is later changed or unset.
    configuration.url = resolveURLBase(configuration.url, url_base);

    if (configuration.format == "auto")
    {
        /// `resolveURLBase` tolerates malformed inputs via string manipulation, so the resolved URL
        /// may contain characters that `Poco::URI` rejects. Fall back to "auto" instead of throwing.
        try
        {
            configuration.format = FormatFactory::instance().tryGetFormatFromFileName(Poco::URI(configuration.url).getPath()).value_or("auto");
        }
        catch (const Poco::Exception &) // NOLINT(bugprone-empty-catch)
        {
        }
    }

    for (const auto & [header, value] : configuration.headers)
    {
        if (header == "Range")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Range headers are not allowed");
    }

    return configuration;
}


namespace
{
/// Thin wrapper returned when the `URL` engine dispatches to another backend. It forwards reads,
/// writes and schema inference to the delegate storage, but keeps the persisted engine as
/// `ENGINE = URL(...)` and preserves the `URL` engine's DDL semantics (metadata-only `RENAME`,
/// no `TRUNCATE`), so the wrapper does not silently expose the delegate's destructive lifecycle
/// operations on a table that is declared and shown as `URL`.
class StorageURLSchemeDispatch final : public StorageProxy
{
public:
    StorageURLSchemeDispatch(
        StoragePtr nested_,
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment_,
        String resolved_url_,
        String resolved_format_,
        bool is_replayed_definition_)
        : StorageProxy(table_id_)
        , nested(std::move(nested_))
        , resolved_url(std::move(resolved_url_))
        , resolved_format(std::move(resolved_format_))
        , is_replayed_definition(is_replayed_definition_)
    {
        StorageInMemoryMetadata metadata;
        const auto nested_metadata = nested->getInMemoryMetadataPtr(nullptr, false);
        /// `columns_` is empty for a schema-inferred `CREATE TABLE ... ENGINE = URL('file://...')`
        /// without an explicit column list, because the structure is inferred inside the delegate
        /// storage constructor (the `URL` engine declares `supports_schema_inference`). Copy the
        /// inferred columns from the delegate so `SHOW CREATE`, `system.columns` and the materialized
        /// column list in the persisted metadata reflect the real structure instead of being empty.
        metadata.setColumns(columns_.empty() ? nested_metadata->getColumns() : columns_);
        metadata.setConstraints(constraints_);
        metadata.setComment(comment_);
        /// Expose the delegate's virtual columns (`_path`, `_file`, `_table`, ...) on the wrapper's
        /// own metadata, matching the plain `URL` engine and the delegate it forwards to. Reads go
        /// through the delegate, so `StorageProxy::getStorageSnapshot` already swaps in the delegate's
        /// virtuals at query time; copying them here keeps this storage's standalone metadata (read
        /// directly by introspection, e.g. `DESCRIBE`/`system.columns`) consistent with the delegate
        /// instead of advertising no virtual columns at all.
        metadata.setVirtuals(nested_metadata->virtuals);
        setInMemoryMetadata(metadata);
    }

    StoragePtr getNested() const override { return nested; }
    StoragePtr tryGetNested() const override { return nested; }
    /// The table was created with `ENGINE = URL(...)`; report it as such for consistency with
    /// `SHOW CREATE TABLE` and `system.tables`, even though reads/writes go to the delegate.
    String getName() const override { return "URL"; }

    /// Engine classification is used by policy checks (e.g. the `disable_insertion_and_mutation`
    /// guard in `InterpreterInsertQuery`, which exempts external engines), so report the class of
    /// the delegate instead of the `IStorage` default of a local engine. Deliberately not done in
    /// `StorageProxy`: the lazy proxies (`StorageTableProxy`, `StorageTableFunctionProxy`) would
    /// have to materialize and start up the nested storage just to answer a classification query.
    bool isDataLake() const override { return nested->isDataLake(); }
    bool isExternalDatabase() const override { return nested->isExternalDatabase(); }
    bool isObjectStorage() const override { return nested->isObjectStorage(); }
    bool isMessageQueue() const override { return nested->isMessageQueue(); }

    /// Forward the delegate's narrower PREWHERE contract. `StorageProxy` forwards `supportsPrewhere`,
    /// but not `supportedPrewhereColumns`/`canMoveConditionsToPrewhere`. Without these overrides the
    /// wrapper would fall back to `IStorage::supportedPrewhereColumns == std::nullopt` (unrestricted)
    /// and the `IStorage::canMoveConditionsToPrewhere == supportsPrewhere` default, whereas
    /// `StorageFile`, `StorageObjectStorage` and plain `StorageURL` restrict `PREWHERE` away from
    /// columns with default expressions and hive-partition columns. Otherwise `ENGINE = URL('file://...')`
    /// could accept explicit `PREWHERE` or auto-move conditions onto columns not materialized at
    /// `PREWHERE` time.
    std::optional<NameSet> supportedPrewhereColumns() const override { return nested->supportedPrewhereColumns(); }
    bool canMoveConditionsToPrewhere() const override { return nested->canMoveConditionsToPrewhere(); }

    /// Forward the delegate's trivial-count contract. `StorageProxy` does not forward
    /// `supportsTrivialCountOptimization`, so without this override the wrapper would fall back to the
    /// `IStorage` default (`false`), while `StorageFile`, `StorageObjectStorage` and plain `StorageURL`
    /// all return `true`. The planner (`applyTrivialCountIfPossible`) reads this bit before setting
    /// `SelectQueryInfo::optimize_trivial_count`, which the delegate's `read()` uses to count rows
    /// without materializing columns (and which, for object storage, also enables the cached
    /// `totalRows()` path). Otherwise `SELECT count()` from `ENGINE = URL('file://...')` / `URL('s3://...')`
    /// would read the external data instead of using the backend's optimized count path.
    bool supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override
    {
        return nested->supportsTrivialCountOptimization(storage_snapshot, query_context);
    }

    /// Keep the persisted syntax as `URL(...)`, but materialize the `url_base`-resolved URL into the
    /// stored arguments. Otherwise a relative reference resolved via `url_base` (e.g.
    /// `URL('data.csv')` with `SET url_base = 'file://.../'`) would persist without a scheme and, after
    /// `DETACH`/`ATTACH` or restart without that setting, be loaded as a plain `URL` instead of
    /// re-dispatching to the original backend.
    void addInferredEngineArgsToCreateQuery(ASTs & args, const ContextPtr & context) const override
    {
        /// Persist the delegate's inferred format into the stored `URL(...)` arguments, mirroring
        /// `StorageURL::addInferredEngineArgsToCreateQuery` for the plain `URL` engine. Without this,
        /// a `format = auto` URL without a recognizable extension (e.g. `URL('file://.../data')`)
        /// would be stored without a format, and `ATTACH`/restart would rebuild the delegate with
        /// `format = auto` and re-read the external resource to rediscover the format even though the
        /// schema is already persisted — incurring I/O at startup and risking failure or divergence
        /// if the resource is unavailable or has changed. This runs before the URL materialization,
        /// matching the order in `StorageURL::addInferredEngineArgsToCreateQuery`.
        materializeResolvedFormatInEngineArgs(args, context);

        StorageURL::overrideURLInEngineArgs(args, resolved_url, context, /*skip_userinfo=*/ true, is_replayed_definition);
    }

    /// Preserve the `URL` engine's metadata-only rename: a plain `URL` table can be renamed without
    /// touching the external resource, whereas forwarding to the delegate would move/remove backend
    /// data or throw (e.g. `StorageFile::rename` rejects renaming a user-defined-file table).
    void rename(const String & /*new_path_to_table_data*/, const StorageID & new_table_id) override
    {
        /// `StorageProxy::renameInMemory` already does the right thing here: it renames the delegate
        /// in memory and updates this storage's own id, without touching the external resource.
        renameInMemory(new_table_id);
    }

    /// Preserve the `URL` engine semantics: a plain `URL` table does not support `TRUNCATE`.
    /// Forwarding to the delegate would otherwise truncate local files (`File`) or remove
    /// object-storage keys (`S3`/`AzureBlobStorage`/`HDFS`) under a table declared as `URL`.
    bool supportsTruncate() const override { return false; }

    void truncate(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context,
        TableExclusiveLockHolder & lock) override
    {
        /// `supportsTruncate() == false` alone is not enough to block truncation: it is only consulted
        /// by the bulk `TRUNCATE ALL TABLES` / `TRUNCATE DATABASE ... LIKE` paths (which skip tables
        /// that report it). An explicit `TRUNCATE TABLE` (`InterpreterDropQuery::executeToTableImpl`)
        /// calls `truncate` directly without checking `supportsTruncate`, so without this override it
        /// would reach `StorageProxy::truncate` and truncate the backing file/object. Deliberately
        /// bypass the proxy and use the `IStorage` default, which throws `NOT_IMPLEMENTED`.
        IStorage::truncate(query, metadata_snapshot, context, lock); // NOLINT(bugprone-parent-virtual-call)
    }

private:
    /// Write `resolved_format` into the persisted `URL(...)` engine arguments when it is a concrete
    /// format. Reuses the plain `URL` engine's materialization path so that both the positional form
    /// `URL('url' [, format] [, compression])` and the named-collection / key-value forms
    /// (`URL(nc)`, `URL(url='...')`) get the inferred format persisted. The helper only overrides a
    /// `format` left as `auto` (or absent), so an explicitly given format is preserved.
    void materializeResolvedFormatInEngineArgs(ASTs & args, const ContextPtr & context) const
    {
        if (resolved_format.empty() || resolved_format == "auto" || args.empty())
            return;

        TableFunctionURL::updateStructureAndFormatArgumentsIfNeeded(
            args, /*structure_=*/"", resolved_format, context, /*with_structure=*/false, is_replayed_definition, /*replace_not_overridable=*/true);
    }

    StoragePtr nested;
    /// The `url_base`-resolved URL, materialized into the persisted engine args on creation.
    String resolved_url;
    /// The delegate's inferred data format, materialized into the persisted engine args on creation.
    String resolved_format;
    const bool is_replayed_definition;
};
}

/// If the resolved URL scheme maps to another backend, create that storage and return it.
/// Returns nullptr when the scheme is handled by StorageURL itself (http, https, ...) or when
/// the arguments are not a shape we can classify (then the plain URL path reports any errors).
///
/// The persisted engine stays `ENGINE = URL(...)`: the delegate arguments are built in a separate
/// list, so `SHOW CREATE`, `DETACH`/`ATTACH` and restart keep the original `URL(...)` syntax and
/// re-dispatch on reload. The wrapper's `addInferredEngineArgsToCreateQuery` materializes the
/// `url_base`-resolved URL back into those args so re-dispatch reproduces the original backend even
/// if `url_base` later changes.
static StoragePtr tryDispatchURLEngineByScheme(const StorageFactory::Arguments & args)
{
    if (args.engine_args.empty())
        return nullptr;

    auto context = args.getLocalContext();
    const bool is_replayed_definition = isReplayedTableDefinition(args.mode, args.query, context);

    /// Resolve url/format/compression on a clone so the persisted arguments are not modified.
    /// This also handles positional, key-value and named-collection argument forms uniformly.
    ASTs probe_args;
    probe_args.reserve(args.engine_args.size());
    for (const auto & arg : args.engine_args)
        probe_args.push_back(arg->clone());

    StorageURL::Configuration configuration;
    try
    {
        configuration = StorageURL::getConfiguration(probe_args, context, &args.table_id, is_replayed_definition);
    }
    catch (...) // NOLINT(bugprone-empty-catch) // Ok: not a URL-engine argument shape we can classify; the plain URL path below reports any errors.
    {
        return nullptr;
    }

    const auto target = classifyURLScheme(configuration.url);
    if (target == URLSchemeTarget::URL)
        return nullptr;

    const char * engine_name = storageEngineNameForURLScheme(target);

    if (!configuration.headers.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The URL engine does not support headers(...) when dispatching to the {} engine (URL '{}')",
            engine_name, configuration.url);

    const String & format = configuration.format;
    const String & compression = configuration.compression_method;

    /// Build the delegate engine arguments in a separate list.
    ASTs delegate_args;
    if (target == URLSchemeTarget::File)
    {
        /// The `File` engine takes (format, path, [compression]) — format comes first.
        const String path = getLocalPathFromFileURL(configuration.url);
        String format_for_file = format.empty() ? "auto" : format;
        if (format_for_file == "auto")
            format_for_file = FormatFactory::instance().tryGetFormatFromFileName(path).value_or("auto");
        delegate_args.push_back(make_intrusive<ASTLiteral>(format_for_file));
        delegate_args.push_back(make_intrusive<ASTLiteral>(path));
        if (!compression.empty())
            delegate_args.push_back(make_intrusive<ASTLiteral>(compression));
    }
    else if (target == URLSchemeTarget::Azure)
    {
        /// The `AzureBlobStorage` engine takes (account_url, container, blob_path, [format, compression]).
        auto parts = parseAzureURL(configuration.url);
        delegate_args.push_back(make_intrusive<ASTLiteral>(parts.account_url));
        delegate_args.push_back(make_intrusive<ASTLiteral>(parts.container));
        delegate_args.push_back(make_intrusive<ASTLiteral>(parts.blob_path));
        if (!format.empty())
            delegate_args.push_back(make_intrusive<ASTLiteral>(format));
        if (!compression.empty())
        {
            if (format.empty())
                delegate_args.push_back(make_intrusive<ASTLiteral>(String("auto")));
            delegate_args.push_back(make_intrusive<ASTLiteral>(compression));
        }
    }
    else
    {
        /// `S3`, `HDFS` and `SFTP` engines take (url, [format, compression]) — same shape as `URL`.
        delegate_args.push_back(make_intrusive<ASTLiteral>(configuration.url));
        if (!format.empty())
            delegate_args.push_back(make_intrusive<ASTLiteral>(format));
        if (!compression.empty())
        {
            if (format.empty())
                delegate_args.push_back(make_intrusive<ASTLiteral>(String("auto")));
            delegate_args.push_back(make_intrusive<ASTLiteral>(compression));
        }
    }

    /// The outer creation verified `TABLE ENGINE ON URL`, so the storage built here needs its own:
    /// the scheme is the user's choice, and it selects the engine. A definition replayed from this
    /// server's metadata (startup, short `ATTACH TABLE t`, `ATTACH DATABASE`) was already validated
    /// and must stay loadable after a revoke; every other statement introduces one to check.
    const bool from_existing_metadata = isLoadingFromExistingMetadata(args.mode) || args.query.attach_short_syntax;
    if (!from_existing_metadata)
        context->checkAccess(AccessType::TABLE_ENGINE, engine_name);

    const auto & storages = StorageFactory::instance().getAllStorages();
    auto it = storages.find(engine_name);
    if (it == storages.end())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Table engine {} (required to handle URL '{}' in the unified URL engine) is not available in this build",
            engine_name, configuration.url);

    const String engine_name_str = engine_name;

    /// The query named `URL`, which passed the temporary-table check; the engine built here must pass it too.
    if (args.query.isTemporary())
        StorageFactory::instance().checkTemporaryTableEngine(engine_name_str, context);

    StorageFactory::Arguments delegate_factory_args
    {
        .engine_name = engine_name_str,
        .engine_args = delegate_args,
        .storage_def = args.storage_def,
        .query = args.query,
        .relative_data_path = args.relative_data_path,
        .table_id = args.table_id,
        .local_context = args.local_context,
        .context = args.context,
        .columns = args.columns,
        .constraints = args.constraints,
        .mode = args.mode,
        .comment = args.comment,
        .is_restore_from_backup = args.is_restore_from_backup,
    };
    auto delegate_storage = it->second.creator_fn(delegate_factory_args);

    /// Resolve the concrete format the delegate inferred (when none was given explicitly), so the
    /// wrapper can persist it into the stored `URL(...)` arguments and avoid re-inference (and the
    /// associated external I/O) on `ATTACH`/restart.
    String resolved_format = configuration.format;
    if (resolved_format.empty() || resolved_format == "auto")
    {
        /// The classified schemes map to exactly two delegate storage types: `file://` -> `StorageFile`,
        /// and `s3`/`gs`/`gcs`/`oss` (S3), `az`/`azure`/`abfss`/`abfs` (Azure), `hdfs` and `sftp` ->
        /// `StorageObjectStorage`. Throw if a future scheme is added to `classifyURLScheme` without
        /// teaching this format resolution about its delegate type, instead of silently persisting a
        /// `format = auto` that would force re-inference (and external I/O) on every `ATTACH`/restart.
        if (const auto * file = typeid_cast<const StorageFile *>(delegate_storage.get()))
            resolved_format = file->getFormatName();
        /// NOLINT(storage-cast): the delegate is created right here, it never comes from the catalog.
        else if (const auto * object_storage = typeid_cast<const StorageObjectStorage *>(delegate_storage.get()))
            resolved_format = object_storage->getFormatName();
        else
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Unexpected delegate storage '{}' while resolving the inferred format for the unified URL "
                "engine dispatching scheme of URL '{}' (expected File or object storage)",
                delegate_storage->getName(), configuration.url);
    }

    return std::make_shared<StorageURLSchemeDispatch>(
        std::move(delegate_storage), args.table_id, args.columns, args.constraints, args.comment,
        configuration.url, std::move(resolved_format), is_replayed_definition);
}

/// `url` and `URL` take failover options separated by `|`, which is not URL syntax: mask each option on its own.
static bool maskFailoverURLCredentials(String & url)
{
    bool masked = false;
    String result;
    for (size_t begin = 0;;)
    {
        size_t end = std::min(url.find('|', begin), url.size());
        String option = url.substr(begin, end - begin);
        masked |= maskURICredentials(option);
        result += option;
        if (end == url.size())
            break;
        result += '|';
        begin = end + 1;
    }
    if (masked)
        url = std::move(result);
    return masked;
}

/// `headers` is a destination: a `Host` header chooses the virtual host that receives the credentials in the url.
SecretArgumentsSpec urlSecretArguments(size_t url_offset)
{
    return {.custom = [url_offset](FunctionSecretArgumentsFinder & finder)
    {
        /// `headers(...)` can appear at any position in every url form (function, cluster function, engine,
        /// and the named-collection variant); mask its values regardless of the url offset or a leading
        /// collection/cluster argument. `extra_credentials(...)` is not read here, but it is formatted for
        /// logging before validation rejects it.
        maskHeadersAndExtraCredentials(finder);

        /// `body(...)` can carry a token or other credentials in the request payload, and its subquery form can embed
        /// literals or nested table functions with secrets, so hide the whole argument, keeping only the function name.
        for (size_t i = 0, size = finder.function->arguments->size(); i < size; ++i)
        {
            const auto func = finder.function->arguments->at(i)->getFunction();
            if (!func)
                continue;
            if (func->name() == "body")
            {
                finder.result.replaced_arguments[i] = fmt::format("body({})", HIDDEN_SECRET_LITERAL);
                continue;
            }

            /// `body = '...'` is not the syntax of the request body and is rejected, but the query is formatted for
            /// logging before that, and the user likely put the payload there, so hide it the same way.
            String key;
            if (func->name() == "equals" && func->hasArguments() && func->arguments->size() == 2
                && func->arguments->at(0)->tryGetString(&key, /* allow_identifier= */ true) && key == "body")
                finder.result.replaced_arguments[i] = fmt::format("body = {}", HIDDEN_SECRET_LITERAL);
        }

        if (finder.isNamedCollectionName(url_offset))
        {
            /// url(named_collection, url = 'https://user:password@host/...', headers(...), ...): mask the
            /// credentials of a `url` override. The parser evaluates constant-expression keys and
            /// values, so fail closed on anything we cannot read as a plain literal (a nested `headers(...)`
            /// map or other expression could carry a secret): an unevaluable key can name `url`, and any
            /// non-literal value of a visible override can hide a nested secret. The headers are handled
            /// above; a `key = value` override is the only other shape here.
            for (size_t i = url_offset + 1; i < finder.function->arguments->size(); ++i)
            {
                const auto equals_func = finder.function->arguments->at(i)->getFunction();
                if (!equals_func || equals_func->name() != "equals" || !equals_func->hasArguments()
                    || equals_func->arguments->size() != 2)
                {
                    /// After the collection name every argument must be an override or `headers(...)`; a positional
                    /// one is invalid but logged before validation rejects it, and can be a url with a password. `body(...)` is
                    /// hidden above.
                    if (!equals_func || (equals_func->name() != "headers" && equals_func->name() != "body"))
                        finder.markSecretArgument(i);
                    continue;
                }

                String key;
                if (!equals_func->arguments->at(0)->tryGetString(&key, /* allow_identifier= */ true))
                {
                    finder.markSecretArgument(i, /* argument_is_named= */ true);
                }
                else if (isNamedCollectionHeaderValueKey(key))
                {
                    finder.markSecretArgument(i, /* argument_is_named= */ true);
                }
                else if (key == "url")
                {
                    String url;
                    if (equals_func->arguments->at(1)->tryGetString(&url, /* allow_identifier= */ false))
                    {
                        if (maskFailoverURLCredentials(url))
                            finder.result.replaced_arguments[i] = "url = " + quoteString(url);
                    }
                    else
                        finder.markSecretArgument(i, /* argument_is_named= */ true);
                }
                else if (!equals_func->arguments->at(1)->tryGetString(nullptr, /* allow_identifier= */ true)
                         && !equals_func->arguments->at(1)->tryGetLiteralText(nullptr))
                {
                    finder.markSecretArgument(i, /* argument_is_named= */ true);
                }
            }
            return;
        }

        String uri;
        if (finder.tryGetStringFromArgument(url_offset, &uri, /* allow_identifier= */ false))
        {
            /// A readable url literal: mask only its credentials, keeping the host and path visible.
            if (maskFailoverURLCredentials(uri))
                finder.result.replaced_arguments[url_offset] = quoteString(uri);
        }
        else
        {
            /// A url built from a constant expression can embed credentials in its pieces, which we cannot
            /// evaluate here; hide it whole rather than leak (fail closed).
            finder.markSecretArgument(url_offset);
        }
    }, .destination_keys = {"url", "headers"}};
}

void registerStorageURL(StorageFactory & factory);
void registerStorageURL(StorageFactory & factory)
{
    factory.registerStorage(
        "URL",
        [](const StorageFactory::Arguments & args) -> StoragePtr
        {
            checkStorageSettingNames(args);

            /// The `URL` engine is a unified wrapper: dispatch by scheme to File/S3/Azure/HDFS.
            if (auto dispatched = tryDispatchURLEngineByScheme(args))
                return dispatched;

            ASTs & engine_args = args.engine_args;
            auto format_settings = StorageURL::getFormatSettingsFromArgs(args);
            auto context = args.getLocalContext();
            const bool is_replayed_definition = isReplayedTableDefinition(args.mode, args.query, context);
            const bool may_keep_format_unresolved = is_replayed_definition && !isReplayedNewTableDefinition(args.query, context);

            ASTPtr partition_by;
            if (args.storage_def->partition_by)
                partition_by = args.storage_def->partition_by->clone();

            auto config = StorageURL::getConfiguration(engine_args, context, &args.table_id, is_replayed_definition);
            const bool use_object_storage
                = config.http_method.empty()
                && urlPathHasListableGlobs(config.url);

            if (!use_object_storage)
            {
                return std::make_shared<StorageURL>(
                    config.url,
                    args.table_id,
                    config.format,
                    format_settings,
                    args.columns,
                    args.constraints,
                    args.comment,
                    context,
                    config.compression_method,
                    config.headers,
                    config.body,
                    config.http_method,
                    partition_by,
                    /* distributed_processing */ false,
                    tableEngineURLCaller(),
                    is_replayed_definition,
                    /* check_redirect_access */ false,
                    may_keep_format_unresolved);
            }

            if (isFreshDefinition(args.mode))
                checkURLWildcardFromIndexPagesAllowed(context);

            /// `getConfiguration` resolves `config.url` through `url_base`, but `engine_args[0]`
            /// still holds the raw user-provided URL. Without this override, e.g.
            /// `SET url_base = 'http://host'; ENGINE = URL('/data/**/part*.tsv', 'TSV')`
            /// would build the object storage from an unresolved relative URL.
            ///
            /// `args.engine_args` is a reference to the arguments of the `CREATE` AST, so materialize
            /// the resolved URL there with the same `skip_userinfo=true` policy as the other
            /// `url_base` materialization paths: a resolved URL may carry `user:pass@` coming from
            /// `url_base`, and persisting it would expose the credentials through `SHOW CREATE TABLE`
            /// and the table metadata. The object storage itself has to be built from the fully
            /// resolved URL including userinfo, so it is initialized from a scratch copy of the
            /// arguments that never reaches the AST.
            StorageURL::overrideURLInEngineArgs(engine_args, config.url, context, /*skip_userinfo=*/ true, is_replayed_definition);

            ASTs object_storage_args;
            object_storage_args.reserve(engine_args.size());
            for (const auto & engine_arg : engine_args)
                object_storage_args.push_back(engine_arg->clone());
            StorageURL::overrideURLInEngineArgs(object_storage_args, config.url, context, /*skip_userinfo=*/ false, is_replayed_definition);

            auto configuration = std::make_shared<StorageWebConfiguration>(tableEngineURLCaller());
            configuration->is_replayed_definition = is_replayed_definition;
            configuration->may_keep_format_unresolved = may_keep_format_unresolved;
            StorageObjectStorageConfiguration::initialize(*configuration, object_storage_args, context, /* with_table_structure */ false);

            /// Same contract as `createStorageObjectStorage`: only a user-issued `CREATE` applies the
            /// `file_like_engine_default_partition_strategy` default; ATTACH / startup / RESTORE must
            /// load pre-existing `{_partition_id}` tables as wildcard (see `initPartitionStrategy`).
            configuration->is_create_query = args.mode == LoadingStrictnessLevel::CREATE;

            ContextMutablePtr context_copy = Context::createCopy(args.getContext());
            Settings settings_copy = args.getLocalContext()->getSettingsCopy();
            context_copy->setSettings(settings_copy);

            return std::make_shared<StorageObjectStorage>(
                configuration,
                configuration->createObjectStorage(context, /* is_readonly */ args.mode != LoadingStrictnessLevel::CREATE, /* credentials_provider */ nullptr),
                context_copy,
                args.table_id,
                args.columns,
                args.constraints,
                args.comment,
                format_settings,
                args.mode,
                configuration->getCatalog(context, args.table_id),
                args.query.if_not_exists,
                /* is_datalake_query */ false,
                /* distributed_processing */ false,
                partition_by,
                /* order_by */ nullptr,
                /* is_table_function */ false,
                /* lazy_init */ false);
        },
        urlSecretArguments(0),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::URL,
            .named_collection_argument = true,
            .has_builtin_setting_fn = Settings::hasBuiltin,
            .supports_temporary = true,
        },
        Documentation{
            .description = R"DOCS_MD(
Queries data to/from a remote HTTP/HTTPS server. This engine is similar to the [File](/reference/engines/table-engines/special/file) engine.

The `URL` engine is also a unified wrapper that dispatches to the right backend based on the URL scheme, so a recognized non-HTTP scheme is delegated to the matching engine — see [Dispatching by URL scheme](#scheme-dispatch) below.

Syntax: `URL(URL [,Format] [,CompressionMethod])`

- The `URL` parameter must conform to the structure of a Uniform Resource Locator. For an `http`/`https` URL (the default backend), it must point to a server that uses HTTP or HTTPS, and getting a response from the server does not require any additional headers. A URL with a recognized non-HTTP scheme (`file://`, `s3://`, `az://`, `hdfs://`, `sftp://`, …) is instead delegated to the matching engine — see [Dispatching by URL scheme](#scheme-dispatch) below.

- The `Format` must be one that ClickHouse can use in `SELECT` queries and, if necessary, in `INSERTs`. For the full list of supported formats, see [Formats](/reference/formats/index#formats-overview).

    If this argument is not specified, ClickHouse detects the format automatically from the suffix of the `URL` parameter. If the suffix of `URL` parameter does not match any supported formats, it fails to create table. For example, for engine expression `URL('http://localhost/test.json')`, `JSON` format is applied.

- `CompressionMethod` indicates that whether the HTTP body should be compressed. If the compression is enabled, the HTTP packets sent by the URL engine contain 'Content-Encoding' header to indicate which compression method is used.

To enable compression, please first make sure the remote HTTP endpoint indicated by the `URL` parameter supports corresponding compression algorithm.

The supported `CompressionMethod` should be one of following:
- gzip or gz
- deflate
- brotli or br
- lzma or xz
- zstd or zst
- lz4
- bz2
- snappy
- none
- auto

If `CompressionMethod` is not specified, it defaults to `auto`. This means ClickHouse detects compression method from the suffix of `URL` parameter automatically. If the suffix matches any of compression method listed above, corresponding compression is applied or there won't be any compression enabled.

For example, for engine expression `URL('http://localhost/test.gzip')`, `gzip` compression method is applied, but for `URL('http://localhost/test.fr')`, no compression is enabled because the suffix `fr` does not match any compression methods above.

## Dispatching by URL scheme {#scheme-dispatch}

The `URL` engine is a unified wrapper on top of the other file- and object-storage engines: it dispatches to the right backend based on the URL scheme. `http`/`https` (and any unrecognized scheme) are served by the `URL` engine itself; `file://` is served by the [File](/reference/engines/table-engines/special/file) engine; `s3://`, `gs://`, `gcs://`, `oss://` by the [S3](/reference/engines/table-engines/integrations/s3) engine; `az://`, `azure://`, `abfss://`, `abfs://` by the [AzureBlobStorage](/reference/engines/table-engines/integrations/azureBlobStorage) engine; `hdfs://` by the [HDFS](/reference/engines/table-engines/integrations/hdfs) engine; and `sftp://` by the [SFTP](/reference/engines/table-engines/integrations/sftp) engine.

Only the S3 schemes that the S3 URI mapper resolves to a concrete endpoint without extra configuration (`s3`, plus `gs`/`gcs`/`oss`) are dispatched. Other S3-compatible vendor schemes (`cos`, `obs`, `eos`, …) are region-specific and have no default endpoint mapping, so passing such a URL to the `URL` engine is treated as an unrecognized scheme and reported as an error; use the [S3](/reference/engines/table-engines/integrations/s3) engine directly (with `url_scheme_mappers` configured) for those backends.

The [url_base](/reference/settings/session-settings/url#url_base) setting is applied before scheme dispatch, so a relative reference is first resolved against the base and then routed to the matching engine.

```sql
CREATE TABLE file_via_url (a UInt32, b String) ENGINE = URL('file://data.csv', CSV);
CREATE TABLE s3_via_url (a UInt32, b String) ENGINE = URL('s3://bucket/key.csv', CSV);
```

## Usage {#using-the-engine-in-the-clickhouse-server}

`INSERT` and `SELECT` queries are transformed to `POST` and `GET` requests,
respectively. For processing `POST` requests, the remote server must support
[Chunked transfer encoding](https://en.wikipedia.org/wiki/Chunked_transfer_encoding).

You can limit the maximum number of HTTP GET redirect hops using the [max_http_get_redirects](/reference/settings/session-settings/max#max_http_get_redirects) setting.

When used with the `url` table function, the request can carry an HTTP request body produced by a constant string or a `SELECT` subquery. See the [body argument](/reference/functions/table-functions/url#sending-a-body) of the `url` table function for details.

## Wildcards with HTTP index pages {#wildcards-with-http-index-pages}

By default, the `URL` table engine expands `*` and `**` in URL paths by reading HTTP directory listings, just like the [`url`](/reference/functions/table-functions/url#wildcards-with-http-index-pages) table function.
Set [allow_url_wildcard_from_index_pages](/reference/settings/session-settings/allow#allow_url_wildcard_from_index_pages) to `0` to prevent creating tables that use this feature. Existing tables continue to load.

Expansion is limited by [max_http_index_page_size](/reference/settings/server-settings/settings/max#max_http_index_page_size) for each fetched index page and by [url_wildcard_max_directories_to_read](/reference/settings/session-settings/url#url_wildcard_max_directories_to_read) for recursive directory traversal.

## Example {#example}

**1.** Create a `url_engine_table` table on the server :

```sql
CREATE TABLE url_engine_table (word String, value UInt64)
ENGINE=URL('http://127.0.0.1:12345/', CSV)
```

**2.** Create a basic HTTP server using the standard Python 3 tools and
start it:

```python3
from http.server import BaseHTTPRequestHandler, HTTPServer

class CSVHTTPServer(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-type', 'text/csv')
        self.end_headers()

        self.wfile.write(bytes('Hello,1\nWorld,2\n', "utf-8"))

if __name__ == "__main__":
    server_address = ('127.0.0.1', 12345)
    HTTPServer(server_address, CSVHTTPServer).serve_forever()
```

```bash
$ python3 server.py
```

**3.** Request data:

```sql
SELECT * FROM url_engine_table
```

```text
┌─word──┬─value─┐
│ Hello │     1 │
│ World │     2 │
└───────┴───────┘
```

## Details of Implementation {#details-of-implementation}

- Reads and writes can be parallel
- Patterns in `{ }` in the URL generate a set of addresses, as described for the [url](/reference/functions/table-functions/url#globs-in-url) table function. The addresses are generated one by one as the query reads them, so [glob_expansion_max_elements](/reference/settings/session-settings/other#glob_expansion_max_elements) limits how many of them a single query may read rather than how large the pattern is.
- Not supported:
  - `ALTER` and `SELECT...SAMPLE` operations.
  - Indexes.
  - Replication.

## Virtual columns {#virtual-columns}

- `_path` — Path to the `URL`. Type: `LowCardinality(String)`.
- `_file` — Resource name of the `URL`. Type: `LowCardinality(String)`.
- `_size` — Size of the resource in bytes. Type: `Nullable(UInt64)`. If the size is unknown, the value is `NULL`.
- `_time` — Last modified time of the file. Type: `Nullable(DateTime)`. If the time is unknown, the value is `NULL`.
- `_headers` - HTTP response headers. Type: `Map(LowCardinality(String), LowCardinality(String))`.

Since version 27.1, a response that is a stream of server-sent events can be read with [framing_input_format](/reference/settings/session-settings/other#framing_input_format) `= 'EventStream'`. Give the setting in the `SETTINGS` clause of the `CREATE TABLE` query.

The fields of each event are then virtual columns of type `String`:

- `event`, `id`, `retry` - The fields of the event. Empty if the event does not have the field.
- `data` - The data of the event before it is parsed in the input format.

If the data has a column with the same name, the name of the virtual column starts with an underscore, for example `_id`. See [Reading an event stream](/concepts/features/connect-to-clickhouse/protocols/http/framing-formats#reading-an-event-stream).

## Resolving relative URLs {#resolving-relative-urls}

The [url_base](/reference/settings/session-settings/url#url_base) setting allows using a relative URL in the `URL` engine. When `url_base` is set, the URL passed to the engine is resolved against it per [RFC 3986](https://datatracker.ietf.org/doc/html/rfc3986). For a full description of the resolution rules, see the [url table function docs](/reference/functions/table-functions/url#resolving-relative-urls).

**Example**

```sql
SET url_base = 'http://127.0.0.1:12345/';
CREATE TABLE url_engine_table (word String, value UInt64) ENGINE = URL('hello.csv', CSV);
SELECT * FROM url_engine_table;
```

## Storage settings {#storage-settings}

- [engine_url_skip_empty_files](/reference/settings/session-settings/other#engine_url_skip_empty_files) - allows to skip empty files while reading. Disabled by default.
- [enable_url_encoding](/reference/settings/session-settings/enable#enable_url_encoding) - allows to enable/disable decoding/encoding path in uri. Enabled by default.
- [url_base](/reference/settings/session-settings/url#url_base) - base URL for resolving relative URLs passed to the engine.
)DOCS_MD",
            .syntax = "ENGINE = URL(url[, format[, compression]])",
            .related = {"File"}});
}

}

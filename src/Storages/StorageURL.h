#pragma once

#include <Formats/FormatSettings.h>
#include <Formats/FormatFilterInfo.h>
#include <IO/CompressionMethod.h>
#include <IO/HTTPHeaderEntries.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/SecretArgumentsSpec.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/ISource.h>
#include <Storages/Cache/SchemaCache.h>
#include <Storages/IStorage.h>
#include <Storages/RowsToReadTotal.h>
#include <Storages/StorageConfiguration.h>
#include <Storages/StorageFactory.h>
#include <Storages/prepareReadingFromFormat.h>
#include <Common/parseRemoteDescription.h>
#include <Poco/URI.h>

#include <string_view>


namespace DB
{

class IOutputFormat;
class IQueryTreeNode;
using OutputFormatPtr = std::shared_ptr<IOutputFormat>;

class IInputFormat;
struct ConnectionTimeouts;
class NamedCollection;
struct StorageID;
class PullingPipelineExecutor;

bool urlPathHasListableGlobs(std::string_view uri);
void checkURLWildcardFromIndexPagesAllowed(const ContextPtr & context);

/// Whether `framing_input_format` tells to read the response as a stream of server-sent events.
bool isEventStreamExpected(const std::optional<FormatSettings> & format_settings, const ContextPtr & context);

/// Names of the `url` family surfaces, as they appear in the glob expansion error messages.
inline constexpr auto TABLE_FUNCTION_URL_CALLER = "Table function 'url'";
inline constexpr auto TABLE_ENGINE_URL_CALLER = "Table engine 'URL'";
inline constexpr auto TABLE_FUNCTION_URL_CLUSTER_CALLER = "Table function 'urlCluster'";

/// Address templates generate URLs without listing files, so their error messages recommend
/// an object storage surface instead. The recommendation has to be of the same kind as the surface
/// that was invoked: a table engine cannot be replaced by a table function, and `urlCluster` needs a
/// clustered replacement.
inline RemoteDescriptionCaller tableFunctionURLCaller()
{
    return urlCaller(TABLE_FUNCTION_URL_CALLER, "'s3' (or another object storage table function)");
}

inline RemoteDescriptionCaller tableEngineURLCaller()
{
    return urlCaller(TABLE_ENGINE_URL_CALLER, "'S3' (or another object storage table engine)");
}

inline RemoteDescriptionCaller tableFunctionURLClusterCaller()
{
    return urlCaller(TABLE_FUNCTION_URL_CLUSTER_CALLER, "'s3Cluster' (or another object storage cluster table function)");
}

struct FormatParserSharedResources;
using FormatParserSharedResourcesPtr = std::shared_ptr<FormatParserSharedResources>;

/**
 * This class represents table engine for external urls.
 * It sends HTTP GET to server when select is called and
 * HTTP POST when insert is called. In POST request the data is send
 * using Chunked transfer encoding, so server have to support it.
 */
class IStorageURLBase : public IStorage
{
public:
    size_t getMaxReadStreams(size_t num_streams, ContextPtr context) override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & /*metadata_snapshot*/, ContextPtr context, bool async_insert) override;

    bool supportsPartitionBy() const override { return true; }

    /// Body of a POST request the URL table function may send.
    /// Either a constant literal string, or a SELECT subquery whose output is
    /// streamed into the request body using `format` (default JSONLines).
    /// Execution is deferred: the subquery is interpreted only when a request is sent.
    struct Body
    {
        /// Presence (engaged optional) is kept separate from the payload length, so that
        /// `body('')` is treated as a specified, empty payload rather than as an absent body.
        std::optional<String> literal;
        ASTPtr query;
        /// The query resolved by the analyzer in the scope of the enclosing query, if it was. It is planned instead
        /// of `query`, see `ITableFunction::setResolvedSubqueryOfWrapper`.
        std::shared_ptr<IQueryTreeNode> query_tree;
        /// The output format of `query`, from its `FORMAT` clause. Empty means the default.
        String format;

        /// True only when no `body(...)` argument was given at all.
        [[nodiscard]] bool empty() const { return !literal && !query; }

        [[nodiscard]] String getFormatName() const { return format.empty() ? "JSONLines" : format; }

        /// Add the `Content-Type` header of the output format of `query`, unless it is already present.
        void addContentTypeHeaderIfNeeded(HTTPHeaderEntries & request_headers, const ContextPtr & context) const;

        /// Build a callback that writes the body into the HTTP request output stream.
        /// Returns nullptr only when no body was specified (see `empty`).
        [[nodiscard]] std::function<void(WriteBuffer &)> makeCallback(const ContextPtr & context) const;
    };

    static ColumnsDescription getTableStructureFromData(
        const String & format,
        const String & uri,
        CompressionMethod compression_method,
        const HTTPHeaderEntries & headers,
        const Body & body,
        const std::optional<FormatSettings> & format_settings,
        const ContextPtr & context,
        const RemoteDescriptionCaller & caller = tableFunctionURLCaller(),
        bool check_redirect_access = false);

    static std::pair<ColumnsDescription, String> getTableStructureAndFormatFromData(
        const String & uri,
        CompressionMethod compression_method,
        const HTTPHeaderEntries & headers,
        const Body & body,
        const std::optional<FormatSettings> & format_settings,
        const ContextPtr & context,
        const RemoteDescriptionCaller & caller = tableFunctionURLCaller(),
        bool check_redirect_access = false,
        bool structure_is_required = true);


    static SchemaCache & getSchemaCache(const ContextPtr & context);

    static std::optional<time_t> tryGetLastModificationTime(
        const String & url,
        const HTTPHeaderEntries & headers,
        const std::function<void(WriteBuffer &)> & write_body_callback,
        const Poco::Net::HTTPBasicCredentials & credentials,
        const ContextPtr & context,
        bool check_redirect_access);

protected:
    friend class ReadFromURL;

    IStorageURLBase(
        const String & uri_,
        const ContextPtr & context_,
        const StorageID & id_,
        const String & format_name_,
        const std::optional<FormatSettings> & format_settings_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        const String & compression_method_,
        HTTPHeaderEntries headers_ = {},
        Body body_ = {},
        const String & method_ = "",
        ASTPtr partition_by = nullptr,
        bool distributed_processing_ = false,
        const RemoteDescriptionCaller & glob_caller_ = tableFunctionURLCaller(),
        bool check_redirect_access_ = false,
        bool may_keep_format_unresolved_ = false);

    /// A stored definition loads with the format `auto` when its detection fails. Throws for such a table.
    void checkFormatResolved(const ContextPtr & context) const;

    String uri;
    CompressionMethod compression_method;
    String format_name;
    // For URL engine, we use format settings from server context + `SETTINGS`
    // clause of the `CREATE` query. In this case, format_settings is set.
    // For `url` table function, we use settings from current query context.
    // In this case, format_settings is not set.
    std::optional<FormatSettings> format_settings;
    HTTPHeaderEntries headers;
    Body body;
    String http_method; /// For insert can choose Put instead of default Post.
    ASTPtr partition_by;
    bool distributed_processing;
    /// Reads through the `url` table function also check `READ ON URL` for expanded URLs and redirect targets.
    bool check_redirect_access = false;
    bool supports_prewhere = false;
    NamesAndTypesList hive_partition_columns_to_read_from_file_path;
    NamesAndTypesList file_columns;
    /// Set when the response is read as a stream of server-sent events: the virtual columns with the fields of the event.
    std::optional<NameSet> event_stream_columns;
    /// How the surface the user invoked (`url`, the `URL` engine, `urlCluster`, ...) is named when a
    /// glob in the URL generates more addresses than allowed.
    RemoteDescriptionCaller glob_caller;

    virtual std::string getReadMethod() const;

    /// When body is set, the URL function sends a POST request with the body as the
    /// request payload. Subclasses (e.g. StorageXDBC) may override these to provide
    /// their own POST behavior; in that case `body` is ignored.

    virtual std::vector<std::pair<std::string, std::string>> getReadURIParams(
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        const SelectQueryInfo & query_info,
        const ContextPtr & context,
        QueryProcessingStage::Enum & processed_stage,
        size_t max_block_size) const;

    virtual std::function<void(WriteBuffer &)> getReadPOSTDataCallback(
        const Names & column_names,
        const ColumnsDescription & columns_description,
        const SelectQueryInfo & query_info,
        const ContextPtr & context,
        QueryProcessingStage::Enum & processed_stage,
        size_t max_block_size) const;

    virtual bool supportsSubsetOfColumns(const ContextPtr & context) const;

    /// Things required for PREWHERE.
    bool supportsPrewhere() const override;
    bool canMoveConditionsToPrewhere() const override;
    std::optional<NameSet> supportedPrewhereColumns() const override;
    ColumnSizeByName getColumnSizes() const override;

    bool prefersLargeBlocks() const override;

    bool parallelizeOutputAfterReading(ContextPtr context) const override;

    bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override { return true; }

private:
    static std::pair<ColumnsDescription, String> getTableStructureAndFormatFromDataImpl(
        std::optional<String> format,
        const String & uri,
        CompressionMethod compression_method,
        const HTTPHeaderEntries & headers,
        const Body & body,
        const std::optional<FormatSettings> & format_settings,
        const ContextPtr & context,
        const RemoteDescriptionCaller & caller,
        bool check_redirect_access,
        bool structure_is_required = true);

    virtual Block getHeaderBlock(const Names & column_names, const StorageSnapshotPtr & storage_snapshot) const = 0;
};

bool urlWithGlobs(const String & uri);

/// Check the caller's filtered `READ ON URL` on every address the glob can produce within the expansion limit.
void checkReadAccessForURLGlob(const String & uri, const ContextPtr & context, const RemoteDescriptionCaller & caller);

String getSampleURI(String uri, ContextPtr context, const RemoteDescriptionCaller & caller = tableFunctionURLCaller());

/// The `URL` engine and the `url` table function act as a unified wrapper on top of the
/// File and object-storage engines: they dispatch to the right backend based on the URL scheme.
enum class URLSchemeTarget : uint8_t
{
    URL,    /// http, https, ftp, ... and anything without a recognized scheme — handled by StorageURL itself.
    File,   /// file://
    S3,     /// s3, gs, gcs, oss
    Azure,  /// az, azure, abfss, abfs
    HDFS,   /// hdfs
    SFTP,   /// sftp
};

/// Classify a (already `url_base`-resolved) URL by its scheme to choose the dispatch target.
URLSchemeTarget classifyURLScheme(const String & url);

/// Storage engine name registered in StorageFactory for a dispatch target ("File", "S3", ...).
const char * storageEngineNameForURLScheme(URLSchemeTarget target);

/// Table function name for a dispatch target ("file", "s3", ...).
const char * tableFunctionNameForURLScheme(URLSchemeTarget target);

/// Extract the local path from a `file://` URL (e.g. `file:///a/b` -> `/a/b`, `file://a.csv` -> `a.csv`).
String getLocalPathFromFileURL(const String & url);

/// Decomposition of an Azure URL into the arguments the `azureBlobStorage` engine expects.
struct AzureURLParts
{
    String account_url;
    String container;
    String blob_path;
};

/// Decompose an `az://`, `azure://` or `abfss://`/`abfs://` URL into (account_url, container, blob_path).
AzureURLParts parseAzureURL(const String & url);

class StorageURLSource final : public ISource, WithContext
{
    using URIParams = std::vector<std::pair<String, String>>;

public:
    class DisclosedGlobIterator
    {
    public:
        DisclosedGlobIterator(const String & uri_, bool split_uris_, size_t max_addresses, const ActionsDAG::Node * predicate, const NamesAndTypesList & virtual_columns, const NamesAndTypesList & hive_columns, const ContextPtr & context, const RemoteDescriptionCaller & caller = tableFunctionURLCaller(), const std::optional<FormatSettings> & format_settings_ = std::nullopt);

        String next();
        size_t size();
        size_t sizeForStreams(size_t requested);
        /// The number of URLs to read, if it is known before reading.
        std::optional<size_t> exactSize();
    private:
        class Impl;
        /// shared_ptr to have copy constructor
        std::shared_ptr<Impl> pimpl;
    };

    using FailoverOptions = std::vector<String>;
    using IteratorWrapper = std::function<FailoverOptions()>;

    StorageURLSource(
        const ReadFromFormatInfo & info,
        std::shared_ptr<IteratorWrapper> uri_iterator_,
        const std::string & http_method,
        std::function<void(WriteBuffer &)> callback,
        const String & format,
        const std::optional<FormatSettings> & format_settings,
        String name_,
        const ContextPtr & context,
        UInt64 max_block_size,
        const ConnectionTimeouts & timeouts,
        CompressionMethod compression_method,
        FormatParserSharedResourcesPtr parser_shared_resources_,
        FormatFilterInfoPtr format_filter_info_,
        const HTTPHeaderEntries & headers_ = {},
        const URIParams & params = {},
        bool glob_url = false,
        bool need_only_count_ = false,
        bool count_in_one_chunk_ = false,
        StorageID storage_id_ = StorageID::createEmpty(),
        ReadWriteBufferFromHTTP::RedirectCallback redirect_callback_ = nullptr,
        RowsToReadTotalPtr rows_to_read_total_ = nullptr,
        const std::optional<NameSet> & event_stream_columns_ = std::nullopt);

    ~StorageURLSource() override;

    String getName() const override { return name; }

    Status prepare() override;

    Chunk generate() override;

    void onFinish() override;

    void onUpdatePorts() override;

    void cancel(CancelReason reason) noexcept override;

    /// Returns no buffer when a hard teardown of the pipeline is noticed between the options while
    /// nothing else reports the interruption - the caller must end the stream then, see initialize.
    static std::pair<Poco::URI, std::unique_ptr<ReadWriteBufferFromHTTP>> getFirstAvailableURIAndReadBuffer(
        std::vector<String>::const_iterator & option,
        const std::vector<String>::const_iterator & end,
        ContextPtr context,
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
        ReadWriteBufferFromHTTP::CancellationPtr cancellation = nullptr);

private:
    /// Release the reader, the format and the HTTP buffer - see the definition.
    void releaseReader();

    /// The format for a response with server-sent events. It applies the default expressions itself.
    std::shared_ptr<IInputFormat> createEventStreamFormat(CompressionMethod compression_method, size_t max_block_size);

    void addNumRowsToCache(const String & uri, size_t num_rows);
    std::optional<size_t> tryGetNumRowsFromCache(const String & uri, std::optional<time_t> last_mod_time);

    using InitializeFunc = std::function<bool()>;
    InitializeFunc initialize;

    String name;
    ColumnsDescription columns_description;
    NamesAndTypesList requested_columns;
    bool need_headers_virtual_column;
    NamesAndTypesList requested_virtual_columns;
    Block block_for_format;
    /// See `getColumnNamesHashForNumRowsCache`, computed once since the header and the format do not change between URLs.
    std::optional<UInt128> num_rows_cache_header_hash;
    std::shared_ptr<IteratorWrapper> uri_iterator;
    Poco::URI curr_uri;
    std::optional<size_t> current_file_size;
    std::optional<time_t> current_file_last_modified;
    /// The `Date` of the response that reported `current_file_last_modified`, by the clock of the same server.
    std::optional<time_t> current_file_response_date;
    /// The URI of the current file after following the redirects of its metadata request.
    Poco::URI current_file_resolved_uri;
    String format;
    const std::optional<FormatSettings> & format_settings;
    FormatParserSharedResourcesPtr parser_shared_resources;
    FormatFilterInfoPtr format_filter_info;
    HTTPHeaderEntries headers;
    /// A hash of the request headers of the table, which are a part of the query condition cache key,
    /// see `makeQueryConditionCacheFileKey`. The OpenTelemetry headers added per query are not included.
    UInt128 request_headers_hash;
    bool need_only_count;
    /// True when the read sends a request body (POST). Body-dependent responses must not use the
    /// row-count cache, whose key does not account for the body.
    bool has_request_body;
    const bool count_in_one_chunk;
    /// Set when the reads check `READ ON URL` for the redirect targets, see `IStorageURLBase::check_redirect_access`.
    bool check_redirect_access;
    StorageID storage_id;
    size_t total_rows_in_file = 0;
    NamesAndTypesList hive_partition_columns_to_read_from_file_path;
    NamesAndTypesList hive_partition_columns_read_by_defaults;

    /// The query condition cache is used only for a plain `GET`, whose response depends on the URL alone.
    bool allow_query_condition_cache = false;
    /// The query condition cache key (`part_name`) of the file being read: its URL and version, see
    /// `makeQueryConditionCacheFileKey`. Unset if the file cannot use the cache.
    std::optional<String> current_query_condition_cache_file_key;

    std::optional<String> makeQueryConditionCacheFileKey() const;
    /// Records in the query condition cache the row groups of the file just read which hold no row the
    /// condition needs.
    void writeQueryConditionCacheEntry() const;

    Poco::Net::HTTPBasicCredentials credentials;

    /// Tells the buffers created by this source to stop retrying HTTP requests, see cancel. Also
    /// remembers whether the cancellation is one after which the query must still succeed - a soft
    /// `max_execution_time` with the `break` overflow mode, or a consumer that has enough data - so
    /// that generate then discards the failure of the interrupted read instead of failing the query.
    ReadWriteBufferFromHTTP::CancellationPtr cancellation = std::make_shared<ReadWriteBufferFromHTTP::Cancellation>();

    Map http_response_headers;
    bool http_response_headers_initialized = false;

    /// See `IStorageURLBase::event_stream_columns`.
    const std::optional<NameSet> event_stream_columns;

    std::unique_ptr<ReadBuffer> read_buf;
    /// Reads from `read_buf`. Only for a compressed event stream.
    std::unique_ptr<ReadBuffer> event_stream_decompressor;
    std::shared_ptr<IInputFormat> input_format;
    std::unique_ptr<QueryPipeline> pipeline;
    std::unique_ptr<PullingPipelineExecutor> reader;

    /// Counts each URL for the total of the progress bar.
    RowsToReadCounter rows_to_read_counter;
};

class StorageURLSink final : public SinkToStorage
{
public:
    StorageURLSink(
        String uri_,
        String format_,
        const std::optional<FormatSettings> & format_settings,
        const Block & sample_block,
        const ContextPtr & context,
        const ConnectionTimeouts & timeouts,
        const CompressionMethod & compression_method,
        HTTPHeaderEntries headers = {},
        String method = Poco::Net::HTTPRequest::HTTP_POST);

    ~StorageURLSink() override;

    std::string getName() const override { return "StorageURLSink"; }
    void consume(Chunk & chunk) override;
    void onFinish() override;

private:
    void finalizeBuffers();
    void releaseBuffers();
    void cancelBuffers();
    void initBuffers();

    String uri;
    String format;
    std::optional<FormatSettings> format_settings;
    ContextPtr context;
    ConnectionTimeouts timeouts;
    CompressionMethod compression_method;
    HTTPHeaderEntries headers;
    String http_method;

    std::unique_ptr<WriteBuffer> write_buf;
    OutputFormatPtr writer;
};

class StorageURL : public IStorageURLBase
{
public:
    StorageURL(
        const String & uri_,
        const StorageID & table_id_,
        const String & format_name_,
        const std::optional<FormatSettings> & format_settings_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        const ContextPtr & context_,
        const String & compression_method_,
        HTTPHeaderEntries headers_ = {},
        Body body_ = {},
        const String & method_ = "",
        ASTPtr partition_by_ = nullptr,
        bool distributed_processing_ = false,
        const RemoteDescriptionCaller & glob_caller_ = tableFunctionURLCaller(),
        bool is_replayed_definition_ = false,
        bool check_redirect_access_ = false,
        bool may_keep_format_unresolved_ = false);

    String getName() const override
    {
        return "URL";
    }

    Block getHeaderBlock(const Names & /*column_names*/, const StorageSnapshotPtr & storage_snapshot) const override
    {
        return storage_snapshot->metadata->getSampleBlock();
    }

    bool supportsSubcolumns() const override { return true; }
    bool supportsOptimizationToSubcolumns() const override { return false; }
    /// Unlike `.null`/`.size0`, a tuple element is a real leaf in the file, so the format can serve
    /// `t.x` on its own and prune on it.
    bool supportsOptimizationToTupleElementSubcolumns() const override { return true; }
    bool supportsOptimizationToMapKeysAndValuesSubcolumns() const override { return true; }

    bool supportsColumnsWithDynamicStructure() const override { return true; }

    bool supportsTruncate() const override { return false; }

    void addInferredEngineArgsToCreateQuery(ASTs & args, const ContextPtr & context) const override;

    static FormatSettings getFormatSettingsFromArgs(const StorageFactory::Arguments & args);

    struct Configuration : public StatelessTableEngineConfiguration
    {
        std::string url;
        std::string http_method;
        HTTPHeaderEntries headers;
        std::string addresses_expr;
        Body body;
    };

    static Configuration getConfiguration(
        ASTs & args, const ContextPtr & context, const StorageID * table_id = nullptr, bool is_replayed_definition = false);

    /// Does evaluateConstantExpressionOrIdentifierAsLiteral() on all arguments.
    /// `headers(...)` and `body(...)` arguments are extracted and moved (in the order `body`, `headers`) before the
    /// key-value arguments (to the array end if there are none).
    /// Returns number of arguments excluding `headers(...)` and `body(...)`.
    static size_t evalArgsAndCollectHeadersAndBody(
        ASTs & url_function_args,
        HTTPHeaderEntries & header_entries,
        Body & body_entry,
        const ContextPtr & context,
        bool evaluate_arguments = true);

    static void processNamedCollectionResult(Configuration & configuration, const NamedCollection & collection);

    /// Resolve a possibly relative URL against a base URL per RFC 3986.
    /// If the URL already contains a scheme, it is returned as-is.
    /// Otherwise, it is resolved relative to the base:
    /// - `//host/path` → scheme-relative (uses scheme from base)
    /// - `/path` → host-relative (uses scheme and host from base)
    /// - `path` → path-relative (merged with base URL path: replaces everything
    ///   after the last `/` in the base path, then normalizes dot segments)
    /// - `?query` → replaces base query/fragment, preserves base path
    /// - `#frag` → replaces base fragment, preserves base path and query
    /// The resolution is done by string manipulation to allow malformed URLs.
    /// `base_setting_name` is the name of the setting the base came from, used in error messages.
    static String resolveURLBase(const String & url, const String & base, const String & base_setting_name = "url_base");

    /// Returns true if `url` starts with `scheme://`, so that `resolveURLBase` returns it unchanged for any base.
    static bool isAbsoluteURL(const String & url);

    /// Rewrite engine args so that the URL literal (positional) or `url='...'`
    /// override (named-collection) matches the URL resolved via `url_base`.
    /// `skip_userinfo` skips the rewrite when the resolved URL embeds credentials,
    /// to avoid leaking them through the persisted CREATE TABLE AST.
    static void overrideURLInEngineArgs(
        ASTs & args, const String & resolved_url, const ContextPtr & context, bool skip_userinfo, bool is_replayed_definition = false);

private:
    /// See `StorageObjectStorageConfiguration::is_replayed_definition`.
    const bool is_replayed_definition;
};


/// StorageURLWithFailover is allowed only for URL table function, not as a separate storage.
class StorageURLWithFailover final : public StorageURL
{
public:
    StorageURLWithFailover(
        const std::vector<String> & uri_options_,
        const StorageID & table_id_,
        const String & format_name_,
        const std::optional<FormatSettings> & format_settings_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const ContextPtr & context_,
        const String & compression_method_);

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

private:
    std::vector<String> uri_options;
};

/// The `SecretArgumentsSpec` of `url`, `urlCluster` and the `URL` table and database engines: the url is at
/// `url_offset`, a `url` override of a named collection and `headers(...)` can carry credentials.
SecretArgumentsSpec urlSecretArguments(size_t url_offset);

}

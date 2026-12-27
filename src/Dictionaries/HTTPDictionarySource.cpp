#include <Dictionaries/HTTPDictionarySource.h>
#include <Common/maskURIPassword.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/NameResolutionFilter.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>
#include <Formats/formatBlock.h>
#include <IO/CompressionMethod.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/IInputFormat.h>
#include <Poco/Net/HTTPRequest.h>
#include <Common/logger_useful.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Dictionaries/DictionarySourceHelpers.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Storages/NamedCollectionsHelpers.h>


namespace DB
{
namespace Setting
{
    extern const SettingsSnappyMode snappy_mode;
}

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
}

namespace Setting
{
    extern const SettingsUInt64 max_http_get_redirects;
}

static const UInt64 max_block_size = 8192;

/// `maskURICredentials` for a url given as an SQL string literal in a dictionary `SOURCE`, keeping its quotes.
static bool maskQuotedURLCredentials(String & literal)
{
    if (literal.size() < 2 || literal.front() != '\'' || literal.back() != '\'')
        return maskURICredentials(literal);
    String url = literal.substr(1, literal.size() - 2);
    if (!maskURICredentials(url))
        return false;
    literal = "'" + url + "'";
    return true;
}

[[clang::no_destroy]] static const std::unordered_set<std::string_view> optional_configuration_keys = { // STYLE_CHECK_ALLOW_STD_CONTAINERS
    "url",
    "endpoint",
    "user",
    "credentials.user",
    "password",
    "credentials.password",
    "format",
    "compression_method",
    "structure",
    "name",
    "headers.header.name",
    "headers.header.value",
};


HTTPDictionarySource::HTTPDictionarySource(
    const DictionaryStructure & dict_struct_,
    const Configuration & configuration_,
    Block & sample_block_,
    ContextPtr context_)
    : log(getLogger("HTTPDictionarySource"))
    , update_time(std::chrono::system_clock::from_time_t(0))
    , dict_struct(dict_struct_)
    , configuration(configuration_)
    , sample_block(sample_block_)
    , context(context_)
    , timeouts(ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings()))
{
}

HTTPDictionarySource::HTTPDictionarySource(const HTTPDictionarySource & other)
    : log(getLogger("HTTPDictionarySource"))
    , update_time(other.update_time)
    , dict_struct(other.dict_struct)
    , configuration(other.configuration)
    , sample_block(other.sample_block)
    , context(Context::createCopy(other.context))
    , timeouts(ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings()))
{
}

QueryPipeline HTTPDictionarySource::createWrappedBuffer(std::unique_ptr<ReadWriteBufferFromHTTP> http_buffer_ptr)
{
    /// The buffer is created with delayed initialization disabled, so all redirects have already been
    /// followed and `getCurrentURI` returns the URI of the final response. Detect the compression method
    /// from it rather than from `configuration.url`: a redirect may point to an object with a different
    /// extension (e.g. `/redirect` -> `/data.csv.gz`) and no `Content-Encoding` header.
    String path = http_buffer_ptr->getCurrentURI().getPath();
    String http_request_compression_method_str = http_buffer_ptr->getCompressionMethod();
    auto compression_method = chooseCompressionMethod(path, http_request_compression_method_str);
    /// The inverse redirect pattern must keep working too: a source URL with a compression suffix
    /// (e.g. `/data.csv.gz`) may redirect to an opaque signed URL (e.g. `/signed-token`) that serves
    /// the same compressed object without `Content-Encoding`. In that case the final URI does not
    /// imply any compression method, so fall back to the suffix of the original source URL.
    if (compression_method == CompressionMethod::None && http_request_compression_method_str.empty())
        compression_method = chooseCompressionMethod(Poco::URI(configuration.url).getPath(), "");
    /// When the compression method came from the response's `Content-Encoding` header,
    /// `Content-Encoding: snappy` follows the HTTP standard wire format (snappy framing),
    /// independent of the user-tunable `snappy_mode`. When the method is instead inferred
    /// from the URL path (for example `http://.../data.snappy`), respect the user's
    /// `snappy_mode` setting like `StorageURL` does, so dictionary sources stay consistent
    /// with generic file/url reads.
    SnappyMode snappy_mode = !http_request_compression_method_str.empty()
        ? SnappyMode::Framed
        : context->getSettingsRef()[Setting::snappy_mode];
    auto in_ptr_wrapped
        = wrapReadBufferWithCompressionMethod(std::move(http_buffer_ptr), compression_method, /*zstd_window_log_max=*/0, snappy_mode);
    auto source = context->getInputFormat(configuration.format, *in_ptr_wrapped, sample_block, max_block_size);
    source->addBuffer(std::move(in_ptr_wrapped));
    return QueryPipeline(std::move(source));
}

void HTTPDictionarySource::getUpdateFieldAndDate(Poco::URI & uri)
{
    if (update_time != std::chrono::system_clock::from_time_t(0))
    {
        auto tmp_time = update_time;
        update_time = std::chrono::system_clock::now();
        time_t hr_time = std::chrono::system_clock::to_time_t(tmp_time) - configuration.update_lag;
        WriteBufferFromOwnString out;
        writeDateTimeText(hr_time, out);
        uri.addQueryParameter(configuration.update_field, out.str());
    }
    else
    {
        update_time = std::chrono::system_clock::now();
    }
}

void HTTPDictionarySource::checkForbiddenHeaders() const
{
    /// Per request: a loaded source is kept and cloned across updates, and <http_forbid_headers> can change meanwhile.
    if (configuration.created_from_ddl)
    {
        context->getHTTPHeaderFilter().checkHeaders(configuration.header_entries);
        Poco::Net::HTTPBasicCredentials credentials;
        credentials.setUsername(configuration.user);
        context->getHTTPHeaderFilter().checkBasicCredentials(credentials);
    }
}

BlockIO HTTPDictionarySource::loadAll()
{
    LOG_TRACE(log, "loadAll {}", toString());
    checkForbiddenHeaders();

    Poco::URI uri(configuration.url);

    auto buf = BuilderRWBufferFromHTTP(uri)
                   .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                   .withSettings(context->getReadSettings())
                   .withTimeouts(timeouts)
                   .withHostFilter(configuration.created_from_ddl ? &context->getRemoteHostFilter() : nullptr)
                   .withRedirects(context->getSettingsRef()[Setting::max_http_get_redirects])
                   .withHeaders(configuration.header_entries)
                   .withDelayInit(false)
                   .createWithBasicCredentials(configuration.user, configuration.password);
    BlockIO io;
    io.pipeline = createWrappedBuffer(std::move(buf));
    return io;
}

BlockIO HTTPDictionarySource::loadUpdatedAll()
{
    checkForbiddenHeaders();
    Poco::URI uri(configuration.url);
    getUpdateFieldAndDate(uri);
    String masked_uri = uri.toString();
    maskURICredentials(masked_uri);
    LOG_TRACE(log, "loadUpdatedAll {}", masked_uri);

    auto buf = BuilderRWBufferFromHTTP(uri)
                   .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                   .withSettings(context->getReadSettings())
                   .withTimeouts(timeouts)
                   .withHostFilter(configuration.created_from_ddl ? &context->getRemoteHostFilter() : nullptr)
                   .withRedirects(context->getSettingsRef()[Setting::max_http_get_redirects])
                   .withHeaders(configuration.header_entries)
                   .withDelayInit(false)
                   .createWithBasicCredentials(configuration.user, configuration.password);

    BlockIO io;
    io.pipeline = createWrappedBuffer(std::move(buf));
    return io;
}

BlockIO HTTPDictionarySource::loadIds(const VectorWithMemoryTracking<UInt64> & ids)
{
    LOG_TRACE(log, "loadIds {} size = {}", toString(), ids.size());
    checkForbiddenHeaders();

    auto block = blockForIds(dict_struct, ids);

    ReadWriteBufferFromHTTP::OutStreamCallback out_stream_callback = [block, this](WriteBuffer & out)
    {
        auto format_settings = getFormatSettings(context);
        format_settings.write_utf8_bom = false;
        auto output_format = context->getOutputFormatParallelIfPossible(configuration.format, out, block.cloneEmpty(), format_settings);
        formatBlock(output_format, block);
    };

    Poco::URI uri(configuration.url);

    auto buf = BuilderRWBufferFromHTTP(uri)
                   .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                   .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
                   .withSettings(context->getReadSettings())
                   .withTimeouts(timeouts)
                   .withHostFilter(configuration.created_from_ddl ? &context->getRemoteHostFilter() : nullptr)
                   .withRedirects(context->getSettingsRef()[Setting::max_http_get_redirects])
                   .withHeaders(configuration.header_entries)
                   .withOutCallback(std::move(out_stream_callback))
                   .withDelayInit(false)
                   .createWithBasicCredentials(configuration.user, configuration.password);

    BlockIO io;
    io.pipeline = createWrappedBuffer(std::move(buf));
    return io;
}

BlockIO HTTPDictionarySource::loadKeys(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows)
{
    LOG_TRACE(log, "loadKeys {} size = {}", toString(), requested_rows.size());
    checkForbiddenHeaders();

    auto block = blockForKeys(dict_struct, key_columns, requested_rows);

    ReadWriteBufferFromHTTP::OutStreamCallback out_stream_callback = [block, this](WriteBuffer & out)
    {
        auto format_settings = getFormatSettings(context);
        format_settings.write_utf8_bom = false;
        auto output_format = context->getOutputFormatParallelIfPossible(configuration.format, out, block.cloneEmpty(), format_settings);
        formatBlock(output_format, block);
    };

    Poco::URI uri(configuration.url);

    auto buf = BuilderRWBufferFromHTTP(uri)
                   .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                   .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
                   .withSettings(context->getReadSettings())
                   .withTimeouts(timeouts)
                   .withHostFilter(configuration.created_from_ddl ? &context->getRemoteHostFilter() : nullptr)
                   .withRedirects(context->getSettingsRef()[Setting::max_http_get_redirects])
                   .withHeaders(configuration.header_entries)
                   .withOutCallback(std::move(out_stream_callback))
                   .withDelayInit(false)
                   .createWithBasicCredentials(configuration.user, configuration.password);

    BlockIO io;
    io.pipeline = createWrappedBuffer(std::move(buf));
    return io;
}

bool HTTPDictionarySource::isModified() const
{
    return true;
}

bool HTTPDictionarySource::supportsSelectiveLoad() const
{
    return true;
}

bool HTTPDictionarySource::hasUpdateField() const
{
    return !configuration.update_field.empty();
}

DictionarySourcePtr HTTPDictionarySource::clone() const
{
    return std::make_shared<HTTPDictionarySource>(*this);
}

std::string HTTPDictionarySource::toString() const
{
    /// Shown in `system.dictionaries` and in the logs.
    String uri = Poco::URI(configuration.url).toString();
    maskURICredentials(uri);
    return uri;
}

void registerDictionarySourceHTTP(DictionarySourceFactory & factory);
void registerDictionarySourceHTTP(DictionarySourceFactory & factory)
{
    auto create_table_source = [=](const String & /*name*/,
                                   const DictionaryStructure & dict_struct,
                                   const Poco::Util::AbstractConfiguration & config,
                                   const std::string & config_prefix,
                                   Block & sample_block,
                                   ContextPtr global_context,
                                   const std::string & /* default_database */,
                                   bool created_from_ddl) -> DictionarySourcePtr {
        if (dict_struct.has_expressions)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Dictionary source of type `http` does not support attribute expressions");

        auto settings_config_prefix = config_prefix + ".http";
        String user;
        SecretString password;
        HTTPHeaderEntries header_entries;
        String url;
        String endpoint;
        String format;

        auto named_collection = created_from_ddl ? tryGetNamedCollectionWithOverrides(config, settings_config_prefix, global_context) : nullptr;
        if (named_collection)
        {
            validateNamedCollection(
                *named_collection,
                /* required_keys */ {},
                /* optional_keys */ optional_configuration_keys,
                isNamedCollectionHeaderKey);

            url = named_collection->getOrDefault<String>("url", "");
            endpoint = named_collection->getOrDefault<String>("endpoint", "");
            format = named_collection->getOrDefault<String>("format", "");

            user = named_collection->getAnyOrDefault<String>({"user", "credentials.user"}, "");
            password = named_collection->getAnyOrDefault<SecretString>({"password", "credentials.password"}, {});

            header_entries = getHeadersFromNamedCollection(*named_collection);
        }
        else
        {
            const auto & credentials_prefix = settings_config_prefix + ".credentials";

            if (config.has(credentials_prefix))
            {
                user = config.getString(credentials_prefix + ".user", "");
                password = config.getString(credentials_prefix + ".password", "");
            }

            const auto & headers_prefix = settings_config_prefix + ".headers";

            if (config.has(headers_prefix))
            {
                Poco::Util::AbstractConfiguration::Keys config_keys;
                config.keys(headers_prefix, config_keys);

                header_entries.reserve(config_keys.size());
                for (const auto & key : config_keys)
                {
                    const auto header_key = config.getString(headers_prefix + "." + key + ".name", "");
                    const auto header_value = config.getString(headers_prefix + "." + key + ".value", "");
                    header_entries.emplace_back(header_key, header_value);
                }
            }

            url = config.getString(settings_config_prefix + ".url", "");
            endpoint = config.getString(settings_config_prefix + ".endpoint", "");
            format =config.getString(settings_config_prefix + ".format", "");
        }

        if (url.ends_with('/'))
        {
            if (endpoint.starts_with('/'))
                url.pop_back();
        }
        else if (!endpoint.empty() && !endpoint.starts_with('/'))
            url.push_back('/');


        auto context = copyContextAndApplySettingsFromDictionaryConfig(global_context, config, config_prefix);

        auto uri = url + endpoint;
        if (created_from_ddl)
        {
            context->getRemoteHostFilter().checkURL(Poco::URI(uri));
            context->getHTTPHeaderFilter().checkHeaders(header_entries);
        }
        else
        {
            /// The source is defined by the administrator of the server, as a cluster is: it is not subject to
            /// `remote_url_allow_hosts`, also when the filter applies to name resolutions. It is read through the
            /// resolver of the server (the HTTP connection pool), for every load and update of the dictionary.
            NameResolutionFilter::addInternalHost(Poco::URI(uri).getHost());
        }

        auto configuration = HTTPDictionarySource::Configuration
        {
            .url = uri,
            .format = format,
            .update_field = config.getString(settings_config_prefix + ".update_field", ""),
            .update_lag = config.getUInt64(settings_config_prefix + ".update_lag", 1),
            .user = user,
            .password = password,
            .header_entries = std::move(header_entries),
            .created_from_ddl = created_from_ddl
        };

        return std::make_unique<HTTPDictionarySource>(dict_struct, configuration, sample_block, context);
    };
    /// The `url` and `endpoint` can carry credentials in the userinfo and in the query parameters.
    factory.registerSource(
        "http",
        create_table_source,
        SecretArgumentsSpec{
            .secret_keys = {"headers", "header"},
            .partial = {
                {"url", maskQuotedURLCredentials},
                {"endpoint", maskQuotedURLCredentials},
            },
            .is_secret_source_key = isNamedCollectionHeaderValueKey,
            /// A `Host` header chooses the virtual host that receives the stored credentials.
            .destination_keys = {"url", "endpoint", "headers"},
        },
        Documentation{
        .description = R"DOCS_MD(
# HTTP(S) dictionary source

Working with an HTTP(S) server depends on [how the dictionary is stored in memory](/reference/statements/create/dictionary/layouts/overview). If the dictionary is stored using `cache` and `complex_key_cache`, ClickHouse requests the necessary keys by sending a request via the `POST` method.

Example of settings:

<Tabs>
<Tab title="DDL">

```sql
SOURCE(HTTP(
    url 'http://[::1]/os.tsv'
    format 'TabSeparated'
    credentials(user 'user' password 'password')
    headers(header(name 'API-KEY' value 'key'))
))
```

</Tab>
<Tab title="Configuration file">

```xml
<source>
    <http>
        <url>http://[::1]/os.tsv</url>
        <format>TabSeparated</format>
        <credentials>
            <user>user</user>
            <password>password</password>
        </credentials>
        <headers>
            <header>
                <name>API-KEY</name>
                <value>key</value>
            </header>
        </headers>
    </http>
</source>
```

</Tab>
</Tabs>
<br/>

In order for ClickHouse to access an HTTPS resource, you must [configure openSSL](/reference/settings/server-settings/settings/other#openssl) in the server configuration.

Setting fields:

| Setting | Description |
|---------|-------------|
| `url` | The source URL. |
| `format` | The file format. All the formats described in [Formats](/reference/formats/index) are supported. |
| `credentials` | Basic HTTP authentication. Optional. |
| `user` | Username required for the authentication. |
| `password` | Password required for the authentication. |
| `headers` | All custom HTTP headers entries used for the HTTP request. Optional. |
| `header` | Single HTTP header entry. |
| `name` | Identifier name used for the header send on the request. |
| `value` | Value set for a specific identifier name. |

When creating a dictionary using the DDL command (`CREATE DICTIONARY ...`) remote hosts for HTTP dictionaries are checked against the contents of `remote_url_allow_hosts` section from config to prevent database users to access arbitrary HTTP server.

The headers, including their names, are shown as `HEADERS ('[HIDDEN]')` in the output of `SHOW CREATE DICTIONARY`, in `system.tables` and in the query logs, the same way as the password. As with the password, in a query with a syntax error they are hidden the same way in the part before the error, and every string literal is hidden in the rest of the query. To display the headers in `SHOW CREATE DICTIONARY` and `system.tables`, enable the server setting [`display_secrets_in_show_and_select`](/reference/settings/server-settings/settings/other#display_secrets_in_show_and_select) and the format setting [`format_display_secrets_in_show_and_select`](/reference/settings/formats/format#format_display_secrets_in_show_and_select); the user also needs the `displaySecretsInShowAndSelect` privilege. These settings do not affect the query logs.
)DOCS_MD",
        .syntax = "SOURCE(HTTP(url 'https://host/path' format 'CSV'))",
        .related = {"file"}});
}

}

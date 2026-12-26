#include "config.h"

#if USE_YTSAURUS
#include <memory>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Dictionaries/YTsaurusDictionarySource.h>
#include <Interpreters/Context.h>
#include <Processors/Sources/YTsaurusSource.h>
#include <Storages/YTsaurus/StorageYTsaurus.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Dictionaries/DictionarySourceHelpers.h>
#include <Core/Settings.h>
#include <Common/parseRemoteDescription.h>
#include <Common/Throttler.h>

#include <boost/algorithm/string/split.hpp>

#endif

namespace DB
{

namespace ErrorCodes
{
    #if USE_YTSAURUS
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_STORAGE;
    #else
    extern const int SUPPORT_IS_DISABLED;
    #endif
}


namespace YTsaurusSetting
{
    extern const YTsaurusSettingsBool encode_utf8;
    extern const YTsaurusSettingsBool enable_heavy_proxy_redirection;
    extern const YTsaurusSettingsUInt64 lookup_throttler_max_requests_per_second;
    extern const YTsaurusSettingsUInt64 lookup_max_rows_per_query;
}


namespace Setting
{
    extern const SettingsBool enable_ytsaurus_dictionary_source;
}

void registerDictionarySourceYTsaurus(DictionarySourceFactory & factory);
void registerDictionarySourceYTsaurus(DictionarySourceFactory & factory)
{
    #if USE_YTSAURUS
    auto create_dictionary_source = [](
        const String & name,
        const DictionaryStructure & dict_struct,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & root_config_prefix,
        Block & sample_block,
        ContextPtr context,
        const std::string & /* default_database */,
        bool created_from_ddl) -> DictionarySourcePtr
    {
        if (!context->getSettingsRef()[Setting::enable_ytsaurus_dictionary_source])
            throw Exception(ErrorCodes::UNKNOWN_STORAGE, "Dictionary source YTsaurus is experimental. "
                "Set `enable_ytsaurus_dictionary_source` setting to enable it");

        const auto config_prefix = root_config_prefix + ".ytsaurus";
        std::shared_ptr<YTsaurusStorageConfiguration> configuration = nullptr;
        auto named_collection = created_from_ddl ? tryGetNamedCollectionWithOverrides(config, config_prefix, context) : nullptr;
        if (named_collection)
        {

            YTsaurusSettings settings;
            configuration = std::make_shared<YTsaurusStorageConfiguration>(StorageYTsaurus::processNamedCollectionResult(*named_collection, settings, true));
        }
        else
        {
            configuration = std::make_shared<YTsaurusStorageConfiguration>();
            Poco::Util::AbstractConfiguration::Keys keys;
            config.keys(config_prefix, keys);
            for (const auto & key : keys)
            {
                if (!YTsaurusSettings::hasBuiltin(key))
                {
                    continue;
                }
                configuration->settings.set(key, config.getString(config_prefix + "." + key));
            }
            boost::split(configuration->http_proxy_urls, config.getString(config_prefix + ".http_proxy_urls"), [](char c) { return c == '|'; });
            configuration->cypress_path = config.getString(config_prefix + ".cypress_path");
            configuration->oauth_token = config.getString(config_prefix + ".oauth_token");
            if (config.has(config_prefix + ".ytsaurus_columns_description"))
                configuration->ytsaurus_columns_description = config.getString(config_prefix + ".ytsaurus_columns_description");
            configuration->validate();
        }

        return std::make_unique<YTsarususDictionarySource>(context, dict_struct, std::move(configuration), sample_block, name);
    };

    #else
    auto create_dictionary_source = [](
        const String& /*name*/,
        const DictionaryStructure & /* dict_struct */,
        const Poco::Util::AbstractConfiguration & /* config */,
        const std::string & /* root_config_prefix */,
        Block & /* sample_block */,
        ContextPtr /* context */,
        const std::string & /* default_database */,
        bool /* created_from_ddl */) -> DictionarySourcePtr
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "Dictionary source of type `ytsaurus` is disabled because ClickHouse was built without YTsaurus support.");
    };
    #endif

    factory.registerSource("ytsaurus", create_dictionary_source, SecretArgumentsSpec{.secret_keys = {"oauth_token"}, .destination_keys = {"http_proxy_urls"}}, Documentation{
        .description = R"DOCS_MD(
# YTsaurus dictionary source

<ExperimentalBadge/>
<CloudNotSupportedBadge/>

<Info>
This is an experimental feature that may change in backwards-incompatible ways in future releases.
Enable usage of the YTsaurus dictionary source
using setting [`enable_ytsaurus_dictionary_source`](/reference/settings/session-settings/enable#enable_ytsaurus_dictionary_source).
</Info>

Example of settings:

<Tabs>
<Tab title="DDL">

```sql
SOURCE(YTSAURUS(
    http_proxy_urls 'http://localhost:8000'
    cypress_path '//tmp/test'
    oauth_token 'password'
))
```

</Tab>
<Tab title="Configuration file">

```xml
<source>
    <ytsaurus>
        <http_proxy_urls>http://localhost:8000</http_proxy_urls>
        <cypress_path>//tmp/test</cypress_path>
        <oauth_token>password</oauth_token>
        <check_table_schema>1</check_table_schema>
    </ytsaurus>
</source>
```

</Tab>
</Tabs>
<br/>

Setting fields:

| Setting | Description |
|---------|-------------|
| `http_proxy_urls` | URL to the YTsaurus http proxy. |
| `cypress_path` | Cypress path to the table source. |
| `oauth_token` | OAuth token. |
| `select_page_size` | Maximum rows per request for a full load from a dynamic table. The default `0` uses one request. |
| `lookup_throttler_max_requests_per_second` | Maximum number of YTsaurus lookup requests per second when fetching keys for selective dictionary loads (`CACHE`, `COMPLEX_KEY_CACHE`, etc.). `0` disables throttling. The default is `200000`. |
| `lookup_max_rows_per_query` | Maximum number of rows per single YTsaurus lookup request. Selective loads are split into chunks of this size. `0`, the default, means unlimited: a selective load is sent as a single request. |

Keep `select_page_size` below the row limits of the YTsaurus cluster.
YTsaurus reads rows in batches. If a limit makes a page incomplete, the dictionary reload fails.

Ordered tables read a fixed row range per tablet.
If `trim_rows` removes unread rows from this range, the reload fails. The dictionary keeps its previous version.

Sorted tables require ascending scalar keys and use one read timestamp.
Finish the load within `min_data_ttl`. After that, the initial snapshot may expire.
Set `encode_utf8` to `0` for non-ASCII key names or when `*` includes non-ASCII column names.
In `ytsaurus_columns_description`, do not use a sorting key name as an alias, even in `id AS id`.
Use `id` directly or give the expression a different name, such as `uint64(id) AS uid` with `PRIMARY KEY uid`.
Set `check_table_schema` to `0` if the table schema does not contain the alias.
)DOCS_MD"
#if !USE_YTSAURUS
            "\n\nCurrently unavailable, because this ClickHouse build does not include YTsaurus support."
#endif
        ,
        .syntax = "SOURCE(YTSAURUS(http_proxy_urls 'url' cypress_path '//path' oauth_token 'token'))",
        .related = {}});
}

#if USE_YTSAURUS
static const UInt64 max_block_size = 8192;


static ThrottlerPtr makeLookupThrottler(const YTsaurusSettings & settings)
{
    auto max_lookups_per_sec = settings[YTsaurusSetting::lookup_throttler_max_requests_per_second].value;
    if (!max_lookups_per_sec)
        return nullptr;
    /// The `YTsaurusLookupThrottled` event is incremented by `YTsaurusClient::lookupRows` based on the return value of
    /// `Throttler::throttle`, so that it counts only requests that were actually blocked, not every request passing through.
    return std::make_shared<Throttler>(max_lookups_per_sec);
}

YTsarususDictionarySource::YTsarususDictionarySource(
    ContextPtr context_,
    const DictionaryStructure & dict_struct_,
    std::shared_ptr<YTsaurusStorageConfiguration> configuration_,
    const Block & sample_block_,
    const String & name_)
    : context(context_)
    , dict_struct{dict_struct_}
    , configuration{configuration_}
    , sample_block{std::make_shared<Block>(sample_block_)}
    , client(new YTsaurusClient(context,
        {
            .http_proxy_urls = configuration->http_proxy_urls,
            .oauth_token = configuration->oauth_token,
            .encode_utf8 = configuration->settings[YTsaurusSetting::encode_utf8],
            .enable_heavy_proxy_redirection = configuration->settings[YTsaurusSetting::enable_heavy_proxy_redirection],
        }))
    , lookup_throttler(makeLookupThrottler(configuration->settings))
    , name(name_)
{
}

YTsarususDictionarySource::YTsarususDictionarySource(const YTsarususDictionarySource & other)
    : YTsarususDictionarySource{other.context, other.dict_struct, other.configuration, *other.sample_block, other.name}
{
}

YTsarususDictionarySource::~YTsarususDictionarySource() = default;

BlockIO YTsarususDictionarySource::loadAll()
{
    BlockIO io;
    io.pipeline = QueryPipeline(YTsaurusSourceFactory::createPipe(
          client
        , configuration->cypress_path
        , {
              .settings = configuration->settings
            , .select_rows_columns = configuration->ytsaurus_columns_description
            , .check_types_allow_nullable = true
            , .lookup_throttler = lookup_throttler

        }
        , sample_block
        , max_block_size
        // TODO enable parallelization for reads from dictionary
        , 1));
    return io;
}

BlockIO YTsarususDictionarySource::loadIds(const VectorWithMemoryTracking<UInt64> & ids)
{
    if (!dict_struct.id)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "'id' is required for selective loading");

    if (!supportsSelectiveLoad())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Can't make selective update of YTsaurus dictionary because data source doesn't supports lookups.");

    BlockIO io;
    /// The whole set of the requested ids is passed as a single block; it is the source that splits it into
    /// `lookup_max_rows_per_query` sized requests, so a small chunk size does not multiply the memory usage here.
    io.pipeline = QueryPipeline(YTsaurusSourceFactory::createPipe(
        client
        , configuration->cypress_path
        , {
              .settings = configuration->settings
            , .lookup_input_block = blockForIds(dict_struct, ids)
            , .check_types_allow_nullable = true
            , .lookup_throttler = lookup_throttler
            }
        , sample_block
        , max_block_size
        // Parallel reads supported only for static tables
        , 1
    ));
    return io;
}

BlockIO YTsarususDictionarySource::loadKeys(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows)
{
    if (!supportsSelectiveLoad())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Can't make selective update of YTsaurus dictionary because data source doesn't supports lookups.");

    if (!dict_struct.key)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "'key' is required for selective loading");

    if (key_columns.size() != dict_struct.key->size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The size of key_columns does not equal to the size of dictionary key");

    /// `blockForKeys` scans the whole key columns on every call, so it is called only once for all requested rows;
    /// the resulting block is split into `lookup_max_rows_per_query` sized requests by the source itself, which keeps
    /// both the total work and the memory usage linear in the number of requested rows regardless of the chunk size.
    BlockIO io;
    io.pipeline = QueryPipeline(YTsaurusSourceFactory::createPipe(
          client
        , configuration->cypress_path
        , {
              .settings = configuration->settings
            , .lookup_input_block = blockForKeys(dict_struct, key_columns, requested_rows)
            , .check_types_allow_nullable = true
            , .lookup_throttler = lookup_throttler
        }
         , sample_block
         , max_block_size
         // Parallel reads supported only for static tables
         , 1
    ));
    return io;
}

bool YTsarususDictionarySource::supportsSelectiveLoad() const
{
    return client->getNodeType(configuration->cypress_path) == YTsaurusNodeType::DYNAMIC_TABLE;
}


std::string YTsarususDictionarySource::toString() const
{
    return fmt::format("YTsaurus: {}", configuration->cypress_path);
}
#endif

}
